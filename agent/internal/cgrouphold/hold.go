// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package cgrouphold holds TCP connections of one container: it drops every
// packet of them, in both directions, until the hold is lifted.
//
// A hold is a pair of eBPF programs on the container's cgroup, one for the
// packets that the cgroup's sockets send and one for the packets delivered to
// them. Each drops a TCP packet whose addresses and ports are in the hold's
// set of connections, and passes every other packet. The kernel runs the
// programs for the sockets of that cgroup and its descendants only, in
// whichever network namespace they are. So a hold on a container of a
// hostNetwork Pod puts nothing in the node's firewall, and leaves alone another
// container or a host process that uses the same addresses and ports. Holds do
// not affect each other, on one cgroup or on several.
//
// BPF links stack with other programs that allow multiple attachments. A
// packet passes when every program passes it. Even an empty hold could mask
// an inherited ALLOW_OVERRIDE filter, so both the probe and the hold check
// the filters before attaching. Links need Linux 5.7, and Lift needs 5.9.
//
// A hold ends in one of two ways. Lift detaches the programs. Otherwise the
// kernel detaches them, and frees them and their maps, once no process has the
// hold's links open any more: a link lasts for as long as a process has it
// open, and a hold is never pinned to a file. The agent has the links, and so
// does a process that it gave them to with Files, which keeps the hold in
// place while it lives, also when the agent is gone. So an agent that exits or
// is killed leaves a hold behind only for as long as such a process lives. An
// agent that starts has no hold of an earlier agent to find, and looks for
// none.
//
// What a hold cannot do follows from where the programs run, which is after
// the kernel has found the socket of a packet. A socket belongs to the cgroup
// of the task that created it. A packet of a connection that has no socket,
// because CRIU has not restored it yet or a dump has ended its tasks, never
// reaches the programs, and the node answers it with a reset. So a hold
// protects a connection only while its socket exists. Before and after that,
// only the peer protects it, by sending nothing.
//
// In a pod group every member holds its own end of a kept connection. Each
// member then drops what it would send, so no packet arrives at a peer, with
// or without a socket there, and dropping what arrives adds nothing while
// every hold is in place. The ingress program drops all the same, for when a
// peer's hold is not in place, as after the peer lifted it first. CRIU
// restores a socket in repair mode, and such a socket still takes a segment
// that reaches it: in a measurement it answered two of three with an ACK.
package cgrouphold

import (
	"errors"
	"fmt"
	"net/netip"
	"os"
	"sync"
	"unsafe"

	"github.com/cilium/ebpf"
	"github.com/cilium/ebpf/link"
	"golang.org/x/sys/unix"
)

// Hold is an installed hold. Its methods can be called from several
// goroutines.
type Hold struct {
	cgroupPath string

	mu sync.Mutex
	// links attach the egress and the ingress program. They are nil once the
	// hold is lifted.
	links []*link.RawLink
	// files are the same two links, as files that another process can
	// inherit.
	files []*os.File
	// counts is the programs' map of dropped packets, and dropped its value
	// when it was last read.
	held    *ebpf.Map
	counts  *ebpf.Map
	dropped holdDrops
}

// Connection is a TCP connection of a socket in the held cgroup, by the
// address and port of each of its ends as that socket has them.
type Connection struct {
	Local, Remote netip.AddrPort
}

// Install drops every packet of connections, in both directions, for the
// sockets of the cgroup at cgroupPath and of its descendants, until the
// returned hold is lifted. An Install that fails leaves nothing on the cgroup.
// Only IPv4 connections can be held, as only IPv4 addresses are remapped.
func Install(cgroupPath string, connections []Connection) (*Hold, error) {
	return Prepare(cgroupPath, connections, 0)
}

// Prepare installs the initial connections and reserves space for local
// sockets whose final ports nsrestore will choose before starting CRIU.
func Prepare(cgroupPath string, connections []Connection, additional int) (*Hold, error) {
	held := make([]ebpf.MapKV, 0, len(connections))
	for _, c := range connections {
		if !c.Local.Addr().Is4() || !c.Remote.Addr().Is4() {
			return nil, fmt.Errorf("hold the connection from %s to %s: only IPv4 connections can be held", c.Local, c.Remote)
		}
		held = append(held, ebpf.MapKV{Key: key(c), Value: uint8(0)})
	}
	hold, err := install(cgroupPath, held, additional)
	if err != nil {
		return nil, fmt.Errorf("install the hold on %s: %w", cgroupPath, err)
	}
	return hold, nil
}

// Add arms additional exact tuples before CRIU creates the sockets.
func (h *Hold) Add(connections []Connection) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, c := range connections {
		if !c.Local.Addr().Is4() || !c.Remote.Addr().Is4() {
			return fmt.Errorf("invalid IPv4 connection %s to %s", c.Local, c.Remote)
		}
		if err := h.held.Put(key(c), uint8(0)); err != nil {
			return fmt.Errorf("hold %s to %s: %w", c.Local, c.Remote, err)
		}
	}
	return nil
}

// key returns the key that the programs look up for a packet of c.
func key(c Connection) holdConnection {
	return holdConnection{
		LocalAddr:  c.Local.Addr().As16(),
		RemoteAddr: c.Remote.Addr().As16(),
		LocalPort:  c.Local.Port(),
		RemotePort: c.Remote.Port(),
	}
}

// install loads the programs with held as their set of connections, and
// attaches them to the cgroup at cgroupPath. The set is complete before the
// first program is attached.
func install(cgroupPath string, held []ebpf.MapKV, additional int) (_ *Hold, err error) {
	cgroup, err := os.Open(cgroupPath)
	if err != nil {
		return nil, err
	}
	defer cgroup.Close()
	var filesystem unix.Statfs_t
	if err := unix.Fstatfs(int(cgroup.Fd()), &filesystem); err != nil {
		return nil, err
	}
	if filesystem.Type != unix.CGROUP2_SUPER_MAGIC {
		return nil, errors.New("it is not a cgroup v2 directory")
	}

	spec, err := loadHold()
	if err != nil {
		return nil, err
	}
	// A map cannot have no entries.
	spec.Maps[holdMapHeld].MaxEntries = uint32(max(len(held)+additional, 1))
	spec.Maps[holdMapHeld].Contents = held
	var objects holdObjects
	if err := spec.LoadAndAssign(&objects, nil); err != nil {
		return nil, fmt.Errorf("load the programs: %w", explainRefusal(err))
	}
	// A link keeps its program, and a program its maps.
	defer objects.holdPrograms.Close()

	hold := &Hold{cgroupPath: cgroupPath, counts: objects.Dropped, held: objects.Held}
	defer func() {
		if err != nil {
			hold.close()
		}
	}()
	programs := []struct {
		name    string
		program *ebpf.Program
		attach  ebpf.AttachType
	}{
		{"hold-egress", objects.HoldEgress, ebpf.AttachCGroupInetEgress},
		{"hold-ingress", objects.HoldIngress, ebpf.AttachCGroupInetIngress},
	}
	// Check both directions before attaching either. The owner of the
	// hierarchy must keep its filter policy stable during the operation.
	for _, program := range programs {
		if err := checkInheritedFilters(int(cgroup.Fd()), program.attach); err != nil {
			return nil, fmt.Errorf("check inherited filters for %s: %w", program.name, explainRefusal(err))
		}
	}
	// Egress comes first: what the cgroup does not send, a peer without a
	// socket cannot answer with a reset.
	for _, program := range programs {
		// Only a link goes away with its last descriptor, so a kernel without
		// cgroup links, before Linux 5.7, fails here.
		attached, err := link.AttachRawLink(link.RawLinkOptions{
			Target:  int(cgroup.Fd()),
			Program: program.program,
			Attach:  program.attach,
		})
		if err != nil {
			return nil, fmt.Errorf("attach the %s program: %w", program.name, explainRefusal(err))
		}
		hold.links = append(hold.links, attached)
		fd, err := unix.FcntlInt(uintptr(attached.FD()), unix.F_DUPFD_CLOEXEC, 0)
		if err != nil {
			return nil, fmt.Errorf("duplicate the link of the %s program: %w", program.name, err)
		}
		hold.files = append(hold.files, os.NewFile(uintptr(fd), program.name))
	}
	return hold, nil
}

// Linux runs the nearest cgroup's filters plus ALLOW_MULTI filters from
// higher ancestors. Only the nearest set can yield to a new attachment.
// An effective query sees even filters outside the agent's cgroup mount,
// but only a direct query at their cgroup returns the attachment flags.
func checkInheritedFilters(target int, attach ebpf.AttachType) error {
	count, _, err := queryFilters(target, attach, unix.BPF_F_QUERY_EFFECTIVE)
	if err != nil || count == 0 {
		return err
	}
	fd := target
	for {
		count, flags, err := queryFilters(fd, attach, 0)
		if err != nil || count != 0 {
			if fd != target {
				_ = unix.Close(fd)
			}
			if flags&unix.BPF_F_ALLOW_OVERRIDE != 0 {
				return errors.New("a hold would override a cgroup filter with BPF_F_ALLOW_OVERRIDE")
			}
			return err
		}
		parent, err := unix.Openat2(fd, "..", &unix.OpenHow{
			Flags: unix.O_DIRECTORY | unix.O_CLOEXEC, Resolve: unix.RESOLVE_NO_XDEV,
		})
		if fd != target {
			_ = unix.Close(fd)
		}
		if err != nil {
			return fmt.Errorf("cannot inspect the cgroup that supplies an inherited filter: %w", err)
		}
		fd = parent
	}
}

// link.QueryPrograms omits attach_flags. This prefix of bpf_attr.query
// asks only for the count and flags, leaving the program ID pointer null.
func queryFilters(fd int, attach ebpf.AttachType, flags uint32) (uint32, uint32, error) {
	query := struct {
		targetFD, attachType, queryFlags, attachFlags uint32
		progIDs                                       uint64
		count                                         uint32
	}{targetFD: uint32(fd), attachType: uint32(attach), queryFlags: flags}
	_, _, errno := unix.Syscall(unix.SYS_BPF, unix.BPF_PROG_QUERY, uintptr(unsafe.Pointer(&query)), unsafe.Sizeof(query))
	if errno != 0 {
		return 0, 0, fmt.Errorf("query cgroup filters: %w", errno)
	}
	return query.count, query.attachFlags, nil
}

// explainRefusal adds, to an error with which the kernel refused the agent,
// what the agent needs to hold connections.
func explainRefusal(err error) error {
	if errors.Is(err, unix.EPERM) {
		return fmt.Errorf("%w: check that the agent has the capabilities CAP_BPF and CAP_NET_ADMIN", err)
	}
	return err
}

// Check installs a hold of no connection on the cgroup at cgroupPath, which
// drops nothing, and lifts it. It returns an error when cgroupPath is not a
// cgroup v2 directory, or when the kernel or the agent's capabilities do not
// allow loading the programs, attaching them there with links, or detaching
// them. A Check that succeeds shows that much, at that time. A later Install
// can still fail: it loads the set of its connections, which Check does not,
// and the cgroup may have changed by then.
func Check(cgroupPath string) error {
	hold, err := Install(cgroupPath, nil)
	if err == nil {
		err = hold.Lift()
		if err != nil {
			// Check owns every reference. No helper needs this hold after a failed probe.
			hold.close()
		}
	}
	if err != nil {
		return fmt.Errorf("check that the cgroup can hold connections: %w", err)
	}
	return nil
}

// Files returns the hold's two links as files, which belong to the hold and
// which Lift closes. A process that inherits them, as through
// exec.Cmd.ExtraFiles, keeps the hold in place while it lives, also when this
// process is gone. It has nothing to do with them but keep them open, and must
// not pass them on to a process that outlives it.
func (h *Hold) Files() []*os.File {
	return h.files
}

// Dropped returns how many packets the hold has dropped on their way in and
// on their way out. Once the hold is lifted, these are its final counts.
func (h *Hold) Dropped() (ingress, egress uint64, err error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.links != nil {
		if err := h.counts.Lookup(uint32(0), &h.dropped); err != nil {
			return 0, 0, fmt.Errorf("read the packets dropped by the hold on %s: %w", h.cgroupPath, err)
		}
	}
	return h.dropped.Ingress, h.dropped.Egress, nil
}

// Lift detaches the hold's programs from the cgroup, also when another process
// has the hold's links, and closes the hold's files. Lifting a hold that is
// lifted succeeds, and a lift that failed can be tried again.
func (h *Hold) Lift() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.links == nil {
		return nil
	}
	for i, attached := range h.links {
		if attached == nil {
			continue
		}
		if err := attached.Detach(); err != nil {
			return fmt.Errorf("lift the hold on %s: %w", h.cgroupPath, err)
		}
		_ = attached.Close()
		h.links[i] = nil
	}
	// The final counts. A failure to read them leaves the counts last read.
	_ = h.counts.Lookup(uint32(0), &h.dropped)
	h.close()
	return nil
}

// Close releases this process's references. The kernel detaches the programs
// when the last process closes the last link descriptor.
func (h *Hold) Close() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.links != nil {
		h.close()
	}
}

// close closes what the hold has open. Without a link in another process, that
// detaches the programs.
func (h *Hold) close() {
	for _, attached := range h.links {
		if attached != nil {
			_ = attached.Close()
		}
	}
	for _, file := range h.files {
		_ = file.Close()
	}
	_ = h.held.Close()
	_ = h.counts.Close()
	h.links = nil
}
