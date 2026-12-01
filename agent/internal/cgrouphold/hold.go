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
// The programs are attached with BPF links, which stack with the programs that
// Cilium, systemd or anything else has on the cgroup: a packet passes when
// every program passes it. Links on a cgroup need Linux 5.7, and Lift needs
// 5.9.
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
// A hold installed with InstallAll drops every packet of the cgroup's sockets
// instead, of any protocol. A capture uses it in place of CRIU's network lock,
// which also drops everything, and which for a hostNetwork Pod would be rules
// in the node's firewall. Unlike that lock, the hold is in place while the
// processes still run, so it passes TCP between two sockets of one cgroup.
// One dump records both ends of such a connection, and what the hold kept one
// end from sending would be in the dump as unsent data. CRIU sends that data
// as it restores the socket, outside repair mode, when the other end may not
// be restored yet. The restored network namespace answers with a reset, and
// the restore fails.
//
// A process whose packet a hold drops sees a lost packet and no error. The
// egress program drops a TCP packet as a firewall does: TCP shows its sender
// no error, and sends the segment again, less and less often, for minutes, so
// a connection outlasts a hold with what it could not send. The program
// reports any other packet that it drops as lost to congestion on this host,
// without which a UDP send would fail with EPERM. It does not report a TCP
// packet so, because TCP then sends the segment again every half second and
// ends the connection after tcp_retries2 tries, 8 seconds by default.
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
	held := make([]ebpf.MapKV, 0, len(connections))
	for _, c := range connections {
		if !c.Local.Addr().Is4() || !c.Remote.Addr().Is4() {
			return nil, fmt.Errorf("hold the connection from %s to %s: only IPv4 connections can be held", c.Local, c.Remote)
		}
		held = append(held, ebpf.MapKV{Key: key(c), Value: uint8(0)})
	}
	hold, err := install(cgroupPath, held, false)
	if err != nil {
		return nil, fmt.Errorf("install the hold on %s: %w", cgroupPath, err)
	}
	return hold, nil
}

// InstallAll drops every packet, of any protocol, that the sockets of the
// cgroup at cgroupPath and of its descendants send or would receive, but TCP
// between two sockets of one cgroup, until the returned hold is lifted. An
// InstallAll that fails leaves nothing on the cgroup.
func InstallAll(cgroupPath string) (*Hold, error) {
	hold, err := install(cgroupPath, nil, true)
	if err != nil {
		return nil, fmt.Errorf("install the hold on %s: %w", cgroupPath, err)
	}
	return hold, nil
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

// install loads the programs with held as their set of connections, or to
// drop every packet when all is set, and attaches them to the cgroup at
// cgroupPath. The set is complete before the first program is attached.
func install(cgroupPath string, held []ebpf.MapKV, all bool) (_ *Hold, err error) {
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
	spec.Maps[holdMapHeld].MaxEntries = uint32(max(len(held), 1))
	spec.Maps[holdMapHeld].Contents = held
	if all {
		if err := spec.Variables[holdVarDropAll].Set(uint8(1)); err != nil {
			return nil, err
		}
	}
	var objects holdObjects
	if err := spec.LoadAndAssign(&objects, nil); err != nil {
		return nil, fmt.Errorf("load the programs: %w", explainRefusal(err))
	}
	// A link keeps its program, and a program its maps.
	defer objects.holdPrograms.Close()
	defer objects.Held.Close()

	hold := &Hold{cgroupPath: cgroupPath, counts: objects.Dropped}
	defer func() {
		if err != nil {
			hold.close()
		}
	}()
	// Egress comes first: what the cgroup does not send, a peer without a
	// socket cannot answer with a reset.
	for _, program := range []struct {
		name    string
		program *ebpf.Program
		attach  ebpf.AttachType
	}{
		{"hold-egress", objects.HoldEgress, ebpf.AttachCGroupInetEgress},
		{"hold-ingress", objects.HoldIngress, ebpf.AttachCGroupInetIngress},
	} {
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
	for _, attached := range h.links {
		if err := attached.Detach(); err != nil {
			return fmt.Errorf("lift the hold on %s: %w", h.cgroupPath, err)
		}
	}
	// The final counts. A failure to read them leaves the counts last read.
	_ = h.counts.Lookup(uint32(0), &h.dropped)
	h.close()
	return nil
}

// close closes what the hold has open. Without a link in another process, that
// detaches the programs.
func (h *Hold) close() {
	for _, attached := range h.links {
		_ = attached.Close()
	}
	for _, file := range h.files {
		_ = file.Close()
	}
	_ = h.counts.Close()
	h.links = nil
}
