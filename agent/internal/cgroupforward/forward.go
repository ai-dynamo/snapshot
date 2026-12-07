// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package cgroupforward sends a restored container's new sockets from the IPs
// Pods had at capture to the IPs they have now.
//
// A restore moves a process to a Pod with another IP. CRIU's INET remap moves
// the sockets in the checkpoint to the new IP, but a process also keeps IPs in
// its own memory. NCCL, for one, picks its own bootstrap address once and
// binds the listening sockets of every later communicator to it, which fails
// with EADDRNOTAVAIL once the Pod's IP has changed. It also keeps every peer's
// bootstrap address and connects to it whenever a communicator sets up a
// transport or a multicast buffer, which by default it does at the
// communicator's first collective. Such a connection never reaches the peer.
//
// A forward is a pair of eBPF programs on the container's cgroup. The kernel
// runs one at every bind() and the other at every connect() of a socket of the
// cgroup or of its descendants, before it uses the address. Each replaces an
// IPv4 address that a Pod had at capture with the address that Pod has now,
// and keeps the port. A process that binds its Pod's old IP then binds the new
// one, and reads the new one back with getsockname(), as NCCL does before it
// advertises the address. A process that connects to a peer's old IP reaches
// the peer. A socket that exists already is not affected. The programs also
// see the binds and connects with which CRIU restores the checkpoint's
// sockets. An address that CRIU's INET remap has moved is an IP now, which
// they leave alone. One it has not moved, as in a capture without
// tcpEstablished, moves to the IP now as any other does.
//
// An IP that a Pod has now cannot also stand for another Pod's IP at capture:
// rewriting it would send new connections meant for the first Pod to the
// second. Install leaves such an IP out, so a connection to it reaches the Pod
// that has it now, as it would without a forward.
//
// The programs are attached without a link, so the cgroup owns them. They stay
// until the cgroup is removed, which frees them, and the restored process,
// which keeps the old IPs for as long as it runs, runs in that cgroup. No
// process has to keep a forward, and nothing removes one. The programs stack
// with those that Cilium, systemd or anything else attaches to the cgroup or
// to its ancestors. Programs on a cgroup need cgroup v2. Only IPv4 addresses
// are forwarded, as only IPv4 addresses are remapped.
package cgroupforward

import (
	"errors"
	"fmt"
	"maps"
	"net/netip"
	"os"
	"slices"

	"github.com/cilium/ebpf"
	"github.com/cilium/ebpf/link"
	"golang.org/x/sys/unix"
)

// Install attaches a forward to the cgroup at cgroupPath for every IP that
// ipMap moves from a Pod's IP at capture to its IP now. It returns the IPs at
// capture that it left out: one that a Pod has now, and one that moves from or
// to an address that is not IPv4. It attaches nothing when no IP is left to
// forward, and an Install that fails leaves nothing on the cgroup.
func Install(cgroupPath string, ipMap map[netip.Addr]netip.Addr) (left []netip.Addr, err error) {
	moved, left := movedIPs(ipMap)
	if len(moved) == 0 {
		return left, nil
	}
	if err := install(cgroupPath, moved); err != nil {
		return left, fmt.Errorf("install the IP forward on %s: %w", cgroupPath, err)
	}
	return left, nil
}

// movedIPs returns the entries of the programs' map, one per IP that moved, in
// the order of the IPs at capture, and the IPs that Install leaves out.
func movedIPs(ipMap map[netip.Addr]netip.Addr) (moved []ebpf.MapKV, left []netip.Addr) {
	now := make(map[netip.Addr]bool, len(ipMap))
	for _, to := range ipMap {
		now[to] = true
	}
	for _, from := range slices.SortedFunc(maps.Keys(ipMap), netip.Addr.Compare) {
		to := ipMap[from]
		if from == to {
			continue
		}
		if !from.Is4() || !to.Is4() || now[from] {
			left = append(left, from)
			continue
		}
		// An address in network byte order, as the programs read it.
		moved = append(moved, ebpf.MapKV{Key: from.As4(), Value: to.As4()})
	}
	return moved, left
}

// install loads the programs with moved as their map, and attaches them to the
// cgroup at cgroupPath. The map is complete before the first program is
// attached.
func install(cgroupPath string, moved []ebpf.MapKV) (err error) {
	cgroup, err := os.Open(cgroupPath)
	if err != nil {
		return err
	}
	defer cgroup.Close()
	var filesystem unix.Statfs_t
	if err := unix.Fstatfs(int(cgroup.Fd()), &filesystem); err != nil {
		return err
	}
	if filesystem.Type != unix.CGROUP2_SUPER_MAGIC {
		return errors.New("it is not a cgroup v2 directory")
	}
	spec, err := loadForward()
	if err != nil {
		return err
	}
	spec.Maps[forwardMapMoved].MaxEntries = uint32(len(moved))
	spec.Maps[forwardMapMoved].Contents = moved
	var objects forwardObjects
	if err := spec.LoadAndAssign(&objects, nil); err != nil {
		return fmt.Errorf("load the programs: %w", explainRefusal(err))
	}
	// The cgroup keeps an attached program, and a program its map.
	defer objects.Close()
	var attached []link.RawAttachProgramOptions
	defer func() {
		if err == nil {
			return
		}
		for _, options := range attached {
			_ = link.RawDetachProgram(link.RawDetachProgramOptions{
				Target: options.Target, Program: options.Program, Attach: options.Attach,
			})
		}
	}()
	for _, program := range []struct {
		name    string
		program *ebpf.Program
		attach  ebpf.AttachType
	}{
		{"bind", objects.ForwardBind, ebpf.AttachCGroupInet4Bind},
		{"connect", objects.ForwardConnect, ebpf.AttachCGroupInet4Connect},
	} {
		// Without a link, the attachment belongs to the cgroup. Multi lets it
		// stack with the programs already on the cgroup and its ancestors.
		options := link.RawAttachProgramOptions{
			Target:  int(cgroup.Fd()),
			Program: program.program,
			Attach:  program.attach,
			Flags:   unix.BPF_F_ALLOW_MULTI,
		}
		if err := link.RawAttachProgram(options); err != nil {
			return fmt.Errorf("attach the %s program: %w", program.name, explainRefusal(err))
		}
		attached = append(attached, options)
	}
	return nil
}

// explainRefusal adds, to an error with which the kernel refused the agent,
// what the agent needs to forward IPs.
func explainRefusal(err error) error {
	if errors.Is(err, unix.EPERM) {
		return fmt.Errorf("%w: check that the agent has the capabilities CAP_BPF and CAP_NET_ADMIN", err)
	}
	return err
}
