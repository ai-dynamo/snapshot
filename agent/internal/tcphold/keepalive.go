// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package tcphold turns the keepalive of TCP connections off for the time
// that a hold drops their packets, and back on after it.
//
// A hold drops a keepalive probe like any other packet, so a probe goes
// unanswered, and a connection that is held for longer than its keepalive
// allows would end.
//
// The members of a group finish their restores seconds apart, and each keeps its
// connections to the others exactly as dumped. Until every member has restored
// its sockets, a hold drops every packet of those connections. The restore
// therefore restores them without SO_KEEPALIVE, and the agent turns it back on
// once the hold is lifted: see RestoreKeepalive.
//
// A capture that holds its source's traffic turns SO_KEEPALIVE off on the
// source's sockets for the time of the hold: see SuspendSelectedKeepalive.
package tcphold

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/agent/internal/criu"
)

// RestoreKeepalive turns SO_KEEPALIVE back on for the connections that had it
// at capture, which a group restore restores without it. It visits the
// processes in the cgroup at cgroupPath, and in the cgroups below it, copies
// each of their sockets with pidfd_getfd, and matches the copy, if it is a TCP
// socket, by its addresses against connections. A copy refers to the same open
// socket, so setting the option on it changes the restored socket. It stops at
// the socket of the last of those connections.
//
// The cgroup is the restore container's, where CRIU puts the restored
// processes and where the hold on those connections is. A container's network
// namespace has more in it than the container: the Pod's other containers,
// and for a hostNetwork Pod every process of the node.
func RestoreKeepalive(ctx context.Context, cgroupPath string, connections []criu.TCPConnection) error {
	missing := keepaliveConnections(connections)
	if len(missing) == 0 {
		return nil
	}
	pids, err := cgroupProcesses(ctx, cgroupPath)
	if err != nil {
		return err
	}
	return restoreKeepalive(ctx, pids, missing)
}

// cgroupProcesses returns the processes in the cgroup at cgroupPath and in
// the cgroups below it.
func cgroupProcesses(ctx context.Context, cgroupPath string) ([]int, error) {
	var pids []int
	err := filepath.WalkDir(cgroupPath, func(path string, entry fs.DirEntry, err error) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		var procs []byte
		if err == nil {
			if !entry.IsDir() {
				return nil
			}
			procs, err = os.ReadFile(filepath.Join(path, "cgroup.procs"))
		}
		// A cgroup below the one asked for may be removed meanwhile.
		if path != cgroupPath && errors.Is(err, fs.ErrNotExist) {
			return fs.SkipDir
		}
		if err != nil {
			return err
		}
		for _, field := range strings.Fields(string(procs)) {
			// A process outside this PID namespace reads as 0.
			if pid, err := strconv.Atoi(field); err == nil && pid > 0 {
				pids = append(pids, pid)
			}
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("list the processes of the cgroup %s: %w", cgroupPath, err)
	}
	return pids, nil
}

// restoreKeepalive sets SO_KEEPALIVE on the sockets that missing names, which
// the processes of pids hold, and empties missing as it finds them. It visits
// no further process once missing is empty, since a process it does not need
// could only fail the restore.
func restoreKeepalive(ctx context.Context, pids []int, missing keepaliveSet) error {
	expected := len(missing)
	// The processes of one Pod share sockets, so each socket is set once.
	done := make(map[uint64]bool)
	var copyErrs []error
	for _, pid := range pids {
		if err := ctx.Err(); err != nil {
			return err
		}
		if len(missing) == 0 {
			return nil
		}
		copyErr, err := restoreProcessKeepalive(ctx, pid, missing, done)
		if err != nil {
			return err
		}
		if copyErr != nil {
			copyErrs = append(copyErrs, copyErr)
		}
	}
	if len(missing) > 0 {
		return keepaliveNotFound(expected, missing, copyErrs)
	}
	return nil
}

// keepaliveNotFound reports the connections of missing, which no process
// held, out of the expected ones, with the sockets that could not be copied,
// if any, since one of them may be a missing connection.
func keepaliveNotFound(expected int, missing keepaliveSet, copyErrs []error) error {
	err := fmt.Errorf("found %d of the %d connections that had SO_KEEPALIVE, and not %s",
		expected-len(missing), expected, missing)
	if len(copyErrs) == 0 {
		return err
	}
	return fmt.Errorf("%w, perhaps among the sockets it could not copy: %w", err, errors.Join(copyErrs...))
}

// restoreProcessKeepalive sets SO_KEEPALIVE on the sockets of pid that missing
// names and done does not. It removes each of their connections from missing,
// and records each socket in done. It looks at no further socket once missing
// is empty. It returns the first socket it could not copy separately, since
// another process may hold the same socket.
func restoreProcessKeepalive(ctx context.Context, pid int, missing keepaliveSet, done map[uint64]bool) (copyErr, err error) {
	more := func() bool { return len(missing) > 0 }
	return visitSockets(ctx, pid, done, more, func(_ uint64, fd int) (bool, error) {
		local, remote, ok := missing.match(fd)
		if !ok {
			return false, nil
		}
		if err := unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_KEEPALIVE, 1); err != nil {
			return false, fmt.Errorf("set SO_KEEPALIVE on %s to %s: %w", local, remote, err)
		}
		delete(missing, [2]netip.AddrPort{local, remote})
		return true, nil
	})
}

// visitSockets identifies each socket by fstat on the copied descriptor. A
// concurrent close cannot associate a reused descriptor with the previous
// socket. Callbacks return true to skip aliases of a socket from then on.
func visitSockets(ctx context.Context, pid int, done map[uint64]bool, more func() bool, visit func(inode uint64, fd int) (bool, error)) (copyErr, err error) {
	dir := fmt.Sprintf("/proc/%d/fd", pid)
	fds, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read descriptors of process %d: %w", pid, err)
	}
	pidfd := -1
	defer func() {
		if pidfd >= 0 {
			_ = unix.Close(pidfd)
		}
	}()
	for _, f := range fds {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if more != nil && !more() {
			break
		}
		target, err := os.Readlink(dir + "/" + f.Name())
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("read descriptor %s of process %d: %w", f.Name(), pid, err)
		}
		if !strings.HasPrefix(target, "socket:[") {
			continue
		}
		fd, err := strconv.Atoi(f.Name())
		if err != nil {
			continue
		}
		if pidfd < 0 {
			if pidfd, err = unix.PidfdOpen(pid, 0); errors.Is(err, unix.ESRCH) {
				// The process exited.
				return nil, nil
			} else if err != nil {
				return nil, fmt.Errorf("open a pidfd for %d: %w", pid, err)
			}
		}
		copied, err := unix.PidfdGetfd(pidfd, fd, 0)
		if errors.Is(err, unix.EBADF) || errors.Is(err, unix.ESRCH) {
			continue
		}
		if err != nil {
			if copyErr == nil {
				copyErr = fmt.Errorf("copy fd %d of %d: %w", fd, pid, err)
			}
			continue
		}
		var stat unix.Stat_t
		if err := unix.Fstat(copied, &stat); err != nil {
			_ = unix.Close(copied)
			return nil, fmt.Errorf("stat fd %d of %d: %w", fd, pid, err)
		}
		if stat.Mode&unix.S_IFMT == unix.S_IFSOCK && !done[stat.Ino] {
			var visited bool
			visited, err = visit(stat.Ino, copied)
			if visited {
				done[stat.Ino] = true
			}
		}
		_ = unix.Close(copied)
		if err != nil {
			return nil, err
		}
	}
	return copyErr, nil
}

// keepaliveSet holds the connections that had SO_KEEPALIVE at capture, by
// their local and remote addresses.
type keepaliveSet map[[2]netip.AddrPort]bool

// maxNamedConnections bounds how many connections String names, so an error
// stays short enough to read in a Pod's events.
const maxNamedConnections = 8

// String names the connections in s, in order, and counts those past
// maxNamedConnections.
func (s keepaliveSet) String() string {
	names := make([]string, 0, len(s))
	for c := range s {
		names = append(names, c[0].String()+" to "+c[1].String())
	}
	slices.Sort(names)
	if len(names) <= maxNamedConnections {
		return strings.Join(names, ", ")
	}
	return fmt.Sprintf("%s and %d more", strings.Join(names[:maxNamedConnections], ", "), len(names)-maxNamedConnections)
}

func keepaliveConnections(connections []criu.TCPConnection) keepaliveSet {
	set := make(keepaliveSet)
	for _, c := range connections {
		if c.KeepAlive {
			set[[2]netip.AddrPort{c.Local, c.Remote}] = true
		}
	}
	return set
}

// match returns the addresses of the socket fd, and whether it is one of the
// connections in s. A UDP socket can have the same addresses, so only a TCP
// socket matches.
func (s keepaliveSet) match(fd int) (local, remote netip.AddrPort, ok bool) {
	if !isTCP(fd) {
		return local, remote, false
	}
	l, err := unix.Getsockname(fd)
	if err != nil {
		return local, remote, false
	}
	r, err := unix.Getpeername(fd)
	if err != nil {
		return local, remote, false
	}
	return s.matchAddresses(l, r)
}

// isTCP reports whether fd is a TCP socket. A raw socket can have the TCP
// protocol too, so its type must be a stream as well.
func isTCP(fd int) bool {
	socketType, err := unix.GetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_TYPE)
	if err != nil || socketType != unix.SOCK_STREAM {
		return false
	}
	protocol, err := unix.GetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_PROTOCOL)
	return err == nil && protocol == unix.IPPROTO_TCP
}

// matchAddresses is match for a socket whose addresses are local and remote.
// An IPv4 connection on an IPv6 socket has IPv4-mapped addresses.
func (s keepaliveSet) matchAddresses(l, r unix.Sockaddr) (local, remote netip.AddrPort, ok bool) {
	local, okLocal := addrPort(l)
	remote, okRemote := addrPort(r)
	return local, remote, okLocal && okRemote && s[[2]netip.AddrPort{local, remote}]
}

func addrPort(sa unix.Sockaddr) (netip.AddrPort, bool) {
	switch a := sa.(type) {
	case *unix.SockaddrInet4:
		return netip.AddrPortFrom(netip.AddrFrom4(a.Addr), uint16(a.Port)), true
	case *unix.SockaddrInet6:
		return netip.AddrPortFrom(netip.AddrFrom16(a.Addr).Unmap(), uint16(a.Port)), true
	}
	return netip.AddrPort{}, false
}
