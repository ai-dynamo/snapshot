// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package tcphold

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/agent/internal/criu"
)

// SuspendedKeepalive is the keepalive that SuspendKeepalive turned off.
type SuspendedKeepalive struct {
	cgroupPath string
	// sockets has the connection of each socket whose SO_KEEPALIVE was
	// turned off, by the socket's inode.
	sockets map[uint32]criu.TCPConnection
}

// SuspendKeepalive turns SO_KEEPALIVE off on the TCP sockets of the processes
// in the cgroup at cgroupPath, and in the cgroups below it, that are connected
// and have it on. A capture calls it once a hold drops the packets of those
// processes: a keepalive probe then goes unanswered, and would end a
// connection that is held for longer than its keepalive allows.
//
// It reaches the sockets as RestoreKeepalive does, and changes nothing else:
// the keepalive time, interval and probe count of a socket stay as they are.
// A socket that only listens, or is not connected, sends no probe and is left
// alone. So is a socket that is created, or gets SO_KEEPALIVE, after this
// call, which a process that still runs can do.
//
// The result always describes the sockets that were changed, also next to an
// error, so that its Resume undoes what a failed call did.
func SuspendKeepalive(cgroupPath string) (*SuspendedKeepalive, error) {
	s := &SuspendedKeepalive{cgroupPath: cgroupPath, sockets: make(map[uint32]criu.TCPConnection)}
	pids, err := cgroupProcesses(cgroupPath)
	if err != nil {
		return s, err
	}
	return s, s.suspend(pids)
}

// Sockets returns the connection of each socket whose SO_KEEPALIVE is off, by
// the socket's inode, which is also how a CRIU image names the socket.
func (s *SuspendedKeepalive) Sockets() map[uint32]criu.TCPConnection {
	return s.sockets
}

// Resume turns SO_KEEPALIVE back on on the sockets that the processes of the
// cgroup still have, and returns how many those were.
func (s *SuspendedKeepalive) Resume() (int, error) {
	if len(s.sockets) == 0 {
		return 0, nil
	}
	pids, err := cgroupProcesses(s.cgroupPath)
	if err != nil {
		return 0, err
	}
	return s.resume(pids)
}

func (s *SuspendedKeepalive) suspend(pids []int) error {
	done := make(map[string]bool)
	for _, pid := range pids {
		copyErr, err := visitSockets(pid, done, nil, func(link string, fd int) (bool, error) {
			connection, ok := keepaliveConnection(fd)
			if !ok {
				return true, nil
			}
			inode, err := socketInode(link)
			if err != nil {
				return false, err
			}
			if err := unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_KEEPALIVE, 0); err != nil {
				return false, fmt.Errorf("clear SO_KEEPALIVE on %s to %s: %w", connection.Local, connection.Remote, err)
			}
			s.sockets[inode] = connection
			return true, nil
		})
		// A socket that could not be copied may have keepalive on.
		if err = errors.Join(err, copyErr); err != nil {
			return err
		}
	}
	return nil
}

func (s *SuspendedKeepalive) resume(pids []int) (int, error) {
	done := make(map[string]bool)
	resumed := 0
	var errs []error
	for _, pid := range pids {
		copyErr, err := visitSockets(pid, done, nil, func(link string, fd int) (bool, error) {
			inode, err := socketInode(link)
			if err != nil {
				return false, err
			}
			connection, suspended := s.sockets[inode]
			if !suspended {
				return true, nil
			}
			if err := unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_KEEPALIVE, 1); err != nil {
				return false, fmt.Errorf("set SO_KEEPALIVE on %s to %s: %w", connection.Local, connection.Remote, err)
			}
			resumed++
			return true, nil
		})
		// The other processes' sockets still get their keepalive back.
		errs = append(errs, err, copyErr)
	}
	return resumed, errors.Join(errs...)
}

// keepaliveConnection returns the connection of the socket fd, and whether it
// is a connected TCP socket with SO_KEEPALIVE on.
func keepaliveConnection(fd int) (criu.TCPConnection, bool) {
	if !isTCP(fd) {
		return criu.TCPConnection{}, false
	}
	if on, err := unix.GetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_KEEPALIVE); err != nil || on == 0 {
		return criu.TCPConnection{}, false
	}
	l, err := unix.Getsockname(fd)
	if err != nil {
		return criu.TCPConnection{}, false
	}
	// A socket without a peer is not connected.
	r, err := unix.Getpeername(fd)
	if err != nil {
		return criu.TCPConnection{}, false
	}
	local, okLocal := addrPort(l)
	remote, okRemote := addrPort(r)
	return criu.TCPConnection{Local: local, Remote: remote, KeepAlive: true}, okLocal && okRemote
}

// socketInode returns the inode in a socket's link in /proc, "socket:[4242]".
func socketInode(link string) (uint32, error) {
	number, ok := strings.CutPrefix(link, "socket:[")
	number, closed := strings.CutSuffix(number, "]")
	inode, err := strconv.ParseUint(number, 10, 32)
	if !ok || !closed || err != nil {
		return 0, fmt.Errorf("%q is not the link of a socket", link)
	}
	return uint32(inode), nil
}

// cgroupProcesses returns the processes in the cgroup at cgroupPath and in
// the cgroups below it.
func cgroupProcesses(cgroupPath string) ([]int, error) {
	var pids []int
	err := filepath.WalkDir(cgroupPath, func(path string, entry fs.DirEntry, err error) error {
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
