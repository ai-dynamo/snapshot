// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package tcphold

import (
	"context"
	"errors"
	"fmt"
	"math"

	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/agent/internal/criu"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
)

// OwnedSocket identifies one end in the source process tree. CRIU records
// the kernel socket inode as a uint32 in files.img.
type OwnedSocket struct {
	criu.TCPConnection
	Inode uint32
}

// Inventory returns the established IPv4 TCP endpoints owned by the frozen dump tree.
// The tuple filter cannot distinguish identical addresses in different network
// namespaces. Refuse a member that spans namespaces before installing a hold.
func Inventory(ctx context.Context, cgroupPath string, rootPID int) ([]OwnedSocket, error) {
	var sockets []OwnedSocket
	var namespace uint64
	err := scanSourceSockets(ctx, cgroupPath, rootPID, func(inode uint64, fd int) error {
		connection, ok, err := establishedConnection(fd)
		if err != nil || !ok {
			return err
		}
		cookie, err := unix.GetsockoptUint64(fd, unix.SOL_SOCKET, unix.SO_NETNS_COOKIE)
		if err != nil {
			return fmt.Errorf("read socket network namespace: %w", err)
		}
		if namespace != 0 && cookie != namespace {
			return errors.New("cannot keep connections of a member spanning network namespaces")
		}
		namespace = cookie
		if inode > math.MaxUint32 {
			return fmt.Errorf("socket inode %d exceeds CRIU's image field", inode)
		}
		sockets = append(sockets, OwnedSocket{TCPConnection: connection, Inode: uint32(inode)})
		return nil
	})
	return sockets, err
}

// SuspendSelectedKeepalive checks that every selected socket still has its
// original identity, endpoints, state and keepalive bit, then disables the
// option on the selected sockets that had it. The caller owns the frozen
// source through termination, including after any partial failure.
func SuspendSelectedKeepalive(ctx context.Context, cgroupPath string, rootPID int, selected []OwnedSocket) error {
	if len(selected) == 0 {
		return nil
	}
	missing := make(map[uint64]criu.TCPConnection, len(selected))
	for _, s := range selected {
		missing[uint64(s.Inode)] = s.TCPConnection
	}
	err := scanSourceSockets(ctx, cgroupPath, rootPID, func(inode uint64, fd int) error {
		want, needed := missing[inode]
		if !needed {
			return nil
		}
		got, ok, err := establishedConnection(fd)
		if err != nil {
			return err
		}
		if !ok || got != want {
			return fmt.Errorf("source socket %d (%s to %s) changed before capture", inode, want.Local, want.Remote)
		}
		if want.KeepAlive {
			if err := unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_KEEPALIVE, 0); err != nil {
				return fmt.Errorf("clear SO_KEEPALIVE on %s to %s: %w", want.Local, want.Remote, err)
			}
		}
		delete(missing, inode)
		return nil
	})
	if err == nil && len(missing) != 0 {
		return fmt.Errorf("%d selected source sockets disappeared before capture", len(missing))
	}
	return err
}

func scanSourceSockets(ctx context.Context, cgroupPath string, rootPID int, visit func(uint64, int) error) error {
	pids, err := cgroupProcesses(ctx, cgroupPath)
	if err != nil {
		return err
	}
	// CRIU dumps rootPID and its descendants. A container exec process may
	// belong to the same frozen cgroup without belonging to the dump tree.
	frozen := make(map[int]bool, len(pids))
	for _, pid := range pids {
		frozen[pid] = true
	}
	tree := snapshotruntime.ProcessTreePIDs(rootPID)
	if len(tree) == 0 {
		return fmt.Errorf("source PID %d has no dump tree", rootPID)
	}
	done := make(map[uint64]bool)
	for _, pid := range tree {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !frozen[pid] {
			return fmt.Errorf("dump tree PID %d is outside the frozen cgroup %s", pid, cgroupPath)
		}
		copyErr, err := visitSockets(ctx, pid, done, nil, func(inode uint64, fd int) (bool, error) {
			return true, visit(inode, fd)
		})
		if err := errors.Join(copyErr, err); err != nil {
			return err
		}
	}
	return nil
}

func establishedConnection(fd int) (criu.TCPConnection, bool, error) {
	var connection criu.TCPConnection
	if !isTCP(fd) {
		return connection, false, nil
	}
	info, err := unix.GetsockoptTCPInfo(fd, unix.IPPROTO_TCP, unix.TCP_INFO)
	if err != nil {
		return connection, false, err
	}
	const established = 1 // TCP_ESTABLISHED in linux/tcp.h.
	if info.State != established {
		return connection, false, nil
	}
	local, err := unix.Getsockname(fd)
	if err != nil {
		return connection, false, err
	}
	peer, err := unix.Getpeername(fd)
	if err != nil {
		return connection, false, err
	}
	connection.Local, _ = addrPort(local)
	connection.Remote, _ = addrPort(peer)
	if !connection.Local.Addr().Is4() || !connection.Remote.Addr().Is4() {
		return connection, false, nil
	}
	on, err := unix.GetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_KEEPALIVE)
	connection.KeepAlive = on != 0
	return connection, true, err
}
