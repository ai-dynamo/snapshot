// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package criu

import (
	"fmt"
	"net/netip"
	"os"
	"path/filepath"

	"google.golang.org/protobuf/proto"
)

// FrozenConnections records which sockets could connect two members and
// which streams had both ends in the frozen group.
type FrozenConnections struct {
	PodIP      netip.Addr
	Peers      map[netip.Addr]bool
	Candidates map[uint32]TCPTuple
	Selected   map[uint32]TCPConnection
}

// ValidateDumpedConnections verifies that each selected socket survived the
// dump with the same inode, TCP state and endpoints. Restore its original
// keepalive setting before publishing the checkpoint.
func ValidateDumpedConnections(checkpointDir string, frozen FrozenConnections) error {
	expected := frozen.Selected
	image, err := decodeFilesImage(checkpointDir)
	if err != nil {
		return err
	}
	seen := make(map[uint32]bool, len(expected))
	changed := false
	sockets := inetSockets(image)
	ends := indexTCPEnds(sockets)
	for _, socket := range sockets {
		inode := socket.GetIno()
		want, selected := expected[inode]
		tuple, ok := tcpTupleOf(socket)
		if !selected {
			if !ok || !tuple.src.Is4() || !tuple.dst.Is4() {
				continue
			}
			// The kernel can complete a handshake while tasks are frozen. A
			// restore would keep this new local pair or consider this new
			// peer candidate, although capture could never have held it.
			if len(ends.reciprocal(socket)) > 0 ||
				(tuple.src == frozen.PodIP && frozen.Peers[tuple.dst] && frozen.Candidates[inode] != tuple.atCapture()) {
				return fmt.Errorf("new eligible TCP stream %s (inode %d) appeared after inventory", tuple.atCapture(), inode)
			}
			continue
		}
		if seen[inode] || !ok || socket.Opts == nil ||
			tuple.srcPort != uint32(want.Local.Port()) || tuple.dstPort != uint32(want.Remote.Port()) ||
			tuple.src != want.Local.Addr() || tuple.dst != want.Remote.Addr() {
			return fmt.Errorf("dumped socket inode %d does not match selected TCP stream %s to %s", inode, want.Local, want.Remote)
		}
		seen[inode] = true
		if socket.Opts.GetSoKeepalive() != want.KeepAlive {
			socket.Opts.SoKeepalive = proto.Bool(want.KeepAlive)
			changed = true
		}
	}
	for inode, want := range expected {
		if !seen[inode] {
			return fmt.Errorf("dump omitted selected TCP stream %s to %s (inode %d)", want.Local, want.Remote, inode)
		}
	}
	if !changed {
		return nil
	}

	path := filepath.Join(checkpointDir, filesImageFilename)
	dumped, err := os.Stat(path)
	if err != nil {
		return fmt.Errorf("failed to stat %s: %w", filesImageFilename, err)
	}
	replacement, err := encodeReplacementFilesImage(image, checkpointDir)
	if err != nil {
		return err
	}
	if err := os.Chmod(replacement, dumped.Mode().Perm()); err != nil {
		_ = os.Remove(replacement)
		return fmt.Errorf("failed to set the mode of the rewritten %s: %w", filesImageFilename, err)
	}
	if err := os.Rename(replacement, path); err != nil {
		_ = os.Remove(replacement)
		return fmt.Errorf("failed to replace %s: %w", filesImageFilename, err)
	}
	return nil
}
