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

// TurnKeepaliveOn records SO_KEEPALIVE as on, in the dump in checkpointDir,
// for the TCP sockets of sockets, and returns how many it changed. sockets has
// each socket's connection by the socket's inode, which is how the dump names
// a socket.
//
// A capture that holds its source's traffic turns SO_KEEPALIVE off on the
// source's sockets before the dump, so the dump records them without it. This
// puts back what the workload had, so the checkpoint describes the workload
// and not the capture. CRIU records a socket's keepalive time, interval and
// probe count separately, whether SO_KEEPALIVE is on or off, and the capture
// did not change those.
//
// A socket of sockets that the dump does not have with the same connection is
// left alone: the workload closed it, or connected it again, before CRIU froze
// it. The rewritten image replaces files.img in one step.
func TurnKeepaliveOn(checkpointDir string, sockets map[uint32]TCPConnection) (int, error) {
	if len(sockets) == 0 {
		return 0, nil
	}
	image, err := decodeFilesImage(checkpointDir)
	if err != nil {
		return 0, err
	}
	changed := 0
	for _, socket := range inetSockets(image) {
		want, suspended := sockets[socket.GetIno()]
		if !suspended || !isTCPSocket(socket) || socket.Opts == nil || socket.Opts.GetSoKeepalive() {
			continue
		}
		local, okLocal := normalizedIPAddress(socket.GetFamily(), socket.SrcAddr)
		remote, okRemote := normalizedIPAddress(socket.GetFamily(), socket.DstAddr)
		if !okLocal || !okRemote ||
			netip.AddrPortFrom(local, uint16(socket.GetSrcPort())) != want.Local ||
			netip.AddrPortFrom(remote, uint16(socket.GetDstPort())) != want.Remote {
			continue
		}
		socket.Opts.SoKeepalive = proto.Bool(true)
		changed++
	}
	if changed == 0 {
		return 0, nil
	}

	path := filepath.Join(checkpointDir, filesImageFilename)
	dumped, err := os.Stat(path)
	if err != nil {
		return 0, fmt.Errorf("failed to stat %s: %w", filesImageFilename, err)
	}
	replacement, err := encodeReplacementFilesImage(image, checkpointDir)
	if err != nil {
		return 0, err
	}
	if err := os.Chmod(replacement, dumped.Mode().Perm()); err != nil {
		_ = os.Remove(replacement)
		return 0, fmt.Errorf("failed to set the mode of the rewritten %s: %w", filesImageFilename, err)
	}
	if err := os.Rename(replacement, path); err != nil {
		_ = os.Remove(replacement)
		return 0, fmt.Errorf("failed to replace %s: %w", filesImageFilename, err)
	}
	return changed, nil
}
