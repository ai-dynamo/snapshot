// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package criu

import (
	"bytes"
	"net/netip"
	"os"
	"path/filepath"
	"testing"

	"github.com/checkpoint-restore/go-criu/v8/crit/images/fdinfo"
	tcp_stream "github.com/checkpoint-restore/go-criu/v8/crit/images/tcp-stream"
	"google.golang.org/protobuf/proto"
)

// A dump of a source whose keepalive the capture had turned off gets
// SO_KEEPALIVE back for exactly the sockets that the capture changed, and
// nothing else of the image changes.
func TestTurnKeepaliveOnChangesOnlyTheSocketsTheCaptureChanged(t *testing.T) {
	checkpointDir := t.TempDir()
	// As dumped: the capture turned keepalive off on toPeer and mappedToPeer.
	// fromPeer never had it, toOther has it on, and closed was aborted before
	// the dump.
	toPeer, fromPeer, mappedToPeer, toOther := peerSocketTopology()
	closed := newTCPSocketEntry(5, 105, 0, 0, linuxTCPStateClose, []uint32{0}, []uint32{0})
	closed.Isk.Family = toPeer.Isk.Family
	entries := []*fdinfo.FileEntry{toPeer, fromPeer, mappedToPeer, toOther, closed}
	for _, entry := range entries {
		entry.Isk.Opts.SoKeepalive = proto.Bool(entry == toOther)
		entry.Isk.TcpOpts = &tcp_stream.TcpOptsEntry{
			Keepcnt: proto.Uint32(5), Keepidle: proto.Uint32(5), Keepintvl: proto.Uint32(2),
		}
	}
	writeFilesImage(t, checkpointDir, entries)
	path := filepath.Join(checkpointDir, filesImageFilename)
	if err := os.Chmod(path, 0o644); err != nil {
		t.Fatal(err)
	}

	pod, peer := netip.MustParseAddr("100.65.1.10"), netip.MustParseAddr("100.65.2.20")
	connection := func(local, remote uint16) TCPConnection {
		return TCPConnection{Local: netip.AddrPortFrom(pod, local), Remote: netip.AddrPortFrom(peer, remote), KeepAlive: true}
	}
	changed, err := TurnKeepaliveOn(checkpointDir, map[uint32]TCPConnection{
		101: connection(40000, 6001),
		103: connection(40001, 6001),
		// The socket was closed before the dump, which has it without its
		// connection.
		105: connection(40002, 6001),
		// The dump has no socket with this inode.
		999: connection(40003, 6001),
	})
	if err != nil {
		t.Fatal(err)
	}
	if changed != 2 {
		t.Errorf("changed %d sockets, want 2", changed)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	rewritten := decodeFilesImageEntries(t, data)
	if len(rewritten) != len(entries) {
		t.Fatalf("the image has %d entries, want %d", len(rewritten), len(entries))
	}
	for i, entry := range entries {
		want := proto.Clone(entry).(*fdinfo.FileEntry)
		if entry == toPeer || entry == mappedToPeer {
			want.Isk.Opts.SoKeepalive = proto.Bool(true)
		}
		if !proto.Equal(rewritten[i], want) {
			t.Errorf("entry %d:\n got: %v\nwant: %v", i, rewritten[i], want)
		}
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o644 {
		t.Errorf("the rewritten image has mode %o, want the dumped image's 644", info.Mode().Perm())
	}
	if leftovers, _ := filepath.Glob(filepath.Join(checkpointDir, ".dynamo-criu-files-*")); len(leftovers) != 0 {
		t.Errorf("the rewrite left %v in the checkpoint", leftovers)
	}
}

func TestTurnKeepaliveOnLeavesAnImageWithNothingToChange(t *testing.T) {
	toPeer, fromPeer, _, _ := peerSocketTopology()
	for name, sockets := range map[string]map[uint32]TCPConnection{
		"the capture changed no socket": nil,
		"the dump has none of the sockets": {
			999: {Local: netip.MustParseAddrPort("100.65.1.10:40000"), Remote: netip.MustParseAddrPort("100.65.2.20:6001")},
		},
		"the socket is connected to another peer now": {
			101: {Local: netip.MustParseAddrPort("100.65.1.10:40000"), Remote: netip.MustParseAddrPort("100.65.2.21:6001")},
		},
	} {
		checkpointDir := t.TempDir()
		before := writeFilesImage(t, checkpointDir, []*fdinfo.FileEntry{toPeer, fromPeer})
		changed, err := TurnKeepaliveOn(checkpointDir, sockets)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		after, err := os.ReadFile(filepath.Join(checkpointDir, filesImageFilename))
		if err != nil {
			t.Fatal(err)
		}
		if changed != 0 || !bytes.Equal(before, after) {
			t.Errorf("%s: changed %d sockets, and the image is the same: %t, want it untouched", name, changed, bytes.Equal(before, after))
		}
	}
}

// The encoding that the rewrite uses gives back the bytes of the image that it
// decoded, so a rewrite changes only what it sets.
func TestTurnKeepaliveOnRewritesTheImageByteForByte(t *testing.T) {
	checkpointDir := t.TempDir()
	toPeer, fromPeer, mappedToPeer, toOther := peerSocketTopology()
	dumped := writeFilesImage(t, checkpointDir, []*fdinfo.FileEntry{toPeer, fromPeer, mappedToPeer, toOther})
	// The image as CRIU would have written it had keepalive been on.
	toPeer.Isk.Opts.SoKeepalive = proto.Bool(true)
	want := writeFilesImage(t, t.TempDir(), []*fdinfo.FileEntry{toPeer, fromPeer, mappedToPeer, toOther})
	if bytes.Equal(dumped, want) {
		t.Fatal("the two images are the same")
	}

	if _, err := TurnKeepaliveOn(checkpointDir, map[uint32]TCPConnection{
		101: {Local: netip.MustParseAddrPort("100.65.1.10:40000"), Remote: netip.MustParseAddrPort("100.65.2.20:6001")},
	}); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(filepath.Join(checkpointDir, filesImageFilename))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Error("the rewritten image differs from an image dumped with keepalive on")
	}
}
