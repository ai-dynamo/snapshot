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
	"github.com/checkpoint-restore/go-criu/v8/crit/images/mnt"
	tcp_stream "github.com/checkpoint-restore/go-criu/v8/crit/images/tcp-stream"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// A dump of a source whose keepalive the capture had turned off gets
// SO_KEEPALIVE back for exactly the sockets that the capture changed, and
// nothing else of the image changes.
func TestValidateDumpedConnectionsRestoresOnlySelectedKeepalive(t *testing.T) {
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
	err := ValidateDumpedConnections(checkpointDir, FrozenConnections{Selected: map[uint32]TCPConnection{
		101: connection(40000, 6001),
		103: connection(40001, 6001),
	}})
	if err != nil {
		t.Fatal(err)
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

func TestValidateDumpedConnectionsRejectsMissingAndReusedSockets(t *testing.T) {
	toPeer, fromPeer, mappedToPeer, _ := peerSocketTopology()
	// Leave the same endpoints in a non-established entry, as when a timer fired.
	fromPeer.Isk.State = proto.Uint32(linuxTCPStateClose)
	for name, sockets := range map[string]map[uint32]TCPConnection{
		"the capture changed no socket": nil,
		"the dump has none of the sockets": {
			999: {Local: netip.MustParseAddrPort("100.65.1.10:40000"), Remote: netip.MustParseAddrPort("100.65.2.20:6001")},
		},
		"the socket lost its established state": {
			102: {Local: netip.MustParseAddrPort("100.65.1.10:6000"), Remote: netip.MustParseAddrPort("100.65.2.20:50000")},
		},
		"the socket is connected to another peer now": {
			101: {Local: netip.MustParseAddrPort("100.65.1.10:40000"), Remote: netip.MustParseAddrPort("100.65.2.21:6001")},
		},
	} {
		checkpointDir := t.TempDir()
		before := writeFilesImage(t, checkpointDir, []*fdinfo.FileEntry{toPeer, fromPeer, mappedToPeer})
		if len(sockets) > 0 {
			// A valid selected socket needs its image rewritten. Validation must
			// leave that image intact when a different socket fails.
			sockets[103] = TCPConnection{Local: netip.MustParseAddrPort("100.65.1.10:40001"), Remote: netip.MustParseAddrPort("100.65.2.20:6001"), KeepAlive: true}
		}
		err := ValidateDumpedConnections(checkpointDir, FrozenConnections{Selected: sockets})
		if (err == nil) != (len(sockets) == 0) {
			t.Fatalf("%s: validation returned %v", name, err)
		}
		after, err := os.ReadFile(filepath.Join(checkpointDir, filesImageFilename))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(before, after) {
			t.Errorf("%s: validation changed the image", name)
		}
	}
}

// A peer-address socket that existed at freeze but had no owned reverse
// endpoint is allowed. A new peer candidate or a new local pair fails even
// if this member originally selected zero sockets.
func TestValidateDumpedConnectionsDetectsNewEligibleStreams(t *testing.T) {
	toPeer, _, _, toExternal := peerSocketTopology()
	pod := netip.MustParseAddr("100.65.1.10")
	peer := netip.MustParseAddr("100.65.2.20")
	frozen := FrozenConnections{PodIP: pod, Peers: map[netip.Addr]bool{peer: true}}
	dir := t.TempDir()
	writeFilesImage(t, dir, []*fdinfo.FileEntry{toExternal})
	if err := ValidateDumpedConnections(dir, frozen); err != nil {
		t.Fatal(err)
	}
	writeFilesImage(t, dir, []*fdinfo.FileEntry{toPeer, toExternal})
	if err := ValidateDumpedConnections(dir, frozen); err == nil {
		t.Fatal("accepted a new cross-member candidate")
	}
	frozen.Candidates = map[uint32]TCPTuple{101: {Local: netip.AddrPortFrom(pod, 40000), Remote: netip.AddrPortFrom(peer, 6001)}}
	if err := ValidateDumpedConnections(dir, frozen); err != nil {
		t.Fatal(err)
	}

	reverse := proto.Clone(toExternal).(*fdinfo.FileEntry)
	reverse.Isk.SrcAddr, reverse.Isk.DstAddr = reverse.Isk.DstAddr, reverse.Isk.SrcAddr
	reverse.Isk.SrcPort, reverse.Isk.DstPort = reverse.Isk.DstPort, reverse.Isk.SrcPort
	reverse.Isk.Ino = proto.Uint32(501)
	writeFilesImage(t, dir, []*fdinfo.FileEntry{toExternal, reverse})
	if err := ValidateDumpedConnections(dir, frozen); err == nil {
		t.Fatal("accepted a new local pair")
	}
}

// The encoding that the rewrite uses gives back the bytes of the image that it
// decoded, so a rewrite changes only what it sets.
func TestValidateDumpedConnectionsPreservesImageEncoding(t *testing.T) {
	checkpointDir := t.TempDir()
	toPeer, fromPeer, mappedToPeer, toOther := peerSocketTopology()
	dumped := writeFilesImage(t, checkpointDir, []*fdinfo.FileEntry{toPeer, fromPeer, mappedToPeer, toOther})
	// The image as CRIU would have written it had keepalive been on.
	toPeer.Isk.Opts.SoKeepalive = proto.Bool(true)
	want := writeFilesImage(t, t.TempDir(), []*fdinfo.FileEntry{toPeer, fromPeer, mappedToPeer, toOther})
	if bytes.Equal(dumped, want) {
		t.Fatal("the two images are the same")
	}

	if err := ValidateDumpedConnections(checkpointDir, FrozenConnections{Selected: map[uint32]TCPConnection{
		101: {Local: netip.MustParseAddrPort("100.65.1.10:40000"), Remote: netip.MustParseAddrPort("100.65.2.20:6001"), KeepAlive: true},
	}}); err != nil {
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

func TestRecordNativeTmpfsSizes(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, RecordNativeTmpfsSizes(dir, nil))
	const size = "size=4194304k"
	mounts := []*mnt.MntEntry{
		newMountEntry(1, 0, "/dev/shm"),
		newMountEntry(2, 1, "/dev/shm/prom"),
		newMountEntry(3, 1, "/dev/shm/data"),
		newMountEntry(4, 1, "/dev/shm/cache"),
	}
	for _, m := range mounts {
		m.Fstype = proto.Uint32(uint32(mnt.Fstype_TMPFS))
	}
	mounts[1].Options = proto.String("mode=700,inode64")
	mounts[2].Options = proto.String("size=1024k,inode64")
	writeTestDump(t, dir, mounts)
	sizes := map[string]string{"/dev/shm/prom": size, "/dev/shm/data": "size=1024k", "/dev/shm/cache": size}
	require.NoError(t, RecordNativeTmpfsSizes(dir, sizes))
	image, err := decodeImage(dir, "mountpoints-13.img", &mnt.MntEntry{})
	require.NoError(t, err)
	mounts[1].Options = proto.String("mode=700,inode64," + size)
	mounts[3].Options = proto.String(size)
	require.Len(t, image.Entries, len(mounts))
	for i, m := range mounts {
		require.True(t, proto.Equal(m, image.Entries[i].Message), "mount %s", m.GetMountpoint())
	}
	path := filepath.Join(dir, "mountpoints-13.img")
	before, err := os.Stat(path)
	require.NoError(t, err)
	require.NoError(t, RecordNativeTmpfsSizes(dir, sizes))
	after, err := os.Stat(path)
	require.NoError(t, err)
	require.True(t, os.SameFile(before, after))
}

func TestRecordNativeTmpfsSizesRefusesInvalidDump(t *testing.T) {
	const path = "/dev/shm/prom"
	m := newMountEntry(1, 0, path)
	m.Fstype = proto.Uint32(uint32(mnt.Fstype_TMPFS))
	dir := t.TempDir()
	writeTestDump(t, dir, []*mnt.MntEntry{m})
	sizes := map[string]string{path: "size=1024k"}
	require.ErrorContains(t, RecordNativeTmpfsSizes(dir, map[string]string{path: "size=1024k", "/dev/shm/other": "size=1024k"}), "missing native tmpfs")
	m.Options = proto.String("size=512k")
	writeTestDump(t, dir, []*mnt.MntEntry{m})
	require.ErrorContains(t, RecordNativeTmpfsSizes(dir, sizes), "size=512k")
	m.ExtMount = proto.Bool(true)
	writeTestDump(t, dir, []*mnt.MntEntry{m})
	require.ErrorContains(t, RecordNativeTmpfsSizes(dir, sizes), "expected a single native tmpfs")
}
