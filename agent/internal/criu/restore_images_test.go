// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package criu

import (
	"bytes"
	"encoding/binary"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/checkpoint-restore/go-criu/v8/crit"
	"github.com/checkpoint-restore/go-criu/v8/crit/images/fdinfo"
	"github.com/checkpoint-restore/go-criu/v8/crit/images/fown"
	sk_inet "github.com/checkpoint-restore/go-criu/v8/crit/images/sk-inet"
	sk_opts "github.com/checkpoint-restore/go-criu/v8/crit/images/sk-opts"
	sk_unix "github.com/checkpoint-restore/go-criu/v8/crit/images/sk-unix"
	"golang.org/x/sys/unix"
	"google.golang.org/protobuf/proto"
)

func TestRewriteSocketMetadataRewritesInternalUnixSocketPair(t *testing.T) {
	first := newUnixSocketEntry(1, []byte("\x00first"), 101, unix.SOCK_DGRAM, linuxTCPStateEstablished)
	second := newUnixSocketEntry(2, []byte("\x00second"), 102, unix.SOCK_DGRAM, linuxTCPStateEstablished)
	first.Usk.Peer = proto.Uint32(second.Usk.GetIno())
	second.Usk.Peer = proto.Uint32(first.Usk.GetIno())
	image := &crit.CriuImage{
		Entries: []*crit.CriuEntry{
			{Message: first},
			{Message: second},
		},
	}

	reservationFDs, rewritten, err := rewriteSocketMetadata(image, 987654321, KeepPlan{})
	if err != nil {
		t.Fatalf("rewrite socket metadata: %v", err)
	}
	closeFDs(reservationFDs)
	if !rewritten {
		t.Fatal("connected abstract UNIX socket pair was not rewritten")
	}
	for i, entry := range []*fdinfo.FileEntry{first, second} {
		if !bytes.HasPrefix(entry.Usk.Name, []byte("\x00dynamo-")) {
			t.Fatalf("endpoint %d address = %q, want Dynamo abstract address", i, entry.Usk.Name)
		}
	}
	if bytes.Equal(first.Usk.Name, second.Usk.Name) {
		t.Fatal("distinct connected UNIX socket addresses were rewritten to the same address")
	}
	if got := first.Usk.GetPeer(); got != second.Usk.GetIno() {
		t.Fatalf("first peer inode = %d, want %d", got, second.Usk.GetIno())
	}
	if got := second.Usk.GetPeer(); got != first.Usk.GetIno() {
		t.Fatalf("second peer inode = %d, want %d", got, first.Usk.GetIno())
	}
}

func TestRewriteSocketMetadataPreservesExternalUnixSocketPeer(t *testing.T) {
	client := newUnixSocketEntry(1, []byte("\x00client"), 101, unix.SOCK_DGRAM, linuxTCPStateEstablished)
	external := newUnixSocketEntry(2, []byte("\x00external"), 4242, unix.SOCK_DGRAM, linuxUnixSocketStateListen)
	client.Usk.Peer = proto.Uint32(external.Usk.GetIno())
	external.Usk.Uflags = proto.Uint32(criuUnixSocketUflagExternal)
	image := &crit.CriuImage{
		Entries: []*crit.CriuEntry{{Message: client}, {Message: external}},
	}

	reservationFDs, rewritten, err := rewriteSocketMetadata(image, 987654321, KeepPlan{})
	if err != nil {
		t.Fatalf("rewrite socket metadata: %v", err)
	}
	closeFDs(reservationFDs)
	if !rewritten {
		t.Fatal("client address was not rewritten")
	}
	if !bytes.HasPrefix(client.Usk.Name, []byte("\x00dynamo-")) {
		t.Fatalf("client address = %q, want Dynamo abstract address", client.Usk.Name)
	}
	if got, want := external.Usk.Name, []byte("\x00external"); !bytes.Equal(got, want) {
		t.Fatalf("external address = %q, want %q", got, want)
	}
}

func TestRewriteSocketMetadataRejectsMissingUnixSocketPeer(t *testing.T) {
	entry := newUnixSocketEntry(1, []byte("\x00client"), 101, unix.SOCK_DGRAM, linuxTCPStateEstablished)
	entry.Usk.Peer = proto.Uint32(4242)
	image := &crit.CriuImage{Entries: []*crit.CriuEntry{{Message: entry}}}

	reservationFDs, rewritten, err := rewriteSocketMetadata(image, 987654321, KeepPlan{})
	if err == nil || !strings.Contains(err.Error(), "unresolved peer inode 4242") {
		t.Fatalf("rewrite socket metadata error = %v", err)
	}
	if rewritten || reservationFDs != nil {
		t.Fatalf("rewrite result = (%v, %v), want no reservations or rewrite", reservationFDs, rewritten)
	}
}

func TestRewriteSocketMetadataRejectsMissingUnixSocketInode(t *testing.T) {
	entry := newUnixSocketEntry(1, []byte("\x00client"), 101, unix.SOCK_DGRAM, linuxTCPStateEstablished)
	entry.Usk.Ino = nil

	_, _, err := rewriteSocketMetadata(&crit.CriuImage{
		Entries: []*crit.CriuEntry{{Message: entry}},
	}, 987654321, KeepPlan{})
	if err == nil || !strings.Contains(err.Error(), "missing inode metadata") {
		t.Fatalf("rewrite socket metadata error = %v", err)
	}
}

func TestRewriteCloneConflictingUnixSocketAddressSkipsUnbound(t *testing.T) {
	entry := newUnixSocketEntry(1, nil, 101, unix.SOCK_DGRAM, linuxUnixSocketStateClose)
	if rewriteCloneConflictingUnixSocketAddress(entry.Usk, 987654321) {
		t.Fatal("empty address must not be rewritten")
	}

	entry.Usk.Name = []byte{0}
	if !rewriteCloneConflictingUnixSocketAddress(entry.Usk, 987654321) {
		t.Fatal("bound bare-NUL abstract address was not rewritten")
	}
}

func TestPrepareRestoreImageDirRewritesObservedSocketTopology(t *testing.T) {
	checkpointPath := t.TempDir()
	entries := observedSocketTopology()
	canonical := writeFilesImage(t, checkpointPath, entries)

	mounter := &capturingFilesImageMounter{}
	imageDir, cleanup, err := prepareRestoreImageDirForRestoreIDWithMount(
		checkpointPath,
		987654321,
		t.TempDir(),
		mounter.mount,
		KeepPlan{},
	)
	if err != nil {
		t.Fatalf("prepare restore image directory: %v", err)
	}
	if imageDir != checkpointPath {
		t.Fatalf("image directory = %q, want checkpoint %q", imageDir, checkpointPath)
	}

	capturedImages := mounter.capturedImages()
	if len(capturedImages) != 1 {
		t.Fatalf("captured files images = %d, want 1", len(capturedImages))
	}
	restored := decodeFilesImageEntries(t, capturedImages[0])
	if got := restored[0].Usk.Name; !bytes.HasPrefix(got, []byte("\x00dynamo-")) {
		t.Fatalf("CUDA listener address = %q, want Dynamo abstract address", got)
	}
	for _, index := range []int{2, 3} {
		if got := restored[index].Usk.Name; !bytes.HasPrefix(got, []byte("\x00dynamo-")) {
			t.Fatalf("abstract datagram address %d = %q, want Dynamo abstract address", index, got)
		}
	}
	if bytes.Equal(restored[2].Usk.Name, restored[3].Usk.Name) {
		t.Fatal("distinct NCCL datagram addresses were rewritten to the same address")
	}
	clientPort := restored[5].Isk.GetSrcPort()
	if clientPort == entries[5].Isk.GetSrcPort() {
		t.Fatalf("TCP client port was not rewritten")
	}
	if got := restored[6].Isk.GetDstPort(); got != clientPort {
		t.Fatalf("TCP server peer port = %d, want %d", got, clientPort)
	}
	dualStackClientPort := restored[9].Isk.GetSrcPort()
	if dualStackClientPort == entries[9].Isk.GetSrcPort() {
		t.Fatalf("dual-stack TCP client port was not rewritten")
	}
	if got := restored[10].Isk.GetDstPort(); got != dualStackClientPort {
		t.Fatalf("dual-stack TCP server peer port = %d, want %d", got, dualStackClientPort)
	}
	if outbound := restored[7].Isk; outbound.GetState() != linuxTCPStateClose ||
		outbound.GetSrcPort() != 0 ||
		outbound.GetDstPort() != 0 {
		t.Fatalf("outbound TCP socket was not disconnected: %v", outbound)
	}
	for i, original := range entries {
		want := proto.Clone(original).(*fdinfo.FileEntry)
		switch i {
		case 0:
			want.Usk.Name = restored[i].Usk.Name
		case 2, 3:
			want.Usk.Name = restored[i].Usk.Name
		case 5:
			want.Isk.SrcPort = proto.Uint32(clientPort)
		case 6:
			want.Isk.DstPort = proto.Uint32(clientPort)
		case 7:
			want.Isk.State = proto.Uint32(linuxTCPStateClose)
			want.Isk.SrcPort = proto.Uint32(0)
			want.Isk.DstPort = proto.Uint32(0)
			clear(want.Isk.SrcAddr)
			clear(want.Isk.DstAddr)
		case 9:
			want.Isk.SrcPort = proto.Uint32(dualStackClientPort)
		case 10:
			want.Isk.DstPort = proto.Uint32(dualStackClientPort)
		}
		if !proto.Equal(restored[i], want) {
			t.Errorf("restore entry %d changed unexpectedly:\n got: %v\nwant: %v", i, restored[i], want)
		}
	}

	gotCanonical, err := os.ReadFile(filepath.Join(checkpointPath, filesImageFilename))
	if err != nil {
		t.Fatalf("read canonical image: %v", err)
	}
	if !bytes.Equal(gotCanonical, canonical) {
		t.Fatal("canonical files.img was modified")
	}
	if err := cleanup(); err != nil {
		t.Fatalf("cleanup restore image directory: %v", err)
	}
	if err := cleanup(); err != nil {
		t.Fatalf("second cleanup restore image directory: %v", err)
	}
	if mounter.cleanupCalls != 1 {
		t.Fatalf("mount cleanup calls = %d, want 1", mounter.cleanupCalls)
	}
}

func TestLocalHoldUsesFinalPortsAndOriginalKeepalive(t *testing.T) {
	entries := observedSocketTopology()
	entries[5].Isk.Opts.SoKeepalive = proto.Bool(true)
	entries[7].Isk.Opts.SoKeepalive = proto.Bool(true) // outbound, unowned
	image := &crit.CriuImage{}
	for _, e := range entries {
		image.Entries = append(image.Entries, &crit.CriuEntry{Message: e})
	}
	var held []TCPConnection
	plan := KeepPlan{LocalCount: 4, RegisterLocal: func(final []TCPConnection) error { held = final; return nil }}
	fds, _, err := rewriteSocketMetadata(image, 1, plan)
	if err != nil {
		t.Fatal(err)
	}
	defer closeFDs(fds)
	if len(held) != 4 {
		t.Fatalf("held %v, want four local endpoints", held)
	}
	for i, idx := range []int{5, 6, 9, 10} {
		s := entries[idx].Isk
		tuple, _ := tcpTupleOf(s)
		got := TCPTuple{Local: held[i].Local, Remote: held[i].Remote}
		if got != tuple.atCapture() || held[i].KeepAlive != (i == 0) || s.GetOpts().GetSoKeepalive() {
			t.Fatalf("entry %d: hold %+v, restored socket %v", idx, held[i], s)
		}
	}
	if held[0].Local.Port() == 46730 || held[2].Local.Port() == 47730 || !entries[7].Isk.Opts.GetSoKeepalive() || entries[7].Isk.GetState() != linuxTCPStateClose {
		t.Fatalf("original client port selected or bystander mishandled: %v", held)
	}
}

func TestPrepareRestoreImageDirWithoutRewritesUsesCheckpointDirectly(t *testing.T) {
	checkpointPath := t.TempDir()
	writeFilesImage(t, checkpointPath, []*fdinfo.FileEntry{
		newUnixSocketEntry(1, []byte("/tmp/non-conflicting.sock\x00"), 101, unix.SOCK_STREAM, linuxUnixSocketStateListen),
	})
	mounter := &capturingFilesImageMounter{}

	imageDir, cleanup, err := prepareRestoreImageDirForRestoreIDWithMount(
		checkpointPath,
		987654321,
		t.TempDir(),
		mounter.mount,
		KeepPlan{},
	)
	if err != nil {
		t.Fatalf("prepare restore image directory: %v", err)
	}
	if imageDir != checkpointPath {
		t.Fatalf("image directory = %q, want original checkpoint %q", imageDir, checkpointPath)
	}
	if err := cleanup(); err != nil {
		t.Fatalf("cleanup no-op image view: %v", err)
	}
	if len(mounter.capturedImages()) != 0 {
		t.Fatalf("mounted replacement images = %d, want 0", len(mounter.capturedImages()))
	}
}

func TestDecodeFilesImageRejectsSymlink(t *testing.T) {
	checkpointPath := t.TempDir()
	realCheckpointPath := t.TempDir()
	writeFilesImage(t, realCheckpointPath, []*fdinfo.FileEntry{
		newUnixSocketEntry(1, []byte("/tmp/socket\x00"), 101, unix.SOCK_STREAM, linuxUnixSocketStateListen),
	})
	if err := os.Symlink(
		filepath.Join(realCheckpointPath, filesImageFilename),
		filepath.Join(checkpointPath, filesImageFilename),
	); err != nil {
		t.Fatal(err)
	}
	if _, err := decodeFilesImage(checkpointPath); err == nil {
		t.Fatal("expected files.img symlink to be rejected")
	}
}

func TestDecodeFilesImageRejectsFIFOWithoutWaitingForAWriter(t *testing.T) {
	checkpointPath := t.TempDir()
	if err := unix.Mkfifo(filepath.Join(checkpointPath, filesImageFilename), 0o600); err != nil {
		t.Fatal(err)
	}
	decoded := make(chan error, 1)
	go func() {
		_, err := decodeFilesImage(checkpointPath)
		decoded <- err
	}()
	select {
	case err := <-decoded:
		if err == nil || !strings.Contains(err.Error(), "files.img is not a regular file") {
			t.Fatalf("decodeFilesImage = %v, want the FIFO refused as not a regular file", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("decodeFilesImage is waiting for a writer to the FIFO")
	}
}

func TestRewriteSocketMetadataRejectsUnexpectedEntryTypes(t *testing.T) {
	image := &crit.CriuImage{
		Entries: []*crit.CriuEntry{{Message: &sk_unix.UnixSkEntry{}}},
	}
	reservationFDs, rewritten, err := rewriteSocketMetadata(image, 987654321, KeepPlan{})
	if err == nil || !strings.Contains(err.Error(), "unexpected files.img entry 0 type") {
		t.Fatalf("rewrite socket metadata error = %v", err)
	}
	if rewritten || reservationFDs != nil {
		t.Fatalf("rewrite result = (%v, %v), want no reservations or rewrite", reservationFDs, rewritten)
	}
}

func TestPrepareRestoreImageDirConcurrentRewriteMetadataIsIndependent(t *testing.T) {
	checkpointPath := t.TempDir()
	writeFilesImage(t, checkpointPath, observedSocketTopology())

	type result struct {
		path    string
		cleanup func() error
		err     error
	}
	mounter := &capturingFilesImageMounter{}
	results := make(chan result, 2)
	var wait sync.WaitGroup
	for _, restoreID := range []uint64{111, 222} {
		wait.Add(1)
		go func() {
			defer wait.Done()
			path, cleanup, err := prepareRestoreImageDirForRestoreIDWithMount(
				checkpointPath,
				restoreID,
				t.TempDir(),
				mounter.mount,
				KeepPlan{},
			)
			results <- result{path: path, cleanup: cleanup, err: err}
		}()
	}
	wait.Wait()
	close(results)

	for result := range results {
		if result.err != nil {
			t.Fatalf("prepare restore image directory: %v", result.err)
		}
		cleanup := result.cleanup
		t.Cleanup(func() {
			if err := cleanup(); err != nil {
				t.Errorf("cleanup restore image directory: %v", err)
			}
		})
		if result.path != checkpointPath {
			t.Fatalf("image directory = %q, want checkpoint %q", result.path, checkpointPath)
		}
	}

	addresses := make(map[string]struct{})
	ports := make(map[uint32]struct{})
	for _, capturedImage := range mounter.capturedImages() {
		entries := decodeFilesImageEntries(t, capturedImage)
		addresses[string(entries[0].Usk.Name)] = struct{}{}
		ports[entries[5].Isk.GetSrcPort()] = struct{}{}
	}
	if len(addresses) != 2 {
		t.Fatalf("concurrent restores used %d CUDA socket addresses, want 2", len(addresses))
	}
	if len(ports) != 2 {
		t.Fatalf("concurrent restores used %d TCP client ports, want 2", len(ports))
	}
}

type capturingFilesImageMounter struct {
	mu sync.Mutex

	images       [][]byte
	cleanupCalls int
}

func (m *capturingFilesImageMounter) mount(
	_ string,
	replacementFilesImagePath string,
) (func() error, error) {
	data, err := os.ReadFile(replacementFilesImagePath)
	if err != nil {
		return nil, err
	}
	m.mu.Lock()
	m.images = append(m.images, data)
	m.mu.Unlock()
	cleanup := func() error {
		m.mu.Lock()
		defer m.mu.Unlock()
		m.cleanupCalls++
		return nil
	}
	return cleanup, nil
}

func (m *capturingFilesImageMounter) capturedImages() [][]byte {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([][]byte(nil), m.images...)
}

func observedSocketTopology() []*fdinfo.FileEntry {
	wildcard := []uint32{0, 0, 0, 0}
	podAddress := []uint32{0, 0, 0xffff0000, 0x0100007f}
	podIPv4Address := []uint32{0x0100007f}
	remoteIPv4Address := []uint32{0x66d95434}
	listener := newTCPSocketEntry(5, 105, 52103, 0, linuxTCPStateListen, wildcard, wildcard)
	client := newTCPSocketEntry(6, 106, 46730, 52103, linuxTCPStateEstablished, podAddress, podAddress)
	server := newTCPSocketEntry(7, 107, 52103, 46730, linuxTCPStateEstablished, podAddress, podAddress)
	outbound := newTCPSocketEntry(8, 108, 45336, 443, linuxTCPStateEstablished, podIPv4Address, remoteIPv4Address)
	outbound.Isk.Family = proto.Uint32(unix.AF_INET)
	outbound.Isk.V6Only = nil
	dualStackListener := newTCPSocketEntry(9, 109, 53103, 0, linuxTCPStateListen, wildcard, wildcard)
	dualStackClient := newTCPSocketEntry(10, 110, 47730, 53103, linuxTCPStateEstablished, podIPv4Address, podIPv4Address)
	dualStackClient.Isk.Family = proto.Uint32(unix.AF_INET)
	dualStackClient.Isk.V6Only = nil
	dualStackServer := newTCPSocketEntry(11, 111, 53103, 47730, linuxTCPStateEstablished, podAddress, podAddress)
	return []*fdinfo.FileEntry{
		newUnixSocketEntry(1, []byte("\x00cuda-uvmfd-4026554902-1195\x00"), 101, unix.SOCK_SEQPACKET, linuxUnixSocketStateListen),
		newUnixSocketEntry(2, []byte("/tmp/4c85f2c6-ea0e-45cb-b7ee-fd519aba82d0\x00"), 102, unix.SOCK_STREAM, linuxUnixSocketStateListen),
		newUnixSocketEntry(3, paddedUnixSocketName("\x00tmp/nccl-socket-2-fe65a3cdb8ee726d"), 103, unix.SOCK_DGRAM, linuxUnixSocketStateClose),
		newUnixSocketEntry(4, []byte("\x00e587b"), 104, unix.SOCK_DGRAM, linuxUnixSocketStateClose),
		listener,
		client,
		server,
		outbound,
		dualStackListener,
		dualStackClient,
		dualStackServer,
	}
}

func paddedUnixSocketName(name string) []byte {
	result := make([]byte, 108)
	copy(result, name)
	return result
}

func newUnixSocketEntry(id uint32, name []byte, inode uint32, socketType int, state uint32) *fdinfo.FileEntry {
	zero32 := uint32(0)
	zero64 := uint64(0)
	return &fdinfo.FileEntry{
		Type: fdinfo.FdTypes_UNIXSK.Enum(),
		Id:   proto.Uint32(id),
		Usk: &sk_unix.UnixSkEntry{
			Id:      proto.Uint32(id),
			Ino:     proto.Uint32(inode),
			Type:    proto.Uint32(uint32(socketType)),
			State:   proto.Uint32(state),
			Flags:   &zero32,
			Uflags:  &zero32,
			Backlog: &zero32,
			Peer:    &zero32,
			Fown: &fown.FownEntry{
				Uid:     &zero32,
				Euid:    &zero32,
				Signum:  &zero32,
				PidType: &zero32,
				Pid:     &zero32,
			},
			Opts: &sk_opts.SkOptsEntry{
				SoSndbuf:     &zero32,
				SoRcvbuf:     &zero32,
				SoSndTmoSec:  &zero64,
				SoSndTmoUsec: &zero64,
				SoRcvTmoSec:  &zero64,
				SoRcvTmoUsec: &zero64,
			},
			Name: name,
			NsId: proto.Uint32(9),
		},
	}
}

func newTCPSocketEntry(
	id, inode, srcPort, dstPort, state uint32,
	srcAddr, dstAddr []uint32,
) *fdinfo.FileEntry {
	socketMetadata := newUnixSocketEntry(id, nil, inode, unix.SOCK_STREAM, state).Usk
	return &fdinfo.FileEntry{
		Type: fdinfo.FdTypes_INETSK.Enum(),
		Id:   proto.Uint32(id),
		Isk: &sk_inet.InetSkEntry{
			Id:      proto.Uint32(id),
			Ino:     proto.Uint32(inode),
			Family:  proto.Uint32(unix.AF_INET6),
			Type:    proto.Uint32(unix.SOCK_STREAM),
			Proto:   proto.Uint32(unix.IPPROTO_TCP),
			State:   proto.Uint32(state),
			SrcPort: proto.Uint32(srcPort),
			DstPort: proto.Uint32(dstPort),
			SrcAddr: srcAddr,
			DstAddr: dstAddr,
			Flags:   socketMetadata.Flags,
			Backlog: socketMetadata.Backlog,
			Fown:    socketMetadata.Fown,
			Opts:    socketMetadata.Opts,
			V6Only:  proto.Bool(false),
			NsId:    proto.Uint32(9),
		},
	}
}

func writeFilesImage(t *testing.T, dir string, entries []*fdinfo.FileEntry) []byte {
	t.Helper()
	file, err := os.Create(filepath.Join(dir, filesImageFilename))
	if err != nil {
		t.Fatalf("create files image: %v", err)
	}
	imageEntries := make([]*crit.CriuEntry, len(entries))
	for i, entry := range entries {
		imageEntries[i] = &crit.CriuEntry{Message: entry}
	}
	image := &crit.CriuImage{
		Magic:     "FILES",
		Entries:   imageEntries,
		EntryType: &fdinfo.FileEntry{},
	}
	if err := crit.New(nil, file, "", false, false).Encode(image); err != nil {
		_ = file.Close()
		t.Fatalf("encode files image: %v", err)
	}
	if err := file.Close(); err != nil {
		t.Fatalf("close files image: %v", err)
	}
	data, err := os.ReadFile(file.Name())
	if err != nil {
		t.Fatalf("read files image: %v", err)
	}
	return data
}

func decodeFilesImageEntries(t *testing.T, data []byte) []*fdinfo.FileEntry {
	t.Helper()
	path := filepath.Join(t.TempDir(), filesImageFilename)
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatalf("write captured files image: %v", err)
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatalf("open captured files image: %v", err)
	}
	defer func() {
		if err := file.Close(); err != nil {
			t.Errorf("close captured files image: %v", err)
		}
	}()
	image, err := crit.New(file, nil, "", false, false).Decode(&fdinfo.FileEntry{})
	if err != nil {
		t.Fatalf("decode files image: %v", err)
	}
	entries := make([]*fdinfo.FileEntry, len(image.Entries))
	for i, entry := range image.Entries {
		entries[i] = entry.Message.(*fdinfo.FileEntry)
	}
	return entries
}

// tupleOf returns the tuple that entry, an established TCP connection, had at
// capture.
func tupleOf(t *testing.T, entry *fdinfo.FileEntry) TCPTuple {
	t.Helper()
	tuple, ok := tcpTupleOf(entry.Isk)
	if !ok {
		t.Fatalf("not an established TCP connection: %v", entry.Isk)
	}
	return tuple.atCapture()
}

// groupSocketTopology returns peerSocketTopology's connections, and with them
// one to the peer from an address of the Pod that is not the Pod's IP, which
// no restore moves, and one to the Pod's own IP whose other end is not in the
// image, as that of another container of the Pod, or of another member on the
// Pod's node when both use the host network.
func groupSocketTopology() (entries []*fdinfo.FileEntry) {
	pod, peer := netip.MustParseAddr("100.65.1.10"), netip.MustParseAddr("100.65.2.20")
	toPeer, fromPeer, mappedToPeer, toOther := peerSocketTopology()
	fromOtherAddress := newTCPSocketEntry(5, 105, 40002, 6001, linuxTCPStateEstablished,
		ipv4Words(netip.MustParseAddr("100.64.0.1")), ipv4Words(peer))
	toOwnIP := newTCPSocketEntry(6, 106, 40003, 6001, linuxTCPStateEstablished, ipv4Words(pod), ipv4Words(pod))
	for _, entry := range []*fdinfo.FileEntry{fromOtherAddress, toOwnIP} {
		entry.Isk.Family = proto.Uint32(unix.AF_INET)
		entry.Isk.V6Only = nil
	}
	return []*fdinfo.FileEntry{toPeer, fromPeer, mappedToPeer, toOther, fromOtherAddress, toOwnIP}
}

// A restore keeps exactly the connections of its plan, and restores every
// other connection whose other end is not in the image closed. A Pod on its
// own has no plan.
func TestPrepareRestoreImageDirKeepsTheConnectionsOfItsPlan(t *testing.T) {
	for _, tc := range []struct {
		name string
		// keep says which of the connections the plan has.
		keep []int
	}{
		{"a group member whose peer has every other end", []int{0, 1, 2}},
		{"a group member whose peer has one other end", []int{1}},
		{"a Pod on its own", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkpointPath := t.TempDir()
			entries := groupSocketTopology()
			for _, i := range []int{0, 3} {
				entries[i].Isk.Opts.SoKeepalive = proto.Bool(true)
			}
			writeFilesImage(t, checkpointPath, entries)
			var plan KeepPlan
			for _, i := range tc.keep {
				plan.Connections = append(plan.Connections, tupleOf(t, entries[i]))
			}

			mounter := &capturingFilesImageMounter{}
			_, cleanup, err := prepareRestoreImageDirForRestoreIDWithMount(checkpointPath, 987654321, t.TempDir(), mounter.mount, plan)
			if err != nil {
				t.Fatalf("prepare restore image directory: %v", err)
			}
			t.Cleanup(func() {
				if err := cleanup(); err != nil {
					t.Errorf("cleanup restore image directory: %v", err)
				}
			})
			capturedImages := mounter.capturedImages()
			if len(capturedImages) != 1 {
				t.Fatalf("captured files images = %d, want 1", len(capturedImages))
			}
			restored := decodeFilesImageEntries(t, capturedImages[0])
			for i, entry := range entries {
				got := restored[i].Isk
				if !slices.Contains(tc.keep, i) {
					if got.GetState() != linuxTCPStateClose || got.GetDstPort() != 0 {
						t.Errorf("connection %d was not disconnected: %v", i, got)
					}
					if got.GetOpts().GetSoKeepalive() != entry.Isk.GetOpts().GetSoKeepalive() {
						t.Errorf("connection %d changed SO_KEEPALIVE, want it untouched", i)
					}
					continue
				}
				// A kept connection comes back as dumped, without keepalive.
				want := proto.Clone(entry).(*fdinfo.FileEntry)
				if want.Isk.GetOpts().GetSoKeepalive() {
					want.Isk.Opts.SoKeepalive = proto.Bool(false)
				}
				if !proto.Equal(restored[i], want) {
					t.Errorf("kept connection %d:\n got: %v\nwant: %v", i, restored[i], want)
				}
			}
		})
	}
}

// Same-image pairs and connections to another member are selected separately.
func TestReadMemberSocketsSeparatesCandidatesAndLocalEndpoints(t *testing.T) {
	pod, peer := netip.MustParseAddr("100.65.1.10"), netip.MustParseAddr("100.65.2.20")
	checkpointPath := t.TempDir()
	entries := groupSocketTopology()
	// A connection between two sockets of the image, which the restore
	// rewrites and no other member has an end of, and two listeners on one
	// port, as a dual-stack server has.
	client := newTCPSocketEntry(7, 107, 40004, 6002, linuxTCPStateEstablished, mappedIPv4Words(pod), mappedIPv4Words(pod))
	server := newTCPSocketEntry(8, 108, 6002, 40004, linuxTCPStateEstablished, mappedIPv4Words(pod), mappedIPv4Words(pod))
	wildcard := []uint32{0, 0, 0, 0}
	listeners := []*fdinfo.FileEntry{
		newTCPSocketEntry(9, 109, 6002, 0, linuxTCPStateListen, wildcard, wildcard),
		newTCPSocketEntry(10, 110, 6000, 0, linuxTCPStateListen, wildcard, wildcard),
		newTCPSocketEntry(11, 111, 6002, 0, linuxTCPStateListen, wildcard, wildcard),
	}
	writeFilesImage(t, checkpointPath, append(append(entries, client, server), listeners...))

	for _, tc := range []struct {
		name  string
		ipMap IPMap
		// candidates says which of the topology's connections are candidates.
		candidates []int
	}{
		{"the members have two IPs", IPMap{pod: pod, peer: peer}, []int{0, 1, 2}},
		{"no other member at the destination address", IPMap{pod: peer}, nil},
		{"the members' IPs are not known", nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ReadMemberSockets(checkpointPath, pod, tc.ipMap)
			if err != nil {
				t.Fatalf("ReadMemberSockets: %v", err)
			}
			var want []TCPTuple
			for _, i := range tc.candidates {
				want = append(want, tupleOf(t, entries[i]))
			}
			if !slices.Equal(got.Candidates, want) {
				t.Errorf("candidates = %v, want %v", got.Candidates, want)
			}
			if got.LocalCount != 2 {
				t.Errorf("local endpoints = %d, want 2", got.LocalCount)
			}
		})
	}
}

func TestTCPTupleIsItsOwnText(t *testing.T) {
	tuple := TCPTuple{Local: netip.MustParseAddrPort("100.65.1.10:40000"), Remote: netip.MustParseAddrPort("100.65.2.20:6001")}
	text, err := tuple.MarshalText()
	if err != nil {
		t.Fatal(err)
	}
	if got, want := string(text), "100.65.1.10:40000>100.65.2.20:6001"; got != want {
		t.Errorf("text = %q, want %q", got, want)
	}
	var read TCPTuple
	if err := read.UnmarshalText(text); err != nil || read != tuple {
		t.Errorf("read back %v, %v, want %v", read, err, tuple)
	}
	if got, want := tuple.Reverse().String(), "100.65.2.20:6001>100.65.1.10:40000"; got != want {
		t.Errorf("reverse = %q, want %q", got, want)
	}
	for _, text := range []string{"", "100.65.1.10:40000", "100.65.1.10>100.65.2.20:6001", "100.65.1.10:40000>peer:6001"} {
		if err := new(TCPTuple).UnmarshalText([]byte(text)); err == nil {
			t.Errorf("read %q as a connection", text)
		}
	}
}

func TestPreservedConnectionsMovesBothEnds(t *testing.T) {
	checkpointPath := t.TempDir()
	toPeer, fromPeer, mappedToPeer, toOther := peerSocketTopology()
	toPeer.Isk.Opts.SoKeepalive = proto.Bool(true)
	writeFilesImage(t, checkpointPath, []*fdinfo.FileEntry{toPeer, fromPeer, mappedToPeer, toOther})

	ipMap := IPMap{
		netip.MustParseAddr("100.65.1.10"): netip.MustParseAddr("100.66.1.10"),
		netip.MustParseAddr("100.65.2.20"): netip.MustParseAddr("100.66.2.20"),
	}
	own, err := ReadMemberSockets(checkpointPath, netip.MustParseAddr("100.65.1.10"), ipMap)
	if err != nil {
		t.Fatal(err)
	}
	// The plan leaves the third candidate out. Each kept socket has its
	// own keepalive setting, regardless of the order in the plan.
	kept := []TCPTuple{tupleOf(t, fromPeer), tupleOf(t, toPeer)}
	got := own.PreservedConnections(ipMap, kept)
	connection := func(local, remote string, keepAlive bool) TCPConnection {
		return TCPConnection{Local: netip.MustParseAddrPort(local), Remote: netip.MustParseAddrPort(remote), KeepAlive: keepAlive}
	}
	want := []TCPConnection{
		connection("100.66.1.10:6000", "100.66.2.20:50000", false),
		connection("100.66.1.10:40000", "100.66.2.20:6001", true),
	}
	if !slices.Equal(got, want) {
		t.Fatalf("PreservedConnections = %v, want %v", got, want)
	}
}

// peerSocketTopology returns established connections from a Pod at
// 100.65.1.10: one it opened to a peer at 100.65.2.20, one the peer opened to
// it, one to the peer through a dual-stack socket, and one to 100.65.3.30,
// outside the group.
func peerSocketTopology() (toPeer, fromPeer, mappedToPeer, toOther *fdinfo.FileEntry) {
	pod, peer, other := netip.MustParseAddr("100.65.1.10"), netip.MustParseAddr("100.65.2.20"), netip.MustParseAddr("100.65.3.30")
	toPeer = newTCPSocketEntry(1, 101, 40000, 6001, linuxTCPStateEstablished, ipv4Words(pod), ipv4Words(peer))
	fromPeer = newTCPSocketEntry(2, 102, 6000, 50000, linuxTCPStateEstablished, ipv4Words(pod), ipv4Words(peer))
	mappedToPeer = newTCPSocketEntry(3, 103, 40001, 6001, linuxTCPStateEstablished, mappedIPv4Words(pod), mappedIPv4Words(peer))
	toOther = newTCPSocketEntry(4, 104, 41000, 443, linuxTCPStateEstablished, ipv4Words(pod), ipv4Words(other))
	for _, entry := range []*fdinfo.FileEntry{toPeer, fromPeer, toOther} {
		entry.Isk.Family = proto.Uint32(unix.AF_INET)
		entry.Isk.V6Only = nil
	}
	return toPeer, fromPeer, mappedToPeer, toOther
}

// ipv4Words encodes an IPv4 address the way CRIU's images hold it.
func ipv4Words(addr netip.Addr) []uint32 {
	address := addr.As4()
	return []uint32{binary.LittleEndian.Uint32(address[:])}
}

// mappedIPv4Words encodes an IPv4 address as the IPv4-mapped IPv6 address a
// dual-stack socket holds.
func mappedIPv4Words(addr netip.Addr) []uint32 {
	address := addr.As16()
	words := make([]uint32, 4)
	for i := range words {
		words[i] = binary.LittleEndian.Uint32(address[i*4:])
	}
	return words
}

func TestReciprocalTCPSocketsAreTheOtherEndInTheSameNamespace(t *testing.T) {
	pod, peer := netip.MustParseAddr("100.65.1.10"), netip.MustParseAddr("100.65.2.20")
	ipv4 := func(id, srcPort, dstPort, state uint32, src, dst netip.Addr) *sk_inet.InetSkEntry {
		entry := newTCPSocketEntry(id, 100+id, srcPort, dstPort, state, ipv4Words(src), ipv4Words(dst))
		entry.Isk.Family = proto.Uint32(unix.AF_INET)
		return entry.Isk
	}
	client := ipv4(1, 40000, 6001, linuxTCPStateEstablished, pod, pod)
	server := ipv4(2, 6001, 40000, linuxTCPStateEstablished, pod, pod)
	mappedServer := newTCPSocketEntry(3, 103, 6001, 40000, linuxTCPStateEstablished, mappedIPv4Words(pod), mappedIPv4Words(pod)).Isk
	otherNamespace := ipv4(4, 6001, 40000, linuxTCPStateEstablished, pod, pod)
	otherNamespace.NsId = proto.Uint32(10)
	closed := ipv4(5, 6001, 40000, linuxTCPStateClose, pod, pod)
	otherPort := ipv4(6, 6002, 40000, linuxTCPStateEstablished, pod, pod)
	otherAddress := ipv4(7, 6001, 40000, linuxTCPStateEstablished, peer, pod)
	toItself := ipv4(8, 7000, 7000, linuxTCPStateEstablished, pod, pod)
	toPeer := ipv4(9, 41000, 6001, linuxTCPStateEstablished, pod, peer)
	sockets := []*sk_inet.InetSkEntry{client, server, mappedServer, otherNamespace, closed, otherPort, otherAddress, toItself, toPeer}
	ends := indexTCPEnds(sockets)
	ids := func(sockets []*sk_inet.InetSkEntry) []uint32 {
		ids := make([]uint32, len(sockets))
		for i, socket := range sockets {
			ids[i] = socket.GetId()
		}
		return ids
	}

	for _, tc := range []struct {
		name   string
		socket *sk_inet.InetSkEntry
		want   []*sk_inet.InetSkEntry
	}{
		{"both ends in the image", client, []*sk_inet.InetSkEntry{server, mappedServer}},
		{"the other end of one", server, []*sk_inet.InetSkEntry{client}},
		{"another network namespace", otherNamespace, nil},
		{"a socket that is not established", closed, nil},
		{"a connection to itself", toItself, nil},
		{"the other end in another Pod", toPeer, nil},
	} {
		if got := ends.reciprocal(tc.socket); !slices.Equal(got, tc.want) {
			t.Errorf("%s: reciprocal = sockets %v, want sockets %v", tc.name, ids(got), ids(tc.want))
		}
	}
}
