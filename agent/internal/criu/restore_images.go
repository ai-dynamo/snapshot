// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package criu

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"sync"

	"github.com/checkpoint-restore/go-criu/v8/crit"
	"github.com/checkpoint-restore/go-criu/v8/crit/images/fdinfo"
	sk_inet "github.com/checkpoint-restore/go-criu/v8/crit/images/sk-inet"
	sk_unix "github.com/checkpoint-restore/go-criu/v8/crit/images/sk-unix"
	"golang.org/x/sys/unix"
	"google.golang.org/protobuf/proto"
)

const (
	filesImageFilename            = "files.img"
	placeholderMountNamespacePath = "/proc/self/ns/mnt"
	criuUnixSocketUflagExternal   = 1 << 0
	linuxUnixSocketStateListen    = 10
	linuxUnixSocketStateClose     = 7
	linuxTCPStateEstablished      = 1
	linuxTCPStateClose            = 7
	linuxTCPStateListen           = 10
)

type tcpPortRewrite struct {
	socket *sk_inet.InetSkEntry
	peers  []*sk_inet.InetSkEntry
	port   uint32
}

type mountFilesImageFunc func(checkpointPath, replacementFilesImagePath string) (func() error, error)

// prepareRestoreImageDir prepares the images CRIU restores from. ipMap is the
// restore's IP map. The restore keeps the connections between this Pod and the
// other members of its group, whose IPs the map has: see keptTCPConnections.
func prepareRestoreImageDir(checkpointPath, scratchDir string, ipMap IPMap) (string, func() error, error) {
	// The placeholder mount namespace remains container-specific with shareProcessNamespace.
	var stat unix.Stat_t
	if err := unix.Stat(placeholderMountNamespacePath, &stat); err != nil {
		return "", nil, fmt.Errorf("failed to stat placeholder mount namespace at %s: %w", placeholderMountNamespacePath, err)
	}
	return prepareRestoreImageDirForRestoreID(checkpointPath, stat.Ino, scratchDir, ipMap)
}

func prepareRestoreImageDirForRestoreID(checkpointPath string, restoreID uint64, scratchDir string, ipMap IPMap) (string, func() error, error) {
	return prepareRestoreImageDirForRestoreIDWithMount(
		checkpointPath,
		restoreID,
		scratchDir,
		mountFilesImage,
		ipMap,
	)
}

func prepareRestoreImageDirForRestoreIDWithMount(
	checkpointPath string,
	restoreID uint64,
	scratchDir string,
	mountReplacement mountFilesImageFunc,
	ipMap IPMap,
) (string, func() error, error) {
	checkpointPath, err := filepath.Abs(checkpointPath)
	if err != nil {
		return "", nil, fmt.Errorf("failed to resolve checkpoint path: %w", err)
	}

	image, err := decodeFilesImage(checkpointPath)
	if err != nil {
		return "", nil, err
	}
	reservationFDs, rewritten, err := rewriteSocketMetadata(image, restoreID, ipMap)
	if err != nil {
		return "", nil, err
	}
	if !rewritten {
		closeFDs(reservationFDs)
		return checkpointPath, func() error { return nil }, nil
	}

	replacementFilesImagePath, err := encodeReplacementFilesImage(image, scratchDir)
	if err != nil {
		closeFDs(reservationFDs)
		return "", nil, err
	}
	removeImageView, err := mountReplacementFilesImage(checkpointPath, replacementFilesImagePath, mountReplacement)
	if err != nil {
		closeFDs(reservationFDs)
		return "", nil, err
	}
	return checkpointPath, restoreImageCleanup(reservationFDs, removeImageView), nil
}

// TCPConnection is an established TCP connection, seen from this Pod's end.
type TCPConnection struct {
	Local, Remote netip.AddrPort
	// KeepAlive reports whether the socket had SO_KEEPALIVE at capture.
	KeepAlive bool
}

// PreservedConnections returns the connections that a restore from
// checkpointPath keeps, as they will be once ipMap, the restore's IP map, has
// moved their addresses.
func PreservedConnections(checkpointPath string, ipMap IPMap) ([]TCPConnection, error) {
	image, err := decodeFilesImage(checkpointPath)
	if err != nil {
		return nil, err
	}
	sockets := inetSockets(image)
	kept := keptTCPConnections(sockets, indexTCPEnds(sockets), ipMap)
	connections := make([]TCPConnection, 0, len(kept))
	for _, socket := range kept {
		local, _ := normalizedIPAddress(socket.GetFamily(), socket.SrcAddr)
		remote, _ := normalizedIPAddress(socket.GetFamily(), socket.DstAddr)
		connections = append(connections, TCPConnection{
			Local:     netip.AddrPortFrom(ipMap.moved(local), uint16(socket.GetSrcPort())),
			Remote:    netip.AddrPortFrom(ipMap.moved(remote), uint16(socket.GetDstPort())),
			KeepAlive: socket.GetOpts().GetSoKeepalive(),
		})
	}
	return connections, nil
}

func decodeFilesImage(checkpointPath string) (*crit.CriuImage, error) {
	return decodeImage(checkpointPath, filesImageFilename, &fdinfo.FileEntry{})
}

// decodeImage decodes the CRIU image named filename in checkpointPath. Only a
// regular file is read, and a symlink in its place is refused. The open does
// not block, so a FIFO in its place is refused too, rather than holding the
// agent until something writes to it.
func decodeImage(checkpointPath, filename string, entryType proto.Message) (*crit.CriuImage, error) {
	path := filepath.Join(checkpointPath, filename)
	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err != nil {
		return nil, fmt.Errorf("failed to open %s: %w", filename, err)
	}
	imageFile := os.NewFile(uintptr(fd), path)
	info, err := imageFile.Stat()
	if err != nil {
		_ = imageFile.Close()
		return nil, fmt.Errorf("failed to stat %s: %w", filename, err)
	}
	if !info.Mode().IsRegular() {
		_ = imageFile.Close()
		return nil, fmt.Errorf("%s is not a regular file", filename)
	}
	image, decodeErr := crit.New(imageFile, nil, "", false, false).Decode(entryType)
	closeErr := imageFile.Close()
	if decodeErr != nil {
		return nil, fmt.Errorf("failed to decode %s: %w", filename, decodeErr)
	}
	if closeErr != nil {
		return nil, fmt.Errorf("failed to close %s: %w", filename, closeErr)
	}
	return image, nil
}

// rewriteSocketMetadata gives each clone private socket identities while
// preserving listeners and connections to peers. The caller owns the returned
// reservation descriptors.
func rewriteSocketMetadata(image *crit.CriuImage, restoreID uint64, ipMap IPMap) ([]int, bool, error) {
	tcpRewrites, tcpDisconnects, kept, forbiddenPorts := planTCPPortRewrites(image, ipMap)
	var reservationFDs []int
	for i := range tcpRewrites {
		port, reservationFD, err := reserveDualStackTCPPort(forbiddenPorts)
		if err != nil {
			closeFDs(reservationFDs)
			return nil, false, fmt.Errorf("failed to reserve replacement TCP port: %w", err)
		}
		tcpRewrites[i].port = port
		reservationFDs = append(reservationFDs, reservationFD)
		forbiddenPorts[port] = struct{}{}
	}

	unixSockets := make(map[uint32]*sk_unix.UnixSkEntry)
	for i, entry := range image.Entries {
		fileEntry, ok := entry.Message.(*fdinfo.FileEntry)
		if !ok {
			closeFDs(reservationFDs)
			return nil, false, fmt.Errorf("unexpected %s entry %d type %T", filesImageFilename, i, entry.Message)
		}
		if fileEntry.GetType() == fdinfo.FdTypes_UNIXSK && fileEntry.Usk != nil {
			socket := fileEntry.Usk
			if socket.Ino == nil {
				closeFDs(reservationFDs)
				return nil, false, fmt.Errorf("UNIX socket entry %d is missing inode metadata", i)
			}
			if _, ok := unixSockets[socket.GetIno()]; ok {
				closeFDs(reservationFDs)
				return nil, false, fmt.Errorf("duplicate UNIX socket inode %d", socket.GetIno())
			}
			unixSockets[socket.GetIno()] = socket
		}
	}

	rewritten := false
	for _, socket := range unixSockets {
		// CRIU uses external entries as connection targets; it does not bind them.
		if !isBoundAbstractUnixSocket(socket) || isExternalUnixSocket(socket) {
			continue
		}
		if socket.Peer == nil {
			closeFDs(reservationFDs)
			return nil, false, fmt.Errorf("bound abstract UNIX socket is missing peer metadata")
		}
		if peer := socket.GetPeer(); peer != 0 {
			if _, ok := unixSockets[peer]; !ok {
				closeFDs(reservationFDs)
				return nil, false, fmt.Errorf(
					"bound abstract UNIX socket inode %d has unresolved peer inode %d",
					socket.GetIno(),
					peer,
				)
			}
		}
		if rewriteCloneConflictingUnixSocketAddress(socket, restoreID) {
			rewritten = true
		}
	}
	for _, rewrite := range tcpRewrites {
		*rewrite.socket.SrcPort = rewrite.port
		for _, peer := range rewrite.peers {
			*peer.DstPort = rewrite.port
		}
		rewritten = true
	}
	for _, socket := range tcpDisconnects {
		// A remote peer cannot follow a cloned connection to its new tuple.
		// Preserve the FD, but restore it as an unconnected TCP socket.
		*socket.State = linuxTCPStateClose
		*socket.SrcPort = 0
		*socket.DstPort = 0
		clear(socket.SrcAddr)
		clear(socket.DstAddr)
		rewritten = true
	}
	for _, socket := range kept {
		// A keepalive probe from a kept connection could abort it while its peer
		// is still restoring, so the restore leaves keepalive off until every
		// member has restored its sockets, and the agent turns it back on. CRIU
		// keeps the keepalive timings itself, and does not save TCP_USER_TIMEOUT
		// at all.
		if socket.GetOpts().GetSoKeepalive() {
			socket.Opts.SoKeepalive = proto.Bool(false)
			rewritten = true
		}
	}
	return reservationFDs, rewritten, nil
}

func encodeReplacementFilesImage(image *crit.CriuImage, scratchDir string) (string, error) {
	filesImage, err := os.CreateTemp(scratchDir, ".dynamo-criu-files-*.img")
	if err != nil {
		return "", fmt.Errorf("failed to create private %s: %w", filesImageFilename, err)
	}
	path := filesImage.Name()
	if err := crit.New(nil, filesImage, "", false, false).Encode(image); err != nil {
		_ = filesImage.Close()
		_ = os.Remove(path)
		return "", fmt.Errorf("failed to encode private %s: %w", filesImageFilename, err)
	}
	if err := filesImage.Close(); err != nil {
		_ = os.Remove(path)
		return "", fmt.Errorf("failed to close private %s: %w", filesImageFilename, err)
	}
	return path, nil
}

func mountReplacementFilesImage(
	checkpointPath string,
	replacementFilesImagePath string,
	mountReplacement mountFilesImageFunc,
) (func() error, error) {
	removeImageView, err := mountReplacement(checkpointPath, replacementFilesImagePath)
	if err != nil {
		_ = os.Remove(replacementFilesImagePath)
		return nil, fmt.Errorf("failed to mount private %s: %w", filesImageFilename, err)
	}
	if err := os.Remove(replacementFilesImagePath); err != nil {
		cleanupErr := removeImageView()
		if cleanupErr != nil {
			return nil, fmt.Errorf("failed to unlink mounted private %s: %w (cleanup failed: %v)", filesImageFilename, err, cleanupErr)
		}
		return nil, fmt.Errorf("failed to unlink mounted private %s: %w", filesImageFilename, err)
	}
	return removeImageView, nil
}

func restoreImageCleanup(reservationFDs []int, removeImageView func() error) func() error {
	var once sync.Once
	var cleanupErr error
	return func() error {
		once.Do(func() {
			closeFDs(reservationFDs)
			cleanupErr = removeImageView()
		})
		return cleanupErr
	}
}

func planTCPPortRewrites(image *crit.CriuImage, ipMap IPMap) (
	rewrites []tcpPortRewrite,
	disconnects []*sk_inet.InetSkEntry,
	kept []*sk_inet.InetSkEntry,
	forbiddenPorts map[uint32]struct{},
) {
	sockets := inetSockets(image)
	forbiddenPorts = make(map[uint32]struct{})
	for _, socket := range sockets {
		if port := socket.GetSrcPort(); port != 0 {
			forbiddenPorts[port] = struct{}{}
		}
		if port := socket.GetDstPort(); port != 0 {
			forbiddenPorts[port] = struct{}{}
		}
	}

	ends := indexTCPEnds(sockets)
	kept = keptTCPConnections(sockets, ends, ipMap)
	// Keep listener ports stable. Only rewrite connections whose reciprocal
	// endpoint is also in the image, so both halves retain a valid TCP tuple.
	for _, socket := range sockets {
		if !isEstablishedTCP(socket) || !hasSupportedTCPAddresses(socket) || slices.Contains(kept, socket) {
			continue
		}
		rewrite := tcpPortRewrite{socket: socket, peers: ends.reciprocal(socket)}
		if len(rewrite.peers) == 0 {
			disconnects = append(disconnects, socket)
		} else if len(rewrite.peers) == 1 && !hasTCPListener(socket, sockets) {
			rewrites = append(rewrites, rewrite)
		}
	}
	return rewrites, disconnects, kept, forbiddenPorts
}

// keptTCPConnections returns the connections of sockets that a restore with
// ipMap keeps with their tuples: the established connections between this Pod
// and another member of its group, as isPeerConnection tells, whose other end
// is not in the image, as ends, the index of sockets, tells. That member
// restores the other end from its own image, and the INET remap plugin moves
// both addresses to the members' new IPs. The agent holds exactly these before
// CRIU runs, and nsrestore keeps exactly these when it rewrites the image.
func keptTCPConnections(sockets []*sk_inet.InetSkEntry, ends tcpEnds, ipMap IPMap) []*sk_inet.InetSkEntry {
	var kept []*sk_inet.InetSkEntry
	for _, socket := range sockets {
		if isEstablishedTCP(socket) && hasSupportedTCPAddresses(socket) &&
			isPeerConnection(socket, ipMap) && len(ends.reciprocal(socket)) == 0 {
			kept = append(kept, socket)
		}
	}
	return kept
}

// inetSockets returns the INET sockets of image.
func inetSockets(image *crit.CriuImage) []*sk_inet.InetSkEntry {
	var sockets []*sk_inet.InetSkEntry
	for _, entry := range image.Entries {
		file, ok := entry.Message.(*fdinfo.FileEntry)
		if ok && file.GetType() == fdinfo.FdTypes_INETSK && file.Isk != nil {
			sockets = append(sockets, file.Isk)
		}
	}
	return sockets
}

// tcpTuple is an established TCP connection as one of its ends holds it, in
// one network namespace.
type tcpTuple struct {
	nsID             uint32
	src, dst         netip.Addr
	srcPort, dstPort uint32
}

// tcpTupleOf returns the tuple of socket, if it is an established TCP
// connection with addresses the restore supports.
func tcpTupleOf(socket *sk_inet.InetSkEntry) (tcpTuple, bool) {
	src, srcOK := normalizedIPAddress(socket.GetFamily(), socket.SrcAddr)
	dst, dstOK := normalizedIPAddress(socket.GetFamily(), socket.DstAddr)
	if !isEstablishedTCP(socket) || !srcOK || !dstOK {
		return tcpTuple{}, false
	}
	return tcpTuple{
		nsID: socket.GetNsId(),
		src:  src, srcPort: socket.GetSrcPort(),
		dst: dst, dstPort: socket.GetDstPort(),
	}, true
}

// tcpEnds holds the established TCP sockets of an image by tuple, in the
// image's order, so finding a connection's other end is one lookup and not a
// scan of the image, which a restore would repeat for every socket.
type tcpEnds map[tcpTuple][]*sk_inet.InetSkEntry

func indexTCPEnds(sockets []*sk_inet.InetSkEntry) tcpEnds {
	ends := make(tcpEnds, len(sockets))
	for _, socket := range sockets {
		if tuple, ok := tcpTupleOf(socket); ok {
			ends[tuple] = append(ends[tuple], socket)
		}
	}
	return ends
}

// reciprocal returns the sockets that are socket's other end: those in its
// network namespace that hold its tuple with source and destination swapped.
func (e tcpEnds) reciprocal(socket *sk_inet.InetSkEntry) []*sk_inet.InetSkEntry {
	tuple, ok := tcpTupleOf(socket)
	if !ok {
		return nil
	}
	var reciprocal []*sk_inet.InetSkEntry
	for _, peer := range e[tcpTuple{
		nsID: tuple.nsID,
		src:  tuple.dst, srcPort: tuple.dstPort,
		dst: tuple.src, dstPort: tuple.srcPort,
	}] {
		if peer != socket {
			reciprocal = append(reciprocal, peer)
		}
	}
	return reciprocal
}

func isTCPSocket(socket *sk_inet.InetSkEntry) bool {
	return socket != nil &&
		socket.SrcPort != nil &&
		socket.DstPort != nil &&
		socket.NsId != nil &&
		(socket.GetFamily() == uint32(unix.AF_INET) ||
			socket.GetFamily() == uint32(unix.AF_INET6)) &&
		socket.GetType() == uint32(unix.SOCK_STREAM) &&
		socket.GetProto() == uint32(unix.IPPROTO_TCP)
}

func isEstablishedTCP(socket *sk_inet.InetSkEntry) bool {
	return isTCPSocket(socket) &&
		socket.GetState() == linuxTCPStateEstablished &&
		socket.GetSrcPort() > 0 &&
		socket.GetDstPort() > 0
}

// isPeerConnection reports whether socket connects this Pod to another member
// of its group: both of its addresses are capture-time IPs that ipMap, the
// restore's IP map, moves, and they differ. Of those IPs only the Pod's own is
// an address of the Pod, so the local address is the Pod's IP and the remote
// one another member's. The map of a Pod on its own has the Pod's IP alone,
// so such a Pod has no such connection.
//
// A restore can keep only a connection whose two addresses it moves. A local
// address outside the map stays as it was dumped, and CRIU cannot bind it on
// another node. That is the address of a second interface of the Pod, or, for
// a Pod on the host network, the address its node takes to reach a Pod, which
// with many network plugins is that of a bridge or a tunnel and not the
// node's own. The other member does not see this Pod's IP on such a
// connection either, so both ends restore it closed.
//
// The match is by address, and an address is not a member. Whatever else has
// a member's IP is taken for that member: another container of its Pod, or,
// for a member on the host network, whose IP is its node's, anything on the
// node, such as the kubelet or another hostNetwork Pod. A connection to one of
// those is kept as one to the member is: the agent holds it, and CRIU restores
// it in repair mode toward the member's new IP, where nothing has its other
// end. Once the hold is lifted and CRIU takes the socket out of repair mode,
// the kernel sends a window probe, the host at that IP answers it with a
// reset, and the connection ends. Had the restore not kept it, it would have
// come back closed. It lives on only when neither address moved and its other
// end is still there.
func isPeerConnection(socket *sk_inet.InetSkEntry, ipMap IPMap) bool {
	local, okLocal := normalizedIPAddress(socket.GetFamily(), socket.SrcAddr)
	remote, okRemote := normalizedIPAddress(socket.GetFamily(), socket.DstAddr)
	_, movesLocal := ipMap[local]
	_, movesRemote := ipMap[remote]
	return okLocal && okRemote && movesLocal && movesRemote && local != remote
}

func hasSupportedTCPAddresses(socket *sk_inet.InetSkEntry) bool {
	_, srcOK := normalizedIPAddress(socket.GetFamily(), socket.SrcAddr)
	_, dstOK := normalizedIPAddress(socket.GetFamily(), socket.DstAddr)
	return srcOK && dstOK
}

func normalizedIPAddress(family uint32, words []uint32) (netip.Addr, bool) {
	switch family {
	case unix.AF_INET:
		if len(words) != 1 {
			return netip.Addr{}, false
		}
		var address [4]byte
		binary.LittleEndian.PutUint32(address[:], words[0])
		return netip.AddrFrom4(address), true
	case unix.AF_INET6:
		if len(words) != 4 {
			return netip.Addr{}, false
		}
		var address [16]byte
		for i, word := range words {
			binary.LittleEndian.PutUint32(address[i*4:], word)
		}
		return netip.AddrFrom16(address).Unmap(), true
	default:
		return netip.Addr{}, false
	}
}

func hasTCPListener(
	endpoint *sk_inet.InetSkEntry,
	sockets []*sk_inet.InetSkEntry,
) bool {
	for _, socket := range sockets {
		if !isTCPSocket(socket) ||
			socket.GetState() != linuxTCPStateListen ||
			socket.GetFamily() != endpoint.GetFamily() ||
			socket.GetNsId() != endpoint.GetNsId() ||
			socket.GetSrcPort() != endpoint.GetSrcPort() ||
			socket.GetDstPort() != 0 {
			continue
		}
		return true
	}
	return false
}

func reserveDualStackTCPPort(forbidden map[uint32]struct{}) (uint32, int, error) {
	var rejected []int
	defer func() {
		for _, fd := range rejected {
			_ = unix.Close(fd)
		}
	}()

	for {
		fd, err := unix.Socket(unix.AF_INET6, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, unix.IPPROTO_TCP)
		if err != nil {
			return 0, -1, err
		}
		if err := unix.SetsockoptInt(fd, unix.IPPROTO_IPV6, unix.IPV6_V6ONLY, 0); err != nil {
			_ = unix.Close(fd)
			return 0, -1, err
		}
		if err := unix.Bind(fd, &unix.SockaddrInet6{}); err != nil {
			_ = unix.Close(fd)
			return 0, -1, err
		}

		boundAddress, err := unix.Getsockname(fd)
		if err != nil {
			_ = unix.Close(fd)
			return 0, -1, err
		}
		address, ok := boundAddress.(*unix.SockaddrInet6)
		if !ok {
			_ = unix.Close(fd)
			return 0, -1, fmt.Errorf("unexpected bound socket address %T", boundAddress)
		}
		port := uint32(address.Port)
		if port == 0 || port > 65535 {
			_ = unix.Close(fd)
			return 0, -1, fmt.Errorf("kernel selected invalid TCP port %d", port)
		}
		if _, exists := forbidden[port]; exists {
			// Keep the bind until selection finishes so port 0 cannot immediately
			// return the same forbidden port.
			rejected = append(rejected, fd)
			continue
		}
		if err := unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_REUSEADDR, 1); err != nil {
			_ = unix.Close(fd)
			return 0, -1, err
		}
		return port, fd, nil
	}
}

func closeFDs(fds []int) {
	for _, fd := range fds {
		_ = unix.Close(fd)
	}
}

func rewriteCloneConflictingUnixSocketAddress(entry *sk_unix.UnixSkEntry, restoreID uint64) bool {
	if !isBoundAbstractUnixSocket(entry) || isExternalUnixSocket(entry) {
		return false
	}

	input := make([]byte, 8+len(entry.Name))
	binary.BigEndian.PutUint64(input, restoreID)
	copy(input[8:], entry.Name)
	digest := sha256.Sum256(input)
	entry.Name = hex.AppendEncode([]byte("\x00dynamo-"), digest[:])
	return true
}

func isBoundAbstractUnixSocket(entry *sk_unix.UnixSkEntry) bool {
	return entry != nil && len(entry.Name) > 0 && entry.Name[0] == 0
}

func isExternalUnixSocket(entry *sk_unix.UnixSkEntry) bool {
	return entry != nil && entry.GetUflags()&criuUnixSocketUflagExternal != 0
}
