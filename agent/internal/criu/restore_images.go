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
	"strings"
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

// prepareRestoreImageDir prepares the images CRIU restores from. keep is what
// the restore takes from the other members of the Pod's group: the connections
// it keeps, and the ports it leaves to them. See KeepPlan.
func prepareRestoreImageDir(checkpointPath, scratchDir string, keep KeepPlan) (string, func() error, error) {
	// The placeholder mount namespace remains container-specific with shareProcessNamespace.
	var stat unix.Stat_t
	if err := unix.Stat(placeholderMountNamespacePath, &stat); err != nil {
		return "", nil, fmt.Errorf("failed to stat placeholder mount namespace at %s: %w", placeholderMountNamespacePath, err)
	}
	return prepareRestoreImageDirForRestoreID(checkpointPath, stat.Ino, scratchDir, keep)
}

func prepareRestoreImageDirForRestoreID(checkpointPath string, restoreID uint64, scratchDir string, keep KeepPlan) (string, func() error, error) {
	return prepareRestoreImageDirForRestoreIDWithMount(
		checkpointPath,
		restoreID,
		scratchDir,
		mountFilesImage,
		keep,
	)
}

func prepareRestoreImageDirForRestoreIDWithMount(
	checkpointPath string,
	restoreID uint64,
	scratchDir string,
	mountReplacement mountFilesImageFunc,
	keep KeepPlan,
) (string, func() error, error) {
	checkpointPath, err := filepath.Abs(checkpointPath)
	if err != nil {
		return "", nil, fmt.Errorf("failed to resolve checkpoint path: %w", err)
	}

	image, err := decodeFilesImage(checkpointPath)
	if err != nil {
		return "", nil, err
	}
	reservationFDs, rewritten, err := rewriteSocketMetadata(image, restoreID, keep)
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

// TCPTuple is an established TCP connection as one of its two ends had it at
// capture. As text it is <local>><remote>, each an IP and a port.
type TCPTuple struct {
	Local, Remote netip.AddrPort
}

// Reverse returns the tuple that the connection's other end has.
func (t TCPTuple) Reverse() TCPTuple { return TCPTuple{Local: t.Remote, Remote: t.Local} }

func (t TCPTuple) String() string { return t.Local.String() + ">" + t.Remote.String() }

func (t TCPTuple) MarshalText() ([]byte, error) { return []byte(t.String()), nil }

func (t *TCPTuple) UnmarshalText(text []byte) error {
	local, remote, ok := strings.Cut(string(text), ">")
	if !ok {
		return fmt.Errorf("TCP connection %q is not <local>><remote>", text)
	}
	var err error
	if t.Local, err = netip.ParseAddrPort(local); err != nil {
		return fmt.Errorf("TCP connection %q: %w", text, err)
	}
	if t.Remote, err = netip.ParseAddrPort(remote); err != nil {
		return fmt.Errorf("TCP connection %q: %w", text, err)
	}
	return nil
}

// MemberSockets is what the image of a pod group member tells the group's
// other members of its TCP sockets, so that every member's restore agrees on
// which connections the group keeps.
type MemberSockets struct {
	// Candidates are the connections that the member's restore keeps if
	// another member's image has their other end: the established connections
	// between two IPs of the group's members whose other end is not in the
	// member's own image. A member's IP is not a member, so a candidate's
	// other end can also be something else that has that IP: another container
	// of a member's Pod, or, for a member on the host network, whose IP is its
	// node's, anything on the node.
	Candidates []TCPTuple `json:"candidates,omitempty"`
	// ListenPorts are the ports of the image's listening TCP sockets, which a
	// restore binds as they are.
	ListenPorts []uint16 `json:"listenPorts,omitempty"`
}

// ReadMemberSockets returns what the image in checkpointPath tells the other
// members of the Pod's group. ipMap is the restore's IP map, which has the IPs
// that the group's members had at capture.
func ReadMemberSockets(checkpointPath string, ipMap IPMap) (MemberSockets, error) {
	image, err := decodeFilesImage(checkpointPath)
	if err != nil {
		return MemberSockets{}, err
	}
	sockets := inetSockets(image)
	ends := indexTCPEnds(sockets)
	var member MemberSockets
	for _, socket := range sockets {
		if isTCPSocket(socket) && socket.GetState() == linuxTCPStateListen {
			member.ListenPorts = append(member.ListenPorts, uint16(socket.GetSrcPort()))
		}
		tuple, ok := tcpTupleOf(socket)
		if !ok || len(ends.reciprocal(socket)) != 0 {
			continue
		}
		_, localMoves := ipMap[tuple.src]
		_, remoteMoves := ipMap[tuple.dst]
		if localMoves && remoteMoves {
			member.Candidates = append(member.Candidates, tuple.atCapture())
		}
	}
	slices.Sort(member.ListenPorts)
	member.ListenPorts = slices.Compact(member.ListenPorts)
	return member, nil
}

// KeepPlan is what the restore of a pod group member takes from the group's
// other members. The zero plan is that of a Pod restored on its own, which
// keeps no connection to anything outside its image.
type KeepPlan struct {
	// Connections are the connections of the Pod's image that the restore
	// keeps with their tuples: the candidates of the Pod's MemberSockets whose
	// other end another member restores from its own image. The INET remap
	// plugin moves both addresses of each to the members' new IPs. The agent
	// holds exactly these before CRIU runs, and nsrestore keeps exactly these
	// when it rewrites the image.
	Connections []TCPTuple `json:"connections,omitempty"`
	// AvoidPorts are TCP ports that the restore gives to no connection it
	// rewrites: the ports that the images of the other members on the Pod's
	// node listen on. Such a member binds its port in the same network
	// namespace, and its bind fails if a socket of this restore got there
	// first.
	AvoidPorts []uint16 `json:"avoidPorts,omitempty"`
}

// TCPConnection is an established TCP connection, seen from this Pod's end.
type TCPConnection struct {
	Local, Remote netip.AddrPort
	// KeepAlive reports whether the socket had SO_KEEPALIVE at capture.
	KeepAlive bool
}

// PreservedConnections returns the connections that a restore from
// checkpointPath keeps, as they will be once ipMap, the restore's IP map, has
// moved their addresses. kept are their tuples at capture: see KeepPlan.
func PreservedConnections(checkpointPath string, ipMap IPMap, kept []TCPTuple) ([]TCPConnection, error) {
	image, err := decodeFilesImage(checkpointPath)
	if err != nil {
		return nil, err
	}
	sockets := keptTCPConnections(inetSockets(image), kept)
	connections := make([]TCPConnection, 0, len(sockets))
	for _, socket := range sockets {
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
func rewriteSocketMetadata(image *crit.CriuImage, restoreID uint64, keep KeepPlan) ([]int, bool, error) {
	tcpRewrites, tcpDisconnects, kept, forbiddenPorts := planTCPPortRewrites(image, keep)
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

func planTCPPortRewrites(image *crit.CriuImage, keep KeepPlan) (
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
	for _, port := range keep.AvoidPorts {
		forbiddenPorts[uint32(port)] = struct{}{}
	}

	ends := indexTCPEnds(sockets)
	kept = keptTCPConnections(sockets, keep.Connections)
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

// keptTCPConnections returns the connections of sockets that a restore keeps
// with their tuples: the established connections whose tuples at capture are
// in keep. See KeepPlan.
func keptTCPConnections(sockets []*sk_inet.InetSkEntry, keep []TCPTuple) []*sk_inet.InetSkEntry {
	if len(keep) == 0 {
		return nil
	}
	tuples := make(map[TCPTuple]struct{}, len(keep))
	for _, tuple := range keep {
		tuples[tuple] = struct{}{}
	}
	var kept []*sk_inet.InetSkEntry
	for _, socket := range sockets {
		tuple, ok := tcpTupleOf(socket)
		if _, keeps := tuples[tuple.atCapture()]; ok && keeps {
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

// atCapture returns the tuple as the group's other members know it, without
// its network namespace.
func (t tcpTuple) atCapture() TCPTuple {
	return TCPTuple{
		Local:  netip.AddrPortFrom(t.src, uint16(t.srcPort)),
		Remote: netip.AddrPortFrom(t.dst, uint16(t.dstPort)),
	}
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
