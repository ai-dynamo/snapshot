// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package tcphold

import (
	"errors"
	"net"
	"net/netip"
	"os"
	"slices"
	"strconv"
	"syscall"
	"testing"

	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/agent/internal/criu"
)

// inode returns the inode of the socket of c, as its link in /proc names it.
func inode(t *testing.T, c syscall.Conn) uint32 {
	t.Helper()
	var stat unix.Stat_t
	control(t, c, func(fd int) {
		if err := unix.Fstat(fd, &stat); err != nil {
			t.Fatal(err)
		}
	})
	return uint32(stat.Ino)
}

func TestSuspendKeepaliveTurnsItOffOnlyOnConnectedTCPSocketsThatHaveIt(t *testing.T) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	// A connection whose one end has keepalive, and whose other end has not.
	client, err := net.Dial("tcp4", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	server, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	setKeepalive(t, client.(*net.TCPConn), true)
	if err := server.(*net.TCPConn).SetKeepAlive(false); err != nil {
		t.Fatal(err)
	}
	// A second descriptor of the client's socket, as a process that shares
	// the socket has.
	shared, err := client.(*net.TCPConn).File()
	if err != nil {
		t.Fatal(err)
	}
	defer shared.Close()
	// Sockets with SO_KEEPALIVE that send no probe: one that listens, and a
	// connected UDP socket.
	setKeepalive(t, listener.(*net.TCPListener), true)
	udpServer, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer udpServer.Close()
	udp, err := net.DialUDP("udp4", nil, udpServer.LocalAddr().(*net.UDPAddr))
	if err != nil {
		t.Fatal(err)
	}
	defer udp.Close()
	setKeepalive(t, udp, false)

	// This process alone: SuspendKeepalive visits the processes of a cgroup,
	// whose sockets a test may not copy.
	suspended := &SuspendedKeepalive{sockets: make(map[uint32]criu.TCPConnection)}
	err = suspended.suspend([]int{os.Getpid(), os.Getpid()})
	if errors.Is(err, unix.EPERM) {
		t.Skipf("pidfd_getfd is not permitted here: %v", err)
	}
	if err != nil {
		t.Fatal(err)
	}

	want := map[uint32]criu.TCPConnection{inode(t, client.(*net.TCPConn)): {
		Local:     netip.MustParseAddrPort(client.LocalAddr().String()),
		Remote:    netip.MustParseAddrPort(client.RemoteAddr().String()),
		KeepAlive: true,
	}}
	if got := suspended.Sockets(); len(got) != 1 || got[inode(t, client.(*net.TCPConn))] != want[inode(t, client.(*net.TCPConn))] {
		t.Errorf("turned keepalive off on %v, want %v", got, want)
	}
	// Only SO_KEEPALIVE changed: the socket keeps its times and its count.
	if got := keepaliveOptions(t, client.(*net.TCPConn)); got != [4]int{0, 5, 2, 5} {
		t.Errorf("the client's SO_KEEPALIVE, time, interval and probes are %v, want 0 5 2 5", got)
	}
	if got := keepalive(t, server); got != 0 {
		t.Errorf("the server's SO_KEEPALIVE = %d, want 0 as before", got)
	}
	if got := keepaliveOptions(t, listener.(*net.TCPListener))[0]; got != 1 {
		t.Errorf("the listening socket's SO_KEEPALIVE = %d, want 1: it sends no probe", got)
	}
	if got := keepalive(t, udp); got != 1 {
		t.Errorf("the UDP socket's SO_KEEPALIVE = %d, want 1: it is not TCP", got)
	}

	// The server's end gets keepalive meanwhile, as a process that runs on
	// can give it. Resume leaves it alone.
	resumed, err := suspended.resume([]int{os.Getpid(), os.Getpid()})
	if err != nil {
		t.Fatal(err)
	}
	if resumed != 1 {
		t.Errorf("turned keepalive back on on %d sockets, want 1", resumed)
	}
	if got := keepaliveOptions(t, client.(*net.TCPConn)); got != [4]int{1, 5, 2, 5} {
		t.Errorf("the client's SO_KEEPALIVE, time, interval and probes are %v, want 1 5 2 5", got)
	}
	if got := keepalive(t, server); got != 0 {
		t.Errorf("the server's SO_KEEPALIVE = %d, want 0: it never had keepalive", got)
	}
}

func TestVisitSocketsVisitsASharedSocketOnce(t *testing.T) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	// Two more descriptors of the listener's socket.
	for range 2 {
		shared, err := listener.(*net.TCPListener).File()
		if err != nil {
			t.Fatal(err)
		}
		defer shared.Close()
	}
	link, err := socketLink(inode(t, listener.(*net.TCPListener)))
	if err != nil {
		t.Fatal(err)
	}

	done := make(map[string]bool)
	var visited []string
	// The second visit stands for a second process with the same sockets.
	for range 2 {
		copyErr, err := visitSockets(os.Getpid(), done, nil, func(link string, _ int) (bool, error) {
			visited = append(visited, link)
			return true, nil
		})
		if errors.Is(copyErr, unix.EPERM) {
			t.Skipf("pidfd_getfd is not permitted here: %v", copyErr)
		}
		if err != nil || copyErr != nil {
			t.Fatal(err, copyErr)
		}
	}
	if count := len(slices.DeleteFunc(visited, func(l string) bool { return l != link })); count != 1 {
		t.Errorf("visited the socket %s %d times, want once", link, count)
	}
}

// socketLink is the link in /proc of the socket with inode.
func socketLink(inode uint32) (string, error) {
	link := "socket:[" + strconv.FormatUint(uint64(inode), 10) + "]"
	if got, err := socketInode(link); err != nil || got != inode {
		return "", errors.New("socketInode does not read " + link)
	}
	return link, nil
}

func TestSocketInode(t *testing.T) {
	if inode, err := socketInode("socket:[4242]"); err != nil || inode != 4242 {
		t.Errorf("socketInode = %d, %v, want 4242", inode, err)
	}
	for _, link := range []string{"socket:[]", "socket:[4242", "pipe:[4242]", "socket:[-1]", "socket:[4294967296]", "/dev/null"} {
		if _, err := socketInode(link); err == nil {
			t.Errorf("socketInode(%q) succeeded, want an error", link)
		}
	}
}
