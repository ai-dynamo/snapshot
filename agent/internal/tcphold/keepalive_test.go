// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package tcphold

import (
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"runtime"
	"strings"
	"syscall"
	"testing"

	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/agent/internal/criu"
)

// A dual-stack socket holds the addresses of an IPv4 connection as
// IPv4-mapped IPv6 addresses.
func TestKeepaliveSetMatchesAConnectionOnADualStackSocket(t *testing.T) {
	had := connection("10.1.4.21:40000", "10.1.4.22:6001")
	had.KeepAlive = true
	set := keepaliveConnections([]criu.TCPConnection{had})

	mapped := func(a [4]byte, port int) unix.Sockaddr {
		return &unix.SockaddrInet6{Addr: [16]byte{10: 0xff, 11: 0xff, 12: a[0], 13: a[1], 14: a[2], 15: a[3]}, Port: port}
	}
	if _, _, ok := set.matchAddresses(mapped([4]byte{10, 1, 4, 21}, 40000), mapped([4]byte{10, 1, 4, 22}, 6001)); !ok {
		t.Error("the connection on a dual-stack socket does not match")
	}
}

func TestRestoreKeepaliveSetsTheOptionOnTheMatchingSocket(t *testing.T) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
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
	for _, c := range []net.Conn{client, server} {
		if err := c.(*net.TCPConn).SetKeepAlive(false); err != nil {
			t.Fatal(err)
		}
	}
	local := netip.MustParseAddrPort(client.LocalAddr().String())
	remote := netip.MustParseAddrPort(client.RemoteAddr().String())

	err = RestoreKeepalive(os.Getpid(), []criu.TCPConnection{
		{Local: local, Remote: remote, KeepAlive: true},
		{Local: remote, Remote: local, KeepAlive: false},
	})
	if errors.Is(err, unix.EPERM) {
		t.Skipf("pidfd_getfd is not permitted here: %v", err)
	}
	if err != nil {
		t.Fatal(err)
	}
	if got := keepalive(t, client); got != 1 {
		t.Fatalf("client SO_KEEPALIVE = %d, want 1", got)
	}
	if got := keepalive(t, server); got != 0 {
		t.Fatalf("server SO_KEEPALIVE = %d, want 0: it did not have keepalive at capture", got)
	}
}

// A process that the scan visits after the last connection has its keepalive
// back could only fail the restore. A thread that is not the process's main
// thread stands in for a process that fails the scan: /proc lists the
// process's sockets under the thread's ID, and no pidfd opens for it.
func TestRestoreKeepaliveStopsOnceEveryConnectionHasItsKeepalive(t *testing.T) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	client, err := net.Dial("tcp4", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	had := criu.TCPConnection{
		Local:     netip.MustParseAddrPort(client.LocalAddr().String()),
		Remote:    netip.MustParseAddrPort(client.RemoteAddr().String()),
		KeepAlive: true,
	}
	elsewhere := criu.TCPConnection{
		Local:     netip.MustParseAddrPort("10.1.4.21:40000"),
		Remote:    netip.MustParseAddrPort("10.1.4.22:6001"),
		KeepAlive: true,
	}
	namespace, err := os.Readlink("/proc/self/ns/net")
	if err != nil {
		t.Fatal(err)
	}
	thread := otherThread(t)
	pids := []int{os.Getpid(), thread}
	failsAtThread := fmt.Sprintf("open a pidfd for %d", thread)

	if err := client.(*net.TCPConn).SetKeepAlive(false); err != nil {
		t.Fatal(err)
	}
	copyErr, err := restoreProcessKeepalive(os.Getpid(), keepaliveConnections([]criu.TCPConnection{had}), map[string]bool{})
	if errors.Is(copyErr, unix.EPERM) {
		t.Skipf("pidfd_getfd is not permitted here: %v", copyErr)
	}
	if err != nil {
		t.Fatal(err)
	}

	// While a connection is missing, the scan goes on to the thread and fails.
	err = restoreKeepalive(pids, namespace, keepaliveConnections([]criu.TCPConnection{had, elsewhere}))
	if err == nil || !strings.Contains(err.Error(), failsAtThread) {
		t.Fatalf("restoreKeepalive with a connection missing = %v, want %q", err, failsAtThread)
	}

	// Once this process's connection is the last one, the scan never gets there.
	if err := client.(*net.TCPConn).SetKeepAlive(false); err != nil {
		t.Fatal(err)
	}
	if err := restoreKeepalive(pids, namespace, keepaliveConnections([]criu.TCPConnection{had})); err != nil {
		t.Fatalf("restoreKeepalive = %v, want it to stop before the thread", err)
	}
	if got := keepalive(t, client); got != 1 {
		t.Fatalf("client SO_KEEPALIVE = %d, want 1", got)
	}
	// Nor does a process's own scan open it with nothing left to find.
	if copyErr, err := restoreProcessKeepalive(thread, keepaliveSet{}, map[string]bool{}); copyErr != nil || err != nil {
		t.Fatalf("restoreProcessKeepalive with no connection missing = %v, %v, want it to open nothing", copyErr, err)
	}
}

// otherThread returns the ID of a thread of this process that is not its main
// thread, and that lives until the test ends.
func otherThread(t *testing.T) int {
	t.Helper()
	ids, stop := make(chan int), make(chan struct{})
	t.Cleanup(func() { close(stop) })
	// Of two threads, at most one is the main thread.
	for range 2 {
		go func() {
			runtime.LockOSThread()
			ids <- unix.Gettid()
			<-stop
		}()
	}
	first, second := <-ids, <-ids
	if first != os.Getpid() {
		return first
	}
	return second
}

func TestRestoreKeepaliveLeavesAUDPSocketWithTheSameAddresses(t *testing.T) {
	server, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	client, err := net.DialUDP("udp4", nil, server.LocalAddr().(*net.UDPAddr))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	want := keepaliveConnections([]criu.TCPConnection{{
		Local:     netip.MustParseAddrPort(client.LocalAddr().String()),
		Remote:    netip.MustParseAddrPort(client.RemoteAddr().String()),
		KeepAlive: true,
	}})

	// This process alone: RestoreKeepalive also visits the other processes in
	// its network namespace, whose sockets a test may not copy.
	done := make(map[string]bool)
	copyErr, err := restoreProcessKeepalive(os.Getpid(), want, done)
	if err != nil {
		t.Fatal(err)
	}
	if errors.Is(copyErr, unix.EPERM) {
		t.Skipf("pidfd_getfd is not permitted here: %v", copyErr)
	}
	if len(done) != 0 {
		t.Fatalf("set SO_KEEPALIVE on %v, want no socket: the connected one is UDP", done)
	}
	if got := keepalive(t, client); got != 0 {
		t.Fatalf("UDP socket SO_KEEPALIVE = %d, want 0", got)
	}
}

func keepalive(t *testing.T, c net.Conn) int {
	t.Helper()
	raw, err := c.(syscall.Conn).SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var value int
	var getErr error
	if err := raw.Control(func(fd uintptr) {
		value, getErr = unix.GetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_KEEPALIVE)
	}); err != nil {
		t.Fatal(err)
	}
	if getErr != nil {
		t.Fatal(getErr)
	}
	return value
}

func connection(local, remote string) criu.TCPConnection {
	return criu.TCPConnection{Local: netip.MustParseAddrPort(local), Remote: netip.MustParseAddrPort(remote)}
}
