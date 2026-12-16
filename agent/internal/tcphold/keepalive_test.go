// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package tcphold

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"runtime"
	"slices"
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

	err = RestoreKeepalive(t.Context(), cgroupOf(t, os.Getpid()), []criu.TCPConnection{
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
	thread := otherThread(t)
	pids := []int{os.Getpid(), thread}
	failsAtThread := fmt.Sprintf("open a pidfd for %d", thread)

	if err := client.(*net.TCPConn).SetKeepAlive(false); err != nil {
		t.Fatal(err)
	}
	copyErr, err := restoreProcessKeepalive(t.Context(), os.Getpid(), keepaliveConnections([]criu.TCPConnection{had}), map[string]bool{})
	if errors.Is(copyErr, unix.EPERM) {
		t.Skipf("pidfd_getfd is not permitted here: %v", copyErr)
	}
	if err != nil {
		t.Fatal(err)
	}

	// While a connection is missing, the scan goes on to the thread and fails.
	err = restoreKeepalive(t.Context(), pids, keepaliveConnections([]criu.TCPConnection{had, elsewhere}))
	if err == nil || !strings.Contains(err.Error(), failsAtThread) {
		t.Fatalf("restoreKeepalive with a connection missing = %v, want %q", err, failsAtThread)
	}

	// Once this process's connection is the last one, the scan never gets there.
	if err := client.(*net.TCPConn).SetKeepAlive(false); err != nil {
		t.Fatal(err)
	}
	if err := restoreKeepalive(t.Context(), pids, keepaliveConnections([]criu.TCPConnection{had})); err != nil {
		t.Fatalf("restoreKeepalive = %v, want it to stop before the thread", err)
	}
	if got := keepalive(t, client); got != 1 {
		t.Fatalf("client SO_KEEPALIVE = %d, want 1", got)
	}
	// Nor does a process's own scan open it with nothing left to find.
	if copyErr, err := restoreProcessKeepalive(t.Context(), thread, keepaliveSet{}, map[string]bool{}); copyErr != nil || err != nil {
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

	done := make(map[string]bool)
	copyErr, err := restoreProcessKeepalive(t.Context(), os.Getpid(), want, done)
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

// control runs f on the descriptor of c.
func control(t *testing.T, c syscall.Conn, f func(fd int)) {
	t.Helper()
	raw, err := c.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	if err := raw.Control(func(fd uintptr) { f(int(fd)) }); err != nil {
		t.Fatal(err)
	}
}

// setKeepalive turns SO_KEEPALIVE on for c, with 5 seconds of idle time, 2
// seconds between probes and 5 probes when c is a TCP socket.
func setKeepalive(t *testing.T, c syscall.Conn, tcp bool) {
	t.Helper()
	control(t, c, func(fd int) {
		options := [][3]int{{unix.SOL_SOCKET, unix.SO_KEEPALIVE, 1}}
		if tcp {
			options = append(options, [3]int{unix.IPPROTO_TCP, unix.TCP_KEEPIDLE, 5},
				[3]int{unix.IPPROTO_TCP, unix.TCP_KEEPINTVL, 2}, [3]int{unix.IPPROTO_TCP, unix.TCP_KEEPCNT, 5})
		}
		for _, option := range options {
			if err := unix.SetsockoptInt(fd, option[0], option[1], option[2]); err != nil {
				t.Fatal(err)
			}
		}
	})
}

// keepaliveOptions returns SO_KEEPALIVE of c and its TCP keepalive time,
// interval and probe count.
func keepaliveOptions(t *testing.T, c syscall.Conn) [4]int {
	t.Helper()
	var values [4]int
	control(t, c, func(fd int) {
		for i, option := range [][2]int{
			{unix.SOL_SOCKET, unix.SO_KEEPALIVE}, {unix.IPPROTO_TCP, unix.TCP_KEEPIDLE},
			{unix.IPPROTO_TCP, unix.TCP_KEEPINTVL}, {unix.IPPROTO_TCP, unix.TCP_KEEPCNT},
		} {
			value, err := unix.GetsockoptInt(fd, option[0], option[1])
			if err != nil {
				t.Fatal(err)
			}
			values[i] = value
		}
	})
	return values
}

// The scan is of the restore container's cgroup. A process outside it, in the
// same network namespace, is not visited, even when it has a socket with the
// addresses of a connection: on the host network that process can be any
// process of the node.
func TestRestoreKeepaliveVisitsTheProcessesOfTheCgroupAlone(t *testing.T) {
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
	if err := client.(*net.TCPConn).SetKeepAlive(false); err != nil {
		t.Fatal(err)
	}
	had := []criu.TCPConnection{{
		Local:     netip.MustParseAddrPort(client.LocalAddr().String()),
		Remote:    netip.MustParseAddrPort(client.RemoteAddr().String()),
		KeepAlive: true,
	}}

	// This process has the connection's socket, and the cgroup has no process.
	err = RestoreKeepalive(t.Context(), cgroupOf(t), had)
	if err == nil || !strings.HasPrefix(err.Error(), "found 0 of the 1 connections that had SO_KEEPALIVE") {
		t.Fatalf("RestoreKeepalive in a cgroup without this process = %v, want it not to find the connection", err)
	}
	if got := keepalive(t, client); got != 0 {
		t.Fatalf("SO_KEEPALIVE of a socket outside the cgroup = %d, want 0", got)
	}

	if err := RestoreKeepalive(t.Context(), filepath.Join(t.TempDir(), "removed"), had); err == nil {
		t.Fatal("RestoreKeepalive succeeded in a cgroup that is not there")
	}
}

// cgroupOf returns a directory that lists pids as a cgroup lists its
// processes.
func cgroupOf(t *testing.T, pids ...int) string {
	t.Helper()
	cgroup := t.TempDir()
	var procs strings.Builder
	for _, pid := range pids {
		fmt.Fprintln(&procs, pid)
	}
	if err := os.WriteFile(filepath.Join(cgroup, "cgroup.procs"), []byte(procs.String()), 0o600); err != nil {
		t.Fatal(err)
	}
	return cgroup
}

func TestCgroupProcessesListsTheCgroupAndTheCgroupsBelowIt(t *testing.T) {
	cgroup := t.TempDir()
	write := func(path, content string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write(filepath.Join(cgroup, "cgroup.procs"), "101\n102\n")
	// A process of another PID namespace reads as 0.
	write(filepath.Join(cgroup, "child", "cgroup.procs"), "0\n201\n")
	write(filepath.Join(cgroup, "child", "grandchild", "cgroup.procs"), "")
	write(filepath.Join(cgroup, "memory.max"), "max\n")

	pids, err := cgroupProcesses(t.Context(), cgroup)
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(pids)
	if !slices.Equal(pids, []int{101, 102, 201}) {
		t.Errorf("the cgroup's processes are %v, want 101, 102 and 201", pids)
	}
	if _, err := cgroupProcesses(t.Context(), filepath.Join(cgroup, "removed")); err == nil {
		t.Error("listed the processes of a cgroup that is not there")
	}
}

func connection(local, remote string) criu.TCPConnection {
	return criu.TCPConnection{Local: netip.MustParseAddrPort(local), Remote: netip.MustParseAddrPort(remote)}
}

func TestCancelledKeepaliveScanStopsAtEachLevel(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	pending := keepaliveConnections([]criu.TCPConnection{connection("10.0.0.1:30000", "10.0.0.2:9000")})
	if _, err := cgroupProcesses(ctx, t.TempDir()); !errors.Is(err, context.Canceled) {
		t.Fatalf("cgroup walk = %v, want cancellation", err)
	}
	if err := restoreKeepalive(ctx, []int{0}, pending); !errors.Is(err, context.Canceled) {
		t.Fatalf("process scan = %v, want cancellation", err)
	}
	if _, err := restoreProcessKeepalive(ctx, os.Getpid(), pending, map[string]bool{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("FD scan = %v, want cancellation", err)
	}
}
