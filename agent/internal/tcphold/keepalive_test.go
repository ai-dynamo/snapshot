// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package tcphold

import (
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/agent/internal/criu"
)

func TestKeepaliveSetMatchesTheConnectionsThatHadKeepalive(t *testing.T) {
	had := connection("10.1.4.21:40000", "10.1.4.22:6001")
	had.KeepAlive = true
	set := keepaliveConnections([]criu.TCPConnection{had, connection("10.1.4.21:40001", "10.1.4.22:6001")})

	v4 := func(a [4]byte, port int) unix.Sockaddr { return &unix.SockaddrInet4{Addr: a, Port: port} }
	mapped := func(a [4]byte, port int) unix.Sockaddr {
		return &unix.SockaddrInet6{Addr: [16]byte{10: 0xff, 11: 0xff, 12: a[0], 13: a[1], 14: a[2], 15: a[3]}, Port: port}
	}
	local, remote := [4]byte{10, 1, 4, 21}, [4]byte{10, 1, 4, 22}
	for _, tc := range []struct {
		name          string
		local, remote unix.Sockaddr
		want          bool
	}{
		{"the connection", v4(local, 40000), v4(remote, 6001), true},
		{"the connection on an IPv6 socket", mapped(local, 40000), mapped(remote, 6001), true},
		{"its other end", v4(remote, 6001), v4(local, 40000), false},
		{"a connection without keepalive", v4(local, 40001), v4(remote, 6001), false},
		{"a Unix socket", &unix.SockaddrUnix{Name: "/run/sock"}, &unix.SockaddrUnix{}, false},
	} {
		if _, _, got := set.matchAddresses(tc.local, tc.remote); got != tc.want {
			t.Errorf("%s: match = %t, want %t", tc.name, got, tc.want)
		}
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

	err = RestoreKeepalive(cgroupOf(t, os.Getpid()), []criu.TCPConnection{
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
	copyErr, err := restoreProcessKeepalive(os.Getpid(), keepaliveConnections([]criu.TCPConnection{had}), map[string]bool{})
	if errors.Is(copyErr, unix.EPERM) {
		t.Skipf("pidfd_getfd is not permitted here: %v", copyErr)
	}
	if err != nil {
		t.Fatal(err)
	}

	// While a connection is missing, the scan goes on to the thread and fails.
	err = restoreKeepalive(pids, keepaliveConnections([]criu.TCPConnection{had, elsewhere}))
	if err == nil || !strings.Contains(err.Error(), failsAtThread) {
		t.Fatalf("restoreKeepalive with a connection missing = %v, want %q", err, failsAtThread)
	}

	// Once this process's connection is the last one, the scan never gets there.
	if err := client.(*net.TCPConn).SetKeepAlive(false); err != nil {
		t.Fatal(err)
	}
	if err := restoreKeepalive(pids, keepaliveConnections([]criu.TCPConnection{had})); err != nil {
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

func TestIsTCP(t *testing.T) {
	for _, tc := range []struct {
		name        string
		domain, typ int
		want        bool
	}{
		{"a TCP socket", unix.AF_INET, unix.SOCK_STREAM, true},
		{"a UDP socket", unix.AF_INET, unix.SOCK_DGRAM, false},
		{"a Unix stream socket", unix.AF_UNIX, unix.SOCK_STREAM, false},
	} {
		fd, err := unix.Socket(tc.domain, tc.typ|unix.SOCK_CLOEXEC, 0)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if got := isTCP(fd); got != tc.want {
			t.Errorf("%s: isTCP = %t, want %t", tc.name, got, tc.want)
		}
		_ = unix.Close(fd)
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

func TestRestoreKeepaliveReportsAConnectionItCannotFind(t *testing.T) {
	missing := criu.TCPConnection{
		Local:     netip.MustParseAddrPort("10.1.4.21:40000"),
		Remote:    netip.MustParseAddrPort("10.1.4.22:6001"),
		KeepAlive: true,
	}
	err := RestoreKeepalive(cgroupOf(t, os.Getpid()), []criu.TCPConnection{missing})
	if err == nil {
		t.Fatal("RestoreKeepalive succeeded, want an error for a connection no process holds")
	}
	// Sockets it could not copy, if any, follow.
	const want = "found 0 of the 1 connections that had SO_KEEPALIVE, and not 10.1.4.21:40000 to 10.1.4.22:6001"
	if !strings.HasPrefix(err.Error(), want) || strings.Contains(err.Error(), "%!") {
		t.Fatalf("RestoreKeepalive = %q, want %q", err, want)
	}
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
	err = RestoreKeepalive(cgroupOf(t), had)
	if err == nil || !strings.HasPrefix(err.Error(), "found 0 of the 1 connections that had SO_KEEPALIVE") {
		t.Fatalf("RestoreKeepalive in a cgroup without this process = %v, want it not to find the connection", err)
	}
	if got := keepalive(t, client); got != 0 {
		t.Fatalf("SO_KEEPALIVE of a socket outside the cgroup = %d, want 0", got)
	}

	if err := RestoreKeepalive(filepath.Join(t.TempDir(), "removed"), had); err == nil {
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

	pids, err := cgroupProcesses(cgroup)
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(pids)
	if !slices.Equal(pids, []int{101, 102, 201}) {
		t.Errorf("the cgroup's processes are %v, want 101, 102 and 201", pids)
	}
	if _, err := cgroupProcesses(filepath.Join(cgroup, "removed")); err == nil {
		t.Error("listed the processes of a cgroup that is not there")
	}
}

func TestKeepaliveNotFoundNamesTheMissingConnections(t *testing.T) {
	const found = "found 1 of the 3 connections that had SO_KEEPALIVE, and not "
	// toPeer is the connection from local port to the peer, which had
	// keepalive at capture.
	toPeer := func(port int) criu.TCPConnection {
		c := connection("10.1.4.21:"+strconv.Itoa(port), "10.1.4.22:6001")
		c.KeepAlive = true
		return c
	}
	two := []criu.TCPConnection{toPeer(40001), toPeer(40000)}
	var ten []criu.TCPConnection
	for port := 40000; port < 40010; port++ {
		ten = append(ten, toPeer(port))
	}
	copyErr := fmt.Errorf("copy fd 7 of 1234: %w", unix.EPERM)
	for _, tc := range []struct {
		name     string
		expected int
		missing  []criu.TCPConnection
		copyErrs []error
		want     string
	}{
		{
			name:     "every socket was copied",
			expected: 3,
			missing:  two,
			want:     found + "10.1.4.21:40000 to 10.1.4.22:6001, 10.1.4.21:40001 to 10.1.4.22:6001",
		},
		{
			name:     "a socket could not be copied",
			expected: 3,
			missing:  two,
			copyErrs: []error{copyErr},
			want: found + "10.1.4.21:40000 to 10.1.4.22:6001, 10.1.4.21:40001 to 10.1.4.22:6001, " +
				"perhaps among the sockets it could not copy: copy fd 7 of 1234: operation not permitted",
		},
		{
			name:     "more are missing than it names",
			expected: 10,
			missing:  ten,
			want: "found 0 of the 10 connections that had SO_KEEPALIVE, and not " +
				"10.1.4.21:40000 to 10.1.4.22:6001, 10.1.4.21:40001 to 10.1.4.22:6001, " +
				"10.1.4.21:40002 to 10.1.4.22:6001, 10.1.4.21:40003 to 10.1.4.22:6001, " +
				"10.1.4.21:40004 to 10.1.4.22:6001, 10.1.4.21:40005 to 10.1.4.22:6001, " +
				"10.1.4.21:40006 to 10.1.4.22:6001, 10.1.4.21:40007 to 10.1.4.22:6001 and 2 more",
		},
	} {
		err := keepaliveNotFound(tc.expected, keepaliveConnections(tc.missing), tc.copyErrs)
		if err.Error() != tc.want {
			t.Errorf("%s: %q, want %q", tc.name, err, tc.want)
		}
		for _, copyErr := range tc.copyErrs {
			if !errors.Is(err, copyErr) {
				t.Errorf("%s: %v does not wrap %v", tc.name, err, copyErr)
			}
		}
	}
}

func connection(local, remote string) criu.TCPConnection {
	return criu.TCPConnection{Local: netip.MustParseAddrPort(local), Remote: netip.MustParseAddrPort(remote)}
}
