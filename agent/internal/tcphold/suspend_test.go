// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package tcphold

import (
	"errors"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"syscall"
	"testing"

	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/agent/internal/criu"
)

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
