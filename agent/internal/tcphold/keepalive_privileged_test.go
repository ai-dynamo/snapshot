// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package tcphold

import (
	"bufio"
	"fmt"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/ai-dynamo/snapshot/agent/internal/criu"
)

// holderEnv tells the test binary to be a process of a container: it connects
// to the address in the variable, with keepalive times, and answers each line
// on its standard input with the keepalive options of its socket, until the
// input ends. Its socket has SO_KEEPALIVE unless holderOffEnv is set.
const (
	holderEnv    = "SNAPSHOT_TCPHOLD_TEST_HOLDER"
	holderOffEnv = "SNAPSHOT_TCPHOLD_TEST_HOLDER_KEEPALIVE_OFF"
)

func TestMain(m *testing.M) {
	if address := os.Getenv(holderEnv); address != "" {
		os.Exit(holdConnection(address))
	}
	os.Exit(m.Run())
}

func holdConnection(address string) int {
	// A failure of a helper ends this process, which the test sees as an
	// answer that does not come.
	t := &testing.T{}
	conn, err := net.Dial("tcp4", address)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer conn.Close()
	setKeepalive(t, conn.(*net.TCPConn), true)
	if os.Getenv(holderOffEnv) != "" {
		if err := conn.(*net.TCPConn).SetKeepAlive(false); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
	}
	fmt.Println(conn.LocalAddr())
	lines := bufio.NewScanner(os.Stdin)
	for lines.Scan() {
		options := keepaliveOptions(t, conn.(*net.TCPConn))
		fmt.Println(options[0], options[1], options[2], options[3])
	}
	return 0
}

// holder is a process of a container: it is in a cgroup of its own, below the
// test's, and has one connection, with keepalive times of 5 seconds, 2 seconds
// and 5 probes, to a socket of the test process, which is in another cgroup
// and in the same network namespace.
type holder struct {
	pid    int
	cgroup string
	// connection is the holder's connection, as its end has it.
	connection criu.TCPConnection
	// server is the test process's end of the connection.
	server *net.TCPConn
	// options returns the SO_KEEPALIVE, keepalive time, interval and probe
	// count of the holder's socket.
	options func() string
}

// startHolder starts a holder whose socket has SO_KEEPALIVE when keepalive is
// set.
func startHolder(t *testing.T, keepalive bool) *holder {
	t.Helper()
	if os.Getenv("SNAPSHOT_PRIVILEGED_TESTS") != "1" {
		t.Skip("set SNAPSHOT_PRIVILEGED_TESTS=1 in a privileged Linux environment")
	}
	membership, err := os.ReadFile("/proc/self/cgroup")
	if err != nil {
		t.Fatal(err)
	}
	own, unified := strings.CutPrefix(strings.TrimSpace(string(membership)), "0::")
	if !unified {
		t.Fatalf("the test process is in the cgroups %q, want one cgroup v2", membership)
	}
	cgroup, err := os.MkdirTemp(filepath.Join("/sys/fs/cgroup", own), "tcphold-test-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.Remove(cgroup); err != nil {
			t.Errorf("remove the test cgroup: %v", err)
		}
	})

	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	process := exec.Command(os.Args[0])
	process.Env = append(os.Environ(), holderEnv+"="+listener.Addr().String())
	if !keepalive {
		process.Env = append(process.Env, holderOffEnv+"=1")
	}
	process.Stderr = os.Stderr
	questions, err := process.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	output, err := process.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := process.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		questions.Close()
		_ = process.Wait()
	})
	answers := bufio.NewScanner(output)
	answer := func() string {
		t.Helper()
		if !answers.Scan() {
			t.Fatalf("the holder gave no answer: %v", answers.Err())
		}
		return answers.Text()
	}
	holderAddr := netip.MustParseAddrPort(answer())
	server, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { server.Close() })
	if err := os.WriteFile(filepath.Join(cgroup, "cgroup.procs"), []byte(strconv.Itoa(process.Process.Pid)), 0o600); err != nil {
		t.Fatal(err)
	}
	h := &holder{
		pid:        process.Process.Pid,
		cgroup:     cgroup,
		connection: criu.TCPConnection{Local: holderAddr, Remote: netip.MustParseAddrPort(listener.Addr().String()), KeepAlive: true},
		server:     server.(*net.TCPConn),
		options: func() string {
			t.Helper()
			if _, err := fmt.Fprintln(questions); err != nil {
				t.Fatal(err)
			}
			return answer()
		},
	}
	want := "1 5 2 5"
	if !keepalive {
		want = "0 5 2 5"
	}
	if got := h.options(); got != want {
		t.Fatalf("the holder's SO_KEEPALIVE, time, interval and probes are %q before, want %s", got, want)
	}
	return h
}

// A restore turns the keepalive of its restored sockets back on in the
// processes of the restore container's cgroup. It does not visit a process of
// another cgroup in the same network namespace, which on the host network is
// any process of the node, even for a connection that the process has.
func TestRestoreKeepaliveOfTheProcessesOfACgroup(t *testing.T) {
	// As CRIU restores a kept connection: without SO_KEEPALIVE, with its times.
	h := startHolder(t, false)
	// The connection's other end, of a process outside the cgroup.
	if err := h.server.SetKeepAlive(false); err != nil {
		t.Fatal(err)
	}
	outside := criu.TCPConnection{Local: h.connection.Remote, Remote: h.connection.Local, KeepAlive: true}

	err := RestoreKeepalive(t.Context(), h.cgroup, []criu.TCPConnection{h.connection, outside})
	want := fmt.Sprintf("found 1 of the 2 connections that had SO_KEEPALIVE, and not %s to %s", outside.Local, outside.Remote)
	if err == nil || err.Error() != want {
		t.Errorf("RestoreKeepalive with a connection of a process outside the cgroup = %v, want %q", err, want)
	}
	if got := h.options(); got != "1 5 2 5" {
		t.Errorf("the holder's SO_KEEPALIVE, time, interval and probes are %q after, want 1 5 2 5", got)
	}
	if got := keepaliveOptions(t, h.server)[0]; got != 0 {
		t.Errorf("SO_KEEPALIVE of a socket of another cgroup is %d, want 0", got)
	}
}
