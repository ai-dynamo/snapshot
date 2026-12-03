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

// holderEnv tells the test binary to be a process of a source container: it
// connects to the address in the variable, with keepalive on, and answers
// each line on its standard input with the keepalive options of its socket,
// until the input ends.
const holderEnv = "SNAPSHOT_TCPHOLD_TEST_HOLDER"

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
	fmt.Println(conn.LocalAddr())
	lines := bufio.NewScanner(os.Stdin)
	for lines.Scan() {
		options := keepaliveOptions(t, conn.(*net.TCPConn))
		fmt.Println(options[0], options[1], options[2], options[3])
	}
	return 0
}

// holder is a process of a container: it is in a cgroup of its own, below the
// test's, and has one connection, with keepalive on, to a socket of the test
// process, which is in another cgroup and in the same network namespace.
type holder struct {
	cgroup string
	// connection is the holder's connection, as its end has it.
	connection criu.TCPConnection
	// server is the test process's end of the connection.
	server *net.TCPConn
	// options returns the SO_KEEPALIVE, keepalive time, interval and probe
	// count of the holder's socket.
	options func() string
}

func startHolder(t *testing.T) *holder {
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
	if got := h.options(); got != "1 5 2 5" {
		t.Fatalf("the holder's SO_KEEPALIVE, time, interval and probes are %q before, want 1 5 2 5", got)
	}
	return h
}

// A capture turns the keepalive of the sockets of its source container off,
// in the processes of the container's cgroup, and back on, without touching
// the socket's keepalive times or a socket of another cgroup.
func TestSuspendKeepaliveOfTheProcessesOfACgroup(t *testing.T) {
	h := startHolder(t)
	// The other end of the holder's connection has keepalive too.
	setKeepalive(t, h.server, true)

	suspended, err := SuspendKeepalive(h.cgroup)
	if err != nil {
		t.Fatal(err)
	}
	sockets := suspended.Sockets()
	if len(sockets) != 1 {
		t.Fatalf("turned keepalive off on %v, want the holder's socket alone", sockets)
	}
	for _, got := range sockets {
		if got != h.connection {
			t.Errorf("turned keepalive off on %v, want %v", got, h.connection)
		}
	}
	if got := h.options(); got != "0 5 2 5" {
		t.Errorf("the holder's SO_KEEPALIVE, time, interval and probes are %q under the hold, want 0 5 2 5", got)
	}
	if got := keepaliveOptions(t, h.server); got != [4]int{1, 5, 2, 5} {
		t.Errorf("the keepalive options of a socket of another cgroup are %v, want 1 5 2 5", got)
	}

	resumed, err := suspended.Resume()
	if err != nil {
		t.Fatal(err)
	}
	if resumed != 1 {
		t.Errorf("turned keepalive back on on %d sockets, want 1", resumed)
	}
	if got := h.options(); got != "1 5 2 5" {
		t.Errorf("the holder's SO_KEEPALIVE, time, interval and probes are %q after, want 1 5 2 5", got)
	}
}

// A restore turns the keepalive of its restored sockets back on in the
// processes of the restore container's cgroup. It does not visit a process of
// another cgroup in the same network namespace, which on the host network is
// any process of the node, even for a connection that the process has.
func TestRestoreKeepaliveOfTheProcessesOfACgroup(t *testing.T) {
	h := startHolder(t)
	// As CRIU restores a kept connection: without keepalive.
	if _, err := SuspendKeepalive(h.cgroup); err != nil {
		t.Fatal(err)
	}
	if got := h.options(); got != "0 5 2 5" {
		t.Fatalf("the holder's SO_KEEPALIVE, time, interval and probes are %q as restored, want 0 5 2 5", got)
	}
	// The connection's other end, of a process outside the cgroup.
	if err := h.server.SetKeepAlive(false); err != nil {
		t.Fatal(err)
	}
	outside := criu.TCPConnection{Local: h.connection.Remote, Remote: h.connection.Local, KeepAlive: true}

	err := RestoreKeepalive(h.cgroup, []criu.TCPConnection{h.connection, outside})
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
