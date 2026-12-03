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

// A capture turns the keepalive of the sockets of its source container off,
// in the processes of the container's cgroup, and back on, without touching
// the socket's keepalive times or a socket of another cgroup.
func TestSuspendKeepaliveOfTheProcessesOfACgroup(t *testing.T) {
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
	defer listener.Close()
	holder := exec.Command(os.Args[0])
	holder.Env = append(os.Environ(), holderEnv+"="+listener.Addr().String())
	holder.Stderr = os.Stderr
	questions, err := holder.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	output, err := holder.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := holder.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		questions.Close()
		_ = holder.Wait()
	})
	answers := bufio.NewScanner(output)
	answer := func() string {
		t.Helper()
		if !answers.Scan() {
			t.Fatalf("the holder gave no answer: %v", answers.Err())
		}
		return answers.Text()
	}
	options := func() string {
		t.Helper()
		if _, err := fmt.Fprintln(questions); err != nil {
			t.Fatal(err)
		}
		return answer()
	}
	holderAddr := netip.MustParseAddrPort(answer())
	// The other end of the holder's connection is this process's, in another
	// cgroup, and has keepalive too.
	server, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	setKeepalive(t, server.(*net.TCPConn), true)
	if err := os.WriteFile(filepath.Join(cgroup, "cgroup.procs"), []byte(strconv.Itoa(holder.Process.Pid)), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := options(); got != "1 5 2 5" {
		t.Fatalf("the holder's SO_KEEPALIVE, time, interval and probes are %q before, want 1 5 2 5", got)
	}

	suspended, err := SuspendKeepalive(cgroup)
	if err != nil {
		t.Fatal(err)
	}
	want := criu.TCPConnection{Local: holderAddr, Remote: netip.MustParseAddrPort(listener.Addr().String()), KeepAlive: true}
	sockets := suspended.Sockets()
	if len(sockets) != 1 {
		t.Fatalf("turned keepalive off on %v, want the holder's socket alone", sockets)
	}
	for _, got := range sockets {
		if got != want {
			t.Errorf("turned keepalive off on %v, want %v", got, want)
		}
	}
	if got := options(); got != "0 5 2 5" {
		t.Errorf("the holder's SO_KEEPALIVE, time, interval and probes are %q under the hold, want 0 5 2 5", got)
	}
	if got := keepaliveOptions(t, server.(*net.TCPConn)); got != [4]int{1, 5, 2, 5} {
		t.Errorf("the keepalive options of a socket of another cgroup are %v, want 1 5 2 5", got)
	}

	resumed, err := suspended.Resume()
	if err != nil {
		t.Fatal(err)
	}
	if resumed != 1 {
		t.Errorf("turned keepalive back on on %d sockets, want 1", resumed)
	}
	if got := options(); got != "1 5 2 5" {
		t.Errorf("the holder's SO_KEEPALIVE, time, interval and probes are %q after, want 1 5 2 5", got)
	}
}
