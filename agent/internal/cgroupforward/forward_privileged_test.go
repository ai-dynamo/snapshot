// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package cgroupforward

import (
	"errors"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/cilium/ebpf"
	"github.com/cilium/ebpf/link"
)

// These tests attach programs to cgroups that they make below the cgroup of the
// test process. A socket belongs to the cgroup of the task that created it, so
// a test moves itself into a cgroup to create a socket there.
//
// An IP at capture is one of TEST-NET-1, 192.0.2.0/24, which no host has, and
// an IP now is one of 127.0.0.0/8, which loopback has.

func TestForwardBindsAndConnectsOfItsCgroupOnly(t *testing.T) {
	requirePrivileges(t)
	cgroup, other := testCgroup(t), testCgroup(t)
	peer, err := net.Listen("tcp4", "127.0.0.3:0")
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	port := strconv.Itoa(peer.Addr().(*net.TCPAddr).Port)
	left, err := Install(cgroup, map[netip.Addr]netip.Addr{
		addr("192.0.2.1"): addr("127.0.0.2"),
		addr("192.0.2.3"): addr("127.0.0.3"),
		// A Pod has 127.0.0.2 now, so a bind or connect to it means that Pod.
		addr("127.0.0.2"): addr("127.0.0.5"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(left, []netip.Addr{addr("127.0.0.2")}) {
		t.Errorf("left = %v, want [127.0.0.2]", left)
	}

	t.Run("a bind to the Pod's IP at capture binds its IP now", func(t *testing.T) {
		// Listen reads the bound address back with getsockname().
		if got := listen(t, cgroup, "192.0.2.1:0"); got != addr("127.0.0.2") {
			t.Errorf("bound %s, want 127.0.0.2", got)
		}
	})
	t.Run("a bind to an IP a Pod has now keeps it", func(t *testing.T) {
		if got := listen(t, cgroup, "127.0.0.2:0"); got != addr("127.0.0.2") {
			t.Errorf("bound %s, want 127.0.0.2", got)
		}
	})
	t.Run("a connect to a peer's IP at capture reaches the peer", func(t *testing.T) {
		own := ownCgroup(t)
		enter(t, cgroup)
		conn, err := net.DialTimeout("tcp4", "192.0.2.3:"+port, 5*time.Second)
		enter(t, own)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		accepted, err := peer.Accept()
		if err != nil {
			t.Fatal(err)
		}
		defer accepted.Close()
		if got := conn.RemoteAddr().String(); got != "127.0.0.3:"+port {
			t.Errorf("connected to %s, want the peer at 127.0.0.3:%s", got, port)
		}
	})
	t.Run("another cgroup's sockets keep the IPs at capture", func(t *testing.T) {
		own := ownCgroup(t)
		enter(t, other)
		listener, bindErr := net.Listen("tcp4", "192.0.2.1:0")
		conn, connectErr := net.DialTimeout("tcp4", "192.0.2.3:"+port, 500*time.Millisecond)
		enter(t, own)
		if bindErr == nil {
			listener.Close()
		}
		if !errors.Is(bindErr, syscall.EADDRNOTAVAIL) {
			t.Errorf("bind to 192.0.2.1 = %v, want EADDRNOTAVAIL", bindErr)
		}
		if connectErr == nil {
			conn.Close()
			t.Error("a connect to 192.0.2.3 reached the peer from another cgroup")
		}
	})
}

func TestForwardEndsWithItsCgroup(t *testing.T) {
	requirePrivileges(t)
	cgroup, err := os.MkdirTemp(ownCgroup(t), "cgroupforward-test-")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Install(cgroup, map[netip.Addr]netip.Addr{addr("192.0.2.1"): addr("127.0.0.2")}); err != nil {
		_ = os.Remove(cgroup)
		t.Fatal(err)
	}
	programs := attachedPrograms(t, cgroup)
	if len(programs) != 2 {
		t.Fatalf("the cgroup has %d programs, want the forward's 2", len(programs))
	}

	if err := os.Remove(cgroup); err != nil {
		t.Fatal(err)
	}
	// The kernel frees a removed cgroup's programs once it has released the
	// cgroup, which it does in the background.
	deadline := time.Now().Add(30 * time.Second)
	for _, id := range programs {
		for {
			program, err := ebpf.NewProgramFromID(id)
			if errors.Is(err, os.ErrNotExist) {
				break
			}
			if err != nil {
				t.Fatal(err)
			}
			program.Close()
			if time.Now().After(deadline) {
				t.Fatalf("the program %d outlived its cgroup", id)
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
}

// listen binds a TCP socket of cgroup to address, and returns the address it
// was bound to.
func listen(t *testing.T, cgroup, address string) netip.Addr {
	t.Helper()
	own := ownCgroup(t)
	enter(t, cgroup)
	listener, err := net.Listen("tcp4", address)
	enter(t, own)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	return listener.Addr().(*net.TCPAddr).AddrPort().Addr().Unmap()
}

// attachedPrograms returns the IDs of the programs attached to cgroup itself
// for binds and connects.
func attachedPrograms(t *testing.T, cgroup string) []ebpf.ProgramID {
	t.Helper()
	directory, err := os.Open(cgroup)
	if err != nil {
		t.Fatal(err)
	}
	defer directory.Close()
	var ids []ebpf.ProgramID
	for _, attach := range []ebpf.AttachType{ebpf.AttachCGroupInet4Bind, ebpf.AttachCGroupInet4Connect} {
		result, err := link.QueryPrograms(link.QueryOptions{Target: int(directory.Fd()), Attach: attach})
		if err != nil {
			t.Fatal(err)
		}
		for _, program := range result.Programs {
			ids = append(ids, program.ID)
		}
	}
	return ids
}

func requirePrivileges(t *testing.T) {
	t.Helper()
	if os.Getenv("SNAPSHOT_PRIVILEGED_TESTS") != "1" {
		t.Skip("set SNAPSHOT_PRIVILEGED_TESTS=1 in a privileged Linux environment")
	}
}

// ownCgroup returns the cgroup of the test process, on a node with cgroup v2
// alone.
func ownCgroup(t *testing.T) string {
	t.Helper()
	membership, err := os.ReadFile("/proc/self/cgroup")
	if err != nil {
		t.Fatal(err)
	}
	path, unified := strings.CutPrefix(strings.TrimSpace(string(membership)), "0::")
	if !unified {
		t.Fatalf("the test process is in the cgroups %q, want one cgroup v2", membership)
	}
	return filepath.Join("/sys/fs/cgroup", path)
}

// testCgroup makes a cgroup below the test's own.
func testCgroup(t *testing.T) string {
	t.Helper()
	cgroup, err := os.MkdirTemp(ownCgroup(t), "cgroupforward-test-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.Remove(cgroup); err != nil {
			t.Errorf("remove the test cgroup: %v", err)
		}
	})
	return cgroup
}

// enter moves the test process into cgroup.
func enter(t *testing.T, cgroup string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(cgroup, "cgroup.procs"), []byte(strconv.Itoa(os.Getpid())), 0o600); err != nil {
		t.Fatal(err)
	}
}
