// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package tcphold

import (
	"errors"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"golang.org/x/sys/unix"
)

func TestInventoryAndSuspendSelectedKeepalive(t *testing.T) {
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	client, err := net.DialTCP("tcp4", nil, listener.Addr().(*net.TCPAddr))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	server, err := listener.AcceptTCP()
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	setKeepalive(t, client, true)
	setKeepalive(t, server, true)
	alias, err := client.File()
	if err != nil {
		t.Fatal(err)
	}
	defer alias.Close()
	inventoryGroup := t.TempDir()
	if err := os.WriteFile(filepath.Join(inventoryGroup, "cgroup.procs"), []byte(strconv.Itoa(os.Getpid())), 0600); err != nil {
		t.Fatal(err)
	}
	sockets, err := Inventory(t.Context(), inventoryGroup, os.Getpid())
	if errors.Is(err, unix.EPERM) && os.Getenv("SNAPSHOT_PRIVILEGED_TESTS") != "1" {
		t.Skipf("pidfd_getfd: %v", err)
	}
	if err != nil {
		t.Fatal(err)
	}
	var selected []OwnedSocket
	local := client.LocalAddr().(*net.TCPAddr).AddrPort()
	for _, s := range sockets {
		if s.Local == local && s.Remote == server.LocalAddr().(*net.TCPAddr).AddrPort() {
			selected = append(selected, s)
		}
	}
	if len(selected) != 1 || !selected[0].KeepAlive {
		t.Fatalf("shared socket should occur once with keepalive enabled: %v", selected)
	}
	bad := selected[0]
	bad.Remote = netip.AddrPortFrom(bad.Remote.Addr(), 0)
	if err := SuspendSelectedKeepalive(t.Context(), inventoryGroup, os.Getpid(), []OwnedSocket{bad}); err == nil {
		t.Fatal("suspended a mismatched tuple")
	}
	if got := keepaliveOptions(t, client); got != [4]int{1, 5, 2, 5} {
		t.Fatalf("changed mismatched socket: %v", got)
	}
	bad = selected[0]
	bad.Inode = 0
	if err := SuspendSelectedKeepalive(t.Context(), inventoryGroup, os.Getpid(), []OwnedSocket{bad}); err == nil {
		t.Fatal("accepted missing inode")
	}
	if err := SuspendSelectedKeepalive(t.Context(), inventoryGroup, os.Getpid(), selected); err != nil {
		t.Fatal(err)
	}
	if got := keepaliveOptions(t, client); got != [4]int{0, 5, 2, 5} {
		t.Fatalf("selected endpoint: %v", got)
	}
	if got := keepaliveOptions(t, server); got != [4]int{1, 5, 2, 5} {
		t.Fatalf("unselected endpoint: %v", got)
	}
	if err := SuspendSelectedKeepalive(t.Context(), inventoryGroup, os.Getpid(), selected); err == nil {
		t.Fatal("accepted stale keepalive value")
	}
	selected[0].KeepAlive = false
	if err := SuspendSelectedKeepalive(t.Context(), inventoryGroup, os.Getpid(), selected); err != nil {
		t.Fatalf("already-off endpoint: %v", err)
	}
}
