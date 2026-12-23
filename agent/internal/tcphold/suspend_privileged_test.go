// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package tcphold

import (
	"os"
	"path/filepath"
	"strconv"
	"testing"
)

func TestInventoryContainsOnlySocketsHeldByTheCapturedProcessTree(t *testing.T) {
	h := startHolder(t, true)
	setKeepalive(t, h.server, true)
	// The server is a different process in the same cgroup, like a kubelet
	// exec probe. CRIU only dumps the client process tree. Both endpoints
	// must appear in cgroup.procs for this to exercise the ownership check.
	move := func(group string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(group, "cgroup.procs"), []byte(strconv.Itoa(os.Getpid())), 0600); err != nil {
			t.Fatal(err)
		}
	}
	move(h.cgroup)
	defer move(filepath.Dir(h.cgroup))
	sockets, err := Inventory(t.Context(), h.cgroup, h.pid)
	if err != nil {
		t.Fatal(err)
	}
	if len(sockets) != 1 || sockets[0].TCPConnection != h.connection || sockets[0].Inode == 0 {
		t.Fatalf("inventory %v, want only captured endpoint %v", sockets, h.connection)
	}
	if err := SuspendSelectedKeepalive(t.Context(), h.cgroup, h.pid, sockets); err != nil {
		t.Fatal(err)
	}
	if got := h.options(); got != "0 5 2 5" {
		t.Fatalf("captured endpoint: %s", got)
	}
	if got := keepaliveOptions(t, h.server); got != [4]int{1, 5, 2, 5} {
		t.Fatalf("peer outside the dump tree: %v", got)
	}
}
