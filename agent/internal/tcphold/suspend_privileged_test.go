// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package tcphold

import "testing"

// A capture turns the keepalive of the sockets of its source container off,
// in the processes of the container's cgroup, and back on, without touching
// the socket's keepalive times or a socket of another cgroup.
func TestSuspendKeepaliveOfTheProcessesOfACgroup(t *testing.T) {
	h := startHolder(t, true)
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
