// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package cgroupforward

import (
	"net/netip"
	"path/filepath"
	"slices"
	"testing"
)

func addr(s string) netip.Addr { return netip.MustParseAddr(s) }

func TestMovedIPs(t *testing.T) {
	for _, tc := range []struct {
		name      string
		ipMap     map[netip.Addr]netip.Addr
		wantMoved [][2]string
		wantLeft  []netip.Addr
	}{
		{
			name:      "every Pod moved",
			ipMap:     map[netip.Addr]netip.Addr{addr("10.0.0.2"): addr("10.0.1.2"), addr("10.0.0.1"): addr("10.0.1.1")},
			wantMoved: [][2]string{{"10.0.0.1", "10.0.1.1"}, {"10.0.0.2", "10.0.1.2"}},
		},
		{
			// Rewriting 10.0.0.2 would send the connections meant for the
			// Pod that has it now to the Pod that had it at capture.
			name:      "an IP a Pod has now is left out",
			ipMap:     map[netip.Addr]netip.Addr{addr("10.0.0.1"): addr("10.0.0.2"), addr("10.0.0.2"): addr("10.0.0.3")},
			wantMoved: [][2]string{{"10.0.0.1", "10.0.0.2"}},
			wantLeft:  []netip.Addr{addr("10.0.0.2")},
		},
		{
			// The programs read IPv4 addresses only.
			name:      "an IPv6 Pod IP is left out",
			ipMap:     map[netip.Addr]netip.Addr{addr("fd00::1"): addr("fd00::2"), addr("10.0.0.2"): addr("10.0.1.2")},
			wantMoved: [][2]string{{"10.0.0.2", "10.0.1.2"}},
			wantLeft:  []netip.Addr{addr("fd00::1")},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			moved, left := movedIPs(tc.ipMap)
			var pairs [][2]string
			for _, entry := range moved {
				from := netip.AddrFrom4(entry.Key.([4]byte))
				to := netip.AddrFrom4(entry.Value.([4]byte))
				pairs = append(pairs, [2]string{from.String(), to.String()})
			}
			if !slices.Equal(pairs, tc.wantMoved) {
				t.Errorf("moved = %v, want %v", pairs, tc.wantMoved)
			}
			if !slices.Equal(left, tc.wantLeft) {
				t.Errorf("left = %v, want %v", left, tc.wantLeft)
			}
		})
	}
}

func TestInstallAttachesNothingWithoutAnIPToForward(t *testing.T) {
	// No cgroup is there, so an attempt to attach would fail. An IPv6 Pod IP
	// that moved is not forwarded, and the Pod's restore goes on.
	missing := filepath.Join(t.TempDir(), "missing")
	if _, err := Install(missing, map[netip.Addr]netip.Addr{addr("10.0.0.1"): addr("10.0.0.1"), addr("fd00::1"): addr("fd00::2")}); err != nil {
		t.Fatal(err)
	}
}
