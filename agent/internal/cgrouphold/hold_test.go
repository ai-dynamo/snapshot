// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package cgrouphold

import (
	"errors"
	"net/netip"
	"strings"
	"testing"

	"golang.org/x/sys/unix"
)

func TestInstallRefusesIPv6(t *testing.T) {
	_, err := Install(t.TempDir(), []Connection{connection("[fd00::1]:40000", "[fd00::2]:6001")})
	if err == nil || !strings.Contains(err.Error(), "only IPv4") {
		t.Fatalf("Install error = %v, want one for an IPv6 connection", err)
	}
}

// Check installs a hold, so a process without the agent's capabilities fails
// it on a cgroup that the process can open and list.
func TestCheckFailsWithoutTheAgentsCapabilities(t *testing.T) {
	header := unix.CapUserHeader{Version: unix.LINUX_CAPABILITY_VERSION_3}
	var caps [2]unix.CapUserData
	if err := unix.Capget(&header, &caps[0]); err != nil {
		t.Fatal(err)
	}
	effective := uint64(caps[0].Effective) | uint64(caps[1].Effective)<<32
	const agentCaps = 1<<unix.CAP_BPF | 1<<unix.CAP_NET_ADMIN
	if effective&agentCaps == agentCaps || effective&(1<<unix.CAP_SYS_ADMIN) != 0 {
		t.Skip("process may load and attach cgroup BPF programs")
	}
	const cgroup = "/sys/fs/cgroup"
	var filesystem unix.Statfs_t
	if err := unix.Statfs(cgroup, &filesystem); err != nil || filesystem.Type != unix.CGROUP2_SUPER_MAGIC {
		t.Skipf("%s is not a cgroup v2 directory", cgroup)
	}
	err := Check(cgroup)
	if !errors.Is(err, unix.EPERM) || !strings.Contains(err.Error(), "CAP_BPF and CAP_NET_ADMIN") {
		t.Fatalf("Check = %v, want a refusal that names the capabilities", err)
	}
}

func connection(local, remote string) Connection {
	return Connection{Local: netip.MustParseAddrPort(local), Remote: netip.MustParseAddrPort(remote)}
}
