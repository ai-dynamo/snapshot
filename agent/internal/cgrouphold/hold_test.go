// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package cgrouphold

import (
	"errors"
	"net/netip"
	"os"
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
	if os.Geteuid() == 0 {
		t.Skip("root has the capabilities")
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
