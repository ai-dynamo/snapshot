// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package cgrouphold

import (
	"errors"
	"net/netip"
	"os"
	"strings"
	"testing"
	"unsafe"

	"github.com/cilium/ebpf"
	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/agent/internal/criu"
)

func TestKeyIsWhatTheProgramsLookUp(t *testing.T) {
	got := key(connection("10.1.4.21:40000", "10.1.4.22:6001"))
	want := holdConnection{
		LocalAddr:  [16]byte{10: 0xff, 11: 0xff, 12: 10, 13: 1, 14: 4, 15: 21},
		RemoteAddr: [16]byte{10: 0xff, 11: 0xff, 12: 10, 13: 1, 14: 4, 15: 22},
		LocalPort:  40000,
		RemotePort: 6001,
	}
	if got != want {
		t.Fatalf("key = %+v, want %+v", got, want)
	}
}

func TestEmbeddedObjectHasTheHoldsPrograms(t *testing.T) {
	spec, err := loadHold()
	if err != nil {
		t.Fatal(err)
	}
	for name, attach := range map[string]ebpf.AttachType{
		holdProgHoldIngress: ebpf.AttachCGroupInetIngress,
		holdProgHoldEgress:  ebpf.AttachCGroupInetEgress,
	} {
		program := spec.Programs[name]
		if program == nil {
			t.Fatalf("the object has no program %s", name)
		}
		if program.Type != ebpf.CGroupSKB || program.AttachType != attach {
			t.Errorf("%s is a %s program for %s, want a %s program for %s",
				name, program.Type, program.AttachType, ebpf.CGroupSKB, attach)
		}
		// The repository's license. A license the kernel takes for GPL would
		// also let the programs call the helpers reserved for GPL programs.
		if program.License != "Apache-2.0" {
			t.Errorf("%s has the license %q, want Apache-2.0", name, program.License)
		}
	}
	if size := spec.Maps[holdMapHeld].KeySize; uintptr(size) != unsafe.Sizeof(holdConnection{}) {
		t.Errorf("the key of the map %s has %d bytes, want the %d of a connection",
			holdMapHeld, size, unsafe.Sizeof(holdConnection{}))
	}
}

func TestEmbeddedObjectDropsOnlyHeldConnectionsUnlessToldOtherwise(t *testing.T) {
	spec, err := loadHold()
	if err != nil {
		t.Fatal(err)
	}
	variable := spec.Variables[holdVarDropAll]
	if variable == nil {
		t.Fatalf("the object has no variable %s", holdVarDropAll)
	}
	var all uint8
	if err := variable.Get(&all); err != nil {
		t.Fatal(err)
	}
	if all != 0 || !variable.Constant() {
		t.Errorf("%s is %d and constant is %t, want a constant 0 that only the loader changes",
			holdVarDropAll, all, variable.Constant())
	}
}

func TestInstallRefusesIPv6(t *testing.T) {
	_, err := Install(t.TempDir(), []criu.TCPConnection{connection("[fd00::1]:40000", "[fd00::2]:6001")})
	if err == nil || !strings.Contains(err.Error(), "only IPv4") {
		t.Fatalf("Install error = %v, want one for an IPv6 connection", err)
	}
}

func TestInstallRefusesADirectoryThatIsNoCgroup(t *testing.T) {
	_, err := Install(t.TempDir(), nil)
	if err == nil || !strings.Contains(err.Error(), "not a cgroup v2 directory") {
		t.Fatalf("Install error = %v, want one for a directory outside cgroup v2", err)
	}
}

func TestInstallAllRefusesADirectoryThatIsNoCgroup(t *testing.T) {
	_, err := InstallAll(t.TempDir())
	if err == nil || !strings.Contains(err.Error(), "not a cgroup v2 directory") {
		t.Fatalf("InstallAll error = %v, want one for a directory outside cgroup v2", err)
	}
}

func TestExplainRefusalNamesTheCapabilities(t *testing.T) {
	refused := explainRefusal(unix.EPERM)
	if !errors.Is(refused, unix.EPERM) || !strings.Contains(refused.Error(), "CAP_BPF and CAP_NET_ADMIN") {
		t.Errorf("explained EPERM = %v, want the capabilities the agent needs", refused)
	}
	if other := explainRefusal(unix.EINVAL); other != unix.EINVAL {
		t.Errorf("explained EINVAL = %v, want it unchanged", other)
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

func connection(local, remote string) criu.TCPConnection {
	return criu.TCPConnection{Local: netip.MustParseAddrPort(local), Remote: netip.MustParseAddrPort(remote)}
}
