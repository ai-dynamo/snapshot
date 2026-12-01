// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package cgrouphold

import (
	"errors"
	"net/netip"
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

func TestExplainRefusalNamesTheCapabilities(t *testing.T) {
	refused := explainRefusal(unix.EPERM)
	if !errors.Is(refused, unix.EPERM) || !strings.Contains(refused.Error(), "CAP_BPF and CAP_NET_ADMIN") {
		t.Errorf("explained EPERM = %v, want the capabilities the agent needs", refused)
	}
	if other := explainRefusal(unix.EINVAL); other != unix.EINVAL {
		t.Errorf("explained EINVAL = %v, want it unchanged", other)
	}
}

func TestUnifiedCgroup(t *testing.T) {
	container := "/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod0f2c.slice/cri-containerd-5256.scope"
	for name, tc := range map[string]struct {
		membership string
		want       string
		wantErr    string
	}{
		"container":         {membership: "0::" + container + "\n", want: container},
		"root":              {membership: "0::/\n", want: "/"},
		"cgroup v1":         {membership: "12:devices:/kubepods/pod0f2c/5256\n1:name=systemd:/kubepods/pod0f2c/5256\n", wantErr: "cgroup v1"},
		"hybrid":            {membership: "1:name=systemd:/kubepods/pod0f2c/5256\n0::/kubepods/pod0f2c/5256\n", wantErr: "cgroup v1"},
		"hybrid, v2 first":  {membership: "0::/kubepods/pod0f2c/5256\n1:name=systemd:/kubepods/pod0f2c/5256\n", wantErr: "cgroup v1"},
		"outside namespace": {membership: "0::/../../kubepods-burstable-pod0f2c.slice/cri-containerd-5256.scope\n", wantErr: "outside this process's cgroup namespace"},
	} {
		got, err := unifiedCgroup(tc.membership)
		if tc.wantErr != "" {
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("%s: error = %v, want one about %q", name, err, tc.wantErr)
			}
			continue
		}
		if err != nil || got != tc.want {
			t.Errorf("%s: unifiedCgroup = %q, %v, want %q", name, got, err, tc.want)
		}
	}
}

func connection(local, remote string) criu.TCPConnection {
	return criu.TCPConnection{Local: netip.MustParseAddrPort(local), Remote: netip.MustParseAddrPort(remote)}
}
