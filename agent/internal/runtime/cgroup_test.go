// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/ai-dynamo/snapshot/agent/internal/types"
)

func strPtr(s string) *string { return &s }

func writeFakeProcCgroup(t *testing.T, procRoot string, pid int, content string) {
	t.Helper()
	dir := filepath.Join(procRoot, strconv.Itoa(pid))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", dir, err)
	}
	if err := os.WriteFile(filepath.Join(dir, "cgroup"), []byte(content), 0o644); err != nil {
		t.Fatalf("write cgroup: %v", err)
	}
}

func writeFakeThreadCgroup(t *testing.T, procRoot string, pid, tid int, content string) {
	t.Helper()
	dir := filepath.Join(procRoot, strconv.Itoa(pid), "task", strconv.Itoa(tid))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", dir, err)
	}
	if err := os.WriteFile(filepath.Join(dir, "cgroup"), []byte(content), 0o644); err != nil {
		t.Fatalf("write thread cgroup: %v", err)
	}
}

func assertCgroupRootsEqual(t *testing.T, got, want []types.CgroupRoot) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %d roots (%+v), want %d (%+v)", len(got), got, len(want), want)
	}
	for i := range got {
		if (got[i].Controller == nil) != (want[i].Controller == nil) {
			t.Fatalf("root[%d].Controller nil mismatch: got %v, want %v", i, got[i].Controller, want[i].Controller)
		}
		if got[i].Controller != nil && *got[i].Controller != *want[i].Controller {
			t.Fatalf("root[%d].Controller = %q, want %q", i, *got[i].Controller, *want[i].Controller)
		}
		if got[i].Path != want[i].Path {
			t.Fatalf("root[%d].Path = %q, want %q", i, got[i].Path, want[i].Path)
		}
	}
}

func TestResolveCgroupRootsFromProc(t *testing.T) {
	t.Run("pure cgroup v2 preserves nil controller global root", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			data string
			want string
		}{
			{name: "standard", data: "0::/kubepods/restore/main\n", want: "/kubepods/restore/main"},
			{name: "root", data: "0::/\n", want: "/"},
			{name: "empty path", data: "0::\n", want: "/"},
			{name: "relative path", data: "0::kubepods/restore/main\n", want: "/kubepods/restore/main"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				procRoot := t.TempDir()
				writeFakeProcCgroup(t, procRoot, 100, tc.data)
				got, err := ResolveCgroupRootsFromProc(procRoot, 100)
				if err != nil {
					t.Fatalf("ResolveCgroupRootsFromProc: %v", err)
				}
				assertCgroupRootsEqual(t, got, []types.CgroupRoot{{Path: tc.want}})
			})
		}
	})

	t.Run("pure cgroup v1 preserves co-mounted controllers and distinct paths", func(t *testing.T) {
		procRoot := t.TempDir()
		writeFakeProcCgroup(t, procRoot, 200, strings.Join([]string{
			"9:devices:/kubepods/burstable/pod1/target-container",
			"6:memory:/kubepods/burstable/pod1/target-container",
			"4:cpu,cpuacct:/kubepods/burstable/pod1/target-container",
			"3:net_cls,net_prio:/network-qos-group",
			"1:name=systemd:/kubepods/burstable/pod1/target-container",
		}, "\n")+"\n")

		got, err := ResolveCgroupRootsFromProc(procRoot, 200)
		if err != nil {
			t.Fatalf("ResolveCgroupRootsFromProc: %v", err)
		}
		assertCgroupRootsEqual(t, got, []types.CgroupRoot{
			{Controller: strPtr("devices"), Path: "/kubepods/burstable/pod1/target-container"},
			{Controller: strPtr("memory"), Path: "/kubepods/burstable/pod1/target-container"},
			{Controller: strPtr("cpu,cpuacct"), Path: "/kubepods/burstable/pod1/target-container"},
			{Controller: strPtr("net_cls,net_prio"), Path: "/network-qos-group"},
			{Controller: strPtr("name=systemd"), Path: "/kubepods/burstable/pod1/target-container"},
		})
	})

	t.Run("hybrid host emits explicit empty controller for v2 unified entry", func(t *testing.T) {
		procRoot := t.TempDir()
		writeFakeProcCgroup(t, procRoot, 300, strings.Join([]string{
			"9:devices:/kubepods/restore/target",
			"1:name=systemd:/kubepods/restore/target",
			"0::/kubepods/restore/unified",
		}, "\n")+"\n")

		got, err := ResolveCgroupRootsFromProc(procRoot, 300)
		if err != nil {
			t.Fatalf("ResolveCgroupRootsFromProc: %v", err)
		}
		assertCgroupRootsEqual(t, got, []types.CgroupRoot{
			{Controller: strPtr("devices"), Path: "/kubepods/restore/target"},
			{Controller: strPtr("name=systemd"), Path: "/kubepods/restore/target"},
			{Controller: strPtr(""), Path: "/kubepods/restore/unified"},
		})
	})

	t.Run("rejects empty, malformed, and conflicting entries", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			data string
		}{
			{name: "empty file", data: ""},
			{name: "malformed line", data: "invalid\n"},
			{name: "non-numeric hierarchy", data: "abc:devices:/kubepods/target\n"},
			{name: "hierarchy zero with controller", data: "0:devices:/kubepods/target\n"},
			{name: "v1 hierarchy without controller", data: "5::/kubepods/target\n"},
			{name: "conflicting duplicate controller", data: "9:devices:/a\n10:devices:/b\n"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				procRoot := t.TempDir()
				writeFakeProcCgroup(t, procRoot, 400, tc.data)
				if roots, err := ResolveCgroupRootsFromProc(procRoot, 400); err == nil {
					t.Fatalf("expected error for %s, got %+v", tc.name, roots)
				}
			})
		}
	})
}

func TestResolveFreezeCgroup(t *testing.T) {
	t.Run("cgroup v2 freezer", func(t *testing.T) {
		procRoot := t.TempDir()
		cgRoot := t.TempDir()
		writeFakeProcCgroup(t, procRoot, 10, "0::/kubepods/src/main\n")
		targetDir := filepath.Join(cgRoot, "kubepods/src/main")
		if err := os.MkdirAll(targetDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(targetDir, "cgroup.freeze"), []byte("0\n"), 0o644); err != nil {
			t.Fatal(err)
		}

		got, err := resolveFreezeCgroup(procRoot, cgRoot, filepath.Join(t.TempDir(), "missing"), 10)
		if err != nil {
			t.Fatalf("resolveFreezeCgroup: %v", err)
		}
		if got != targetDir {
			t.Fatalf("got %q, want %q", got, targetDir)
		}
	})

	t.Run("cgroup v1 freezer via mountinfo", func(t *testing.T) {
		procRoot := t.TempDir()
		cgRoot := t.TempDir()
		writeFakeProcCgroup(t, procRoot, 20, "9:devices:/kubepods/src/main\n7:freezer:/kubepods/src/main\n")

		freezerMount := filepath.Join(cgRoot, "custom_freezer")
		targetDir := filepath.Join(freezerMount, "kubepods/src/main")
		if err := os.MkdirAll(targetDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(targetDir, "freezer.state"), []byte("THAWED\n"), 0o644); err != nil {
			t.Fatal(err)
		}

		mountInfoPath := filepath.Join(t.TempDir(), "mountinfo")
		line := "35 28 0:30 / " + freezerMount + " rw,nosuid,nodev,noexec,relatime - cgroup cgroup rw,freezer\n"
		if err := os.WriteFile(mountInfoPath, []byte(line), 0o644); err != nil {
			t.Fatal(err)
		}

		got, err := resolveFreezeCgroup(procRoot, cgRoot, mountInfoPath, 20)
		if err != nil {
			t.Fatalf("resolveFreezeCgroup: %v", err)
		}
		if got != targetDir {
			t.Fatalf("got %q, want %q", got, targetDir)
		}
	})

	t.Run("cgroup v1 freezer subtree mount uses path relative to mount root", func(t *testing.T) {
		procRoot := t.TempDir()
		cgRoot := t.TempDir()
		writeFakeProcCgroup(t, procRoot, 25, "7:freezer:/kubepods/burstable/src/main\n")

		freezerMount := filepath.Join(cgRoot, "freezer")
		targetDir := filepath.Join(freezerMount, "src/main")
		if err := os.MkdirAll(targetDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(targetDir, "freezer.state"), []byte("THAWED\n"), 0o644); err != nil {
			t.Fatal(err)
		}

		mountInfoPath := filepath.Join(t.TempDir(), "mountinfo")
		line := "36 28 0:30 /kubepods/burstable " + freezerMount + " rw,nosuid,nodev,noexec,relatime - cgroup cgroup rw,freezer\n"
		if err := os.WriteFile(mountInfoPath, []byte(line), 0o644); err != nil {
			t.Fatal(err)
		}

		got, err := resolveFreezeCgroup(procRoot, cgRoot, mountInfoPath, 25)
		if err != nil {
			t.Fatalf("resolveFreezeCgroup: %v", err)
		}
		if got != targetDir {
			t.Fatalf("got %q, want %q", got, targetDir)
		}
	})

	t.Run("CgroupMounts prefers hostCgroupRoot over other mounts", func(t *testing.T) {
		otherRoot := t.TempDir()
		hostRoot := t.TempDir()
		otherDir := filepath.Join(otherRoot, "memory", "kubepods", "target")
		hostDir := filepath.Join(hostRoot, "memory", "kubepods", "target")
		if err := os.MkdirAll(otherDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(hostDir, 0o755); err != nil {
			t.Fatal(err)
		}
		mountInfoPath := filepath.Join(t.TempDir(), "mountinfo")
		content := strings.Join([]string{
			"40 28 0:31 / " + filepath.Join(otherRoot, "memory") + " rw - cgroup cgroup rw,memory",
			"41 28 0:31 / " + filepath.Join(hostRoot, "memory") + " rw - cgroup cgroup rw,memory",
		}, "\n") + "\n"
		if err := os.WriteFile(mountInfoPath, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
		mounts := LoadCgroupMounts(hostRoot, mountInfoPath)
		got, ok := mounts.ResolveDir([]string{"memory"}, "/kubepods/target")
		if !ok || got != hostDir {
			t.Fatalf("ResolveDir = %q, %t; want preferred host dir %q", got, ok, hostDir)
		}
	})

	t.Run("hybrid falls back to v1 freezer when v2 cgroup.freeze absent", func(t *testing.T) {
		procRoot := t.TempDir()
		cgRoot := t.TempDir()
		writeFakeProcCgroup(t, procRoot, 30, "7:freezer:/kubepods/src/main\n0::/kubepods/src/main\n")

		targetDir := filepath.Join(cgRoot, "freezer", "kubepods/src/main")
		if err := os.MkdirAll(targetDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(targetDir, "freezer.state"), []byte("THAWED\n"), 0o644); err != nil {
			t.Fatal(err)
		}

		got, err := resolveFreezeCgroup(procRoot, cgRoot, filepath.Join(t.TempDir(), "missing"), 30)
		if err != nil {
			t.Fatalf("resolveFreezeCgroup: %v", err)
		}
		if got != targetDir {
			t.Fatalf("got %q, want %q", got, targetDir)
		}
	})

	t.Run("fails when freezer control file missing", func(t *testing.T) {
		procRoot := t.TempDir()
		cgRoot := t.TempDir()
		writeFakeProcCgroup(t, procRoot, 40, "7:freezer:/kubepods/src/main\n")

		if got, err := resolveFreezeCgroup(procRoot, cgRoot, filepath.Join(t.TempDir(), "missing"), 40); err == nil {
			t.Fatalf("expected error, got %q", got)
		}
	})
}

func TestVerifyProcessTreeCgroups(t *testing.T) {
	v1Expected := []types.CgroupRoot{
		{Controller: strPtr("devices"), Path: "/kubepods/target"},
		{Controller: strPtr("memory"), Path: "/kubepods/target"},
		{Controller: strPtr("net_cls,net_prio"), Path: "/network-qos-group"},
	}

	t.Run("passes when all restored processes and threads match destination v1 cgroups", func(t *testing.T) {
		procRoot := t.TempDir()
		rootCG := "9:devices:/kubepods/target\n6:memory:/kubepods/target\n3:net_cls,net_prio:/network-qos-group\n"
		childSubCG := "9:devices:/kubepods/target/sub\n6:memory:/kubepods/target/sub\n3:net_cls,net_prio:/network-qos-group\n"
		writeFakeThreadCgroup(t, procRoot, 10, 10, rootCG)
		writeFakeThreadCgroup(t, procRoot, 10, 11, rootCG)
		writeFakeThreadCgroup(t, procRoot, 20, 20, childSubCG)

		processes := []ProcessDetails{
			{ObservedPID: 1, ParentPID: 0},
			{ObservedPID: 10, ParentPID: 1},
			{ObservedPID: 20, ParentPID: 10},
		}
		if err := VerifyProcessTreeCgroups(procRoot, processes, 10, v1Expected); err != nil {
			t.Fatalf("VerifyProcessTreeCgroups: %v", err)
		}
	})

	t.Run("ignores unrelated PPid=1 processes outside restored tree", func(t *testing.T) {
		procRoot := t.TempDir()
		targetCG := "9:devices:/kubepods/target\n6:memory:/kubepods/target\n3:net_cls,net_prio:/network-qos-group\n"
		otherContainerCG := "9:devices:/kubepods/other-sidecar\n6:memory:/kubepods/other-sidecar\n3:net_cls,net_prio:/other-qos\n"
		writeFakeThreadCgroup(t, procRoot, 10, 10, targetCG)
		writeFakeThreadCgroup(t, procRoot, 99, 99, otherContainerCG)

		processes := []ProcessDetails{
			{ObservedPID: 1, ParentPID: 0},
			{ObservedPID: 10, ParentPID: 1},
			{ObservedPID: 99, ParentPID: 1},
		}
		if err := VerifyProcessTreeCgroups(procRoot, processes, 10, v1Expected); err != nil {
			t.Fatalf("VerifyProcessTreeCgroups should ignore unrelated PPid=1 process: %v", err)
		}
	})

	t.Run("fails when a restored worker thread remains in source devices cgroup", func(t *testing.T) {
		procRoot := t.TempDir()
		goodCG := "9:devices:/kubepods/target\n6:memory:/kubepods/target\n3:net_cls,net_prio:/network-qos-group\n"
		staleCG := "9:devices:/kubepods/source\n6:memory:/kubepods/target\n3:net_cls,net_prio:/network-qos-group\n"
		writeFakeThreadCgroup(t, procRoot, 10, 10, goodCG)
		writeFakeThreadCgroup(t, procRoot, 10, 11, staleCG)

		processes := []ProcessDetails{
			{ObservedPID: 10, ParentPID: 1},
		}
		err := VerifyProcessTreeCgroups(procRoot, processes, 10, v1Expected)
		if err == nil || !strings.Contains(err.Error(), "devices") || !strings.Contains(err.Error(), "/kubepods/source") {
			t.Fatalf("got err = %v, want devices cgroup mismatch mentioning /kubepods/source", err)
		}
	})

	t.Run("fails on cgroup v2 mismatch", func(t *testing.T) {
		procRoot := t.TempDir()
		writeFakeProcCgroup(t, procRoot, 10, "0::/kubepods/source\n")

		err := VerifyProcessTreeCgroups(procRoot, []ProcessDetails{{ObservedPID: 10, ParentPID: 1}}, 10, []types.CgroupRoot{
			{Path: "/kubepods/target"},
		})
		if err == nil || !strings.Contains(err.Error(), "/kubepods/source") {
			t.Fatalf("got err = %v, want v2 mismatch", err)
		}
	})
}
