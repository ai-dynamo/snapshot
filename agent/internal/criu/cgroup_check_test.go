// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package criu

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/checkpoint-restore/go-criu/v8/crit"
	criucgroup "github.com/checkpoint-restore/go-criu/v8/crit/images/cgroup"
	"google.golang.org/protobuf/proto"

	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
)

func writeTestCgroupImage(t *testing.T, dir string, entry *criucgroup.CgroupEntry) {
	t.Helper()
	f, err := os.Create(filepath.Join(dir, cgroupImageFilename))
	if err != nil {
		t.Fatalf("create %s: %v", cgroupImageFilename, err)
	}
	defer f.Close()

	image := &crit.CriuImage{
		Magic:   "CGROUP",
		Entries: []*crit.CriuEntry{{Message: entry}},
	}
	if err := crit.New(nil, f, "", false, false).Encode(image); err != nil {
		t.Fatalf("encode %s: %v", cgroupImageFilename, err)
	}
}

func TestCheckDestinationCgroupHierarchy(t *testing.T) {
	t.Run("missing cgroup.img is a no-op", func(t *testing.T) {
		err := checkDestinationCgroupHierarchy(
			t.TempDir(),
			"none",
			[]types.CgroupRoot{types.NewV1CgroupRoot("devices", "/kubepods/target")},
			snapshotruntime.LoadCgroupMounts(t.TempDir(), filepath.Join(t.TempDir(), "missing")),
		)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("soft mode validates controller coverage even with nested source sub-cgroup", func(t *testing.T) {
		ckptDir := t.TempDir()
		writeTestCgroupImage(t, ckptDir, &criucgroup.CgroupEntry{
			Controllers: []*criucgroup.CgControllerEntry{
				{
					Cnames: []string{"devices"},
					Dirs: []*criucgroup.CgroupDirEntry{{
						DirName: proto.String("kubepods/source"),
						Children: []*criucgroup.CgroupDirEntry{{
							DirName: proto.String("sub"),
						}},
					}},
				},
				{
					Cnames: []string{"net_cls", "net_prio"},
					Dirs:   []*criucgroup.CgroupDirEntry{{DirName: proto.String("qos-src")}},
				},
			},
		})

		roots := []types.CgroupRoot{
			types.NewV1CgroupRoot("devices", "/kubepods/target"),
			types.NewV1CgroupRoot("net_cls,net_prio", "/qos-dst"),
		}
		mounts := snapshotruntime.LoadCgroupMounts(t.TempDir(), filepath.Join(t.TempDir(), "missing"))
		if err := checkDestinationCgroupHierarchy(ckptDir, "soft", roots, mounts); err != nil {
			t.Fatalf("soft mode should pass when all controllers are mapped: %v", err)
		}

		// Removing net_cls,net_prio must fail fast instead of falling back to source.
		incomplete := []types.CgroupRoot{
			types.NewV1CgroupRoot("devices", "/kubepods/target"),
		}
		err := checkDestinationCgroupHierarchy(ckptDir, "soft", incomplete, mounts)
		if err == nil || !strings.Contains(err.Error(), "net_cls,net_prio") {
			t.Fatalf("got err = %v, want missing controller mapping error for net_cls,net_prio", err)
		}
	})

	t.Run("none mode requires full destination hierarchy including nested sub-cgroups", func(t *testing.T) {
		ckptDir := t.TempDir()
		cgRoot := t.TempDir()
		writeTestCgroupImage(t, ckptDir, &criucgroup.CgroupEntry{
			Controllers: []*criucgroup.CgControllerEntry{
				{
					Cnames: []string{"memory"},
					Dirs: []*criucgroup.CgroupDirEntry{{
						DirName: proto.String("kubepods/source"),
						Children: []*criucgroup.CgroupDirEntry{{
							DirName: proto.String("worker-sub"),
						}},
					}},
				},
			},
		})

		// Subtree mount rooted at /kubepods
		memMount := filepath.Join(cgRoot, "memory")
		if err := os.MkdirAll(filepath.Join(memMount, "target"), 0o755); err != nil {
			t.Fatal(err)
		}
		mountInfoPath := filepath.Join(t.TempDir(), "mountinfo")
		line := "40 28 0:31 /kubepods " + memMount + " rw,nosuid,nodev,noexec,relatime - cgroup cgroup rw,memory\n"
		if err := os.WriteFile(mountInfoPath, []byte(line), 0o644); err != nil {
			t.Fatal(err)
		}

		roots := []types.CgroupRoot{
			types.NewV1CgroupRoot("memory", "/kubepods/target"),
		}
		mounts := snapshotruntime.LoadCgroupMounts(cgRoot, mountInfoPath)

		// Missing nested worker-sub directory must fail fast in none mode.
		err := checkDestinationCgroupHierarchy(ckptDir, "none", roots, mounts)
		if err == nil || !strings.Contains(err.Error(), "worker-sub") {
			t.Fatalf("got err = %v, want missing worker-sub error", err)
		}

		// Once worker-sub exists under the destination subtree mount, none mode passes.
		if err := os.MkdirAll(filepath.Join(memMount, "target", "worker-sub"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := checkDestinationCgroupHierarchy(ckptDir, "none", roots, mounts); err != nil {
			t.Fatalf("none mode should pass once full destination hierarchy exists: %v", err)
		}
	})

	t.Run("none mode applies the same full hierarchy pre-check to pure cgroup v2", func(t *testing.T) {
		ckptDir := t.TempDir()
		cgRoot := t.TempDir()
		writeTestCgroupImage(t, ckptDir, &criucgroup.CgroupEntry{
			Controllers: []*criucgroup.CgControllerEntry{{
				Cnames: []string{""},
				Dirs: []*criucgroup.CgroupDirEntry{{
					DirName: proto.String("kubepods/source"),
					Children: []*criucgroup.CgroupDirEntry{{
						DirName: proto.String("worker-sub"),
					}},
				}},
			}},
		})
		if err := os.MkdirAll(filepath.Join(cgRoot, "kubepods", "target"), 0o755); err != nil {
			t.Fatal(err)
		}
		mounts := snapshotruntime.LoadCgroupMounts(cgRoot, filepath.Join(t.TempDir(), "missing"))
		v2Roots := []types.CgroupRoot{types.NewGlobalCgroupRoot("/kubepods/target")}

		if err := checkDestinationCgroupHierarchy(ckptDir, "none", v2Roots, mounts); err == nil || !strings.Contains(err.Error(), "worker-sub") {
			t.Fatalf("got err = %v, want missing v2 worker-sub error", err)
		}
		if err := os.MkdirAll(filepath.Join(cgRoot, "kubepods", "target", "worker-sub"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := checkDestinationCgroupHierarchy(ckptDir, "none", v2Roots, mounts); err != nil {
			t.Fatalf("v2 none mode should pass once worker-sub exists: %v", err)
		}
	})

	t.Run("rejects conflicting paths for co-mounted controllers", func(t *testing.T) {
		ckptDir := t.TempDir()
		writeTestCgroupImage(t, ckptDir, &criucgroup.CgroupEntry{
			Controllers: []*criucgroup.CgControllerEntry{{
				Cnames: []string{"cpu", "cpuacct"},
				Dirs:   []*criucgroup.CgroupDirEntry{{DirName: proto.String("src")}},
			}},
		})
		roots := []types.CgroupRoot{
			types.NewV1CgroupRoot("cpu", "/kubepods/a"),
			types.NewV1CgroupRoot("cpuacct", "/kubepods/b"),
		}
		mounts := snapshotruntime.LoadCgroupMounts(t.TempDir(), filepath.Join(t.TempDir(), "missing"))
		err := checkDestinationCgroupHierarchy(ckptDir, "soft", roots, mounts)
		if err == nil || !strings.Contains(err.Error(), "mismatch") {
			t.Fatalf("got err = %v, want co-mounted path mismatch error", err)
		}
	})
}
