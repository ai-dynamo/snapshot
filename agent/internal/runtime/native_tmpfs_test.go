// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"fmt"
	"os"
	"strings"
	"testing"

	specs "github.com/opencontainers/runtime-spec/specs-go"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/agent/internal/types"
)

func TestPrepareNativeTmpfs(t *testing.T) {
	empty, err := prepareNativeTmpfs(types.CRIUDumpManifest{}, nil)
	require.NoError(t, err)
	require.Empty(t, empty.paths)
	const first = "/dev/shm/a"
	const second = "/dev/shm/b"
	mounts, err := parseMountInfo(strings.NewReader("100 90 0:50 / /dev/shm/a rw - tmpfs tmpfs rw,size=1024k\n101 90 0:51 / /dev/shm/b rw - tmpfs tmpfs rw,size=2048k\n"))
	require.NoError(t, err)
	dump := types.CRIUDumpManifest{NativeTmpfs: map[string]string{first: "size=1024k", second: "size=2048k"}}
	reject := func(d types.CRIUDumpManifest, mounts []types.MountInfo) {
		t.Helper()
		plan, err := prepareNativeTmpfs(d, mounts)
		require.Error(t, err)
		require.Empty(t, plan.paths)
	}
	for _, change := range []func(*types.MountInfo){
		func(m *types.MountInfo) { m.ReadOnly = true },
		func(m *types.MountInfo) { m.Root = "/subdir" },
		func(m *types.MountInfo) { m.FSType = "ext4" },
		func(m *types.MountInfo) { m.VFSOptions = "rw,size=512k" },
		func(m *types.MountInfo) { m.VFSOptions = "rw,size=4096k" },
		func(m *types.MountInfo) { m.MountPoint = "/other" },
		func(m *types.MountInfo) { m.Device = "0:50" },
	} {
		m := mounts[1]
		change(&m)
		reject(dump, []types.MountInfo{mounts[0], m})
	}
	reject(dump, append(mounts, types.MountInfo{MountPoint: second + "/sub"}))
	reject(dump, append(mounts, mounts[1]))
	token := types.MountInfo{MountPoint: "/dev/shm/token", Device: "0:52", Root: "/", FSType: "tmpfs", ReadOnly: true}
	reject(dump, append(mounts, token))
	reject(types.CRIUDumpManifest{}, []types.MountInfo{token})
	conflict := dump
	conflict.ExtMnt = map[string]string{second: second}
	reject(conflict, mounts)
	mounts = append(mounts, types.MountInfo{MountPoint: "/dev/shm"}, types.MountInfo{MountPoint: "/dev/shm-other"})
	plan, err := prepareNativeTmpfs(dump, mounts)
	require.NoError(t, err)
	require.ErrorIs(t, plan.Unmount(func(string, int) error { return unix.EBUSY }), unix.EBUSY)
	var removed []string
	unmount := func(path string, flags int) error {
		require.Equal(t, unix.UMOUNT_NOFOLLOW, flags)
		removed = append(removed, path)
		return nil
	}
	require.NoError(t, plan.Unmount(unmount))
	require.Equal(t, []string{first, second}, removed)
}

func TestValidateNativeTmpfs(t *testing.T) {
	require.NoError(t, ValidateNativeTmpfs(nil, types.CRIUDumpManifest{}))
	for _, path := range []string{"/dev/shm/prom", "/dev/shm", "/run/secrets", "/dev/shm/../etc", "/dev/shm/a/b"} {
		spec := &specs.Spec{Mounts: []specs.Mount{{Destination: path, Source: "/pods/id/volumes/kubernetes.io~empty-dir/metrics"}}}
		dump := types.CRIUDumpManifest{NativeTmpfs: map[string]string{path: "size=1024k"}}
		if path == "/dev/shm/prom" {
			require.NoError(t, ValidateNativeTmpfs(spec, dump))
		} else {
			require.Error(t, ValidateNativeTmpfs(spec, dump))
		}
		spec.Mounts[0].Source = "/pods/id/volumes/kubernetes.io~projected/token"
		require.Error(t, ValidateNativeTmpfs(spec, dump))
	}
}

func TestNativeTmpfsDefaultSize(t *testing.T) {
	// Use a directory on a real tmpfs for statfs without mounting as root.
	path, err := os.MkdirTemp("/dev/shm", "snapshot-tmpfs-")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.Remove(path)) })
	total, err := StagingCapacity(path)
	require.NoError(t, err)
	want := fmt.Sprintf("size=%dk", total/1024)

	state := &types.CheckpointContainerSnapshot{
		RootFS:  "/",
		OCISpec: &specs.Spec{Mounts: []specs.Mount{{Destination: path, Source: "/pods/id/volumes/kubernetes.io~empty-dir/data"}}},
		Mounts:  []types.MountInfo{{MountPoint: path, Root: "/", FSType: "tmpfs", Device: "0:50", VFSOptions: "rw,inode64"}},
	}
	native, err := NativeTmpfs(state)
	require.NoError(t, err)
	require.Equal(t, want, native[path])

	dump := types.CRIUDumpManifest{NativeTmpfs: native}
	state.Mounts[0].VFSOptions = "rw," + want
	_, err = prepareNativeTmpfs(dump, state.Mounts)
	require.NoError(t, err)

	state.Mounts[0].VFSOptions = "rw"
	_, err = prepareNativeTmpfs(dump, state.Mounts)
	require.NoError(t, err)
	dump.NativeTmpfs[path] = fmt.Sprintf("size=%dk", total/1024+4)
	_, err = prepareNativeTmpfs(dump, state.Mounts)
	require.ErrorContains(t, err, "tmpfs size mismatch")

	// Capture must look through the source root, not the agent's /dev/shm.
	state.RootFS = t.TempDir()
	_, err = NativeTmpfs(state)
	require.ErrorIs(t, err, unix.ENOENT)
}
