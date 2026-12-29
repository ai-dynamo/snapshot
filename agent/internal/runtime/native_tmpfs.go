// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"strings"

	specs "github.com/opencontainers/runtime-spec/specs-go"
	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/agent/internal/types"
)

// shmChild limits the unmount plan to direct children of /dev/shm. Never
// interpret a path from a checkpoint as an arbitrary unmount target.
func shmChild(path string) bool {
	return filepath.Clean(path) == path && filepath.Dir(path) == "/dev/shm"
}

// emptyDirAt checks the kubelet volume plugin on both the source and the
// placeholder. Secrets and projected volumes can also be tmpfs mounts.
func emptyDirAt(spec *specs.Spec, path string) bool {
	if spec == nil || !shmChild(path) {
		return false
	}
	for _, m := range spec.Mounts {
		if m.Destination == path {
			parent := filepath.Dir(m.Source)
			return filepath.Base(parent) == "kubernetes.io~empty-dir" && filepath.Base(filepath.Dir(parent)) == "volumes"
		}
	}
	return false
}

// NativeTmpfs finds private memory-backed emptyDirs that must move with
// /dev/shm so open and mapped files are available when CRIU restores them.
func NativeTmpfs(state *types.CheckpointContainerSnapshot) (map[string]string, error) {
	native := make(map[string]string)
	for _, m := range state.Mounts {
		if m.FSType != "tmpfs" || m.ReadOnly || !emptyDirAt(state.OCISpec, m.MountPoint) {
			continue
		}
		size, err := tmpfsSize(state.Mounts, state.RootFS, m.MountPoint)
		if err != nil {
			return nil, err
		}
		native[m.MountPoint] = size
	}
	return native, nil
}

// Require one whole filesystem with no other binds in this mount namespace.
func tmpfsSize(mounts []types.MountInfo, root, path string) (string, error) {
	i := slices.IndexFunc(mounts, func(m types.MountInfo) bool { return m.MountPoint == path })
	if i < 0 {
		return "", fmt.Errorf("missing tmpfs mount at %s", path)
	}
	m := mounts[i]
	if m.Device == "" || m.Root != "/" || m.FSType != "tmpfs" || m.ReadOnly {
		return "", fmt.Errorf("expected a writable tmpfs root at %s", path)
	}
	for j, other := range mounts {
		if j != i && (other.Device == m.Device || other.MountPoint == path || strings.HasPrefix(other.MountPoint, path+"/")) {
			return "", fmt.Errorf("tmpfs at %s conflicts with mount at %s", path, other.MountPoint)
		}
	}
	for opt := range strings.SplitSeq(m.VFSOptions, ",") {
		if strings.HasPrefix(opt, "size=") {
			return opt, nil
		}
	}
	// Linux omits size= when the limit matches the tmpfs default. Use
	// total capacity in the same KiB format as mountinfo on other nodes.
	var stat unix.Statfs_t
	if err := unix.Statfs(filepath.Join(root, path), &stat); err != nil {
		return "", fmt.Errorf("statfs %s: %w", path, err)
	}
	if stat.Type != unix.TMPFS_MAGIC || stat.Blocks == 0 || stat.Bsize <= 0 {
		return "", fmt.Errorf("expected a size-limited tmpfs at %s", path)
	}
	return fmt.Sprintf("size=%dk", stat.Blocks*uint64(stat.Bsize)/1024), nil
}

// ValidateNativeTmpfs checks the placeholder's OCI mounts before entering
// its namespaces. This check also applies when compatibility checks are off.
func ValidateNativeTmpfs(spec *specs.Spec, dump types.CRIUDumpManifest) error {
	for path := range dump.NativeTmpfs {
		if !emptyDirAt(spec, path) {
			return fmt.Errorf("expected a destination emptyDir under /dev/shm at %q", path)
		}
	}
	return nil
}

// NativeTmpfsPlan holds the validated child mounts to detach before /dev/shm.
type NativeTmpfsPlan struct {
	paths []string
}

// PrepareNativeTmpfs checks the placeholder's mounts before restore changes the container.
func PrepareNativeTmpfs(dump types.CRIUDumpManifest) (NativeTmpfsPlan, error) {
	mounts, err := readMountInfo("/proc/self/mountinfo")
	if err != nil {
		return NativeTmpfsPlan{}, err
	}
	return prepareNativeTmpfs(dump, mounts)
}

func prepareNativeTmpfs(dump types.CRIUDumpManifest, mounts []types.MountInfo) (NativeTmpfsPlan, error) {
	// Any child left mounted would prevent unmounting /dev/shm, even with an empty plan.
	for _, m := range mounts {
		if _, planned := dump.NativeTmpfs[m.MountPoint]; !planned && strings.HasPrefix(m.MountPoint, "/dev/shm/") {
			return NativeTmpfsPlan{}, fmt.Errorf("unexpected mount %q under /dev/shm", m.MountPoint)
		}
	}
	paths := slices.Sorted(maps.Keys(dump.NativeTmpfs))
	for _, path := range paths {
		if _, external := dump.ExtMnt[path]; !shmChild(path) || external || slices.Contains(dump.SkipMnt, path) {
			return NativeTmpfsPlan{}, fmt.Errorf("invalid native tmpfs mount plan for %q", path)
		}
		size, err := tmpfsSize(mounts, "/", path)
		if err != nil {
			return NativeTmpfsPlan{}, err
		}
		if size != dump.NativeTmpfs[path] {
			return NativeTmpfsPlan{}, fmt.Errorf("%s tmpfs size mismatch: got %s, checkpoint requires %s", path, size, dump.NativeTmpfs[path])
		}
	}
	return NativeTmpfsPlan{paths: paths}, nil
}

// Unmount detaches the child mounts so CRIU can recreate them.
func (plan NativeTmpfsPlan) Unmount(unmount func(string, int) error) error {
	for _, path := range plan.paths {
		if err := unmount(path, unix.UMOUNT_NOFOLLOW); err != nil {
			return fmt.Errorf("unmount %s before CRIU restore: %w", path, err)
		}
	}
	return nil
}
