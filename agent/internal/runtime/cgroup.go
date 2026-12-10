// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/prometheus/procfs"

	"github.com/ai-dynamo/snapshot/agent/internal/types"
)

const HostCgroupPath = "/sys/fs/cgroup"

// cgroupMembership is the unified internal representation of a process's
// /proc/<pid>/cgroup entries, shared by root resolution, freezer lookup, and
// post-restore verification.
type cgroupMembership struct {
	hasUnified  bool
	unifiedPath string
	controllers map[string]string
	v1Roots     []types.CgroupRoot
}

func parseCgroupMembership(entries []procfs.Cgroup) (*cgroupMembership, error) {
	m := &cgroupMembership{
		controllers: make(map[string]string),
	}

	for _, entry := range entries {
		if entry.HierarchyID < 0 {
			return nil, fmt.Errorf("invalid negative hierarchy ID %d", entry.HierarchyID)
		}
		cleanPath := NormalizeCgroupPath(entry.Path)

		if entry.HierarchyID == 0 && len(entry.Controllers) == 0 {
			if m.hasUnified && m.unifiedPath != cleanPath {
				return nil, fmt.Errorf("conflicting unified cgroup entries: %q vs %q", m.unifiedPath, cleanPath)
			}
			m.hasUnified = true
			m.unifiedPath = cleanPath
			continue
		}

		if entry.HierarchyID == 0 || len(entry.Controllers) == 0 {
			return nil, fmt.Errorf("invalid cgroup entry hierarchy=%d controllers=%v", entry.HierarchyID, entry.Controllers)
		}

		normalizedCtrls := make([]string, 0, len(entry.Controllers))
		for _, rawCtrl := range entry.Controllers {
			ctrl := strings.TrimSpace(rawCtrl)
			if ctrl == "" {
				return nil, fmt.Errorf("empty controller name in hierarchy %d", entry.HierarchyID)
			}
			if prev, exists := m.controllers[ctrl]; exists && prev != cleanPath {
				return nil, fmt.Errorf("conflicting paths for controller %q: %q vs %q", ctrl, prev, cleanPath)
			}
			m.controllers[ctrl] = cleanPath
			normalizedCtrls = append(normalizedCtrls, ctrl)
		}

		m.v1Roots = append(m.v1Roots, types.NewV1CgroupRoot(strings.Join(normalizedCtrls, ","), cleanPath))
	}

	if !m.hasUnified && len(m.v1Roots) == 0 {
		return nil, fmt.Errorf("no cgroup entries found")
	}
	return m, nil
}

func (m *cgroupMembership) toCgroupRoots() []types.CgroupRoot {
	// Pure cgroup v2: leave Controller nil so CRIU uses the global cgroup root.
	if m.hasUnified && len(m.v1Roots) == 0 {
		return []types.CgroupRoot{types.NewGlobalCgroupRoot(m.unifiedPath)}
	}
	roots := make([]types.CgroupRoot, len(m.v1Roots), len(m.v1Roots)+1)
	copy(roots, m.v1Roots)
	// Hybrid cgroup v1 + v2: emit an explicit empty controller ("") for the
	// unified hierarchy so CRIU applies it only to v2 and never as a fallback
	// for an unmatched v1 controller.
	if m.hasUnified {
		roots = append(roots, types.NewUnifiedCgroupRoot(m.unifiedPath))
	}
	return roots
}

// ResolveCgroupRootsFromHostPID reads the destination container's cgroup
// memberships from /host/proc/<pid>/cgroup for cgroup v2, cgroup v1, and hybrid
// hosts.
func ResolveCgroupRootsFromHostPID(pid int) ([]types.CgroupRoot, error) {
	return ResolveCgroupRootsFromProc(HostProcPath, pid)
}

// ResolveCgroupRootsFromProc parses <procRoot>/<pid>/cgroup via procfs and
// produces CRIU-compatible cgroup root remapping entries.
func ResolveCgroupRootsFromProc(procRoot string, pid int) ([]types.CgroupRoot, error) {
	entries, err := readProcCgroups(procRoot, pid)
	if err != nil {
		return nil, err
	}
	membership, err := parseCgroupMembership(entries)
	if err != nil {
		return nil, fmt.Errorf("resolve cgroup roots from %s/%d/cgroup: %w", procRoot, pid, err)
	}
	return membership.toCgroupRoots(), nil
}

// ResolveFreezeCgroupFromHostPID resolves the host filesystem path suitable for
// CRIU's --freeze-cgroup option. It supports both cgroup v2 (cgroup.freeze) and
// cgroup v1 (freezer.state).
func ResolveFreezeCgroupFromHostPID(pid int) (string, error) {
	return resolveFreezeCgroup(HostProcPath, HostCgroupPath, selfMountInfoPath, pid)
}

func resolveFreezeCgroup(procRoot, hostCgroupRoot, mountInfoPath string, pid int) (string, error) {
	entries, err := readProcCgroups(procRoot, pid)
	if err != nil {
		return "", err
	}
	membership, err := parseCgroupMembership(entries)
	if err != nil {
		return "", err
	}

	mounts := LoadCgroupMounts(hostCgroupRoot, mountInfoPath)
	if membership.hasUnified {
		if dir, ok := mounts.ResolveControlFile(nil, membership.unifiedPath, "cgroup.freeze"); ok {
			return dir, nil
		}
	}
	if freezerPath, ok := membership.controllers["freezer"]; ok {
		if dir, found := mounts.ResolveControlFile([]string{"freezer"}, freezerPath, "freezer.state"); found {
			return dir, nil
		}
		return "", fmt.Errorf("cgroup v1 freezer control file not found for cgroup path %s", freezerPath)
	}
	return "", fmt.Errorf("no usable cgroup v2 or v1 freezer hierarchy found for PID %d", pid)
}

func readProcCgroups(procRoot string, pid int) ([]procfs.Cgroup, error) {
	fs, err := procfs.NewFS(procRoot)
	if err != nil {
		return nil, fmt.Errorf("open procfs %s: %w", procRoot, err)
	}
	proc, err := fs.Proc(pid)
	if err != nil {
		return nil, fmt.Errorf("lookup PID %d in %s: %w", pid, procRoot, err)
	}
	entries, err := proc.Cgroups()
	if err != nil {
		return nil, fmt.Errorf("read cgroups for PID %d in %s: %w", pid, procRoot, err)
	}
	return entries, nil
}

// VerifyProcessTreeCgroups checks that every restored process and thread rooted
// at rootPID resides inside the expected destination cgroup roots.
func VerifyProcessTreeCgroups(procRoot string, processes []ProcessDetails, rootPID int, expected []types.CgroupRoot) error {
	if len(expected) == 0 {
		return nil
	}

	want := expectedMembership(expected)
	for _, pid := range collectRestoredPIDs(processes, rootPID) {
		tids := readThreadIDs(procRoot, pid)
		if len(tids) == 0 {
			entries, err := readProcCgroups(procRoot, pid)
			if err != nil {
				if pid != rootPID && os.IsNotExist(err) {
					continue
				}
				return fmt.Errorf("read restored process %d cgroups: %w", pid, err)
			}
			if err := verifyThreadMembership(pid, pid, entries, want); err != nil {
				return err
			}
			continue
		}

		taskRoot := filepath.Join(procRoot, strconv.Itoa(pid), "task")
		for _, tid := range tids {
			entries, err := readProcCgroups(taskRoot, tid)
			if err != nil {
				if os.IsNotExist(err) {
					continue
				}
				return fmt.Errorf("read restored thread %d (pid %d) cgroups: %w", tid, pid, err)
			}
			if err := verifyThreadMembership(pid, tid, entries, want); err != nil {
				return err
			}
		}
	}
	return nil
}

func expectedMembership(roots []types.CgroupRoot) *cgroupMembership {
	m := &cgroupMembership{controllers: make(map[string]string)}
	for _, root := range roots {
		cleanPath := NormalizeCgroupPath(root.Path)
		if root.IsUnified() {
			m.hasUnified = true
			m.unifiedPath = cleanPath
			continue
		}
		for _, ctrl := range root.Controllers() {
			m.controllers[ctrl] = cleanPath
		}
	}
	return m
}

func verifyThreadMembership(pid, tid int, entries []procfs.Cgroup, want *cgroupMembership) error {
	got, err := parseCgroupMembership(entries)
	if err != nil {
		return fmt.Errorf("parse cgroup memberships for restored pid %d (tid %d): %w", pid, tid, err)
	}

	if want.hasUnified {
		if !got.hasUnified {
			return fmt.Errorf("restored pid %d (tid %d) is missing unified cgroup v2 membership (want %s)", pid, tid, want.unifiedPath)
		}
		if !isSameOrSubCgroup(got.unifiedPath, want.unifiedPath) {
			return fmt.Errorf("restored pid %d (tid %d) unified cgroup %q is outside destination %q", pid, tid, got.unifiedPath, want.unifiedPath)
		}
	}

	ctrls := make([]string, 0, len(want.controllers))
	for ctrl := range want.controllers {
		ctrls = append(ctrls, ctrl)
	}
	sort.Strings(ctrls)
	for _, ctrl := range ctrls {
		wantPath := want.controllers[ctrl]
		gotPath, ok := got.controllers[ctrl]
		if !ok {
			return fmt.Errorf("restored pid %d (tid %d) is missing cgroup v1 controller %q (want %s)", pid, tid, ctrl, wantPath)
		}
		if !isSameOrSubCgroup(gotPath, wantPath) {
			return fmt.Errorf("restored pid %d (tid %d) cgroup controller %q is at %q, outside destination %q", pid, tid, ctrl, gotPath, wantPath)
		}
	}
	return nil
}

func collectRestoredPIDs(processes []ProcessDetails, rootPID int) []int {
	childrenByParent := make(map[int][]int, len(processes))
	for _, p := range processes {
		childrenByParent[p.ParentPID] = append(childrenByParent[p.ParentPID], p.ObservedPID)
	}

	seen := map[int]bool{rootPID: true}
	queue := []int{rootPID}
	pids := make([]int, 0, len(processes))
	for len(queue) > 0 {
		pid := queue[0]
		queue = queue[1:]
		pids = append(pids, pid)
		for _, child := range childrenByParent[pid] {
			if !seen[child] {
				seen[child] = true
				queue = append(queue, child)
			}
		}
	}
	sort.Ints(pids)
	return pids
}

func readThreadIDs(procRoot string, pid int) []int {
	entries, err := os.ReadDir(filepath.Join(procRoot, strconv.Itoa(pid), "task"))
	if err != nil {
		return nil
	}
	tids := make([]int, 0, len(entries))
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		tid, err := strconv.Atoi(entry.Name())
		if err != nil || tid <= 0 {
			continue
		}
		tids = append(tids, tid)
	}
	sort.Ints(tids)
	return tids
}

func isSameOrSubCgroup(actual, expected string) bool {
	if expected == "/" || actual == expected {
		return true
	}
	return strings.HasPrefix(actual, expected+"/")
}
