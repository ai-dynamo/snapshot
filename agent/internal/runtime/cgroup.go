// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	criurpc "github.com/checkpoint-restore/go-criu/v8/rpc"
	"github.com/moby/sys/mountinfo"
	"github.com/prometheus/procfs"
	"google.golang.org/protobuf/proto"

	"github.com/ai-dynamo/snapshot/agent/internal/types"
)

const HostCgroupPath = "/sys/fs/cgroup"

func readCgroups(procRoot string, pid int) ([]procfs.Cgroup, error) {
	fs, err := procfs.NewFS(procRoot)
	if err != nil {
		return nil, err
	}
	proc, err := fs.Proc(pid)
	if err != nil {
		return nil, err
	}
	groups, err := proc.Cgroups()
	if err != nil {
		return nil, fmt.Errorf("read cgroups for PID %d: %w", pid, err)
	}
	if len(groups) == 0 {
		return nil, fmt.Errorf("no cgroups for PID %d", pid)
	}
	for i, group := range groups {
		if group.Path != "" {
			continue
		}
		// Keep the unified root convention used by the v2 lookup.
		if group.HierarchyID == 0 && len(group.Controllers) == 0 {
			groups[i].Path = "/"
			continue
		}
		return nil, fmt.Errorf("empty cgroup path for PID %d", pid)
	}
	return groups, nil
}

// ResolveDumpControllers preserves the exact hierarchy names used by CRIU.
// The v1 allowlist tolerates absent controllers but must match at least one
// hierarchy. Controllers mounted together cannot be captured independently.
func ResolveDumpControllers(procRoot string, pid int, selected []string, mode criurpc.CriuCgMode) ([]string, error) {
	if len(selected) == 0 && (types.PreservesCgroupPolicy(mode) || mode == criurpc.CriuCgMode_IGNORE) {
		return nil, nil
	}
	groups, err := readCgroups(procRoot, pid)
	if err != nil {
		return nil, err
	}
	if len(groups) == 1 && len(groups[0].Controllers) == 0 {
		return nil, nil
	}
	if !types.PreservesCgroupPolicy(mode) {
		return nil, errors.New("remapping cgroup v1 requires manageCgroupsMode soft or none")
	}
	var controllers []string
	for _, group := range groups {
		if len(group.Controllers) == 0 {
			return nil, errors.New("cgroupV1DumpControllers cannot filter a hybrid hierarchy without dropping cgroup v2")
		}
		matches := 0
		for _, name := range group.Controllers {
			if slices.Contains(selected, name) {
				matches++
			}
		}
		if matches == 0 {
			continue
		}
		hierarchy := strings.Join(group.Controllers, ",")
		if matches != len(group.Controllers) {
			return nil, fmt.Errorf("cgroupV1DumpControllers must select all or none of the co-mounted controllers %q", hierarchy)
		}
		controllers = append(controllers, hierarchy)
	}
	if len(controllers) == 0 {
		return nil, fmt.Errorf("cgroupV1DumpControllers %q matched no hierarchy for PID %d", selected, pid)
	}
	return controllers, nil
}

// ResolveCgroupRootsFromProc maps each destination hierarchy to one CRIU root.
func ResolveCgroupRootsFromProc(procRoot string, pid int) ([]*criurpc.CgroupRoot, error) {
	groups, err := readCgroups(procRoot, pid)
	if err != nil {
		return nil, err
	}
	roots := make([]*criurpc.CgroupRoot, 0, len(groups))
	for _, group := range groups {
		// A relative path outside the observed cgroup namespace cannot safely
		// be turned into a host path by stripping leading parent components.
		if slices.Contains(strings.Split(group.Path, "/"), "..") {
			return nil, fmt.Errorf("cgroup path outside the visible hierarchy for PID %d", pid)
		}
		// CRIU uses an explicit empty controller for v2 and nil for a global root.
		roots = append(roots, &criurpc.CgroupRoot{
			Ctrl: proto.String(strings.Join(group.Controllers, ",")),
			Path: proto.String(filepath.Clean("/" + group.Path)),
		})
	}
	return roots, nil
}

// ResolveFreezeCgroupFromHostPID finds the directory for CRIU's --freeze-cgroup.
func ResolveFreezeCgroupFromHostPID(pid int) (string, error) {
	groups, err := readCgroups(HostProcPath, pid)
	if err != nil {
		return "", err
	}
	// The standard paths can still work when mountinfo is unavailable.
	mounts, mountErr := mountinfo.GetMounts(mountinfo.FSTypeFilter("cgroup", "cgroup2"))
	if dir := resolveFreezeCgroup(groups, mounts, HostCgroupPath); dir != "" {
		return dir, nil
	}
	return "", errors.Join(fmt.Errorf("no usable freezer cgroup for PID %d", pid), mountErr)
}

func resolveFreezeCgroup(groups []procfs.Cgroup, mounts []*mountinfo.Info, hostRoot string) string {
	var unified, freezer string
	for _, group := range groups {
		switch {
		case len(group.Controllers) == 0:
			unified = group.Path
		case slices.Contains(group.Controllers, "freezer"):
			freezer = group.Path
		}
	}

	// On hybrid hosts, try v2 first and fall back to v1 if cgroup.freeze is unusable.
	for _, h := range []struct{ path, fsType, controller, file string }{
		{unified, "cgroup2", "", "cgroup.freeze"},
		{freezer, "cgroup", "freezer", "freezer.state"},
	} {
		if h.path == "" || h.path == "/" || slices.Contains(strings.Split(h.path, "/"), "..") {
			continue
		}
		var fallback string
		for _, m := range mounts {
			if m.FSType != h.fsType || (h.controller != "" && !slices.Contains(strings.Split(m.VFSOptions, ","), h.controller)) {
				continue
			}
			// A bind mount can expose only a subtree of the hierarchy.
			rel, err := filepath.Rel(m.Root, h.path)
			if err != nil || !filepath.IsLocal(rel) {
				continue
			}
			dir := filepath.Join(m.Mountpoint, rel)
			if !canOpenFreezer(filepath.Join(dir, h.file)) {
				continue
			}
			if m.Mountpoint == hostRoot || strings.HasPrefix(m.Mountpoint, hostRoot+"/") {
				return dir
			}
			if fallback == "" {
				fallback = dir
			}
		}
		if fallback != "" {
			return fallback
		}
		dir := filepath.Join(hostRoot, h.controller, h.path)
		if canOpenFreezer(filepath.Join(dir, h.file)) {
			return dir
		}
	}
	// Without a usable freezer, the caller can omit --freeze-cgroup.
	return ""
}

// Probe the same access CRIU needs without changing the freeze state.
// A read-only bind mount can expose a control file with writable mode bits.
func canOpenFreezer(path string) bool {
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return false
	}
	return f.Close() == nil
}
