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
		if group.Path == "" {
			return nil, fmt.Errorf("empty cgroup path for PID %d", pid)
		}
		groups[i].Path = filepath.Clean("/" + group.Path)
	}
	return groups, nil
}

// ResolveCgroupRootsFromProc maps each destination hierarchy to one CRIU root.
func ResolveCgroupRootsFromProc(procRoot string, pid int) ([]*criurpc.CgroupRoot, error) {
	groups, err := readCgroups(procRoot, pid)
	if err != nil {
		return nil, err
	}
	roots := make([]*criurpc.CgroupRoot, 0, len(groups))
	for _, group := range groups {
		// CRIU uses an explicit empty controller for v2 and nil for a global root.
		roots = append(roots, &criurpc.CgroupRoot{
			Ctrl: proto.String(strings.Join(group.Controllers, ",")),
			Path: proto.String(group.Path),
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

	// On hybrid hosts, try v2 first and fall back to v1 if cgroup.freeze is absent.
	for _, h := range []struct{ path, fsType, controller, file string }{
		{unified, "cgroup2", "", "cgroup.freeze"},
		{freezer, "cgroup", "freezer", "freezer.state"},
	} {
		if h.path == "" {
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
			if _, err := os.Stat(filepath.Join(dir, h.file)); err != nil {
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
		if _, err := os.Stat(filepath.Join(dir, h.file)); err == nil {
			return dir
		}
	}
	return ""
}
