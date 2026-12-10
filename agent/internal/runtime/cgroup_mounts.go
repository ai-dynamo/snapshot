// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/moby/sys/mountinfo"
)

const selfMountInfoPath = "/proc/self/mountinfo"

// NormalizeCgroupPath canonicalizes a cgroup path relative to a hierarchy root
// so it always starts with "/" and contains no redundant separators.
func NormalizeCgroupPath(path string) string {
	path = strings.TrimSpace(path)
	if path == "" {
		return "/"
	}
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	return filepath.Clean(path)
}

// CgroupMounts resolves logical cgroup paths (from /proc/<pid>/cgroup or
// cgroup.img) onto host filesystem directories using mountinfo, accounting for
// subtree mounts where mountinfo.Info.Root != "/".
type CgroupMounts struct {
	hostRoot string
	mounts   []*mountinfo.Info
}

// LoadHostCgroupMounts parses /proc/self/mountinfo against HostCgroupPath.
func LoadHostCgroupMounts() *CgroupMounts {
	return LoadCgroupMounts(HostCgroupPath, selfMountInfoPath)
}

// LoadCgroupMounts parses mountInfoPath and retains cgroup/cgroup2 entries.
// Unreadable mountinfo falls back gracefully to default paths under hostCgroupRoot.
func LoadCgroupMounts(hostCgroupRoot, mountInfoPath string) *CgroupMounts {
	m := &CgroupMounts{hostRoot: filepath.Clean(hostCgroupRoot)}
	f, err := os.Open(mountInfoPath)
	if err != nil {
		return m
	}
	defer f.Close()

	infos, err := mountinfo.GetMountsFromReader(f, nil)
	if err != nil {
		return m
	}
	for _, info := range infos {
		if info.FSType == "cgroup" || info.FSType == "cgroup2" {
			m.mounts = append(m.mounts, info)
		}
	}
	return m
}

// ResolveDir resolves the host directory for controllers (empty or [""] for v2)
// and cgPath, returning the resolved host path and whether it exists as a directory.
func (m *CgroupMounts) ResolveDir(controllers []string, cgPath string) (string, bool) {
	return m.resolve(controllers, cgPath, func(candidate string) bool {
		info, err := os.Stat(candidate)
		return err == nil && info.IsDir()
	})
}

// ResolveControlFile resolves the host directory containing controlFile (such as
// "cgroup.freeze" or "freezer.state") for controllers and cgPath.
func (m *CgroupMounts) ResolveControlFile(controllers []string, cgPath, controlFile string) (string, bool) {
	return m.resolve(controllers, cgPath, func(candidate string) bool {
		_, err := os.Stat(filepath.Join(candidate, controlFile))
		return err == nil
	})
}

func (m *CgroupMounts) resolve(controllers []string, cgPath string, match func(string) bool) (string, bool) {
	isV2 := isUnifiedControllerList(controllers)
	cleanPath := NormalizeCgroupPath(cgPath)

	var (
		firstCandidate   string
		fallbackExisting string
	)
	for _, info := range m.mounts {
		if !mountMatchesControllers(info, isV2, controllers) {
			continue
		}
		rel, ok := relativeToMountRoot(cleanPath, info.Root)
		if !ok {
			continue
		}
		candidate := filepath.Join(info.Mountpoint, rel)
		if firstCandidate == "" {
			firstCandidate = candidate
		}
		if !match(candidate) {
			continue
		}
		if isUnderRoot(info.Mountpoint, m.hostRoot) {
			return candidate, true
		}
		if fallbackExisting == "" {
			fallbackExisting = candidate
		}
	}

	if fallbackExisting != "" {
		return fallbackExisting, true
	}

	fallback := m.defaultPath(isV2, controllers, cleanPath)
	if match(fallback) {
		return fallback, true
	}
	if firstCandidate != "" {
		return firstCandidate, false
	}
	return fallback, false
}

func (m *CgroupMounts) defaultPath(isV2 bool, controllers []string, cleanPath string) string {
	if isV2 {
		return filepath.Join(m.hostRoot, cleanPath)
	}
	ctrlDir := strings.TrimPrefix(strings.Join(controllers, ","), "name=")
	return filepath.Join(m.hostRoot, ctrlDir, cleanPath)
}

func isUnifiedControllerList(controllers []string) bool {
	return len(controllers) == 0 || (len(controllers) == 1 && controllers[0] == "")
}

func mountMatchesControllers(info *mountinfo.Info, isV2 bool, controllers []string) bool {
	if isV2 {
		return info.FSType == "cgroup2"
	}
	if info.FSType != "cgroup" {
		return false
	}
	opts := strings.Split(info.VFSOptions, ",")
	for _, ctrl := range controllers {
		if !slices.Contains(opts, ctrl) {
			return false
		}
	}
	return true
}

func relativeToMountRoot(cleanPath, mountRoot string) (string, bool) {
	cleanMountRoot := NormalizeCgroupPath(mountRoot)
	if cleanMountRoot == "/" {
		return strings.TrimPrefix(cleanPath, "/"), true
	}
	if cleanPath == cleanMountRoot {
		return "", true
	}
	if strings.HasPrefix(cleanPath, cleanMountRoot+"/") {
		return strings.TrimPrefix(cleanPath, cleanMountRoot+"/"), true
	}
	return "", false
}

func isUnderRoot(path, root string) bool {
	cleanPath := filepath.Clean(path)
	return cleanPath == root || strings.HasPrefix(cleanPath, root+"/")
}
