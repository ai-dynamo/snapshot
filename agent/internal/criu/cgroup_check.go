// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package criu

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	criucgroup "github.com/checkpoint-restore/go-criu/v8/crit/images/cgroup"
	criurpc "github.com/checkpoint-restore/go-criu/v8/rpc"
	"golang.org/x/sys/unix"

	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
)

const cgroupImageFilename = "cgroup.img"

// CheckDestinationCgroupHierarchy validates checkpoint cgroup.img controllers
// against the destination container's resolved CgroupRoots before CRIU runs,
// uniformly across cgroup v1, cgroup v2, and hybrid hosts.
//
// In both "soft" and "none" modes, every controller recorded in cgroup.img must
// resolve to a destination root so CRIU cannot silently fall back to a source
// container cgroup. In "none" mode (CG_NONE), every required destination cgroup
// directory — including any nested child cgroups recorded in cgroup.img — must
// already exist on the host cgroupfs.
func CheckDestinationCgroupHierarchy(checkpointDir, manageCgroupsMode string, cgroupRoots []types.CgroupRoot) error {
	return checkDestinationCgroupHierarchy(
		checkpointDir,
		manageCgroupsMode,
		cgroupRoots,
		snapshotruntime.LoadHostCgroupMounts(),
	)
}

func checkDestinationCgroupHierarchy(
	checkpointDir, manageCgroupsMode string,
	cgroupRoots []types.CgroupRoot,
	mounts *snapshotruntime.CgroupMounts,
) error {
	if checkpointDir == "" || len(cgroupRoots) == 0 {
		return nil
	}
	cgMode, _, err := parseManageCgroupsMode(manageCgroupsMode)
	if err != nil {
		return fmt.Errorf("invalid cgroup mode: %w", err)
	}
	if err := validateRestoreManageCgroupsMode(cgMode, cgroupRoots); err != nil {
		return err
	}

	image, err := decodeImage(checkpointDir, cgroupImageFilename, &criucgroup.CgroupEntry{})
	if err != nil {
		if errors.Is(err, unix.ENOENT) || errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	if len(image.Entries) == 0 {
		return nil
	}

	ce, ok := image.Entries[0].Message.(*criucgroup.CgroupEntry)
	if !ok {
		return fmt.Errorf("unexpected %s entry type %T", cgroupImageFilename, image.Entries[0].Message)
	}

	for _, ctrl := range ce.GetControllers() {
		cnames := ctrl.GetCnames()
		if len(cnames) == 0 {
			return fmt.Errorf("%s contains a controller entry with no controller names", cgroupImageFilename)
		}
		destRoot, err := matchDestinationCgroupRoot(cnames, cgroupRoots)
		if err != nil {
			return err
		}

		if cgMode != criurpc.CriuCgMode_CG_NONE {
			continue
		}

		for _, cgPath := range collectRequiredCgroupPaths(destRoot, ctrl.GetDirs()) {
			hostDir, exists := mounts.ResolveDir(cnames, cgPath)
			if !exists {
				return fmt.Errorf(
					"destination cgroup directory %s (controller %q, cgroup path %s) does not exist for manageCgroupsMode \"none\"",
					hostDir, strings.Join(cnames, ","), cgPath,
				)
			}
		}
	}

	return nil
}

// matchDestinationCgroupRoot mirrors CRIU's rewrite_cgroup_roots controller matching.
func matchDestinationCgroupRoot(cnames []string, cgroupRoots []types.CgroupRoot) (string, error) {
	isV2 := len(cnames) == 1 && cnames[0] == ""
	var globalRoot string
	for _, r := range cgroupRoots {
		if r.IsGlobal() {
			globalRoot = snapshotruntime.NormalizeCgroupPath(r.Path)
		}
	}

	if isV2 {
		for _, r := range cgroupRoots {
			if r.IsUnified() {
				return snapshotruntime.NormalizeCgroupPath(r.Path), nil
			}
		}
		return "", fmt.Errorf("checkpoint unified cgroup v2 controller has no destination cgroup root mapping")
	}

	var matchedRoot string
	matched := make([]bool, len(cnames))
	for _, r := range cgroupRoots {
		rootCtrls := r.Controllers()
		if len(rootCtrls) == 0 {
			continue
		}
		rootPath := snapshotruntime.NormalizeCgroupPath(r.Path)
		for i, cname := range cnames {
			if slices.Contains(rootCtrls, cname) {
				if matchedRoot != "" && matchedRoot != rootPath {
					return "", fmt.Errorf("destination cgroup path mismatch for co-mounted controllers %q: %q vs %q",
						strings.Join(cnames, ","), matchedRoot, rootPath)
				}
				matchedRoot = rootPath
				matched[i] = true
			}
		}
	}

	allMatched := true
	anyMatched := false
	for _, m := range matched {
		allMatched = allMatched && m
		anyMatched = anyMatched || m
	}

	if allMatched {
		return matchedRoot, nil
	}
	if !anyMatched && globalRoot != "" {
		return globalRoot, nil
	}
	return "", fmt.Errorf("checkpoint cgroup controller %q has no complete destination cgroup root mapping", strings.Join(cnames, ","))
}

func collectRequiredCgroupPaths(destRoot string, dirs []*criucgroup.CgroupDirEntry) []string {
	if len(dirs) == 0 {
		return []string{destRoot}
	}
	var out []string
	var walk func(parent string, entries []*criucgroup.CgroupDirEntry, isTopLevel bool)
	walk = func(parent string, entries []*criucgroup.CgroupDirEntry, isTopLevel bool) {
		for _, entry := range entries {
			cur := destRoot
			if !isTopLevel {
				cur = snapshotruntime.NormalizeCgroupPath(filepath.Join(parent, entry.GetDirName()))
			}
			out = append(out, cur)
			if len(entry.GetChildren()) > 0 {
				walk(cur, entry.GetChildren(), false)
			}
		}
	}
	walk(destRoot, dirs, true)
	return out
}
