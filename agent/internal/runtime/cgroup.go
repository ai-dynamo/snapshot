// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

const HostCgroupPath = "/sys/fs/cgroup"

// ErrCgroupV1Unsupported identifies a destination without a unified v2 hierarchy.
var ErrCgroupV1Unsupported = errors.New("cgroup v1 is not supported; Snapshot restore requires cgroup v2")

// ResolveCgroupRootFromHostPID reads the unified cgroup v2 path for a PID via /host/proc.
func ResolveCgroupRootFromHostPID(pid int) (string, error) {
	cgroupFile := filepath.Join(HostProcPath, strconv.Itoa(pid), "cgroup")
	data, err := os.ReadFile(cgroupFile)
	if err != nil {
		return "", fmt.Errorf("failed reading %s: %w", cgroupFile, err)
	}

	root, err := parseCgroupRoot(string(data))
	if err != nil {
		return "", fmt.Errorf("resolve cgroup root from %s: %w", cgroupFile, err)
	}
	return root, nil
}

func parseCgroupRoot(data string) (string, error) {
	hasV1 := false
	for _, line := range strings.Split(strings.TrimSpace(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || !strings.HasPrefix(line, "0::") {
			fields := strings.SplitN(line, ":", 3)
			if len(fields) == 3 && fields[1] != "" {
				id, err := strconv.Atoi(fields[0])
				hasV1 = hasV1 || (err == nil && id > 0)
			}
			continue
		}
		path := strings.TrimPrefix(line, "0::")
		if path == "" {
			return "/", nil
		}
		if !strings.HasPrefix(path, "/") {
			path = "/" + path
		}
		return filepath.Clean(path), nil
	}

	if hasV1 {
		return "", ErrCgroupV1Unsupported
	}
	return "", errors.New("unified cgroup entry not found")
}
