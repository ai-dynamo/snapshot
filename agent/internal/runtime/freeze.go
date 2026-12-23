// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// freezePollInterval is how often a freeze looks whether the kernel has
// frozen every task of the cgroup.
const freezePollInterval = 5 * time.Millisecond

// FreezeCgroup freezes the processes of the cgroup v2 at cgroupPath and of
// the cgroups below it, and returns once the kernel reports every task frozen.
// A frozen task runs no code, so it sends nothing, and creates no process,
// socket or file, until the cgroup is thawed. The kernel still runs the TCP
// stack of its sockets: it answers what arrives and sends what is queued.
//
// A task in an uninterruptible sleep freezes only once the sleep ends, and
// until then the other tasks stay frozen. A freeze that is not complete within
// timeout, or when ctx ends, thaws the cgroup again and fails, so a failed
// FreezeCgroup leaves the cgroup as it found it. Only the end of ctx makes the
// error a context error: a timeout is a failure of the freeze, not a deadline
// of the caller.
//
// CRIU accepts a cgroup frozen so as its --freeze-cgroup. It seizes the tasks
// without freezing them again, then thaws the cgroup while ptrace holds them,
// and after a dump that fails freezes it again before it lets them go
// (freeze_processes and pstree_switch_state in criu/seize.c). A CRIU that is
// killed in between lets them go thawed.
func FreezeCgroup(ctx context.Context, cgroupPath string, timeout time.Duration) error {
	if err := writeFreeze(cgroupPath, "1"); err != nil {
		return err
	}
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	for {
		frozen, err := cgroupFrozen(cgroupPath)
		if err == nil && frozen {
			return nil
		}
		if err == nil {
			select {
			case <-ctx.Done():
				err = ctx.Err()
			case <-deadline.C:
				err = fmt.Errorf("the kernel did not freeze every task within %s, which a task in an "+
					"uninterruptible sleep can cause", timeout)
			case <-time.After(freezePollInterval):
				continue
			}
		}
		return errors.Join(fmt.Errorf("freeze the cgroup %s: %w", cgroupPath, err), ThawCgroup(cgroupPath))
	}
}

// CheckCgroupFreeze reports why FreezeCgroup could not freeze the cgroup at
// cgroupPath, without changing it: the cgroup is not a cgroup v2, or its
// kernel does not report when a freeze is complete.
func CheckCgroupFreeze(cgroupPath string) error {
	if _, err := os.Stat(filepath.Join(cgroupPath, "cgroup.freeze")); err != nil {
		return fmt.Errorf("the cgroup %s cannot be frozen: %w: check that the node uses cgroup v2", cgroupPath, err)
	}
	_, err := cgroupFrozen(cgroupPath)
	return err
}

// ThawCgroup thaws the cgroup at cgroupPath, which FreezeCgroup froze. The
// tasks run again at once. Thawing a cgroup that is not frozen, or that is
// gone, succeeds.
func ThawCgroup(cgroupPath string) error {
	err := writeFreeze(cgroupPath, "0")
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

// writeFreeze writes value to the cgroup's cgroup.freeze, which it never
// creates: a cgroup that is gone fails with ErrNotExist.
func writeFreeze(cgroupPath, value string) error {
	file, err := os.OpenFile(filepath.Join(cgroupPath, "cgroup.freeze"), os.O_WRONLY|os.O_TRUNC, 0)
	if err == nil {
		_, err = file.WriteString(value)
		err = errors.Join(err, file.Close())
	}
	if err != nil {
		return fmt.Errorf("write %s to cgroup.freeze of %s: %w", value, cgroupPath, err)
	}
	return nil
}

// cgroupFrozen reports whether cgroup.events of the cgroup at cgroupPath says
// that every task of it, and of the cgroups below it, is frozen.
func cgroupFrozen(cgroupPath string) (bool, error) {
	events, err := os.ReadFile(filepath.Join(cgroupPath, "cgroup.events"))
	if err != nil {
		return false, err
	}
	for _, line := range strings.Split(string(events), "\n") {
		if value, ok := strings.CutPrefix(line, "frozen "); ok {
			return strings.TrimSpace(value) == "1", nil
		}
	}
	return false, fmt.Errorf("no frozen entry in cgroup.events of %s: the kernel needs to be Linux 5.2 or later", cgroupPath)
}
