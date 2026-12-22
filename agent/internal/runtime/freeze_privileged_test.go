// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// busyTaskInOwnCgroup starts a busy loop in a new cgroup below the test's own,
// and returns the cgroup and the loop. Both are gone when the test ends.
func busyTaskInOwnCgroup(t *testing.T) (string, *exec.Cmd) {
	t.Helper()
	if os.Getenv("SNAPSHOT_PRIVILEGED_TESTS") != "1" {
		t.Skip("set SNAPSHOT_PRIVILEGED_TESTS=1 in a privileged Linux environment")
	}
	own, err := ResolveCgroupRootFromHostPID(os.Getpid())
	if err != nil {
		// HostProcPath is the host's /proc in the agent. Here the test's own
		// /proc serves.
		data, readErr := os.ReadFile("/proc/self/cgroup")
		if readErr != nil {
			t.Fatal(err)
		}
		own = strings.TrimPrefix(strings.TrimSpace(string(data)), "0::")
	}
	cgroup, err := os.MkdirTemp(filepath.Join(HostCgroupPath, own), "freeze-test-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Remove(cgroup) })

	busy := exec.Command("sh", "-c", "while :; do :; done")
	if err := busy.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = ThawCgroup(cgroup)
		_ = busy.Process.Kill()
		_ = busy.Wait()
	})
	if err := os.WriteFile(filepath.Join(cgroup, "cgroup.procs"), []byte(strconv.Itoa(busy.Process.Pid)), 0); err != nil {
		t.Fatal(err)
	}
	return cgroup, busy
}

// A frozen task runs no code: a busy loop's CPU time stops, and goes on after
// the thaw.
func TestFreezeCgroupStopsItsTasksUntilTheThaw(t *testing.T) {
	cgroup, busy := busyTaskInOwnCgroup(t)

	if err := FreezeCgroup(context.Background(), cgroup, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	before := cpuTicks(t, busy.Process.Pid)
	time.Sleep(300 * time.Millisecond)
	if after := cpuTicks(t, busy.Process.Pid); after != before {
		t.Errorf("a frozen task ran: its CPU time went from %d to %d ticks", before, after)
	}
	if err := ThawCgroup(cgroup); err != nil {
		t.Fatal(err)
	}
	before = cpuTicks(t, busy.Process.Pid)
	time.Sleep(300 * time.Millisecond)
	if after := cpuTicks(t, busy.Process.Pid); after == before {
		t.Error("the task did not run after the thaw")
	}
}

// SIGKILL ends a frozen task without a thaw, so whoever ends a source that a
// capture left frozen needs to know nothing of the freeze.
func TestAFrozenTaskEndsOnSIGKILL(t *testing.T) {
	cgroup, busy := busyTaskInOwnCgroup(t)
	if err := FreezeCgroup(context.Background(), cgroup, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	if err := busy.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	ended := make(chan struct{})
	go func() {
		_ = busy.Wait()
		close(ended)
	}()
	select {
	case <-ended:
	case <-time.After(5 * time.Second):
		t.Fatal("the frozen task did not end within 5 s of SIGKILL")
	}
	// The kernel takes a task out of its cgroup after its parent can reap it.
	deadline := time.Now().Add(5 * time.Second)
	for {
		events, err := os.ReadFile(filepath.Join(cgroup, "cgroup.events"))
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(events), "populated 0") {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the cgroup still has a task: cgroup.events is %q", events)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// cpuTicks returns the user and system time of pid, in clock ticks.
func cpuTicks(t *testing.T, pid int) int {
	t.Helper()
	stat, err := os.ReadFile(filepath.Join("/proc", strconv.Itoa(pid), "stat"))
	if err != nil {
		t.Fatal(err)
	}
	// The fields after the command name, which ends with the last ')'.
	fields := strings.Fields(string(stat[strings.LastIndexByte(string(stat), ')')+1:]))
	utime, _ := strconv.Atoi(fields[11])
	stime, _ := strconv.Atoi(fields[12])
	return utime + stime
}
