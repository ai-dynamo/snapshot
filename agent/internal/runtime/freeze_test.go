// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// fakeCgroup returns a directory with the two files of a cgroup that a freeze
// uses, cgroup.events saying frozen.
func fakeCgroup(t *testing.T, frozen string) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "cgroup.freeze"), []byte("0\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "cgroup.events"), []byte("populated 1\nfrozen "+frozen+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	return dir
}

func freezeValue(t *testing.T, cgroup string) string {
	t.Helper()
	value, err := os.ReadFile(filepath.Join(cgroup, "cgroup.freeze"))
	if err != nil {
		t.Fatal(err)
	}
	return strings.TrimSpace(string(value))
}

func TestFreezeCgroupReturnsOnceTheKernelReportsItFrozen(t *testing.T) {
	cgroup := fakeCgroup(t, "1")
	if err := FreezeCgroup(context.Background(), cgroup, time.Second); err != nil {
		t.Fatal(err)
	}
	if got := freezeValue(t, cgroup); got != "1" {
		t.Errorf("cgroup.freeze = %q, want 1", got)
	}
}

func TestFreezeCgroupThatTimesOutThawsTheCgroup(t *testing.T) {
	cgroup := fakeCgroup(t, "0")
	err := FreezeCgroup(context.Background(), cgroup, 50*time.Millisecond)
	if err == nil || !strings.Contains(err.Error(), "uninterruptible sleep") {
		t.Fatalf("FreezeCgroup = %v, want a timeout that names the likely cause", err)
	}
	// A capture reads context.DeadlineExceeded as its own deadline passing.
	if errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("FreezeCgroup = %v, want an error that is not context.DeadlineExceeded", err)
	}
	if got := freezeValue(t, cgroup); got != "0" {
		t.Errorf("cgroup.freeze = %q after the timeout, want 0", got)
	}
}

func TestFreezeCgroupThatItsContextEndsThawsTheCgroup(t *testing.T) {
	cgroup := fakeCgroup(t, "0")
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	err := FreezeCgroup(ctx, cgroup, time.Minute)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("FreezeCgroup = %v, want context.DeadlineExceeded", err)
	}
	if got := freezeValue(t, cgroup); got != "0" {
		t.Errorf("cgroup.freeze = %q after the context ended, want 0", got)
	}
}

func TestFreezeCgroupFailsOnACgroupWithoutTheFrozenEntry(t *testing.T) {
	cgroup := fakeCgroup(t, "1")
	if err := os.WriteFile(filepath.Join(cgroup, "cgroup.events"), []byte("populated 1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := FreezeCgroup(context.Background(), cgroup, time.Second); err == nil {
		t.Fatal("FreezeCgroup succeeded without a frozen entry in cgroup.events")
	}
	if got := freezeValue(t, cgroup); got != "0" {
		t.Errorf("cgroup.freeze = %q after the failure, want 0", got)
	}
}

func TestThawCgroupOfAGoneCgroupSucceeds(t *testing.T) {
	if err := ThawCgroup(filepath.Join(t.TempDir(), "gone")); err != nil {
		t.Fatal(err)
	}
}

func TestCheckCgroupFreezeAcceptsACgroupThatReportsItsFreeze(t *testing.T) {
	cgroup := fakeCgroup(t, "0")
	if err := CheckCgroupFreeze(cgroup); err != nil {
		t.Fatal(err)
	}
	if got := freezeValue(t, cgroup); got != "0" {
		t.Errorf("the check wrote %q to cgroup.freeze", got)
	}
}

func TestCheckCgroupFreezeRefusesACgroupItCannotFreeze(t *testing.T) {
	for name, remove := range map[string]string{
		"without cgroup.freeze": "cgroup.freeze",
		"without cgroup.events": "cgroup.events",
	} {
		t.Run(name, func(t *testing.T) {
			cgroup := fakeCgroup(t, "0")
			if err := os.Remove(filepath.Join(cgroup, remove)); err != nil {
				t.Fatal(err)
			}
			if err := CheckCgroupFreeze(cgroup); err == nil {
				t.Error("the check accepted the cgroup")
			}
		})
	}
}
