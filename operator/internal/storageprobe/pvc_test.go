// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package storageprobe

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPVCCheckLeavesNoObjectBehind(t *testing.T) {
	mount := t.TempDir()
	err := Default{}.Check(t.Context(), Target{ClusterID: "cluster-a", PVC: &PVC{MountPath: mount, BasePath: "/team-a"}})
	require.NoError(t, err)

	entries, err := os.ReadDir(filepath.Join(mount, "team-a", "artifacts"))
	require.NoError(t, err)
	assert.Empty(t, entries)
}

func TestPVCCheckUsesTheClusterIDInTheObjectName(t *testing.T) {
	mount := t.TempDir()
	artifacts := filepath.Join(mount, "artifacts")
	require.NoError(t, os.MkdirAll(artifacts, 0o755))
	other := filepath.Join(artifacts, accessCheckName("cluster-b"))
	require.NoError(t, os.WriteFile(other, []byte("another cluster"), 0o644))

	require.NoError(t, Default{}.Check(t.Context(), Target{ClusterID: "cluster-a", PVC: &PVC{MountPath: mount, BasePath: "/"}}))

	got, err := os.ReadFile(other)
	require.NoError(t, err)
	assert.Equal(t, "another cluster", string(got))
}

func TestPVCCheckNamesTheStepThatFailed(t *testing.T) {
	mount := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(mount, "artifacts"), nil, 0o644))

	err := Default{}.Check(t.Context(), Target{ClusterID: "c", PVC: &PVC{MountPath: mount, BasePath: "/"}})

	var failure *Failure
	require.ErrorAs(t, err, &failure)
	assert.Equal(t, StepWrite, failure.Step)
	assert.False(t, failure.Credentials)
}

func TestPVCCheckFailsOnAMountThatIsNotThere(t *testing.T) {
	err := Default{}.Check(t.Context(), Target{
		ClusterID: "c", PVC: &PVC{MountPath: filepath.Join(t.TempDir(), "missing"), BasePath: "/"},
	})
	var missing *Failure
	require.ErrorAs(t, err, &missing)
	assert.Equal(t, StepWrite, missing.Step)

	readOnly := t.TempDir()
	require.NoError(t, os.Chmod(readOnly, 0o500))
	t.Cleanup(func() { _ = os.Chmod(readOnly, 0o700) })
	err = Default{}.Check(t.Context(), Target{ClusterID: "c", PVC: &PVC{MountPath: readOnly, BasePath: "/"}})
	if os.Geteuid() != 0 {
		var failure *Failure
		require.ErrorAs(t, err, &failure)
		assert.Equal(t, StepWrite, failure.Step)
	}
}

func TestPVCCheckRefusesABasePathThatLeavesTheClaim(t *testing.T) {
	err := Default{}.Check(t.Context(), Target{ClusterID: "c", PVC: &PVC{MountPath: t.TempDir(), BasePath: "/a/../../b"}})
	var failure *Failure
	require.ErrorAs(t, err, &failure)
	assert.Contains(t, failure.Error(), "leaves the claim")
}

func TestPVCCheckAcceptsADirectoryNameWithTwoDots(t *testing.T) {
	mount := t.TempDir()
	err := Default{}.Check(t.Context(), Target{ClusterID: "c", PVC: &PVC{MountPath: mount, BasePath: "/team..a"}})
	require.NoError(t, err)
}

func TestPVCCheckRemovesAStaleObjectBeforeWriting(t *testing.T) {
	mount := t.TempDir()
	artifacts := filepath.Join(mount, "artifacts")
	require.NoError(t, os.MkdirAll(artifacts, 0o755))
	stale := filepath.Join(artifacts, accessCheckName("c"))
	require.NoError(t, os.WriteFile(stale, []byte("left by an interrupted check"), 0o644))

	require.NoError(t, Default{}.Check(t.Context(), Target{ClusterID: "c", PVC: &PVC{MountPath: mount, BasePath: "/"}}))

	_, err := os.Lstat(stale)
	assert.ErrorIs(t, err, os.ErrNotExist)
}

func TestPVCCheckReturnsWhenTheClaimHangs(t *testing.T) {
	release := make(chan struct{})
	steps := pvcSteps
	pvcSteps = func(string, PVC) error { <-release; return nil }
	t.Cleanup(func() { close(release); pvcSteps = steps })
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()

	err := Default{}.Check(ctx, Target{ClusterID: "c", PVC: &PVC{MountPath: t.TempDir(), BasePath: "/"}})

	var failure *Failure
	require.ErrorAs(t, err, &failure)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestPVCCheckRefusesASecondCheckWhileOneIsStuck(t *testing.T) {
	release := make(chan struct{})
	steps := pvcSteps
	pvcSteps = func(string, PVC) error { <-release; return nil }
	t.Cleanup(func() { close(release); pvcSteps = steps })
	store := &PVC{MountPath: t.TempDir(), BasePath: "/"}
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	require.Error(t, Default{}.Check(ctx, Target{ClusterID: "c", PVC: store}))

	err := Default{}.Check(t.Context(), Target{ClusterID: "c", PVC: store})

	var failure *Failure
	require.ErrorAs(t, err, &failure)
	assert.Contains(t, failure.Error(), "has not returned")
	pvcSteps = steps
	assert.NoError(t, Default{}.Check(t.Context(), Target{ClusterID: "c", PVC: &PVC{MountPath: t.TempDir(), BasePath: "/"}}))
}

func TestPVCCheckStopsOnACancelledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err := Default{}.Check(ctx, Target{ClusterID: "c", PVC: &PVC{MountPath: t.TempDir(), BasePath: "/"}})
	require.Error(t, err)
}

func TestCheckRequiresExactlyOneStore(t *testing.T) {
	assert.Error(t, Default{}.Check(t.Context(), Target{ClusterID: "c"}))
	assert.Error(t, Default{}.Check(t.Context(), Target{ClusterID: "c", PVC: &PVC{}, S3: &S3{}}))
}

func TestPVCCheckDoesNotFollowASymlinkOutOfTheClaim(t *testing.T) {
	mount := t.TempDir()
	outside := filepath.Join(t.TempDir(), "outside")
	require.NoError(t, os.WriteFile(outside, []byte("untouched"), 0o644))
	artifacts := filepath.Join(mount, "artifacts")
	require.NoError(t, os.MkdirAll(artifacts, 0o755))
	require.NoError(t, os.Symlink(outside, filepath.Join(artifacts, accessCheckName("c"))))

	err := Default{}.Check(t.Context(), Target{ClusterID: "c", PVC: &PVC{MountPath: mount, BasePath: "/"}})

	var failure *Failure
	require.ErrorAs(t, err, &failure)
	assert.Equal(t, StepWrite, failure.Step)
	got, err := os.ReadFile(outside)
	require.NoError(t, err)
	assert.Equal(t, "untouched", string(got))
}

func TestPVCCheckDoesNotWriteThroughASymlinkInsideTheClaim(t *testing.T) {
	mount := t.TempDir()
	target := filepath.Join(mount, "snapshot-data")
	require.NoError(t, os.WriteFile(target, []byte("untouched"), 0o644))
	artifacts := filepath.Join(mount, "artifacts")
	require.NoError(t, os.MkdirAll(artifacts, 0o755))
	link := filepath.Join(artifacts, accessCheckName("c"))
	require.NoError(t, os.Symlink("../snapshot-data", link))

	err := Default{}.Check(t.Context(), Target{ClusterID: "c", PVC: &PVC{MountPath: mount, BasePath: "/"}})

	var failure *Failure
	require.ErrorAs(t, err, &failure)
	assert.Equal(t, StepWrite, failure.Step)
	got, err := os.ReadFile(target)
	require.NoError(t, err)
	assert.Equal(t, "untouched", string(got))
	_, err = os.Lstat(link)
	assert.NoError(t, err, "the check leaves an entry that it did not create")
}

func TestPVCCheckDoesNotFollowASymlinkedDirectoryOutOfTheClaim(t *testing.T) {
	mount := t.TempDir()
	outside := t.TempDir()
	require.NoError(t, os.Symlink(outside, filepath.Join(mount, "artifacts")))

	err := Default{}.Check(t.Context(), Target{ClusterID: "c", PVC: &PVC{MountPath: mount, BasePath: "/"}})

	require.Error(t, err)
	entries, err := os.ReadDir(outside)
	require.NoError(t, err)
	assert.Empty(t, entries)
}
