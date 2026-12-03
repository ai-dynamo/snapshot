// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-logr/logr/testr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ai-dynamo/snapshot/agent/internal/criu"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
)

// The cuInterpose coordinator runs once the native CUDA restore has unlocked
// the processes, while the application still waits for restore-complete. A
// coordinator that fails there fails the restore with its own error.
func TestRestoreGPUReportsACoordinatorThatFailsAfterTheCUDARestore(t *testing.T) {
	dir := t.TempDir()
	calls := filepath.Join(dir, "calls")
	helper := filepath.Join(dir, "cuda-checkpoint-helper")
	require.NoError(t, os.WriteFile(helper, []byte("#!/bin/sh\necho \"helper $*\" >> "+calls+"\n"), 0o700))
	coordinator := filepath.Join(dir, "cuinterpose-coordinator")
	require.NoError(t, os.WriteFile(coordinator, []byte("#!/bin/sh\necho \"coordinator $1\" >> "+calls+"\n"+
		"echo 'rank 1 could not import the memory of rank 0' >&2\nexit 3\n"), 0o700))
	manifest := types.NewCheckpointManifest("content", "main", types.CRIUDumpManifest{},
		types.SourcePodManifest{}, types.OverlayManifest{}, types.HostManifest{})
	// The CUDA process had PID 7 in the source's PID namespace, and is PID
	// 4242 where nsrestore sees it.
	manifest.CUDA = types.CUDAManifest{PIDs: []int{7}, SourceGPUUUIDs: []string{"GPU-source"}}
	manifest.CuInterpose = testCuInterposeIdentity()
	manifest.CuInterpose.PIDs = []int{7}
	processes := []snapshotruntime.ProcessDetails{
		{ObservedPID: 4242, OutermostPID: 4242, InnermostPID: 7, NamespacePIDs: []int{4242, 7}},
	}
	log := testr.New(t)
	gpuMounts, err := criu.PrepareGPUDeviceMounts(nil, log)
	require.NoError(t, err)

	_, err = restoreGPU(context.Background(), manifest, RestoreOptions{CheckpointPath: dir}, processes, 4242,
		gpuMounts, "", helper, coordinator, log)

	assert.Equal(t, StepRestoreCUDA, StepOf(err), "%v", err)
	require.ErrorContains(t, err,
		"restore cuinterpose: cuinterpose coordinator: exit status 3: rank 1 could not import the memory of rank 0")
	recorded, err := os.ReadFile(calls)
	require.NoError(t, err)
	assert.Equal(t, []string{
		"helper --action restore --pid 4242",
		"helper --action unlock --pid 4242",
		"coordinator --restore",
	}, strings.Split(strings.TrimSpace(string(recorded)), "\n"), "the coordinator runs once CUDA is restored and unlocked")
}
