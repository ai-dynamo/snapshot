// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ai-dynamo/snapshot/agent/internal/pagebroker"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
)

func TestCapturesDirectly(t *testing.T) {
	directory := "/claims/store"
	pvc := &pagebroker.StorageBackend{Kind: &pagebroker.StorageBackend_Filesystem{
		Filesystem: &pagebroker.FilesystemStorage{Directory: &directory}}}
	s3 := &pagebroker.StorageBackend{Kind: &pagebroker.StorageBackend_S3{S3: &pagebroker.S3Storage{Bucket: "bucket"}}}
	for _, tc := range []struct {
		name    string
		gpu     bool
		bound   bool
		storage *pagebroker.StorageBackend
		want    bool
	}{
		{"GPU capture without a store", true, false, nil, true},
		{"GPU capture to a PVC store", true, true, pvc, true},
		{"GPU capture to an S3 store", true, true, s3, false},
		{"GPU capture to the configured store", true, true, nil, false},
		{"CPU capture without a store", false, false, nil, false},
		{"CPU capture to a PVC store", false, true, pvc, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, capturesDirectly(tc.gpu, tc.bound, tc.storage))
		})
	}
}

// A staged capture that staging can never hold stops before it is prepared, so
// no PageBroker is needed here and the workload is not suspended.
func TestCheckpointRefusesAStagedCaptureThatStagingCannotHold(t *testing.T) {
	refusal := errors.New("image needs at least 4 bytes of staging")
	cfg := &types.AgentConfig{Storage: types.StorageSpec{BasePath: t.TempDir()}}
	req := CheckpointRequest{
		ContentUID: "content-uid", ContainerID: "source", ContainerName: "main",
		CheckStagingCapacity: func() error { return refusal },
	}

	_, err := checkpoint(context.Background(), checkpointImageRuntime{}, logr.Discard(), req, cfg, inspectNothing(t))

	var tooLarge *StagingCapacityError
	require.ErrorAs(t, err, &tooLarge)
	assert.ErrorIs(t, err, refusal)
	assert.Equal(t, StepPrepareCheckpoint, StepOf(err))
}

func TestRemoveDirectCaptureRemovesOnlyTheDirectoryOfItsTransaction(t *testing.T) {
	containers := t.TempDir()
	capture := filepath.Join(containers, "main.pagebroker-tx-tx-1")
	published := filepath.Join(containers, "main")
	other := filepath.Join(containers, "main.pagebroker-tx-tx-2")
	for _, dir := range []string{capture, published, other} {
		require.NoError(t, os.MkdirAll(filepath.Join(dir, "gpu"), 0o700))
	}

	require.NoError(t, removeDirectCapture(capture, "tx-1"))
	require.NoError(t, removeDirectCapture(published, "tx-1"))
	require.NoError(t, removeDirectCapture(other, "tx-1"))
	require.NoError(t, removeDirectCapture("", "tx-1"))

	assert.NoDirExists(t, capture)
	assert.DirExists(t, published)
	assert.DirExists(t, other)
}

func TestAbortReleased(t *testing.T) {
	assert.True(t, abortReleased(nil))
	assert.True(t, abortReleased(pagebroker.NewFailureError(pagebroker.Failure_TRANSACTION_NOT_FOUND, "transaction not found")))
	assert.False(t, abortReleased(pagebroker.NewFailureError(pagebroker.Failure_INTERNAL_ERROR, "GPU cleanup is still running")))
	assert.False(t, abortReleased(errors.New("dial unix: connection refused")))
}

// PageBroker reports a full volume during the GPU write only in its message.
func TestWithGPUDirectoryNamesTheVolumeThatFilled(t *testing.T) {
	full := pagebroker.NewFailureError(pagebroker.Failure_INTERNAL_ERROR, "size GPU data file: No space left on device")

	var space *DumpSpaceError
	require.ErrorAs(t, withGPUDirectory(full, "/claims/store/main.pagebroker-tx-tx-1"), &space)
	assert.Equal(t, "/claims/store/main.pagebroker-tx-tx-1", space.Dir)

	other := pagebroker.NewFailureError(pagebroker.Failure_INTERNAL_ERROR, "GPU operation failed")
	assert.Equal(t, error(other), withGPUDirectory(other, "/claims/store/main.pagebroker-tx-tx-1"))
}
