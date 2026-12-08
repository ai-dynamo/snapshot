// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"os"
	"syscall"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/ai-dynamo/snapshot/agent/internal/executor"
	"github.com/ai-dynamo/snapshot/agent/internal/pagebroker"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// startThenDump stands in for the executor, which records the start right
// before the dump changes the workload.
func startThenDump(dump func() error) func(context.Context, CheckpointParams) (*pagebroker.PublishedArtifact, error) {
	return func(ctx context.Context, params CheckpointParams) (*pagebroker.PublishedArtifact, error) {
		if err := params.RecordStarted(ctx); err != nil {
			return nil, err
		}
		return nil, dump()
	}
}

// The record must be in the API by the time the dump runs, and the Ready write
// that follows must keep it. The work order changed after the agent read it,
// so the record also has to survive a conflict.
func TestRunCheckpointRecordsTheStartBeforeTheDump(t *testing.T) {
	content := makeWorkOrder("content-a", "node-a", "a")
	pod := makeSourcePod()
	w := makeNodeController(t, &fakeCheckpointer{}, content, pod)
	stale := getContent(t, w, content.Name)
	changed := stale.DeepCopy()
	changed.Labels["changed"] = "true"
	require.NoError(t, w.client.Update(context.Background(), changed))
	w.checkpointFn = startThenDump(func() error {
		got := getContent(t, w, content.Name)
		assert.True(t, contentStarted(got), "Started must be recorded before the dump")
		assert.Equal(t, pod.Status.ContainerStatuses[0].ContainerID, got.Status.StartedContainerID)
		return nil
	})

	require.NoError(t, w.runCheckpoint(context.Background(), stale, pod,
		"main", "abc123", 42, false, string(content.UID), t.TempDir()))

	got := getContent(t, w, content.Name)
	assert.True(t, isContentReady(got))
	assert.True(t, contentStarted(got), "Ready must not remove Started")
}

// A start that cannot be recorded fails the capture before the dump, so the
// source is left as it was found.
func TestRunCheckpointLeavesTheSourceAloneWhenTheStartIsNotRecorded(t *testing.T) {
	content := makeWorkOrder("content-a", "node-a", "a")
	pod := makeSourcePod()
	funcs := interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			if contentStarted(obj.(*snapshotv1alpha1.PodSnapshotContent)) {
				return errors.New("apiserver unavailable")
			}
			return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
		},
	}
	w := makeNodeControllerWithInterceptor(t, &fakeCheckpointer{}, funcs, content, pod)
	signalled, dumped := 0, false
	w.sendSignalFn = func(logr.Logger, int, syscall.Signal, string) error {
		signalled++
		return nil
	}
	w.checkpointFn = startThenDump(func() error {
		dumped = true
		return nil
	})

	require.NoError(t, w.runCheckpoint(context.Background(), content, pod,
		"main", "abc123", 42, false, string(content.UID), t.TempDir()))

	assert.False(t, dumped)
	assert.Zero(t, signalled, "a source the capture never changed must not be signalled")
	got := getContent(t, w, content.Name)
	assert.False(t, contentStarted(got))
	failed := meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed)
	require.NotNil(t, failed)
	assert.Equal(t, reasonCheckpointFailed, failed.Reason)
	assert.Contains(t, failed.Message, "apiserver unavailable")
}

// The agent that started a capture still retries it. The second attempt finds
// the record of the first and dumps again.
func TestRunCheckpointRetriesACaptureItStarted(t *testing.T) {
	attemptRetryInitialDelayOriginal := attemptRetryInitialDelay
	t.Cleanup(func() { attemptRetryInitialDelay = attemptRetryInitialDelayOriginal })
	attemptRetryInitialDelay = time.Millisecond

	content := makeWorkOrder("content-a", "node-a", "a")
	pod := makeSourcePod()
	w := makeNodeController(t, &fakeCheckpointer{}, content, pod)
	w.config.Checkpoint.DefaultRetryLimit = ptr.To(1)
	dumps := 0
	w.checkpointFn = startThenDump(func() error {
		dumps++
		if dumps == 1 {
			return executor.SuspendedSourceFailure(
				pagebroker.NewFailureError(pagebroker.Failure_UNAVAILABLE, "broker restarting"), executor.SuspendedSource{})
		}
		return nil
	})

	// A retry only follows a source the recovery could put back, so the live
	// test process stands in for one.
	require.NoError(t, w.runCheckpoint(context.Background(), content, pod,
		"main", "abc123", os.Getpid(), false, string(content.UID), t.TempDir()))

	assert.Equal(t, 2, dumps)
	assert.True(t, isContentReady(getContent(t, w, content.Name)))
}

// The agent remembers a start it sent, even when the write returned an error,
// because the write may have landed. It never remembers one it did not send:
// a start found on reading the content again belongs to another process.
func TestRecordCaptureStartedRemembersOnlyAStartItSent(t *testing.T) {
	for _, tc := range []struct {
		name     string
		patchErr error
		readErr  error
		want     bool
	}{
		{name: "the write returned an error", patchErr: errors.New("apiserver timeout"), want: true},
		{name: "the write conflicted and the read again failed", patchErr: conflictErr(), readErr: errors.New("apiserver unavailable")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			content := makeWorkOrder("content-a", "node-a", "a")
			patched := false
			funcs := interceptor.Funcs{
				SubResourcePatch: func(context.Context, client.Client, string, client.Object, client.Patch, ...client.SubResourcePatchOption) error {
					patched = true
					return tc.patchErr
				},
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if patched && tc.readErr != nil {
						return tc.readErr
					}
					return c.Get(ctx, key, obj, opts...)
				},
			}
			w := makeNodeControllerWithInterceptor(t, &fakeCheckpointer{}, funcs, content)

			require.Error(t, w.recordCaptureStarted(context.Background(), content, "containerd://abc123"))

			assert.Equal(t, tc.want, w.startedHere(content))
		})
	}
}
