// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"syscall"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/cache"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/ai-dynamo/snapshot/agent/internal/executor"
	"github.com/ai-dynamo/snapshot/agent/internal/pagebroker"
	snapshottypes "github.com/ai-dynamo/snapshot/agent/internal/types"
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
	assert.True(t, snapshotv1alpha1.IsPodSnapshotContentSucceeded(got))
	assert.True(t, contentStarted(got), "Ready must not remove Started")
}

// A start that cannot be recorded fails the capture before the dump, so the
// source is left as it was found.
func TestRunCheckpointLeavesTheSourceAloneWhenTheStartIsNotRecorded(t *testing.T) {
	content := makeWorkOrder("content-a", "node-a", "a")
	pod := makeSourcePod()
	funcs := interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			// Only the record is refused, so a failure write that carried
			// Started would land and be caught below.
			if written := obj.(*snapshotv1alpha1.PodSnapshotContent); contentStarted(written) && !snapshotv1alpha1.IsPodSnapshotContentFailed(written) {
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
	assert.True(t, snapshotv1alpha1.IsPodSnapshotContentSucceeded(getContent(t, w, content.Name)))
}

// startedElsewhere marks content as started by an agent process that is gone.
func startedElsewhere(content *snapshotv1alpha1.PodSnapshotContent, containerID string) {
	content.Status.StartedContainerID = containerID
	meta.SetStatusCondition(&content.Status.Conditions, metav1.Condition{
		Type: snapshotv1alpha1.PodSnapshotConditionStarted, Status: metav1.ConditionTrue, Reason: "CheckpointStarted",
	})
}

// recordStops replaces the runtime with one that records the containers it
// was asked to stop.
func recordStops(w *NodeController) *[]string {
	stopped := &[]string{}
	w.runtime = &fakeRuntime{resolveContainerPID: 7, terminateContainerFn: func(_ context.Context, id string) error {
		*stopped = append(*stopped, id)
		return nil
	}}
	return stopped
}

// A restarted agent has no memory of the checkpoints it started. One it finds
// started is failed and only the container that started is stopped. It is
// never dumped again. One that never started is taken as usual.
func TestReconcileCapture_RestartedAgentNeverRunsAStartedCheckpointAgain(t *testing.T) {
	for _, tc := range []struct {
		name               string
		started            bool
		startedContainerID string
		// rememberedReplaced is a start this process remembers for an earlier
		// content of the same name.
		rememberedReplaced bool
		wantStopped        []string
	}{
		{name: "the container that started is stopped", started: true, startedContainerID: "containerd://abc123", wantStopped: []string{"containerd://abc123"}},
		{name: "a start remembered for a replaced content is not this one's", started: true, startedContainerID: "containerd://abc123", rememberedReplaced: true, wantStopped: []string{"containerd://abc123"}},
		{name: "a container that replaced it is left alone", started: true, startedContainerID: "containerd://earlier", wantStopped: []string{}},
		// An old CRD drops the ID from the record. Started still keeps the
		// checkpoint from running again, and without the ID nothing is stopped.
		{name: "a start whose ID an old CRD dropped stops nothing", started: true, wantStopped: []string{}},
		{name: "a checkpoint that never started is taken", wantStopped: []string{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			content := makeWorkOrder("content-a", "node-a", "a")
			if tc.started {
				startedElsewhere(content, tc.startedContainerID)
			}
			pod := makeSourcePod()
			fc := &fakeCheckpointer{}
			w := makeNodeController(t, fc, content, pod)
			if tc.rememberedReplaced {
				w.startedCaptures.Store(content.Name, startedCapture{uid: "replaced-uid", containerID: tc.startedContainerID})
			}
			stopped := recordStops(w)
			signalled := 0
			w.sendSignalFn = func(logr.Logger, int, syscall.Signal, string) error {
				signalled++
				return nil
			}
			wantDump := !tc.started

			require.NoError(t, w.reconcileCapture(context.Background(), content.Name))

			assert.Equal(t, wantDump, fc.wasCalled())
			assert.Equal(t, tc.wantStopped, *stopped)
			assert.Zero(t, signalled, "an interrupted checkpoint's source is stopped only through its recorded ID")
			events := w.clientset.(*fake.Clientset)
			assert.Equal(t, len(tc.wantStopped) > 0, sawEventReason(events, reasonSourcePodTerminated))
			got := getContent(t, w, content.Name)
			if wantDump {
				assert.True(t, snapshotv1alpha1.IsPodSnapshotContentSucceeded(got))
				return
			}
			failed := meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed)
			require.NotNil(t, failed)
			assert.Equal(t, reasonCheckpointInterrupted, failed.Reason)
			assert.True(t, sawEventReason(events, reasonCheckpointInterrupted), "the source Pod's owner must be told")
		})
	}
}

// A checkpoint that is being deleted is not failed, but the source container it
// recorded may still be suspended after the agent restarted, so it is stopped
// all the same. A Pod or container that replaced it is left alone.
func TestReconcileCapture_RestartedAgentStopsTheSourceOfADeletingCheckpoint(t *testing.T) {
	for _, tc := range []struct {
		name               string
		startedContainerID string
		replacedPod        bool
		podGone            bool
		// claimed is a container that a capture in this process holds.
		claimed     bool
		wantStopped []string
	}{
		{name: "the recorded container is stopped", startedContainerID: "containerd://abc123", wantStopped: []string{"containerd://abc123"}},
		{name: "a container that replaced it is left alone", startedContainerID: "containerd://earlier", wantStopped: []string{}},
		{name: "a Pod that replaced the source is left alone", startedContainerID: "containerd://abc123", replacedPod: true, wantStopped: []string{}},
		{name: "a start whose ID an old CRD dropped stops nothing", wantStopped: []string{}},
		{name: "a container a capture in this process holds is left alone", startedContainerID: "containerd://abc123", claimed: true, wantStopped: []string{}},
		{name: "a source Pod that is gone has nothing to stop", startedContainerID: "containerd://abc123", podGone: true, wantStopped: []string{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			content := makeWorkOrder("content-a", "node-a", "a")
			startedElsewhere(content, tc.startedContainerID)
			now := metav1.Now()
			content.DeletionTimestamp = &now
			content.Finalizers = []string{"test-finalizer"}
			pod := makeSourcePod()
			if tc.replacedPod {
				pod.UID = "replacement-uid"
			}
			objs := []client.Object{content}
			if !tc.podGone {
				objs = append(objs, pod)
			}
			fc := &fakeCheckpointer{}
			w := makeNodeController(t, fc, objs...)
			if tc.claimed {
				w.capturingContainers.Store(string(pod.UID)+"/main", "content-b")
			}
			stopped := recordStops(w)

			require.NoError(t, w.reconcileCapture(context.Background(), content.Name))

			assert.False(t, fc.wasCalled())
			assert.Equal(t, tc.wantStopped, *stopped)
			events := w.clientset.(*fake.Clientset)
			assert.Equal(t, len(tc.wantStopped) > 0, sawEventReason(events, reasonSourcePodTerminated))
			got := getContent(t, w, content.Name)
			assert.False(t, isContentTerminal(got), "a checkpoint that is going away is not failed")
		})
	}
}

// The agent process that started a checkpoint already ended or put back its
// source. A deletion leaves that source alone on every delivery, so the start
// stays remembered until the content is gone.
func TestReconcileCapture_AgentLeavesTheSourceOfADeletingCheckpointItStarted(t *testing.T) {
	ctx := context.Background()
	content := makeWorkOrder("content-a", "node-a", "a")
	content.Finalizers = []string{"test-finalizer"}
	w := makeNodeController(t, &fakeCheckpointer{}, content, makeSourcePod())
	stopped := recordStops(w)
	live := getContent(t, w, content.Name)
	require.NoError(t, w.recordCaptureStarted(ctx, live, "containerd://abc123"))
	require.NoError(t, w.client.Delete(ctx, live))
	deleting := getContent(t, w, content.Name)
	require.NoError(t, w.contentIndexer.Update(mustUnstructured(t, deleting)))

	for range 2 {
		require.NoError(t, w.reconcileCapture(ctx, content.Name))
	}

	assert.Empty(t, *stopped)
	assert.True(t, w.startedHere(deleting))

	deleting.Finalizers = nil
	require.NoError(t, w.client.Update(ctx, deleting))
	removed := mustUnstructured(t, deleting)
	require.NoError(t, w.contentIndexer.Delete(removed))
	for _, event := range []any{removed, cache.DeletedFinalStateUnknown{Key: deleting.Name}} {
		w.contentEventHandler().OnDelete(event)
		require.Equal(t, 1, w.captureQueue.Len(), "removing the content queues its name")
		name, shutdown := w.captureQueue.Get()
		require.False(t, shutdown)
		require.Equal(t, deleting.Name, name)
		w.processCaptureQueueItem(ctx, name)
	}

	assert.False(t, w.startedHere(deleting), "a content that is gone is forgotten")
}

// The dump committed before the agent died, so the checkpoint is complete. It
// is published, and its source is not touched.
func TestReconcileCapture_RestartedAgentPublishesAStartedCheckpointThatCommitted(t *testing.T) {
	content := makeWorkOrder("content-a", "node-a", "a")
	startedElsewhere(content, "containerd://abc123")
	pod := makeSourcePod()
	w := makeNodeController(t, &fakeCheckpointer{}, content, pod)
	stopped := recordStops(w)
	dest := filepath.Join(w.config.Storage.BasePath, "artifacts", string(content.UID), "containers", "main")
	require.NoError(t, os.MkdirAll(dest, 0o755))
	require.NoError(t, snapshottypes.WriteManifest(dest, &snapshottypes.CheckpointManifest{
		Artifact: snapshottypes.ArtifactManifest{ContentUID: string(content.UID), ContainerName: "main"},
	}))

	require.NoError(t, w.reconcileCapture(context.Background(), content.Name))

	got := getContent(t, w, content.Name)
	assert.True(t, snapshotv1alpha1.IsPodSnapshotContentSucceeded(got))
	assert.False(t, snapshotv1alpha1.IsPodSnapshotContentFailed(got))
	assert.Empty(t, *stopped)
}

// A committed checkpoint whose manifest the agent cannot read, as when a network
// file system refuses the read, may still be complete. The agent retries
// instead of stopping the source or failing the checkpoint, and publishes it
// once the manifest can be read.
func TestReconcileCapture_RestartedAgentWaitsForACommittedCheckpointItCannotRead(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads a file whatever its mode")
	}
	content := makeWorkOrder("content-a", "node-a", "a")
	startedElsewhere(content, "containerd://abc123")
	w := makeNodeController(t, &fakeCheckpointer{}, content, makeSourcePod())
	stopped := recordStops(w)
	dest := filepath.Join(w.config.Storage.BasePath, "artifacts", string(content.UID), "containers", "main")
	require.NoError(t, os.MkdirAll(dest, 0o755))
	require.NoError(t, snapshottypes.WriteManifest(dest, &snapshottypes.CheckpointManifest{
		Artifact: snapshottypes.ArtifactManifest{ContentUID: string(content.UID), ContainerName: "main"},
	}))
	manifest := filepath.Join(dest, "manifest.yaml")
	require.NoError(t, os.Chmod(manifest, 0))

	require.ErrorIs(t, w.reconcileCapture(context.Background(), content.Name), fs.ErrPermission)
	assert.Empty(t, *stopped)
	assert.False(t, isContentTerminal(getContent(t, w, content.Name)))

	require.NoError(t, os.Chmod(manifest, 0o600))
	require.NoError(t, w.reconcileCapture(context.Background(), content.Name))

	got := getContent(t, w, content.Name)
	assert.True(t, snapshotv1alpha1.IsPodSnapshotContentSucceeded(got))
	assert.False(t, snapshotv1alpha1.IsPodSnapshotContentFailed(got))
	assert.Empty(t, *stopped)
}

// Only the committed checkpoint's own manifest is an artifact. A file system
// that cannot answer returns an error, so the agent acts on nothing.
func TestArtifactPresent(t *testing.T) {
	const uid, container = "content-a-uid", "main"
	writeManifest := func(t *testing.T, dest, contentUID string) {
		require.NoError(t, snapshottypes.WriteManifest(dest, &snapshottypes.CheckpointManifest{
			Artifact: snapshottypes.ArtifactManifest{ContentUID: contentUID, ContainerName: container},
		}))
	}
	// unreadable makes path unreadable until the test ends.
	unreadable := func(t *testing.T, path string) {
		require.NoError(t, os.Chmod(path, 0))
		t.Cleanup(func() { _ = os.Chmod(path, 0o755) })
	}
	for _, tc := range []struct {
		name     string
		setup    func(t *testing.T, dest string)
		want     bool
		wantPerm bool
	}{
		{name: "no directory"},
		{name: "a directory without a manifest", setup: func(t *testing.T, dest string) {
			require.NoError(t, os.MkdirAll(dest, 0o755))
		}},
		{name: "a manifest that is not valid", setup: func(t *testing.T, dest string) {
			require.NoError(t, os.MkdirAll(dest, 0o755))
			require.NoError(t, os.WriteFile(filepath.Join(dest, "manifest.yaml"), []byte("{"), 0o600))
		}},
		{name: "another checkpoint's manifest", setup: func(t *testing.T, dest string) {
			require.NoError(t, os.MkdirAll(dest, 0o755))
			writeManifest(t, dest, "content-b-uid")
		}},
		{name: "the committed checkpoint", want: true, setup: func(t *testing.T, dest string) {
			require.NoError(t, os.MkdirAll(dest, 0o755))
			writeManifest(t, dest, uid)
		}},
		{name: "a manifest that cannot be read", wantPerm: true, setup: func(t *testing.T, dest string) {
			require.NoError(t, os.MkdirAll(dest, 0o755))
			writeManifest(t, dest, uid)
			unreadable(t, filepath.Join(dest, "manifest.yaml"))
		}},
		{name: "a directory that cannot be searched", wantPerm: true, setup: func(t *testing.T, dest string) {
			require.NoError(t, os.MkdirAll(dest, 0o755))
			writeManifest(t, dest, uid)
			unreadable(t, filepath.Dir(dest))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.wantPerm && os.Geteuid() == 0 {
				t.Skip("root reads a file whatever its mode")
			}
			dest := filepath.Join(t.TempDir(), "artifacts", uid, "containers", container)
			if tc.setup != nil {
				tc.setup(t, dest)
			}

			present, err := artifactPresent(dest, uid, container)

			if tc.wantPerm {
				require.ErrorIs(t, err, fs.ErrPermission)
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, tc.want, present)
		})
	}
}

// The agent that started a checkpoint is not a restarted one. When its outcome
// was not recorded, the queue runs the work order again and the checkpoint is
// taken again, whether or not the cache has shown the record yet.
func TestReconcileCapture_AgentRetriesACheckpointItStarted(t *testing.T) {
	for _, tc := range []struct {
		name        string
		cacheCaught bool
	}{
		{name: "the cache shows the record", cacheCaught: true},
		{name: "the cache does not show the record yet"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			content := makeWorkOrder("content-a", "node-a", "a")
			pod := makeSourcePod()
			failedWrites := 0
			funcs := interceptor.Funcs{
				SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
					if snapshotv1alpha1.IsPodSnapshotContentFailed(obj.(*snapshotv1alpha1.PodSnapshotContent)) {
						failedWrites++
						return errors.New("apiserver unavailable")
					}
					return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
				},
			}
			w := makeNodeControllerWithInterceptor(t, &fakeCheckpointer{}, funcs, content, pod)
			stopped := recordStops(w)
			dumps := 0
			w.checkpointFn = startThenDump(func() error {
				dumps++
				if dumps == 1 {
					return errors.New("dump failed")
				}
				return nil
			})

			require.ErrorContains(t, w.reconcileCapture(context.Background(), content.Name), "apiserver unavailable")
			require.Equal(t, 1, failedWrites)
			started := getContent(t, w, content.Name)
			require.True(t, contentStarted(started))
			require.False(t, isContentTerminal(started))
			if tc.cacheCaught {
				require.NoError(t, w.contentIndexer.Update(mustUnstructured(t, started)))
			}

			require.NoError(t, w.reconcileCapture(context.Background(), content.Name))

			assert.Equal(t, 2, dumps)
			assert.Empty(t, *stopped)
			assert.True(t, snapshotv1alpha1.IsPodSnapshotContentSucceeded(getContent(t, w, content.Name)))
		})
	}
}

// A queued delivery can run before the cache shows that the work order
// settled. The start's write then conflicts, and the content read again is
// Failed or being deleted. That ends the reconcile without a dump, a status
// write or an event, even when the content records a start.
func TestReconcileCapture_AgentLeavesAWorkOrderThatSettledBehindItsCache(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name   string
		settle func(t *testing.T, w *NodeController, name string)
	}{
		{name: "this agent process failed it after its dump failed", settle: func(t *testing.T, w *NodeController, name string) {
			require.NoError(t, w.reconcileCapture(ctx, name))
			got := getContent(t, w, name)
			require.True(t, contentStarted(got))
			require.True(t, snapshotv1alpha1.IsPodSnapshotContentFailed(got))
		}},
		{name: "it failed after another agent process started it", settle: func(t *testing.T, w *NodeController, name string) {
			live := getContent(t, w, name)
			startedElsewhere(live, "containerd://abc123")
			meta.SetStatusCondition(&live.Status.Conditions, metav1.Condition{
				Type: snapshotv1alpha1.PodSnapshotConditionFailed, Status: metav1.ConditionTrue, Reason: reasonCheckpointFailed,
			})
			require.NoError(t, w.client.Status().Update(ctx, live))
		}},
		{name: "it is being deleted", settle: func(t *testing.T, w *NodeController, name string) {
			require.NoError(t, w.client.Delete(ctx, getContent(t, w, name)))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			content := makeWorkOrder("content-a", "node-a", "a")
			content.Finalizers = []string{"test-finalizer"}
			w := makeNodeController(t, &fakeCheckpointer{}, content, makeSourcePod())
			stopped := recordStops(w)
			dumps := 0
			w.checkpointFn = startThenDump(func() error {
				dumps++
				return errors.New("dump failed")
			})
			tc.settle(t, w, content.Name)
			settled := getContent(t, w, content.Name)
			dumps = 0
			events := w.clientset.(*fake.Clientset)
			actions := len(events.Actions())

			require.NoError(t, w.reconcileCapture(ctx, content.Name))

			assert.Zero(t, dumps)
			assert.Empty(t, *stopped)
			assert.Len(t, events.Actions(), actions, "no event is sent")
			got := getContent(t, w, content.Name)
			assert.Equal(t, settled.ResourceVersion, got.ResourceVersion, "no status is written")
			assert.False(t, snapshotv1alpha1.IsPodSnapshotContentSucceeded(got))
		})
	}
}

// cacheRecordedStart brings the informer up to this process's Started write.
// Subsequent API changes stay invisible to the informer.
func cacheRecordedStart(t *testing.T, w *NodeController, name string) *snapshotv1alpha1.PodSnapshotContent {
	t.Helper()
	live := getContent(t, w, name)
	require.NoError(t, w.recordCaptureStarted(t.Context(), live, "containerd://abc123"))
	require.NoError(t, w.contentIndexer.Update(mustUnstructured(t, live)))
	return live
}

func TestReconcileCapture_RechecksACachedStartBeforeDump(t *testing.T) {
	for _, state := range []string{"Ready", "Failed", "deleting", "removed", "replaced"} {
		t.Run(state, func(t *testing.T) {
			ctx := t.Context()
			content := makeWorkOrder("content-a", "node-a", "a")
			if state == "deleting" {
				content.Finalizers = []string{"test-finalizer"}
			}
			w := makeNodeController(t, &fakeCheckpointer{}, content, makeSourcePod())
			stopped := recordStops(w)
			live := cacheRecordedStart(t, w, content.Name)
			switch state {
			case "Ready", "Failed":
				meta.SetStatusCondition(&live.Status.Conditions, metav1.Condition{Type: state, Status: metav1.ConditionTrue, Reason: "Settled"})
				require.NoError(t, w.client.Status().Update(ctx, live))
			case "deleting", "removed", "replaced":
				require.NoError(t, w.client.Delete(ctx, live))
				if state == "replaced" {
					replacement := makeWorkOrder(content.Name, "node-a", "b")
					replacement.UID = "replacement-uid"
					require.NoError(t, w.client.Create(ctx, replacement))
				}
			}
			w.checkpointFn = startThenDump(func() error {
				t.Fatal("the cached start allowed another dump")
				return nil
			})
			var version string
			if state != "removed" {
				version = getContent(t, w, content.Name).ResourceVersion
			}

			require.NoError(t, w.reconcileCapture(ctx, content.Name))

			assert.Empty(t, *stopped)
			assert.Empty(t, w.clientset.(*fake.Clientset).Actions(), "no event is sent")
			if state != "removed" {
				assert.Equal(t, version, getContent(t, w, content.Name).ResourceVersion, "no status is written")
			}
		})
	}
}

func TestReconcileCapture_RetriesWhenACachedStartCannotBeVerified(t *testing.T) {
	content := makeWorkOrder("content-a", "node-a", "a")
	unavailable := errors.New("apiserver unavailable")
	failNextRead := false
	funcs := interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if _, ok := obj.(*snapshotv1alpha1.PodSnapshotContent); ok && failNextRead {
			failNextRead = false
			return unavailable
		}
		return c.Get(ctx, key, obj, opts...)
	}}
	w := makeNodeControllerWithInterceptor(t, &fakeCheckpointer{}, funcs, content, makeSourcePod())
	stopped := recordStops(w)
	started := cacheRecordedStart(t, w, content.Name)
	dumps := 0
	w.checkpointFn = startThenDump(func() error {
		dumps++
		return nil
	})

	failNextRead = true
	require.ErrorIs(t, w.reconcileCapture(t.Context(), content.Name), unavailable)
	assert.Zero(t, dumps)
	assert.Empty(t, *stopped)
	assert.Empty(t, w.clientset.(*fake.Clientset).Actions())
	assert.Equal(t, started.ResourceVersion, getContent(t, w, content.Name).ResourceVersion)

	require.NoError(t, w.reconcileCapture(t.Context(), content.Name))
	assert.Equal(t, 1, dumps)
	assert.True(t, snapshotv1alpha1.IsPodSnapshotContentSucceeded(getContent(t, w, content.Name)))
}

// A container that replaced the one the checkpoint started on was never
// changed, and the record cannot name it. The agent that started the
// checkpoint fails it instead of taking the replacement.
func TestReconcileCapture_AgentNeverTakesAContainerThatReplacedTheOneItStarted(t *testing.T) {
	ctx := context.Background()
	content := makeWorkOrder("content-a", "node-a", "a")
	pod := makeSourcePod()
	failedWrites := 0
	funcs := interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			if snapshotv1alpha1.IsPodSnapshotContentFailed(obj.(*snapshotv1alpha1.PodSnapshotContent)) {
				failedWrites++
				if failedWrites == 1 {
					return errors.New("apiserver unavailable")
				}
			}
			return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
		},
	}
	w := makeNodeControllerWithInterceptor(t, &fakeCheckpointer{}, funcs, content, pod)
	stopped := recordStops(w)
	dumps := 0
	w.checkpointFn = startThenDump(func() error {
		dumps++
		return errors.New("dump failed")
	})
	require.ErrorContains(t, w.reconcileCapture(ctx, content.Name), "apiserver unavailable")

	live := &corev1.Pod{}
	require.NoError(t, w.client.Get(ctx, client.ObjectKeyFromObject(pod), live))
	source := &live.Status.ContainerStatuses[0]
	source.LastTerminationState.Terminated = &corev1.ContainerStateTerminated{ContainerID: source.ContainerID, ExitCode: 137}
	source.ContainerID = "containerd://replacement"
	require.NoError(t, w.client.Status().Update(ctx, live))

	require.NoError(t, w.reconcileCapture(ctx, content.Name))

	assert.Equal(t, 1, dumps, "the replacement must not be dumped")
	assert.Equal(t, []string{"containerd://abc123"}, *stopped, "only the recorded container may be stopped")
	got := getContent(t, w, content.Name)
	assert.Equal(t, "containerd://abc123", got.Status.StartedContainerID)
	failed := meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed)
	require.NotNil(t, failed)
	assert.Equal(t, reasonCheckpointInterrupted, failed.Reason)
	assert.Contains(t, failed.Message, errSourceReplaced.Error())
}

// The cache of a restarted agent may not show Started yet. The record then
// finds it in the API, and the checkpoint is failed before the dump.
func TestReconcileCapture_RestartedAgentFindsTheStartItsCacheMissed(t *testing.T) {
	content := makeWorkOrder("content-a", "node-a", "a")
	pod := makeSourcePod()
	w := makeNodeController(t, &fakeCheckpointer{}, content, pod)
	stopped := recordStops(w)
	live := getContent(t, w, content.Name)
	startedElsewhere(live, "containerd://abc123")
	require.NoError(t, w.client.Status().Update(context.Background(), live))
	dumped := false
	w.checkpointFn = startThenDump(func() error {
		dumped = true
		return nil
	})

	require.NoError(t, w.reconcileCapture(context.Background(), content.Name))

	assert.False(t, dumped)
	assert.Equal(t, []string{"containerd://abc123"}, *stopped)
	failed := meta.FindStatusCondition(getContent(t, w, content.Name).Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed)
	require.NotNil(t, failed)
	assert.Equal(t, reasonCheckpointInterrupted, failed.Reason)
}

// A stop that fails leaves the checkpoint unfinished, so the queue tries the
// stop again. A failed checkpoint is never reconciled again, so failing it
// first would leave the recorded container suspended for good.
func TestReconcileCapture_RestartedAgentRetriesAStopThatFailed(t *testing.T) {
	content := makeWorkOrder("content-a", "node-a", "a")
	startedElsewhere(content, "containerd://abc123")
	pod := makeSourcePod()
	w := makeNodeController(t, &fakeCheckpointer{}, content, pod)
	runtimeDown := true
	stops := 0
	w.runtime = &fakeRuntime{terminateContainerFn: func(context.Context, string) error {
		stops++
		if runtimeDown {
			return status.Error(codes.Unavailable, "runtime restarting")
		}
		return nil
	}}

	require.ErrorContains(t, w.reconcileCapture(context.Background(), content.Name), "runtime restarting")
	assert.False(t, isContentTerminal(getContent(t, w, content.Name)))
	events := w.clientset.(*fake.Clientset)
	assert.False(t, sawEventReason(events, reasonSourcePodTerminated))

	runtimeDown = false
	tried := stops
	require.NoError(t, w.reconcileCapture(context.Background(), content.Name))

	assert.Equal(t, tried+1, stops)
	failed := meta.FindStatusCondition(getContent(t, w, content.Name).Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed)
	require.NotNil(t, failed)
	assert.Equal(t, reasonCheckpointInterrupted, failed.Reason)
	assert.True(t, sawEventReason(events, reasonSourcePodTerminated))
}

// End stops the recorded container only while the source Pod still names it,
// as its current container or the one the kubelet replaced. Anything else was
// never touched by the checkpoint.
func TestCaptureSourceEnd(t *testing.T) {
	const recorded = "containerd://abc123"
	restarted := func(pod *corev1.Pod) {
		pod.Status.ContainerStatuses[0].ContainerID = "containerd://def456"
		pod.Status.ContainerStatuses[0].LastTerminationState.Terminated = &corev1.ContainerStateTerminated{ContainerID: recorded, ExitCode: 137}
	}
	for _, tc := range []struct {
		name        string
		live        func(*corev1.Pod)
		gone        bool
		stopErr     error
		wantStopped []string
		wantErr     string
	}{
		{name: "the recorded container still runs", wantStopped: []string{recorded}},
		{name: "the kubelet restarted the recorded container", live: restarted, wantStopped: []string{recorded}},
		{name: "a new container with no record of the old one", live: func(pod *corev1.Pod) {
			pod.Status.ContainerStatuses[0].ContainerID = "containerd://def456"
		}},
		{name: "the Pod was replaced", live: func(pod *corev1.Pod) { pod.UID = "replacement-uid" }},
		{name: "the Pod moved to another node", live: func(pod *corev1.Pod) { pod.Spec.NodeName = "node-b" }},
		{name: "the Pod is gone", gone: true},
		{name: "the kubelet has not reported the container", live: func(pod *corev1.Pod) {
			pod.Status.ContainerStatuses = nil
		}, wantErr: "waiting for kubelet to report the recorded source container"},
		{name: "the kubelet has not reported the container ID", live: func(pod *corev1.Pod) {
			pod.Status.ContainerStatuses[0].ContainerID = ""
		}, wantErr: "waiting for kubelet to report the recorded source container ID"},
		{name: "the stop fails", stopErr: status.Error(codes.Internal, "task stuck"), wantStopped: []string{recorded}, wantErr: "rpc error: code = Internal desc = task stuck"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			recordedPod := makeSourcePod()
			live := makeSourcePod()
			if tc.live != nil {
				tc.live(live)
			}
			var objs []client.Object
			if !tc.gone {
				objs = append(objs, live)
			}
			w := makeNodeController(t, &fakeCheckpointer{}, objs...)
			// StopContainer retries a stop that fails, so each container is
			// recorded once.
			stopped := []string{}
			w.runtime = &fakeRuntime{terminateContainerFn: func(_ context.Context, id string) error {
				if !slices.Contains(stopped, id) {
					stopped = append(stopped, id)
				}
				return tc.stopErr
			}}
			content := makeWorkOrder("content-a", "node-a", "a")
			startedElsewhere(content, recorded)
			source, found := w.recordedSource(content, recordedPod, "main")
			require.True(t, found)

			ended, err := source.End(context.Background())

			if tc.wantErr != "" {
				require.EqualError(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, len(tc.wantStopped) > 0 && tc.wantErr == "", ended)
			if tc.wantStopped == nil {
				tc.wantStopped = []string{}
			}
			assert.Equal(t, tc.wantStopped, stopped)
		})
	}
}

// A content that never recorded a container has nothing to stop.
func TestRecordedSourceNeedsARecordedContainer(t *testing.T) {
	content := makeWorkOrder("content-a", "node-a", "a")
	startedElsewhere(content, "")
	w := makeNodeController(t, &fakeCheckpointer{})

	_, found := w.recordedSource(content, makeSourcePod(), "main")

	assert.False(t, found)
}

// The agent remembers a start it sent, even when the write returned an error,
// because the write may have landed. It never remembers one it did not send:
// a start found on reading the content again belongs to another process.
func TestRecordCaptureStartedRemembersOnlyAStartItSent(t *testing.T) {
	for _, tc := range []struct {
		name     string
		patchErr error
		readErr  error
		reread   func(*snapshotv1alpha1.PodSnapshotContent)
		wantErr  error
		want     bool
	}{
		{name: "the write returned an error", patchErr: errors.New("apiserver timeout"), want: true},
		{name: "the write conflicted and the read again failed", patchErr: conflictErr(), readErr: errors.New("apiserver unavailable"), wantErr: errReadCaptureState},
		{name: "the write conflicted and the content read again had started", patchErr: conflictErr(), reread: func(content *snapshotv1alpha1.PodSnapshotContent) {
			startedElsewhere(content, "containerd://abc123")
		}, wantErr: errAgentRestarted},
		{name: "the write conflicted and the content read again was replaced", patchErr: conflictErr(), reread: func(content *snapshotv1alpha1.PodSnapshotContent) {
			content.UID = "replacement-uid"
		}, wantErr: errContentSettled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			content := makeWorkOrder("content-a", "node-a", "a")
			patched := false
			funcs := interceptor.Funcs{
				// Only the first write fails, so a check the agent skips lets a
				// later write land.
				SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
					if patched {
						return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
					}
					patched = true
					return tc.patchErr
				},
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if patched && tc.readErr != nil {
						return tc.readErr
					}
					if err := c.Get(ctx, key, obj, opts...); err != nil || !patched || tc.reread == nil {
						return err
					}
					tc.reread(obj.(*snapshotv1alpha1.PodSnapshotContent))
					return nil
				},
			}
			w := makeNodeControllerWithInterceptor(t, &fakeCheckpointer{}, funcs, content)

			err := w.recordCaptureStarted(context.Background(), content, "containerd://abc123")

			require.Error(t, err)
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
			}
			assert.Equal(t, tc.want, w.startedHere(content))
		})
	}
}
