// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
	clientgotesting "k8s.io/client-go/testing"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ai-dynamo/snapshot/agent/internal/executor"
	"github.com/ai-dynamo/snapshot/agent/internal/nsmount"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/agent/internal/targetstatus"
	"github.com/ai-dynamo/snapshot/api/podcontract"
)

// TestRestoreShutdownDrain exercises Run with a restore that reconstructed
// before shutdown, including a worker that outlives the drain.
func TestRestoreShutdownDrain(t *testing.T) {
	for _, tc := range []struct {
		name      string
		hold      bool
		late      bool
		fail      bool
		holdWrite bool
	}{
		{name: "publishes an already reconstructed restore"},
		{name: "returns while a worker is still busy", hold: true},
		{name: "late publication shares the cutoff", late: true},
		{name: "cancellation before publication leaves no marker", fail: true},
		{name: "an unfinished marker write shares the cutoff", holdWrite: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
				snapshot, content := readySnapshotObjects()
				w := makeTestController(t, pod, snapshot, content)
				w.dynClient = dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
					runtime.NewScheme(), map[schema.GroupVersionResource]string{podSnapshotContentGVR: "PodSnapshotContentList"})
				path, err := nsmount.ResolveArtifactPath(w.config.Storage.BasePath, string(content.UID), "main")
				require.NoError(t, err)
				require.NoError(t, os.MkdirAll(path, 0o700))

				started, unblock := make(chan struct{}), make(chan struct{})
				w.restoreFn = func(ctx context.Context, _ snapshotruntime.Runtime, _ logr.Logger, _ executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
					close(started)
					<-ctx.Done()
					if tc.hold || tc.late {
						<-unblock
					}
					if tc.fail {
						return executor.RestoreResult{}, fmt.Errorf("executor stopped before publication: %w", ctx.Err())
					}
					return executor.RestoreResult{RestoredPID: 77}, executor.NewRestoreCleanupError(ctx.Err())
				}
				if tc.late {
					w.runtime.(*fakeRuntime).podUIDFn = func(ctx context.Context, _ string) (string, error) {
						<-ctx.Done()
						return "", ctx.Err()
					}
				}
				markers := make(chan string, 2)
				w.writePodControlSentinelFn = func(ctx context.Context, _, _, name string, _ []byte) error {
					if tc.holdWrite {
						<-ctx.Done()
						return ctx.Err()
					}
					markers <- name
					return nil
				}
				stopped := recordContainerStops(w, 0)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				done := make(chan error, 1)
				go func() { done <- w.Run(ctx) }()
				<-started
				cancel()
				start := time.Now()
				if tc.late {
					<-time.After(9 * time.Second)
					close(unblock)
				}
				require.NoError(t, <-done)
				if tc.hold {
					close(unblock)
				}
				synctest.Wait()
				close(markers)

				var written []string
				for name := range markers {
					written = append(written, name)
				}
				if tc.hold || tc.late || tc.holdWrite {
					assert.Equal(t, 10*time.Second, time.Since(start), "Run must use one cutoff")
					assert.Empty(t, written)
				} else if tc.fail {
					assert.Empty(t, written)
				} else {
					assert.Equal(t, []string{podcontract.RestoreCompleteFile}, written)
				}
				assert.Empty(t, stopped())
			})
		})
	}
}

// pausedRestoreQueue lets shutdown arrive while the dispatcher is waiting
// to take a key that the workqueue already holds.
type pausedRestoreQueue struct {
	workqueue.TypedDelayingInterface[client.ObjectKey]
	waiting chan struct{}
	resume  chan struct{}
	once    sync.Once
}

func (q *pausedRestoreQueue) Get() (client.ObjectKey, bool) {
	q.once.Do(func() {
		close(q.waiting)
		<-q.resume
	})
	return q.TypedDelayingInterface.Get()
}

func TestRestoreShutdownSkipsQueuedWork(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
		snapshot, content := readySnapshotObjects()
		w := makeTestController(t, pod, snapshot, content)
		w.dynClient = dynamicfake.NewSimpleDynamicClientWithCustomListKinds(
			runtime.NewScheme(), map[schema.GroupVersionResource]string{podSnapshotContentGVR: "PodSnapshotContentList"})
		path, err := nsmount.ResolveArtifactPath(w.config.Storage.BasePath, string(content.UID), "main")
		require.NoError(t, err)
		require.NoError(t, os.MkdirAll(path, 0o700))

		waiting, resume := make(chan struct{}), make(chan struct{})
		w.restoreQueue = &pausedRestoreQueue{TypedDelayingInterface: w.restoreQueue, waiting: waiting, resume: resume}
		dispatched := make(chan struct{}, 1)
		w.restoreFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
			dispatched <- struct{}{}
			return executor.RestoreResult{RestoredPID: 77}, nil
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- w.Run(ctx) }()
		<-waiting
		w.restoreQueue.Add(client.ObjectKeyFromObject(pod))
		cancel()
		close(resume)
		require.NoError(t, <-done)
		synctest.Wait()
		assert.Empty(t, dispatched)
	})
}

// TestRestorePublicationLookupRetries distinguishes a recoverable read from
// a live restore whose verification cannot finish.
func TestRestorePublicationLookupRetries(t *testing.T) {
	for _, tc := range []struct {
		name        string
		persistent  bool
		replacement bool
	}{
		{name: "transient"},
		{name: "persistent", persistent: true},
		{name: "persistent with NRI replacement", persistent: true, replacement: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
				w := makeTestController(t, pod)
				w.restoreFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
					if tc.replacement {
						w.startedRestoreContainers.Store(restoreContainerKey(pod.UID, "main"), "replacement")
					}
					return executor.RestoreResult{RestoredPID: 77}, nil
				}
				fail := errors.New("Pod lookup unavailable")
				reads := 0
				w.clientset.(*fake.Clientset).PrependReactor("get", "pods", func(clientgotesting.Action) (bool, runtime.Object, error) {
					reads++
					if tc.persistent || reads == 1 {
						return true, nil, fail
					}
					return false, nil, nil
				})
				var markers []string
				w.writePodControlSentinelFn = func(_ context.Context, _, _, name string, _ []byte) error {
					markers = append(markers, name)
					return nil
				}
				stopped := recordContainerStops(w, 0)
				plan := &restorePlan{artifact: &restoreArtifact{SnapshotName: "snapshot-a"}}
				err := w.runRestore(t.Context(), context.WithoutCancel(t.Context()), pod, plan, "main", testContainerID, time.Time{}, false)
				switch {
				case tc.replacement:
					require.ErrorIs(t, err, targetstatus.ErrContainerChanged)
					assert.Empty(t, markers)
					assert.Empty(t, stopped())
					assert.Equal(t, 1, reads, "positive NRI evidence ends verification")
				case tc.persistent:
					require.ErrorIs(t, err, fail)
					assert.Equal(t, []string{podcontract.RestoreFailedFile}, markers)
					assert.Equal(t, []string{testContainerID}, stopped())
					assert.Equal(t, wantContainerOperationAttempts, reads)
				default:
					require.NoError(t, err)
					assert.Equal(t, []string{podcontract.RestoreCompleteFile}, markers)
					assert.Empty(t, stopped())
					assert.Equal(t, 2, reads)
				}
			})
		})
	}
}

// TestStandaloneRecoveryLookupRetries keeps a released destination pending
// until the agent can verify its marker and identity.
func TestStandaloneRecoveryLookupRetries(t *testing.T) {
	for _, persistent := range []bool{false, true} {
		name := "transient"
		if persistent {
			name = "persistent"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
				pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
					Type: corev1.PodConditionType(podcontract.RestoredCondition), Status: corev1.ConditionFalse,
					Reason: podcontract.RestoreReasonInProgress,
				})
				w := makeTestController(t, pod)
				w.readPodControlSentinelFn = func(_, _, name string) ([]byte, error) {
					if name == podcontract.RestoreCompleteFile {
						return []byte("pid=77\n"), nil
					}
					return nil, nil
				}
				reads := 0
				w.clientset.(*fake.Clientset).PrependReactor("get", "pods", func(clientgotesting.Action) (bool, runtime.Object, error) {
					reads++
					if persistent || reads == 1 {
						return true, nil, errors.New("Pod lookup unavailable")
					}
					return false, nil, nil
				})
				executed, written := 0, 0
				w.restoreFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
					executed++
					return executor.RestoreResult{}, errors.New("unexpected CRIU replay")
				}
				w.writePodControlSentinelFn = func(_ context.Context, _, _, _ string, _ []byte) error { written++; return nil }
				stopped := recordContainerStops(w, 0)
				plan := &restorePlan{artifact: &restoreArtifact{SnapshotName: "snapshot-a"}}
				got := w.restoreDestination(t.Context(), context.WithoutCancel(t.Context()), pod, plan, "main", pod.Namespace+"/"+pod.Name, true)
				if persistent {
					assert.Equal(t, restoreResultPending, got.state)
				} else {
					assert.Equal(t, restoreResultSucceeded, got.state, got.reason)
				}
				assert.Zero(t, executed)
				assert.Zero(t, written)
				assert.Empty(t, stopped())
			})
		})
	}
}
