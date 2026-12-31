// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"os"
	"reflect"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-logr/logr"
	specs "github.com/opencontainers/runtime-spec/specs-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	clientgotesting "k8s.io/client-go/testing"
	"k8s.io/client-go/util/workqueue"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/ai-dynamo/snapshot/agent/internal/executor"
	"github.com/ai-dynamo/snapshot/agent/internal/nsmount"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

func setContainerStartedAt(pod *corev1.Pod, containerName string, startedAt time.Time) {
	for i := range pod.Status.ContainerStatuses {
		if pod.Status.ContainerStatuses[i].Name == containerName {
			if pod.Status.ContainerStatuses[i].State.Running == nil {
				pod.Status.ContainerStatuses[i].State.Running = &corev1.ContainerStateRunning{}
			}
			pod.Status.ContainerStatuses[i].State.Running.StartedAt = metav1.NewTime(startedAt)
			return
		}
	}
}

type recordedSentinelsAndSignals struct {
	sentinels map[int][]string
	signals   map[int][]syscall.Signal
}

func attachWaitStopRecorders(w *NodeController, pids map[string]int) *recordedSentinelsAndSignals {
	rec := &recordedSentinelsAndSignals{
		sentinels: map[int][]string{},
		signals:   map[int][]syscall.Signal{},
	}
	w.runtime = &fakeRuntime{
		resolveContainerPID:  4242,
		resolveContainerPIDs: pids,
	}
	w.writeRestoreSentinelFn = func(pid int, name string, _ []byte) error {
		rec.sentinels[pid] = append(rec.sentinels[pid], name)
		return nil
	}
	w.sendSignalFn = func(_ logr.Logger, pid int, sig syscall.Signal, _ string) error {
		rec.signals[pid] = append(rec.signals[pid], sig)
		return nil
	}
	return rec
}

func TestSnapshotWaitZeroWaitsIndefinitely(t *testing.T) {
	started := time.Date(2026, 12, 31, 10, 0, 0, 0, time.UTC)
	pod := restorePod(map[string]string{
		podcontract.RestoreFromAnnotation:         "snapshot-a",
		podcontract.RestoreContainerMapAnnotation: "main=main",
	})
	setContainerStartedAt(pod, "main", started)
	w := makeTestController(t, pod)
	w.config.Restore.SnapshotWaitSeconds = 0
	w.nowFn = func() time.Time { return started.Add(24 * time.Hour) }
	rec := attachWaitStopRecorders(w, map[string]int{testContainerID: 4242})

	requeue := w.reconcileRestorePod(t.Context(), pod)

	assert.True(t, requeue)
	assert.Empty(t, rec.sentinels)
	assert.Empty(t, rec.signals)
	payload := string(lastPodStatusApply(t, w).GetPatch())
	assert.Contains(t, payload, `"reason":"SnapshotPending"`)
	assert.False(t, sawEventReason(w.clientset.(*fake.Clientset), podcontract.RestoreReasonFailed))
}

func TestSnapshotWaitSchedulesExactWakeupBeforeDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started := time.Now()
		pod := restorePod(map[string]string{
			podcontract.RestoreFromAnnotation:         "snapshot-a",
			podcontract.RestoreContainerMapAnnotation: "main=main",
		})
		setContainerStartedAt(pod, "main", started)
		w := makeTestController(t, pod)
		w.config.Restore.SnapshotWaitSeconds = 60
		w.restoreQueue.ShutDown()
		testClock := clocktesting.NewFakeClock(started.Add(45 * time.Second))
		w.nowFn = testClock.Now
		w.restoreQueue = workqueue.NewTypedRateLimitingQueueWithConfig(
			workqueue.DefaultTypedControllerRateLimiter[client.ObjectKey](),
			workqueue.TypedRateLimitingQueueConfig[client.ObjectKey]{Clock: testClock},
		)
		defer w.restoreQueue.ShutDown()
		rec := attachWaitStopRecorders(w, map[string]int{testContainerID: 4242})

		requeue := w.reconcileRestorePod(t.Context(), pod)

		assert.True(t, requeue)
		assert.Empty(t, rec.sentinels)
		assert.Empty(t, rec.signals)
		assert.Contains(t, string(lastPodStatusApply(t, w).GetPatch()), `"reason":"SnapshotPending"`)

		synctest.Wait()
		assert.Zero(t, w.restoreQueue.Len())
		testClock.Step(14 * time.Second)
		synctest.Wait()
		assert.Zero(t, w.restoreQueue.Len(), "must not wake before the remaining 15s elapses")
		testClock.Step(1 * time.Second)
		synctest.Wait()
		assert.Equal(t, 1, w.restoreQueue.Len(), "must wake right at the 60s deadline")
	})
}

func TestSnapshotWaitTimeoutCoversAllFourSnapshotWaitPoints(t *testing.T) {
	started := time.Date(2026, 12, 31, 10, 0, 0, 0, time.UTC)

	tests := []struct {
		name           string
		podAnnotations map[string]string
		setupObjects   func() []runtime.Object
		elapsed        time.Duration
		wantSubstring  string
	}{
		{
			name: "missing PodSnapshot with container map",
			podAnnotations: map[string]string{
				podcontract.RestoreFromAnnotation:         "snapshot-a",
				podcontract.RestoreContainerMapAnnotation: "main=main",
			},
			setupObjects:  func() []runtime.Object { return nil },
			elapsed:       60 * time.Second,
			wantSubstring: "Stopped waiting for the snapshot after 60s (limit 60s, config.restore.snapshotWaitSeconds): Waiting for PodSnapshot inference/snapshot-a",
		},
		{
			name: "PodSnapshot not Ready reports actual elapsed wait",
			podAnnotations: map[string]string{
				podcontract.RestoreFromAnnotation: "snapshot-a",
			},
			setupObjects: func() []runtime.Object {
				snapshot, _ := readySnapshotObjects()
				snapshot.Status.Conditions = nil
				snapshot.Status.BoundPodSnapshotContentName = nil
				return []runtime.Object{snapshot}
			},
			elapsed:       95 * time.Second,
			wantSubstring: "Stopped waiting for the snapshot after 95s (limit 60s, config.restore.snapshotWaitSeconds): Waiting for PodSnapshot inference/snapshot-a to become Ready",
		},
		{
			name: "missing bound PodSnapshotContent",
			podAnnotations: map[string]string{
				podcontract.RestoreFromAnnotation: "snapshot-a",
			},
			setupObjects: func() []runtime.Object {
				snapshot, _ := readySnapshotObjects()
				return []runtime.Object{snapshot}
			},
			elapsed:       60 * time.Second,
			wantSubstring: "Stopped waiting for the snapshot after 60s (limit 60s, config.restore.snapshotWaitSeconds): Waiting for bound PodSnapshotContent podsnapshotcontent-snapshot-uid",
		},
		{
			name: "PodSnapshotContent not Ready",
			podAnnotations: map[string]string{
				podcontract.RestoreFromAnnotation: "snapshot-a",
			},
			setupObjects: func() []runtime.Object {
				snapshot, content := readySnapshotObjects()
				content.Status.Conditions = nil
				return []runtime.Object{snapshot, content}
			},
			elapsed:       60 * time.Second,
			wantSubstring: "Stopped waiting for the snapshot after 60s (limit 60s, config.restore.snapshotWaitSeconds): Waiting for PodSnapshotContent podsnapshotcontent-snapshot-uid to become Ready",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			pod := restorePod(tc.podAnnotations)
			setContainerStartedAt(pod, "main", started)
			w := makeTestController(t, pod, tc.setupObjects()...)
			w.config.Restore.SnapshotWaitSeconds = 60
			w.nowFn = func() time.Time { return started.Add(tc.elapsed) }
			rec := attachWaitStopRecorders(w, map[string]int{testContainerID: 4242})

			requeue := w.reconcileRestorePod(t.Context(), pod)

			assert.False(t, requeue)
			assert.Equal(t, []string{podcontract.RestoreFailedFile}, rec.sentinels[4242])
			assert.Equal(t, []syscall.Signal{syscall.SIGKILL}, rec.signals[4242])

			payload := string(lastPodStatusApply(t, w).GetPatch())
			assert.Contains(t, payload, `"status":"False"`)
			assert.Contains(t, payload, `"reason":"`+podcontract.RestoreReasonFailed+`"`)
			assert.Contains(t, payload, tc.wantSubstring)

			event := eventForReason(w.clientset.(*fake.Clientset), podcontract.RestoreReasonFailed)
			require.NotNil(t, event)
			assert.Equal(t, corev1.EventTypeWarning, event.Type)
			assert.Contains(t, event.Message, tc.wantSubstring)

			live, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(t.Context(), pod.Name, metav1.GetOptions{})
			require.NoError(t, err)
			record, ok := podcontract.RestoreContainerIDsFromAnnotations(live.Annotations)
			require.True(t, ok)
			assert.Equal(t, map[string]string{"main": testContainerID}, record)
		})
	}
}

func TestSnapshotWaitTimeoutExcludesNonSnapshotWaitsAndUnresolvableTargets(t *testing.T) {
	started := time.Date(2026, 12, 31, 10, 0, 0, 0, time.UTC)

	t.Run("snapshot API read error", func(t *testing.T) {
		pod := restorePod(map[string]string{
			podcontract.RestoreFromAnnotation:         "snapshot-a",
			podcontract.RestoreContainerMapAnnotation: "main=main",
		})
		setContainerStartedAt(pod, "main", started)
		w := makeTestController(t, pod)
		w.config.Restore.SnapshotWaitSeconds = 60
		w.nowFn = func() time.Time { return started.Add(10 * time.Minute) }
		w.client = ctrlfake.NewClientBuilder().
			WithScheme(testScheme(t)).
			WithInterceptorFuncs(interceptor.Funcs{
				Get: func(ctx context.Context, delegated client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if reflect.TypeOf(obj) == reflect.TypeOf(&snapshotv1alpha1.PodSnapshot{}) {
						return errors.New("apiserver unavailable")
					}
					return delegated.Get(ctx, key, obj, opts...)
				},
			}).Build()
		rec := attachWaitStopRecorders(w, map[string]int{testContainerID: 4242})

		assert.True(t, w.reconcileRestorePod(t.Context(), pod))
		assert.Empty(t, rec.sentinels)
		assert.Empty(t, rec.signals)
		assert.Contains(t, string(lastPodStatusApply(t, w).GetPatch()), `"reason":"SnapshotPending"`)
	})

	t.Run("content API read error", func(t *testing.T) {
		pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
		setContainerStartedAt(pod, "main", started)
		snapshot, _ := readySnapshotObjects()
		w := makeTestController(t, pod, snapshot)
		w.config.Restore.SnapshotWaitSeconds = 60
		w.nowFn = func() time.Time { return started.Add(10 * time.Minute) }
		w.client = ctrlfake.NewClientBuilder().
			WithScheme(testScheme(t)).
			WithRuntimeObjects(snapshot).
			WithInterceptorFuncs(interceptor.Funcs{
				Get: func(ctx context.Context, delegated client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if reflect.TypeOf(obj) == reflect.TypeOf(&snapshotv1alpha1.PodSnapshotContent{}) {
						return errors.New("apiserver unavailable")
					}
					return delegated.Get(ctx, key, obj, opts...)
				},
			}).Build()
		rec := attachWaitStopRecorders(w, map[string]int{testContainerID: 4242})

		assert.True(t, w.reconcileRestorePod(t.Context(), pod))
		assert.Empty(t, rec.sentinels)
		assert.Empty(t, rec.signals)
		assert.Contains(t, string(lastPodStatusApply(t, w).GetPatch()), `"reason":"ContentPending"`)
	})

	t.Run("PodIPPending", func(t *testing.T) {
		pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
		setContainerStartedAt(pod, "main", started)
		snapshot, content := readySnapshotObjects()
		w := makeTestController(t, pod, snapshot, content)
		w.config.CRIU.TcpEstablished = true
		w.config.Restore.SnapshotWaitSeconds = 60
		w.nowFn = func() time.Time { return started.Add(10 * time.Minute) }
		path, err := nsmount.ResolveArtifactPath(w.config.Storage.BasePath, string(content.UID), "main")
		require.NoError(t, err)
		require.NoError(t, os.MkdirAll(path, 0o700))
		rec := attachWaitStopRecorders(w, map[string]int{testContainerID: 4242})

		assert.True(t, w.reconcileRestorePod(t.Context(), pod))
		assert.Empty(t, rec.sentinels)
		assert.Empty(t, rec.signals)
		assert.Contains(t, string(lastPodStatusApply(t, w).GetPatch()), `"reason":"PodIPPending"`)
	})

	t.Run("ArtifactPending", func(t *testing.T) {
		pod := restorePod(map[string]string{
			podcontract.RestoreFromAnnotation:         "snapshot-a",
			podcontract.RestoreContainerMapAnnotation: "main=main",
		})
		setContainerStartedAt(pod, "main", started)
		w := makeTestController(t, pod)
		w.config.Restore.SnapshotWaitSeconds = 60
		w.nowFn = func() time.Time { return started.Add(10 * time.Minute) }
		rec := attachWaitStopRecorders(w, map[string]int{testContainerID: 4242})

		requeue := w.handleRestorePreflightError(t.Context(), pod, newRestorePendingError(artifactPendingReason, "Waiting for a published artifact for container main"))

		assert.True(t, requeue)
		assert.Empty(t, rec.sentinels)
		assert.Empty(t, rec.signals)
		assert.Contains(t, string(lastPodStatusApply(t, w).GetPatch()), `"reason":"ArtifactPending"`)
	})

	t.Run("destination container not started yet", func(t *testing.T) {
		pod := restorePod(map[string]string{
			podcontract.RestoreFromAnnotation:         "snapshot-a",
			podcontract.RestoreContainerMapAnnotation: "main=main",
		})
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name:  "main",
			State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ContainerCreating"}},
		}}
		w := makeTestController(t, pod)
		w.config.Restore.SnapshotWaitSeconds = 60
		w.nowFn = func() time.Time { return started.Add(10 * time.Minute) }
		rec := attachWaitStopRecorders(w, map[string]int{testContainerID: 4242})

		assert.True(t, w.reconcileRestorePod(t.Context(), pod))
		assert.Empty(t, rec.sentinels)
		assert.Empty(t, rec.signals)
		assert.Contains(t, string(lastPodStatusApply(t, w).GetPatch()), `"reason":"SnapshotPending"`)
	})

	t.Run("earlier non-destination sidecar does not start the clock", func(t *testing.T) {
		pod := restorePod(map[string]string{
			podcontract.RestoreFromAnnotation:         "snapshot-a",
			podcontract.RestoreContainerMapAnnotation: "main=main",
		})
		setContainerStartedAt(pod, "main", started)
		pod.Status.ContainerStatuses = append(pod.Status.ContainerStatuses, corev1.ContainerStatus{
			Name:        "sidecar",
			ContainerID: "containerd://sidecar-id",
			State:       corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(started.Add(-5 * time.Minute))}},
		})
		w := makeTestController(t, pod)
		w.config.Restore.SnapshotWaitSeconds = 60
		w.nowFn = func() time.Time { return started.Add(30 * time.Second) }
		rec := attachWaitStopRecorders(w, map[string]int{testContainerID: 4242, "sidecar-id": 9999})

		assert.True(t, w.reconcileRestorePod(t.Context(), pod))
		assert.Empty(t, rec.sentinels)
		assert.Empty(t, rec.signals)
		assert.Contains(t, string(lastPodStatusApply(t, w).GetPatch()), `"reason":"SnapshotPending"`)
	})

	t.Run("unmapped pod with missing PodSnapshot keeps waiting", func(t *testing.T) {
		pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
		setContainerStartedAt(pod, "main", started)
		w := makeTestController(t, pod)
		w.config.Restore.SnapshotWaitSeconds = 60
		w.nowFn = func() time.Time { return started.Add(10 * time.Minute) }
		rec := attachWaitStopRecorders(w, map[string]int{testContainerID: 4242})

		assert.True(t, w.reconcileRestorePod(t.Context(), pod))
		assert.Empty(t, rec.sentinels)
		assert.Empty(t, rec.signals)
		assert.Contains(t, string(lastPodStatusApply(t, w).GetPatch()), `"reason":"SnapshotPending"`)
	})
}

func TestSnapshotWaitGroupRestorePodIsUnaffected(t *testing.T) {
	started := time.Date(2026, 12, 31, 10, 0, 0, 0, time.UTC)
	rg := newRestoreGroup(t)
	rg.unform()
	setContainerStartedAt(rg.pods[0], "engine", started)

	h := newRestoreHarness(t, rg)
	h.config.Restore.SnapshotWaitSeconds = 60
	h.at(started.Add(10 * time.Minute))
	h.step()

	assert.False(t, h.reconcile(rg.pods[0]))
	cond := h.condition(rg.pods[0].Name, podcontract.RestoredCondition)
	require.NotNil(t, cond, "group restore reconcile must run and report GroupPending")
	assert.Equal(t, corev1.ConditionFalse, cond.Status)
	assert.Equal(t, podcontract.RestoreReasonGroupPending, cond.Reason)
	assert.Empty(t, h.results.get(7, podcontract.RestoreFailedFile))
	assert.Empty(t, h.stops.list())
}

func TestSnapshotWaitDeadlineSurvivesAgentRestart(t *testing.T) {
	started := time.Date(2026, 12, 31, 10, 0, 0, 0, time.UTC)
	pod := restorePod(map[string]string{
		podcontract.RestoreFromAnnotation:         "snapshot-a",
		podcontract.RestoreContainerMapAnnotation: "main=main",
	})
	setContainerStartedAt(pod, "main", started)

	// First agent observes the pod 20s after container start: still pending.
	w1 := makeTestController(t, pod)
	w1.config.Restore.SnapshotWaitSeconds = 60
	w1.nowFn = func() time.Time { return started.Add(20 * time.Second) }
	rec1 := attachWaitStopRecorders(w1, map[string]int{testContainerID: 4242})

	assert.True(t, w1.reconcileRestorePod(t.Context(), pod))
	assert.Empty(t, rec1.sentinels)
	assert.Empty(t, rec1.signals)

	// Simulate agent restart with a brand new controller observing the same Pod
	// status at 59s (still pending) and 60s (expires at the original deadline).
	live, err := w1.clientset.CoreV1().Pods(pod.Namespace).Get(t.Context(), pod.Name, metav1.GetOptions{})
	require.NoError(t, err)

	w2 := makeTestController(t, live)
	w2.config.Restore.SnapshotWaitSeconds = 60
	now := started.Add(59 * time.Second)
	w2.nowFn = func() time.Time { return now }
	rec2 := attachWaitStopRecorders(w2, map[string]int{testContainerID: 4242})

	assert.True(t, w2.reconcileRestorePod(t.Context(), live))
	assert.Empty(t, rec2.sentinels)
	assert.Empty(t, rec2.signals)

	now = started.Add(60 * time.Second)
	assert.False(t, w2.reconcileRestorePod(t.Context(), live))
	assert.Equal(t, []string{podcontract.RestoreFailedFile}, rec2.sentinels[4242])
	assert.Equal(t, []syscall.Signal{syscall.SIGKILL}, rec2.signals[4242])
	assert.Contains(t, string(lastPodStatusApply(t, w2).GetPatch()), `"reason":"`+podcontract.RestoreReasonFailed+`"`)
}

func TestSnapshotReadyBeforeWaitLimitRestoresNormally(t *testing.T) {
	started := time.Date(2026, 12, 31, 10, 0, 0, 0, time.UTC)
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	setContainerStartedAt(pod, "main", started)
	snapshot, content := readySnapshotObjects()
	snapshot.Status.Conditions = nil
	snapshot.Status.BoundPodSnapshotContentName = nil

	w := makeTestController(t, pod, snapshot, content)
	w.config.Restore.SnapshotWaitSeconds = 60
	now := started.Add(20 * time.Second)
	w.nowFn = func() time.Time { return now }
	attachWaitStopRecorders(w, map[string]int{testContainerID: 4242})
	path, err := nsmount.ResolveArtifactPath(w.config.Storage.BasePath, string(content.UID), "main")
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(path, 0o700))

	restoreCalls := 0
	w.restoreFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
		restoreCalls++
		return executor.RestoreResult{PlaceholderHostPID: 4242, RestoredPID: 1}, nil
	}

	// Still not Ready at 20s: waits.
	assert.True(t, w.reconcileRestorePod(t.Context(), pod))
	assert.Zero(t, restoreCalls)

	// Snapshot becomes Ready at 45s (< 60s): restores cleanly.
	readySnapshot, _ := readySnapshotObjects()
	currentSnapshot := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, w.client.Get(t.Context(), client.ObjectKeyFromObject(snapshot), currentSnapshot))
	currentSnapshot.Status = readySnapshot.Status
	require.NoError(t, w.client.Update(t.Context(), currentSnapshot))
	live, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(t.Context(), pod.Name, metav1.GetOptions{})
	require.NoError(t, err)
	now = started.Add(45 * time.Second)

	assert.False(t, w.reconcileRestorePod(t.Context(), live))
	assert.Equal(t, 1, restoreCalls)
	assert.Contains(t, string(lastPodStatusApply(t, w).GetPatch()), `"reason":"`+podcontract.RestoreReasonSucceeded+`"`)
}

// Regression test for H1: when one destination is already restored and serving
// (carrying restore-complete) while a sibling restarts and the snapshot is not
// Ready, the healthy sibling must never be timed, marked failed, or killed;
// its container ID stays recorded and the Pod concludes as PartiallySucceeded.
func TestSnapshotWaitTimeoutPreservesRestoredSiblingFromQueue(t *testing.T) {
	restoredAt := time.Date(2026, 12, 31, 6, 0, 0, 0, time.UTC)
	restartedAt := time.Date(2026, 12, 31, 10, 0, 0, 0, time.UTC)

	pod := multiRestorePod()
	pod.Annotations[podcontract.RestoreContainerIDsAnnotation] = "engine-0=engine-0-restored,engine-1=engine-1-old"
	setRestoredCondition(pod, corev1.ConditionTrue, podcontract.RestoreReasonSucceeded)
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{
		{
			Name:        "engine-0",
			ContainerID: "containerd://engine-0-restored",
			State:       corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(restoredAt)}},
		},
		{
			Name:        "engine-1",
			ContainerID: "containerd://engine-1-new",
			State:       corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(restartedAt)}},
		},
	}

	snapshot, _ := readySnapshotObjects()
	snapshot.Status.Conditions = nil
	snapshot.Status.BoundPodSnapshotContentName = nil

	w := makeTestController(t, pod, snapshot)
	w.config.Restore.SnapshotWaitSeconds = 60
	now := restartedAt.Add(30 * time.Second)
	w.nowFn = func() time.Time { return now }
	rec := attachWaitStopRecorders(w, map[string]int{
		"engine-0-restored": 100,
		"engine-1-new":      201,
	})
	w.restoreSentinelExistsFn = func(pid int, name string) (bool, error) {
		return pid == 100 && name == podcontract.RestoreCompleteFile, nil
	}

	// Pass 1 through queue: detects engine-1 restart and moves to RestoreInProgress.
	processQueuedRestorePod(t, w, pod)
	inProgress, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(t.Context(), pod.Name, metav1.GetOptions{})
	require.NoError(t, err)
	require.True(t, restoreInProgress(inProgress))

	// Pass 2 at restartedAt + 30s (4h30m after engine-0 started): must still wait
	// on engine-1's clock and leave engine-0 untouched.
	processQueuedRestorePod(t, w, inProgress)
	assert.Empty(t, rec.sentinels[100], "healthy restored sibling must never be touched")
	assert.Empty(t, rec.signals[100])
	assert.Empty(t, rec.sentinels[201], "restarted sibling still has 30s left")
	assert.Empty(t, rec.signals[201])

	// Pass 3 at restartedAt + 60s: engine-1 expires, engine-0 stays alive, and
	// the Pod finishes with RestorePartiallySucceeded keeping both IDs.
	now = restartedAt.Add(60 * time.Second)
	processQueuedRestorePod(t, w, inProgress)

	assert.Empty(t, rec.sentinels[100], "healthy restored sibling must not receive restore-failed")
	assert.Empty(t, rec.signals[100], "healthy restored sibling must not receive SIGKILL")
	assert.Equal(t, []string{podcontract.RestoreFailedFile}, rec.sentinels[201])
	assert.Equal(t, []syscall.Signal{syscall.SIGKILL}, rec.signals[201])

	live, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(t.Context(), pod.Name, metav1.GetOptions{})
	require.NoError(t, err)
	cond := restoredPodCondition(live)
	require.NotNil(t, cond)
	assert.Equal(t, corev1.ConditionFalse, cond.Status)
	assert.Equal(t, podcontract.RestoreReasonPartiallySucceeded, cond.Reason)
	assert.Contains(t, cond.Message, "Stopped waiting for the snapshot after 60s (limit 60s, config.restore.snapshotWaitSeconds)")

	event := eventForReason(w.clientset.(*fake.Clientset), podcontract.RestoreReasonPartiallySucceeded)
	require.NotNil(t, event)
	assert.Equal(t, corev1.EventTypeWarning, event.Type)

	record, ok := podcontract.RestoreContainerIDsFromAnnotations(live.Annotations)
	require.True(t, ok)
	assert.Equal(t, map[string]string{
		"engine-0": "engine-0-restored",
		"engine-1": "engine-1-new",
	}, record)
}

func TestSnapshotWaitTimeoutSentinelCheckErrorRequeuesWithoutKilling(t *testing.T) {
	started := time.Date(2026, 12, 31, 10, 0, 0, 0, time.UTC)
	pod := restorePod(map[string]string{
		podcontract.RestoreFromAnnotation:         "snapshot-a",
		podcontract.RestoreContainerMapAnnotation: "main=main",
	})
	setContainerStartedAt(pod, "main", started)
	w := makeTestController(t, pod)
	w.config.Restore.SnapshotWaitSeconds = 60
	w.nowFn = func() time.Time { return started.Add(120 * time.Second) }
	rec := attachWaitStopRecorders(w, map[string]int{testContainerID: 4242})
	w.restoreSentinelExistsFn = func(int, string) (bool, error) {
		return false, errors.New("procfs read failed")
	}

	assert.True(t, w.reconcileRestorePod(t.Context(), pod))
	assert.Empty(t, rec.sentinels)
	assert.Empty(t, rec.signals)
	assert.False(t, hasPodStatusApply(w))
}

// Regression test for H2: when PodSnapshot or bound PodSnapshotContent is
// missing while SnapshotWaitSeconds > 0 and no destination is restored yet,
// gen2 stays on the bounded wait path (times out on its own clock or restores
// once the snapshot appears), whereas SnapshotWaitSeconds == 0 or an already
// restored sibling preserves the original hard failure.
func TestSnapshotWaitTimeoutRestartedContainerWhenSnapshotOrContentMissing(t *testing.T) {
	gen1Start := time.Date(2026, 12, 31, 10, 0, 0, 0, time.UTC)
	gen2Start := gen1Start.Add(70 * time.Second)

	for _, missingKind := range []string{"PodSnapshot", "PodSnapshotContent"} {
		t.Run(missingKind+" missing gen2 times out on its own clock", func(t *testing.T) {
			pod := restorePod(map[string]string{
				podcontract.RestoreFromAnnotation:         "snapshot-a",
				podcontract.RestoreContainerMapAnnotation: "main=main",
			})
			pod.Status.ContainerStatuses[0].ContainerID = "containerd://gen1-id"
			setContainerStartedAt(pod, "main", gen1Start)

			var objects []runtime.Object
			if missingKind == "PodSnapshotContent" {
				snapshot, _ := readySnapshotObjects()
				objects = append(objects, snapshot)
			}

			w := makeTestController(t, pod, objects...)
			w.config.Restore.SnapshotWaitSeconds = 60
			now := gen1Start.Add(60 * time.Second)
			w.nowFn = func() time.Time { return now }
			rec := attachWaitStopRecorders(w, map[string]int{"gen1-id": 1001, "gen2-id": 2002})

			// Gen1 expires through processRestoreQueueItem.
			processQueuedRestorePod(t, w, pod)
			assert.Equal(t, []string{podcontract.RestoreFailedFile}, rec.sentinels[1001])
			assert.Equal(t, []syscall.Signal{syscall.SIGKILL}, rec.signals[1001])

			// Kubelet restarts gen2 keeping gen1 in LastTerminationState.
			live, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(t.Context(), pod.Name, metav1.GetOptions{})
			require.NoError(t, err)
			live.Status.ContainerStatuses = []corev1.ContainerStatus{{
				Name:        "main",
				ContainerID: "containerd://gen2-id",
				State:       corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(gen2Start)}},
				LastTerminationState: corev1.ContainerState{
					Terminated: &corev1.ContainerStateTerminated{
						StartedAt:  metav1.NewTime(gen1Start),
						FinishedAt: metav1.NewTime(gen1Start.Add(60 * time.Second)),
					},
				},
			}}
			_, err = w.clientset.CoreV1().Pods(pod.Namespace).UpdateStatus(t.Context(), live, metav1.UpdateOptions{})
			require.NoError(t, err)

			// Queue pass 1: moves to RestoreInProgress.
			processQueuedRestorePod(t, w, live)
			inProgress, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(t.Context(), pod.Name, metav1.GetOptions{})
			require.NoError(t, err)
			require.True(t, restoreInProgress(inProgress))

			// Queue pass 2 at gen2Start + 30s: stays RestoreInProgress (NOT hard failed!).
			now = gen2Start.Add(30 * time.Second)
			processQueuedRestorePod(t, w, inProgress)
			stillInProgress, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(t.Context(), pod.Name, metav1.GetOptions{})
			require.NoError(t, err)
			assert.True(t, restoreInProgress(stillInProgress), "gen2 must keep waiting instead of hard-failing with disappeared")
			assert.Empty(t, rec.sentinels[2002])
			assert.Empty(t, rec.signals[2002])

			// Queue pass 3 at gen2Start + 60s: gen2 expires and is stopped cleanly.
			now = gen2Start.Add(60 * time.Second)
			processQueuedRestorePod(t, w, stillInProgress)
			assert.Equal(t, []string{podcontract.RestoreFailedFile}, rec.sentinels[2002])
			assert.Equal(t, []syscall.Signal{syscall.SIGKILL}, rec.signals[2002])

			afterGen2, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(t.Context(), pod.Name, metav1.GetOptions{})
			require.NoError(t, err)
			cond := restoredPodCondition(afterGen2)
			require.NotNil(t, cond)
			assert.Equal(t, podcontract.RestoreReasonFailed, cond.Reason)
			assert.Contains(t, cond.Message, "Stopped waiting for the snapshot after 60s (limit 60s, config.restore.snapshotWaitSeconds)")
			record, ok := podcontract.RestoreContainerIDsFromAnnotations(afterGen2.Annotations)
			require.True(t, ok)
			assert.Equal(t, map[string]string{"main": "gen2-id"}, record)
		})

		t.Run(missingKind+" created later lets gen2 restore cleanly", func(t *testing.T) {
			pod := restorePod(map[string]string{
				podcontract.RestoreFromAnnotation: "snapshot-a",
			})
			pod.Annotations[podcontract.RestoreContainerMapAnnotation] = "main=main"
			pod.Annotations[podcontract.RestoreContainerIDsAnnotation] = "main=gen1-id"
			setRestoredCondition(pod, corev1.ConditionFalse, podcontract.RestoreReasonInProgress)
			pod.Status.ContainerStatuses[0].ContainerID = "containerd://gen2-id"
			setContainerStartedAt(pod, "main", gen2Start)

			snapshot, content := readySnapshotObjects()
			var objects []runtime.Object
			if missingKind == "PodSnapshotContent" {
				objects = append(objects, snapshot)
			}

			w := makeTestController(t, pod, objects...)
			w.config.Restore.SnapshotWaitSeconds = 60
			now := gen2Start.Add(20 * time.Second)
			w.nowFn = func() time.Time { return now }
			attachWaitStopRecorders(w, map[string]int{"gen2-id": 2002})
			path, err := nsmount.ResolveArtifactPath(w.config.Storage.BasePath, string(content.UID), "main")
			require.NoError(t, err)
			require.NoError(t, os.MkdirAll(path, 0o700))

			restoreCalls := 0
			w.restoreFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
				restoreCalls++
				return executor.RestoreResult{PlaceholderHostPID: 2002, RestoredPID: 1}, nil
			}

			// At gen2Start + 20s: still missing, stays pending.
			processQueuedRestorePod(t, w, pod)
			assert.Zero(t, restoreCalls)

			// Snapshot and content appear at gen2Start + 40s: restores cleanly.
			if missingKind == "PodSnapshot" {
				require.NoError(t, w.client.Create(t.Context(), snapshot))
			}
			require.NoError(t, w.client.Create(t.Context(), content))
			live, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(t.Context(), pod.Name, metav1.GetOptions{})
			require.NoError(t, err)
			now = gen2Start.Add(40 * time.Second)

			processQueuedRestorePod(t, w, live)
			assert.Equal(t, 1, restoreCalls)
			donePod, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(t.Context(), pod.Name, metav1.GetOptions{})
			require.NoError(t, err)
			assert.Equal(t, podcontract.RestoreReasonSucceeded, restoredPodCondition(donePod).Reason)
		})

		t.Run(missingKind+" missing with SnapshotWaitSeconds 0 keeps hard failure", func(t *testing.T) {
			pod := restorePod(map[string]string{
				podcontract.RestoreFromAnnotation:         "snapshot-a",
				podcontract.RestoreContainerMapAnnotation: "main=main",
			})
			setRestoredCondition(pod, corev1.ConditionFalse, podcontract.RestoreReasonInProgress)
			setContainerStartedAt(pod, "main", gen2Start)

			var objects []runtime.Object
			if missingKind == "PodSnapshotContent" {
				snapshot, _ := readySnapshotObjects()
				objects = append(objects, snapshot)
			}

			w := makeTestController(t, pod, objects...)
			w.config.Restore.SnapshotWaitSeconds = 0
			rec := attachWaitStopRecorders(w, map[string]int{testContainerID: 2002})

			processQueuedRestorePod(t, w, pod)
			assert.Empty(t, rec.sentinels)
			assert.Empty(t, rec.signals)
			live, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(t.Context(), pod.Name, metav1.GetOptions{})
			require.NoError(t, err)
			cond := restoredPodCondition(live)
			require.NotNil(t, cond)
			assert.Equal(t, podcontract.RestoreReasonFailed, cond.Reason)
			assert.Contains(t, cond.Message, "disappeared while restore was in progress")
		})
	}

	t.Run("missing PodSnapshot with already restored sibling keeps hard failure without killing sibling", func(t *testing.T) {
		pod := multiRestorePod()
		setRestoredCondition(pod, corev1.ConditionFalse, podcontract.RestoreReasonInProgress)
		setContainerStartedAt(pod, "engine-0", gen1Start)
		setContainerStartedAt(pod, "engine-1", gen2Start)

		w := makeTestController(t, pod)
		w.config.Restore.SnapshotWaitSeconds = 60
		w.nowFn = func() time.Time { return gen2Start.Add(10 * time.Second) }
		rec := attachWaitStopRecorders(w, map[string]int{"engine-0-id": 100, "engine-1-id": 200})
		w.restoreSentinelExistsFn = func(pid int, name string) (bool, error) {
			return pid == 100 && name == podcontract.RestoreCompleteFile, nil
		}

		processQueuedRestorePod(t, w, pod)
		assert.Empty(t, rec.sentinels)
		assert.Empty(t, rec.signals)
		live, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(t.Context(), pod.Name, metav1.GetOptions{})
		require.NoError(t, err)
		cond := restoredPodCondition(live)
		require.NotNil(t, cond)
		assert.Equal(t, podcontract.RestoreReasonFailed, cond.Reason)
		assert.Contains(t, cond.Message, "disappeared while restore was in progress")
	})

	t.Run("unmapped pod with record and missing PodSnapshot stops gen2 at deadline", func(t *testing.T) {
		pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
		pod.Annotations[podcontract.RestoreContainerIDsAnnotation] = "main=gen1-id"
		setRestoredCondition(pod, corev1.ConditionTrue, podcontract.RestoreReasonSucceeded)
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name:        "main",
			ContainerID: "containerd://gen2-id",
			State:       corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(gen2Start)}},
		}}

		w := makeTestController(t, pod)
		w.config.Restore.SnapshotWaitSeconds = 60
		now := gen2Start.Add(30 * time.Second)
		w.nowFn = func() time.Time { return now }
		rec := attachWaitStopRecorders(w, map[string]int{"gen2-id": 2002})

		// Pass 1: detects restart and enters RestoreInProgress.
		processQueuedRestorePod(t, w, pod)
		inProgress, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(t.Context(), pod.Name, metav1.GetOptions{})
		require.NoError(t, err)
		require.True(t, restoreInProgress(inProgress))

		// Pass 2 at gen2Start + 30s: still waiting on gen2's clock.
		processQueuedRestorePod(t, w, inProgress)
		assert.Empty(t, rec.sentinels[2002])
		assert.Empty(t, rec.signals[2002])

		// Pass 3 at gen2Start + 60s: gen2 is stopped and RestoreFailed is recorded.
		now = gen2Start.Add(60 * time.Second)
		processQueuedRestorePod(t, w, inProgress)
		assert.Equal(t, []string{podcontract.RestoreFailedFile}, rec.sentinels[2002])
		assert.Equal(t, []syscall.Signal{syscall.SIGKILL}, rec.signals[2002])

		live, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(t.Context(), pod.Name, metav1.GetOptions{})
		require.NoError(t, err)
		cond := restoredPodCondition(live)
		require.NotNil(t, cond)
		assert.Equal(t, podcontract.RestoreReasonFailed, cond.Reason)
		assert.Contains(t, cond.Message, "Stopped waiting for the snapshot after 60s (limit 60s, config.restore.snapshotWaitSeconds)")
		record, ok := podcontract.RestoreContainerIDsFromAnnotations(live.Annotations)
		require.True(t, ok)
		assert.Equal(t, map[string]string{"main": "gen2-id"}, record)
	})

	t.Run("unmapped SharedSnapshot pod with record and missing content stops gen2 at deadline", func(t *testing.T) {
		pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
		pod.Annotations[podcontract.RestoreContainerIDsAnnotation] = "main=gen1-id"
		setRestoredCondition(pod, corev1.ConditionTrue, podcontract.RestoreReasonSucceeded)
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name:        "main",
			ContainerID: "containerd://gen2-id",
			State:       corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(gen2Start)}},
		}}

		// SharedSnapshot-backed PodSnapshot has no Spec.Source.PodRef; only its
		// missing bound PodSnapshotContent is named.
		sharedSnapshot, _ := readySnapshotObjects()
		sharedSnapshot.Spec.Source.PodRef = nil

		w := makeTestController(t, pod, sharedSnapshot)
		w.config.Restore.SnapshotWaitSeconds = 60
		now := gen2Start.Add(30 * time.Second)
		w.nowFn = func() time.Time { return now }
		rec := attachWaitStopRecorders(w, map[string]int{"gen2-id": 2002})

		// Pass 1: detects restart and enters RestoreInProgress.
		processQueuedRestorePod(t, w, pod)
		inProgress, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(t.Context(), pod.Name, metav1.GetOptions{})
		require.NoError(t, err)
		require.True(t, restoreInProgress(inProgress))

		// Pass 2 at gen2Start + 30s: stays waiting on gen2's clock.
		processQueuedRestorePod(t, w, inProgress)
		assert.Empty(t, rec.sentinels[2002])
		assert.Empty(t, rec.signals[2002])

		// Pass 3 at gen2Start + 60s: gen2 is stopped using record fallback and finishes.
		now = gen2Start.Add(60 * time.Second)
		processQueuedRestorePod(t, w, inProgress)
		assert.Equal(t, []string{podcontract.RestoreFailedFile}, rec.sentinels[2002])
		assert.Equal(t, []syscall.Signal{syscall.SIGKILL}, rec.signals[2002])

		live, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(t.Context(), pod.Name, metav1.GetOptions{})
		require.NoError(t, err)
		cond := restoredPodCondition(live)
		require.NotNil(t, cond)
		assert.Equal(t, podcontract.RestoreReasonFailed, cond.Reason)
		assert.Contains(t, cond.Message, "Stopped waiting for the snapshot after 60s (limit 60s, config.restore.snapshotWaitSeconds)")
		record, ok := podcontract.RestoreContainerIDsFromAnnotations(live.Annotations)
		require.True(t, ok)
		assert.Equal(t, map[string]string{"main": "gen2-id"}, record)
	})

	t.Run("unmapped pod with empty record and missing PodSnapshot keeps hard failure", func(t *testing.T) {
		pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
		pod.Annotations[podcontract.RestoreContainerIDsAnnotation] = ""
		setRestoredCondition(pod, corev1.ConditionFalse, podcontract.RestoreReasonInProgress)
		setContainerStartedAt(pod, "main", gen2Start)

		w := makeTestController(t, pod)
		w.config.Restore.SnapshotWaitSeconds = 60
		w.nowFn = func() time.Time { return gen2Start.Add(10 * time.Second) }
		rec := attachWaitStopRecorders(w, map[string]int{testContainerID: 2002})

		canWait, err := w.canWaitForMissingSnapshot(t.Context(), pod, nil)
		require.NoError(t, err)
		assert.False(t, canWait, "must not place a pod on the wait path when destinations cannot be resolved")

		processQueuedRestorePod(t, w, pod)
		assert.Empty(t, rec.sentinels)
		assert.Empty(t, rec.signals)
		live, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(t.Context(), pod.Name, metav1.GetOptions{})
		require.NoError(t, err)
		cond := restoredPodCondition(live)
		require.NotNil(t, cond)
		assert.Equal(t, podcontract.RestoreReasonFailed, cond.Reason)
		assert.Contains(t, cond.Message, "disappeared while restore was in progress")
	})
}

// Regression test for M1: verify every failure branch when stopping expired
// containers and retrying a failed finishRestore write.
func TestSnapshotWaitTimeoutFailureBranches(t *testing.T) {
	started := time.Date(2026, 12, 31, 10, 0, 0, 0, time.UTC)

	tests := []struct {
		name         string
		resolveErr   error
		markErr      error
		killErr      error
		wantRequeue  bool
		wantFinished bool
	}{
		{
			name:         "transient ResolveContainer error requeues without finishing",
			resolveErr:   errors.New("containerd socket unavailable"),
			wantRequeue:  true,
			wantFinished: false,
		},
		{
			name:         "ErrContainerNotFound treats container as already exited",
			resolveErr:   fmt.Errorf("task gone: %w", snapshotruntime.ErrContainerNotFound),
			wantRequeue:  false,
			wantFinished: true,
		},
		{
			name:         "only markRestoreFailed fails while SIGKILL succeeds",
			markErr:      errors.New("rootfs read-only"),
			wantRequeue:  false,
			wantFinished: true,
		},
		{
			name:         "only killPlaceholder fails while markRestoreFailed succeeds",
			killErr:      syscall.EPERM,
			wantRequeue:  false,
			wantFinished: true,
		},
		{
			name:         "markRestoreFailed fails and SIGKILL returns ESRCH",
			markErr:      errors.New("rootfs gone"),
			killErr:      syscall.ESRCH,
			wantRequeue:  false,
			wantFinished: true,
		},
		{
			name:         "both markRestoreFailed and killPlaceholder fail requeues without finishing",
			markErr:      errors.New("rootfs unavailable"),
			killErr:      syscall.EPERM,
			wantRequeue:  true,
			wantFinished: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			pod := restorePod(map[string]string{
				podcontract.RestoreFromAnnotation:         "snapshot-a",
				podcontract.RestoreContainerMapAnnotation: "main=main",
			})
			setContainerStartedAt(pod, "main", started)
			w := makeTestController(t, pod)
			w.config.Restore.SnapshotWaitSeconds = 60
			w.nowFn = func() time.Time { return started.Add(60 * time.Second) }

			w.runtime = &fakeRuntime{
				resolveContainerFn: func(context.Context, string) (int, *specs.Spec, error) {
					if tc.resolveErr != nil {
						return 0, nil, tc.resolveErr
					}
					return 4242, &specs.Spec{}, nil
				},
			}
			w.writeRestoreSentinelFn = func(int, string, []byte) error { return tc.markErr }
			w.sendSignalFn = func(logr.Logger, int, syscall.Signal, string) error { return tc.killErr }

			requeue := w.reconcileRestorePod(t.Context(), pod)

			assert.Equal(t, tc.wantRequeue, requeue)
			assert.Equal(t, tc.wantFinished, hasPodStatusApply(w))
			if tc.wantFinished {
				live, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(t.Context(), pod.Name, metav1.GetOptions{})
				require.NoError(t, err)
				cond := restoredPodCondition(live)
				require.NotNil(t, cond)
				assert.Equal(t, podcontract.RestoreReasonFailed, cond.Reason)
				record, ok := podcontract.RestoreContainerIDsFromAnnotations(live.Annotations)
				require.True(t, ok)
				assert.Equal(t, map[string]string{"main": testContainerID}, record)
			}
		})
	}

	t.Run("finishRestore write failure retries without repeating kill", func(t *testing.T) {
		pod := restorePod(map[string]string{
			podcontract.RestoreFromAnnotation:         "snapshot-a",
			podcontract.RestoreContainerMapAnnotation: "main=main",
		})
		setContainerStartedAt(pod, "main", started)
		w := makeTestController(t, pod)
		w.config.Restore.SnapshotWaitSeconds = 60
		w.nowFn = func() time.Time { return started.Add(60 * time.Second) }
		rec := attachWaitStopRecorders(w, map[string]int{testContainerID: 4242})

		var failOnce atomic.Bool
		failOnce.Store(true)
		w.clientset.(*fake.Clientset).PrependReactor("patch", "pods", func(action clientgotesting.Action) (bool, runtime.Object, error) {
			if action.(clientgotesting.PatchAction).GetSubresource() == "status" && failOnce.CompareAndSwap(true, false) {
				return true, nil, errors.New("temporary apiserver timeout")
			}
			return false, nil, nil
		})

		// Pass 1: kills once, status apply fails, completion held in restoreCompletions.
		processQueuedRestorePod(t, w, pod)
		assert.Len(t, rec.sentinels[4242], 1)
		assert.Len(t, rec.signals[4242], 1)

		// Pass 2: retries only the status write, never kills again.
		processQueuedRestorePod(t, w, pod)
		assert.Len(t, rec.sentinels[4242], 1, "retry must not write restore-failed again")
		assert.Len(t, rec.signals[4242], 1, "retry must not send SIGKILL again")

		live, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(t.Context(), pod.Name, metav1.GetOptions{})
		require.NoError(t, err)
		cond := restoredPodCondition(live)
		require.NotNil(t, cond)
		assert.Equal(t, podcontract.RestoreReasonFailed, cond.Reason)
	})
}

func TestSnapshotWaitTimeoutAppliesToRestartedContainerUsingItsOwnStartTime(t *testing.T) {
	gen1Start := time.Date(2026, 12, 31, 10, 0, 0, 0, time.UTC)
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	pod.Status.ContainerStatuses[0].ContainerID = "containerd://gen1-id"
	setContainerStartedAt(pod, "main", gen1Start)

	snapshot, _ := readySnapshotObjects()
	snapshot.Status.Conditions = nil
	snapshot.Status.BoundPodSnapshotContentName = nil

	w := makeTestController(t, pod, snapshot)
	w.config.Restore.SnapshotWaitSeconds = 60
	now := gen1Start.Add(60 * time.Second)
	w.nowFn = func() time.Time { return now }
	rec := attachWaitStopRecorders(w, map[string]int{"gen1-id": 1001, "gen2-id": 2002})

	// Generation 1 expires at gen1Start + 60s.
	assert.False(t, w.reconcileRestorePod(t.Context(), pod))
	assert.Equal(t, []string{podcontract.RestoreFailedFile}, rec.sentinels[1001])
	assert.Equal(t, []syscall.Signal{syscall.SIGKILL}, rec.signals[1001])

	// Kubelet restarts the container as gen2 at gen1Start + 70s, keeping gen1 in LastTerminationState.
	gen2Start := gen1Start.Add(70 * time.Second)
	live, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(t.Context(), pod.Name, metav1.GetOptions{})
	require.NoError(t, err)
	live.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name:        "main",
		ContainerID: "containerd://gen2-id",
		State: corev1.ContainerState{
			Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(gen2Start)},
		},
		LastTerminationState: corev1.ContainerState{
			Terminated: &corev1.ContainerStateTerminated{
				StartedAt:  metav1.NewTime(gen1Start),
				FinishedAt: metav1.NewTime(gen1Start.Add(60 * time.Second)),
			},
		},
	}}
	_, err = w.clientset.CoreV1().Pods(pod.Namespace).UpdateStatus(t.Context(), live, metav1.UpdateOptions{})
	require.NoError(t, err)

	// Controller detects restart and sets Restored back to RestoreInProgress.
	require.True(t, w.containerRestarted(live))
	require.NoError(t, w.setRestoreInProgress(t.Context(), live))
	inProgressPod, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(t.Context(), pod.Name, metav1.GetOptions{})
	require.NoError(t, err)
	require.True(t, restoreInProgress(inProgressPod))

	// At gen2Start + 30s (well past gen1Start + 60s), gen2 must still wait using its own start time.
	now = gen2Start.Add(30 * time.Second)
	assert.True(t, w.reconcileRestorePod(t.Context(), inProgressPod))
	assert.Empty(t, rec.sentinels[2002], "gen2 must not inherit gen1's LastTerminationState start time")
	assert.Empty(t, rec.signals[2002])

	// At gen2Start + 60s, the RestoreInProgress pending path must also enforce the wait limit.
	now = gen2Start.Add(60 * time.Second)
	assert.False(t, w.reconcileRestorePod(t.Context(), inProgressPod))
	assert.Equal(t, []string{podcontract.RestoreFailedFile}, rec.sentinels[2002])
	assert.Equal(t, []syscall.Signal{syscall.SIGKILL}, rec.signals[2002])

	afterGen2, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(t.Context(), pod.Name, metav1.GetOptions{})
	require.NoError(t, err)
	record, ok := podcontract.RestoreContainerIDsFromAnnotations(afterGen2.Annotations)
	require.True(t, ok)
	assert.Equal(t, map[string]string{"main": "gen2-id"}, record)
	cond := restoredPodCondition(afterGen2)
	require.NotNil(t, cond)
	assert.Equal(t, corev1.ConditionFalse, cond.Status)
	assert.Equal(t, podcontract.RestoreReasonFailed, cond.Reason)
}

func TestSnapshotWaitTimeoutDoesNotColdStart(t *testing.T) {
	started := time.Date(2026, 12, 31, 10, 0, 0, 0, time.UTC)
	pod := restorePod(map[string]string{
		podcontract.RestoreFromAnnotation:          "snapshot-a",
		podcontract.RestoreContainerMapAnnotation:  "main=main",
		podcontract.RestoreFailurePolicyAnnotation: string(podcontract.RestoreFailurePolicyColdStart),
	})
	setContainerStartedAt(pod, "main", started)
	w := makeTestController(t, pod)
	w.config.Restore.SnapshotWaitSeconds = 60
	w.nowFn = func() time.Time { return started.Add(60 * time.Second) }
	rec := attachWaitStopRecorders(w, map[string]int{testContainerID: 4242})

	requeue := w.reconcileRestorePod(t.Context(), pod)

	assert.False(t, requeue)
	assert.Equal(t, []string{podcontract.RestoreFailedFile}, rec.sentinels[4242], "must write restore-failed, not cold-start")
	assert.Equal(t, []syscall.Signal{syscall.SIGKILL}, rec.signals[4242])
	assert.False(t, sawEventReason(w.clientset.(*fake.Clientset), coldStartRequestedReason))
	assert.Contains(t, string(lastPodStatusApply(t, w).GetPatch()), `"reason":"`+podcontract.RestoreReasonFailed+`"`)
}

func TestSnapshotWaitTimeoutEndsAllRunningDestinations(t *testing.T) {
	started := time.Date(2026, 12, 31, 10, 0, 0, 0, time.UTC)
	pod := multiRestorePod()
	setContainerStartedAt(pod, "engine-0", started)
	setContainerStartedAt(pod, "engine-1", started.Add(15*time.Second))

	w := makeTestController(t, pod)
	w.config.Restore.SnapshotWaitSeconds = 60
	// 60s after the earliest destination (engine-0), only 45s after engine-1.
	w.nowFn = func() time.Time { return started.Add(60 * time.Second) }
	rec := attachWaitStopRecorders(w, map[string]int{"engine-0-id": 100, "engine-1-id": 200})

	requeue := w.reconcileRestorePod(t.Context(), pod)

	assert.False(t, requeue)
	assert.Equal(t, []string{podcontract.RestoreFailedFile}, rec.sentinels[100])
	assert.Equal(t, []syscall.Signal{syscall.SIGKILL}, rec.signals[100])
	assert.Equal(t, []string{podcontract.RestoreFailedFile}, rec.sentinels[200])
	assert.Equal(t, []syscall.Signal{syscall.SIGKILL}, rec.signals[200])

	live, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(t.Context(), pod.Name, metav1.GetOptions{})
	require.NoError(t, err)
	record, ok := podcontract.RestoreContainerIDsFromAnnotations(live.Annotations)
	require.True(t, ok)
	assert.Equal(t, map[string]string{"engine-0": "engine-0-id", "engine-1": "engine-1-id"}, record)
}

// Regression test for M2: with restartPolicy: Never, a destination that has
// never started yet defers finishRestore so it is still timed and stopped once
// it starts instead of being left running indefinitely.
func TestSnapshotWaitTimeoutDefersFinishUntilLateStartingDestinationRuns(t *testing.T) {
	started := time.Date(2026, 12, 31, 10, 0, 0, 0, time.UTC)
	pod := multiRestorePod()
	pod.Spec.RestartPolicy = corev1.RestartPolicyNever
	setContainerStartedAt(pod, "engine-0", started)
	// engine-1 has not started yet when engine-0 reaches the 60s limit.
	pod.Status.ContainerStatuses[1] = corev1.ContainerStatus{
		Name:  "engine-1",
		State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ContainerCreating"}},
	}

	w := makeTestController(t, pod)
	w.config.Restore.SnapshotWaitSeconds = 60
	now := started.Add(60 * time.Second)
	w.nowFn = func() time.Time { return now }
	rec := attachWaitStopRecorders(w, map[string]int{
		"engine-0-id": 100,
		"engine-1-id": 200,
	})

	// At t0+60s: engine-0 is stopped, but finishRestore is deferred because
	// engine-1 has never started yet.
	assert.True(t, w.reconcileRestorePod(t.Context(), pod))
	assert.Equal(t, []string{podcontract.RestoreFailedFile}, rec.sentinels[100])
	assert.Equal(t, []syscall.Signal{syscall.SIGKILL}, rec.signals[100])
	assert.Empty(t, rec.sentinels[200])
	assert.False(t, hasPodStatusApply(w), "must not finish while engine-1 has never started")

	// engine-0 stays Terminated (restartPolicy: Never); engine-1 starts at t0+65s.
	pod.Status.ContainerStatuses[0] = corev1.ContainerStatus{
		Name:        "engine-0",
		ContainerID: "containerd://engine-0-id",
		State:       corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 137}},
	}
	pod.Status.ContainerStatuses[1] = corev1.ContainerStatus{
		Name:        "engine-1",
		ContainerID: "containerd://engine-1-id",
		State:       corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(started.Add(65 * time.Second))}},
	}

	// At t0+95s (30s after engine-1 started): engine-1 still waits.
	now = started.Add(95 * time.Second)
	assert.True(t, w.reconcileRestorePod(t.Context(), pod))
	assert.Empty(t, rec.sentinels[200])

	// At t0+125s (60s after engine-1 started): engine-1 is stopped and the Pod finishes.
	now = started.Add(125 * time.Second)
	assert.False(t, w.reconcileRestorePod(t.Context(), pod))
	assert.Equal(t, []string{podcontract.RestoreFailedFile}, rec.sentinels[200])
	assert.Equal(t, []syscall.Signal{syscall.SIGKILL}, rec.signals[200])

	live, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(t.Context(), pod.Name, metav1.GetOptions{})
	require.NoError(t, err)
	cond := restoredPodCondition(live)
	require.NotNil(t, cond)
	assert.Equal(t, podcontract.RestoreReasonFailed, cond.Reason)
	record, ok := podcontract.RestoreContainerIDsFromAnnotations(live.Annotations)
	require.True(t, ok)
	assert.Equal(t, map[string]string{"engine-0": "engine-0-id", "engine-1": "engine-1-id"}, record)
}

// Regression test for M2: a destination currently in CrashLoopBackOff keeps its
// historical container ID in nvidia.com/restore-container-ids when a running
// sibling times out.
func TestSnapshotWaitTimeoutPreservesHistoricalRecordForBackingOffDestination(t *testing.T) {
	started := time.Date(2026, 12, 31, 10, 0, 0, 0, time.UTC)
	pod := multiRestorePod()
	pod.Annotations[podcontract.RestoreContainerIDsAnnotation] = "engine-0=engine-0-prev,engine-1=engine-1-prev"
	setRestoredCondition(pod, corev1.ConditionFalse, podcontract.RestoreReasonInProgress)
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{
		{
			Name:         "engine-0",
			RestartCount: 2,
			State:        corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
			LastTerminationState: corev1.ContainerState{
				Terminated: &corev1.ContainerStateTerminated{ExitCode: 137},
			},
		},
		{
			Name:        "engine-1",
			ContainerID: "containerd://engine-1-cur",
			State:       corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(started)}},
		},
	}

	w := makeTestController(t, pod)
	w.config.Restore.SnapshotWaitSeconds = 60
	w.nowFn = func() time.Time { return started.Add(60 * time.Second) }
	rec := attachWaitStopRecorders(w, map[string]int{"engine-1-cur": 200})

	assert.False(t, w.reconcileRestorePod(t.Context(), pod))
	assert.Equal(t, []string{podcontract.RestoreFailedFile}, rec.sentinels[200])
	assert.Equal(t, []syscall.Signal{syscall.SIGKILL}, rec.signals[200])

	live, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(t.Context(), pod.Name, metav1.GetOptions{})
	require.NoError(t, err)
	record, ok := podcontract.RestoreContainerIDsFromAnnotations(live.Annotations)
	require.True(t, ok)
	assert.Equal(t, map[string]string{
		"engine-0": "engine-0-prev",
		"engine-1": "engine-1-cur",
	}, record)
}

func TestSnapshotWaitTimeoutFinalizesNeverPolicyAfterAgentRestart(t *testing.T) {
	started := time.Date(2026, 12, 31, 10, 0, 0, 0, time.UTC)

	t.Run("RestartPolicyNever with running sidecar writes RestoreFailed after restart", func(t *testing.T) {
		pod := restorePod(map[string]string{
			podcontract.RestoreFromAnnotation:         "snapshot-a",
			podcontract.RestoreContainerMapAnnotation: "main=main",
		})
		pod.Spec.RestartPolicy = corev1.RestartPolicyNever
		pod.Status.Phase = corev1.PodRunning
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{
			{
				Name:        "main",
				ContainerID: "containerd://main-id",
				State:       corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(started)}},
			},
			{
				Name:        "sidecar",
				ContainerID: "containerd://sidecar-id",
				State:       corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(started)}},
			},
		}

		// First agent kills main at the deadline, but status apply fails before
		// the agent restarts and loses in-memory restoreCompletions.
		w1 := makeTestController(t, pod)
		w1.config.Restore.SnapshotWaitSeconds = 60
		w1.nowFn = func() time.Time { return started.Add(60 * time.Second) }
		rec1 := attachWaitStopRecorders(w1, map[string]int{"main-id": 4242, "sidecar-id": 9999})
		w1.clientset.(*fake.Clientset).PrependReactor("patch", "pods", func(action clientgotesting.Action) (bool, runtime.Object, error) {
			if action.(clientgotesting.PatchAction).GetSubresource() == "status" {
				return true, nil, errors.New("temporary apiserver timeout")
			}
			return false, nil, nil
		})

		processQueuedRestorePod(t, w1, pod)
		assert.Equal(t, []string{podcontract.RestoreFailedFile}, rec1.sentinels[4242])
		assert.Equal(t, []syscall.Signal{syscall.SIGKILL}, rec1.signals[4242])
		assert.Empty(t, rec1.sentinels[9999])
		assert.Empty(t, rec1.signals[9999])

		live, err := w1.clientset.CoreV1().Pods(pod.Namespace).Get(t.Context(), pod.Name, metav1.GetOptions{})
		require.NoError(t, err)
		assert.Nil(t, restoredPodCondition(live), "status write failed before agent restart")

		// Main is now Terminated (RestartPolicyNever) while sidecar keeps the Pod Running.
		live.Status.Phase = corev1.PodRunning
		live.Status.ContainerStatuses = []corev1.ContainerStatus{
			{
				Name:        "main",
				ContainerID: "containerd://main-id",
				State: corev1.ContainerState{
					Terminated: &corev1.ContainerStateTerminated{
						ContainerID: "containerd://main-id",
						ExitCode:    137,
						StartedAt:   metav1.NewTime(started),
						FinishedAt:  metav1.NewTime(started.Add(60 * time.Second)),
					},
				},
			},
			{
				Name:        "sidecar",
				ContainerID: "containerd://sidecar-id",
				State:       corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(started)}},
			},
		}

		// Simulate agent restart with a fresh controller (empty restoreCompletions).
		w2 := makeTestController(t, live)
		w2.config.Restore.SnapshotWaitSeconds = 60
		w2.nowFn = func() time.Time { return started.Add(75 * time.Second) }
		rec2 := attachWaitStopRecorders(w2, map[string]int{"sidecar-id": 9999})

		processQueuedRestorePod(t, w2, live)
		assert.Empty(t, rec2.sentinels)
		assert.Empty(t, rec2.signals)

		after, err := w2.clientset.CoreV1().Pods(pod.Namespace).Get(t.Context(), pod.Name, metav1.GetOptions{})
		require.NoError(t, err)
		cond := restoredPodCondition(after)
		require.NotNil(t, cond)
		assert.Equal(t, corev1.ConditionFalse, cond.Status)
		assert.Equal(t, podcontract.RestoreReasonFailed, cond.Reason)
		assert.Contains(t, cond.Message, "Stopped waiting for the snapshot after 75s (limit 60s, config.restore.snapshotWaitSeconds)")

		record, ok := podcontract.RestoreContainerIDsFromAnnotations(after.Annotations)
		require.True(t, ok)
		assert.Equal(t, map[string]string{"main": "main-id"}, record)

		event := eventForReason(w2.clientset.(*fake.Clientset), podcontract.RestoreReasonFailed)
		require.NotNil(t, event)
		assert.Equal(t, corev1.EventTypeWarning, event.Type)
	})

	t.Run("RestartPolicyNever with restored sibling writes RestorePartiallySucceeded without killing sibling", func(t *testing.T) {
		restoredAt := started.Add(-4 * time.Hour)
		pod := multiRestorePod()
		pod.Spec.RestartPolicy = corev1.RestartPolicyNever
		pod.Status.Phase = corev1.PodRunning
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{
			{
				Name:        "engine-0",
				ContainerID: "containerd://engine-0-restored",
				State:       corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(restoredAt)}},
			},
			{
				Name:        "engine-1",
				ContainerID: "containerd://engine-1-id",
				State:       corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(started)}},
			},
		}
		snapshot, _ := readySnapshotObjects()
		snapshot.Status.Conditions = nil
		snapshot.Status.BoundPodSnapshotContentName = nil

		// First agent stops engine-1 at the deadline while leaving engine-0 running,
		// then status apply fails before the agent restarts.
		w1 := makeTestController(t, pod, snapshot)
		w1.config.Restore.SnapshotWaitSeconds = 60
		w1.nowFn = func() time.Time { return started.Add(60 * time.Second) }
		rec1 := attachWaitStopRecorders(w1, map[string]int{
			"engine-0-restored": 100,
			"engine-1-id":       200,
		})
		w1.restoreSentinelExistsFn = func(pid int, name string) (bool, error) {
			return pid == 100 && name == podcontract.RestoreCompleteFile, nil
		}
		w1.clientset.(*fake.Clientset).PrependReactor("patch", "pods", func(action clientgotesting.Action) (bool, runtime.Object, error) {
			if action.(clientgotesting.PatchAction).GetSubresource() == "status" {
				return true, nil, errors.New("temporary apiserver timeout")
			}
			return false, nil, nil
		})

		processQueuedRestorePod(t, w1, pod)
		assert.Empty(t, rec1.sentinels[100], "healthy restored sibling must never be touched")
		assert.Empty(t, rec1.signals[100])
		assert.Equal(t, []string{podcontract.RestoreFailedFile}, rec1.sentinels[200])
		assert.Equal(t, []syscall.Signal{syscall.SIGKILL}, rec1.signals[200])

		live, err := w1.clientset.CoreV1().Pods(pod.Namespace).Get(t.Context(), pod.Name, metav1.GetOptions{})
		require.NoError(t, err)
		assert.Nil(t, restoredPodCondition(live))

		// engine-1 is now Terminated while engine-0 remains Running and restored.
		live.Status.Phase = corev1.PodRunning
		live.Status.ContainerStatuses = []corev1.ContainerStatus{
			{
				Name:        "engine-0",
				ContainerID: "containerd://engine-0-restored",
				State:       corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(restoredAt)}},
			},
			{
				Name:        "engine-1",
				ContainerID: "containerd://engine-1-id",
				State: corev1.ContainerState{
					Terminated: &corev1.ContainerStateTerminated{
						ContainerID: "containerd://engine-1-id",
						ExitCode:    137,
						StartedAt:   metav1.NewTime(started),
						FinishedAt:  metav1.NewTime(started.Add(60 * time.Second)),
					},
				},
			},
		}

		// Simulate agent restart with a fresh controller.
		w2 := makeTestController(t, live, snapshot)
		w2.config.Restore.SnapshotWaitSeconds = 60
		w2.nowFn = func() time.Time { return started.Add(80 * time.Second) }
		rec2 := attachWaitStopRecorders(w2, map[string]int{"engine-0-restored": 100})
		w2.restoreSentinelExistsFn = func(pid int, name string) (bool, error) {
			return pid == 100 && name == podcontract.RestoreCompleteFile, nil
		}

		processQueuedRestorePod(t, w2, live)
		assert.Empty(t, rec2.sentinels[100], "healthy restored sibling must not receive restore-failed")
		assert.Empty(t, rec2.signals[100], "healthy restored sibling must not receive SIGKILL")

		after, err := w2.clientset.CoreV1().Pods(pod.Namespace).Get(t.Context(), pod.Name, metav1.GetOptions{})
		require.NoError(t, err)
		cond := restoredPodCondition(after)
		require.NotNil(t, cond)
		assert.Equal(t, corev1.ConditionFalse, cond.Status)
		assert.Equal(t, podcontract.RestoreReasonPartiallySucceeded, cond.Reason)
		assert.Contains(t, cond.Message, "Stopped waiting for the snapshot after 80s (limit 60s, config.restore.snapshotWaitSeconds)")

		record, ok := podcontract.RestoreContainerIDsFromAnnotations(after.Annotations)
		require.True(t, ok)
		assert.Equal(t, map[string]string{
			"engine-0": "engine-0-restored",
			"engine-1": "engine-1-id",
		}, record)

		event := eventForReason(w2.clientset.(*fake.Clientset), podcontract.RestoreReasonPartiallySucceeded)
		require.NotNil(t, event)
		assert.Equal(t, corev1.EventTypeWarning, event.Type)
	})

	t.Run("RestartPolicyAlways with Terminated destination does not finalize early", func(t *testing.T) {
		pod := restorePod(map[string]string{
			podcontract.RestoreFromAnnotation:         "snapshot-a",
			podcontract.RestoreContainerMapAnnotation: "main=main",
		})
		pod.Spec.RestartPolicy = corev1.RestartPolicyAlways
		pod.Status.Phase = corev1.PodRunning
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{
			{
				Name:        "main",
				ContainerID: "containerd://main-id",
				State: corev1.ContainerState{
					Terminated: &corev1.ContainerStateTerminated{
						ContainerID: "containerd://main-id",
						ExitCode:    137,
						StartedAt:   metav1.NewTime(started),
						FinishedAt:  metav1.NewTime(started.Add(60 * time.Second)),
					},
				},
			},
			{
				Name:        "sidecar",
				ContainerID: "containerd://sidecar-id",
				State:       corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(started)}},
			},
		}

		w := makeTestController(t, pod)
		w.config.Restore.SnapshotWaitSeconds = 60
		w.nowFn = func() time.Time { return started.Add(90 * time.Second) }
		rec := attachWaitStopRecorders(w, map[string]int{"sidecar-id": 9999})

		requeue := w.reconcileRestorePod(t.Context(), pod)

		assert.True(t, requeue)
		assert.Empty(t, rec.sentinels)
		assert.Empty(t, rec.signals)
		assert.Contains(t, string(lastPodStatusApply(t, w).GetPatch()), `"reason":"SnapshotPending"`)
		assert.False(t, sawEventReason(w.clientset.(*fake.Clientset), podcontract.RestoreReasonFailed))
	})

	t.Run("RestartPolicyNever destination terminated before wait limit does not finalize early", func(t *testing.T) {
		pod := restorePod(map[string]string{
			podcontract.RestoreFromAnnotation:         "snapshot-a",
			podcontract.RestoreContainerMapAnnotation: "main=main",
		})
		pod.Spec.RestartPolicy = corev1.RestartPolicyNever
		pod.Status.Phase = corev1.PodRunning
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{
			{
				Name:        "main",
				ContainerID: "containerd://main-id",
				State: corev1.ContainerState{
					Terminated: &corev1.ContainerStateTerminated{
						ContainerID: "containerd://main-id",
						ExitCode:    1,
						StartedAt:   metav1.NewTime(started),
						FinishedAt:  metav1.NewTime(started.Add(10 * time.Second)),
					},
				},
			},
			{
				Name:        "sidecar",
				ContainerID: "containerd://sidecar-id",
				State:       corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(started)}},
			},
		}

		w := makeTestController(t, pod)
		w.config.Restore.SnapshotWaitSeconds = 60
		w.nowFn = func() time.Time { return started.Add(30 * time.Second) }
		rec := attachWaitStopRecorders(w, map[string]int{"sidecar-id": 9999})

		requeue := w.reconcileRestorePod(t.Context(), pod)

		assert.True(t, requeue)
		assert.Empty(t, rec.sentinels)
		assert.Empty(t, rec.signals)
		assert.Contains(t, string(lastPodStatusApply(t, w).GetPatch()), `"reason":"SnapshotPending"`)
		assert.False(t, sawEventReason(w.clientset.(*fake.Clientset), podcontract.RestoreReasonFailed))
	})
}
