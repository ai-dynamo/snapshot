// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	apiruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes/fake"
	clientgotesting "k8s.io/client-go/testing"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/ai-dynamo/snapshot/agent/internal/executor"
	"github.com/ai-dynamo/snapshot/agent/internal/group"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/ai-dynamo/snapshot/coordinator"
	"github.com/ai-dynamo/snapshot/coordinator/session"
)

const firstDestination = "target-0-engine"

func writeReleaseProof(t *testing.T, volumes snapshotruntime.PodControlVolumes, pod *corev1.Pod, containerID string) {
	t.Helper()
	require.NoError(t, volumes.Write(t.Context(), string(pod.UID), "engine", podcontract.RestoreCompleteFile,
		podcontract.FormatRestoreComplete(podcontract.RestoreComplete{PID: 42, Attempt: restoreGroupUID, ContainerID: containerID})))
}

// TestReleasedGroupRecoversAfterAttemptDeletion covers the SNEP's durable
// cleanup authorization and the optional container ID in older markers.
// See SNEP-324, Failure handling and recovery.
func TestReleasedGroupRecoversAfterAttemptDeletion(t *testing.T) {
	for _, tc := range []struct {
		name         string
		pending      bool
		markerID     string
		wantStop     bool
		stale        bool
		originalGone bool
		terminal     bool
	}{
		{name: "ordinary release", markerID: firstDestination},
		{name: "ordinary release with a stale cached attempt", markerID: firstDestination, stale: true},
		{name: "original ID gone after a restart", pending: true, markerID: firstDestination, originalGone: true},
		{name: "own action failed", pending: true, markerID: firstDestination, wantStop: true},
		{name: "older marker cannot prove which container to stop", pending: true},
		{name: "terminal Pod needs no release file", pending: true, terminal: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rg := newRestoreGroup(t)
			pod := rg.pods[0]
			pod.Finalizers = []string{restorePodFinalizer}
			markStarted(pod)
			if tc.pending {
				setPodCondition(&pod.Status, corev1.PodCondition{
					Type: podcontract.RestoredCondition, Status: corev1.ConditionFalse,
					Reason: podcontract.RestoreReasonPostRestoreCleanupPending, Message: "notification failed",
				})
			}
			if tc.originalGone {
				pod.Status.ContainerStatuses[0].ContainerID = "containerd://latest-container"
			}
			if tc.terminal {
				pod.Status.Phase = corev1.PodFailed
			}
			t.Log("Lose the attempt and recover from the records on the released Pod")
			h := newRestoreHarness(t, rg)
			if tc.originalGone {
				h.runtime.containerStateFn = func(_ context.Context, id string) (runtimeapi.ContainerState, error) {
					assert.Equal(t, firstDestination, id)
					return runtimeapi.ContainerState_CONTAINER_UNKNOWN, status.Error(codes.NotFound, "old container gone")
				}
			}
			if tc.terminal {
				require.NoError(t, os.RemoveAll(testRestoreVolumePath(h.volumes, string(pod.UID))))
			} else {
				h.release(pod, tc.markerID)
			}
			if tc.stale {
				deliver := h.holdSnapshotUpdates()
				defer deliver()
				h.step()
			}
			require.NoError(t, h.snapshots.Delete(t.Context(), rg.restore))
			if !tc.stale {
				h.step()
			}

			h.reconcile(pod)

			live := h.live(pod)
			if tc.wantStop {
				assert.Equal(t, []string{firstDestination}, h.stops.list())
				assert.Equal(t, podcontract.RestoreReasonFailed, findRestoredCondition(live).Reason)
				assert.NotContains(t, live.Finalizers, restorePodFinalizer)
			} else {
				assert.Empty(t, h.stops.list())
				assert.Equal(t, tc.originalGone || tc.terminal, isRestoreTerminal(live))
				if tc.originalGone || tc.terminal {
					assert.NotContains(t, live.Finalizers, restorePodFinalizer)
				} else {
					assert.Contains(t, live.Finalizers, restorePodFinalizer)
				}
			}
			marker, err := h.marker(pod, podcontract.RestoreFailedFile)
			if tc.terminal {
				require.ErrorIs(t, err, fs.ErrNotExist)
			} else {
				require.NoError(t, err)
			}
			assert.Nil(t, marker)
		})
	}
}

// TestGroupEndRetriesTheOriginalOutcome exercises a post-CRIU failure. The
// first stop cannot complete. The next queue pass must report the original
// cause, rather than interpreting RestoreStarted as a restart.
// See SNEP-324, Failure handling and recovery.
func TestGroupEndRetriesTheOriginalOutcome(t *testing.T) {
	rg := newRestoreGroup(t)
	pod := rg.pods[0]
	cause := errors.New("reconstruction lost its staging mount")
	h := newRestoreHarness(t, rg, withAttemptSession(restoreGroupUID))
	h.setup().restore = func(ctx context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
		require.NoError(t, req.RecordMemberStarted(ctx))
		return executor.RestoreResult{}, cause
	}
	permitStop := false
	failedStops := 0
	h.runtime.terminateContainerFn = func(ctx context.Context, id string) error {
		if !permitStop {
			failedStops++
			return errors.New("runtime unavailable")
		}
		return h.stops.stop(ctx, id)
	}

	t.Log("A failed stop exhausts its retry budget and leaves the outcome pending")
	h.step()
	assert.True(t, h.reconcile(pod))
	require.Equal(t, 4, failedStops)
	require.False(t, isRestoreTerminal(h.live(pod)))
	marker, err := h.volumes.Read(string(pod.UID), "engine", podcontract.RestoreFailedFile)
	require.NoError(t, err)
	require.NotEmpty(t, marker)

	t.Log("A failed release-proof read cannot authorize the pending stop")
	reads := 0
	h.markers.read = func(string, string, string) ([]byte, error) {
		reads++
		return nil, errors.New("temporary release-proof read failure")
	}
	assert.True(t, h.reconcile(pod))
	require.Positive(t, reads)
	assert.Equal(t, 4, failedStops)
	assert.Empty(t, h.stops.list())

	t.Log("The next pass stops the original container and reports the saved failure")
	h.markers.read = h.volumes.Read
	permitStop = true
	h.reconcile(pod)
	restored := findRestoredCondition(h.live(pod))
	require.NotNil(t, restored)
	assert.Contains(t, restored.Message, cause.Error())
	assert.Equal(t, []string{firstDestination}, h.stops.list())
	h.observed(pod, isRestoreTerminal)
	assert.False(t, h.reconcile(pod))
	assert.Equal(t, []string{firstDestination}, h.stops.list())
}

// TestGroupRestoreWaitsOnAControlVolumeReadError covers an inconclusive
// release proof before cleanup of a claimed destination.
// See SNEP-324, Failure handling and recovery.
func TestGroupRestoreWaitsOnAControlVolumeReadError(t *testing.T) {
	rg := newRestoreGroup(t)
	failRestoreAttempt(rg)
	pod := rg.pods[0]
	h := newRestoreHarness(t, rg)
	reads := 0
	h.markers.read = func(uid, container, name string) ([]byte, error) {
		assert.Equal(t, string(pod.UID), uid)
		assert.Equal(t, "engine", container)
		assert.Equal(t, podcontract.RestoreCompleteFile, name)
		reads++
		return nil, errors.New("control volume read failed")
	}

	t.Log("A read error defers cleanup and reporting")
	h.step()
	assert.True(t, h.reconcile(pod))
	require.Positive(t, reads)
	assert.Empty(t, h.stops.list())
	assert.Nil(t, findRestoredCondition(h.live(pod)))
	marker, err := h.volumes.Read(string(pod.UID), "engine", podcontract.RestoreFailedFile)
	require.NoError(t, err)
	assert.Empty(t, marker)
}

// TestGroupFailureMarksAnUnreleasedPod checks that the failure marker is owned
// by the claimed Pod. A replacement container never supplies a stop target.
// See SNEP-324, Failure handling and recovery.
func TestGroupFailureMarksAnUnreleasedPod(t *testing.T) {
	t.Log("Deliver a group failure and observe cleanup of the unreleased destination")
	for _, replacement := range []bool{false, true} {
		name := "exited"
		if replacement {
			name = "replacement in the same Pod"
		}
		t.Run(name, func(t *testing.T) {
			rg := newRestoreGroup(t)
			failRestoreAttempt(rg)
			pod := rg.pods[0]
			cs := &pod.Status.ContainerStatuses[0]
			if replacement {
				cs.ContainerID = "containerd://replacement"
			} else {
				cs.State = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ContainerID: cs.ContainerID}}
			}
			h := newRestoreHarness(t, rg)
			blocked := true
			h.prependPodReactor("get", func(clientgotesting.Action) (bool, apiruntime.Object, error) {
				if blocked {
					return true, nil, errors.New("API server unavailable")
				}
				return false, nil, nil
			})

			h.step()
			assert.True(t, h.reconcile(pod))
			marker, err := h.volumes.Read(string(pod.UID), "engine", podcontract.RestoreFailedFile)
			require.NoError(t, err)
			require.Empty(t, marker)

			blocked = false
			h.reconcile(pod)
			marker, err = h.volumes.Read(string(pod.UID), "engine", podcontract.RestoreFailedFile)
			require.NoError(t, err)
			assert.NotEmpty(t, marker)
			assert.Empty(t, h.stops.list())
		})
	}
}

type postRestoreFileCalls struct {
	calls int
}

func (f *postRestoreFileCalls) ExecSync(_ context.Context, _ string, _ []string, _ time.Duration) ([]byte, []byte, error) {
	f.calls++
	return nil, nil, nil
}

type notificationWriteEffect uint8

const (
	rejectedSuccess notificationWriteEffect = iota
	lostSuccess
	conflictAtDeadline
	rejectedCleanup
	earlyClientTimeout
)

type notificationStatusWrites struct {
	pods               *fake.Clientset
	pod                *corev1.Pod
	effect             notificationWriteEffect
	deadline           <-chan struct{}
	successes, intents int
}

// patch scripts the first success response and optionally rejects cleanup once.
func (f *notificationStatusWrites) patch(action clientgotesting.Action) (bool, apiruntime.Object, error) {
	patch := action.(clientgotesting.PatchAction)
	if patch.GetSubresource() != "status" {
		return false, nil, nil
	}
	body := patch.GetPatch()
	if bytes.Contains(body, []byte(podcontract.RestoreReasonPostRestoreCleanupPending)) {
		f.intents++
		if f.intents == 1 && f.effect == rejectedCleanup {
			return true, nil, apierrors.NewServiceUnavailable("the cleanup intent was rejected")
		}
	}
	if !bytes.Contains(body, []byte(podcontract.RestoreReasonSucceeded)) {
		return false, nil, nil
	}
	f.successes++
	if f.successes != 1 {
		return false, nil, nil
	}
	resource := patch.GetResource()
	switch f.effect {
	case earlyClientTimeout:
		return true, nil, context.DeadlineExceeded
	case lostSuccess:
		tracker := f.pods.Tracker()
		obj, err := tracker.Get(resource, f.pod.Namespace, f.pod.Name)
		if err != nil {
			return true, nil, err
		}
		live := obj.(*corev1.Pod)
		setPodCondition(&live.Status, corev1.PodCondition{
			Type: podcontract.RestoredCondition, Status: corev1.ConditionTrue, Reason: podcontract.RestoreReasonSucceeded,
		})
		if err := tracker.Update(resource, live, f.pod.Namespace); err != nil {
			return true, nil, err
		}
		<-f.deadline
	case conflictAtDeadline:
		<-f.deadline
		return true, nil, apierrors.NewConflict(resource.GroupResource(), f.pod.Name, errors.New("the status changed"))
	case rejectedCleanup:
		<-f.deadline
	case rejectedSuccess:
	}
	return true, nil, apierrors.NewServiceUnavailable("the success write did not return")
}

// TestGroupRestoreNotificationDeadline applies the original deadline even when
// a successful notification's status response was lost.
// See SNEP-411, Restore and release.
func TestGroupRestoreNotificationDeadline(t *testing.T) {
	for _, tc := range []struct {
		name        string
		action      string
		restart     bool
		effect      notificationWriteEffect
		wantSuccess bool
	}{
		{name: "requeue after a rejected success write", action: "HTTP"},
		{name: "the API reports a timeout before the write deadline", action: "HTTP", effect: earlyClientTimeout},
		{name: "restart after a rejected success write", action: "HTTP", restart: true},
		{name: "restart with a file already present", action: "file", restart: true},
		{name: "success response lost at the deadline", action: "HTTP", effect: lostSuccess, wantSuccess: true},
		{name: "deadline passes during a success conflict", action: "HTTP", effect: conflictAtDeadline},
		{name: "success with no notification", wantSuccess: true},
		{name: "requeue after a rejected cleanup intent", action: "HTTP", effect: rejectedCleanup},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				rg := newRestoreGroup(t)
				formed := metav1.NewTime(time.Now())
				rg.restore.Status.FormedTime = &formed
				rg.restore.Spec.DeadlineSeconds = 10
				pod := rg.pods[0]
				markStarted(pod)
				pod.Finalizers = []string{restorePodFinalizer}
				switch tc.action {
				case "HTTP":
					withPostRestore(rg, intstr.FromInt32(8000))
				case "file":
					rg.contents[0].Spec.Containers = []snapshotv1alpha1.ContainerSnapshotConfig{{
						Name: "main", Lifecycle: &snapshotv1alpha1.SnapshotLifecycle{PostRestore: filePostRestoreSpec("/tmp/notified")},
					}}
				}
				h := newRestoreHarness(t, rg)
				h.release(pod, firstDestination)
				posts := &atomic.Int32{}
				files := &postRestoreFileCalls{}
				h.setup().hookHTTP = successfulGroupNotification(posts)
				h.setup().hookExec = files
				deadline := formed.Add(10 * time.Second)
				h.runtime.terminateContainerFn = func(ctx context.Context, id string) error {
					assert.True(t, hasPostRestoreCleanup(h.live(pod)), "cleanup intent precedes the stop")
					return h.stops.stop(ctx, id)
				}
				deadlineCtx, cancel := context.WithDeadline(t.Context(), deadline)
				defer cancel()

				t.Log("Deliver the notification and intercept the next status write")
				statusWrites := &notificationStatusWrites{pods: h.pods, pod: pod, effect: tc.effect, deadline: deadlineCtx.Done()}
				h.prependPodReactor("patch", statusWrites.patch)
				h.step()
				firstRetry := h.reconcile(pod)
				if tc.effect != conflictAtDeadline && tc.effect != lostSuccess {
					assert.True(t, firstRetry)
				}
				if tc.effect == rejectedCleanup {
					assert.Equal(t, 1, statusWrites.intents, "the cleanup intent was attempted before requeue")
				}
				require.Equal(t, 1, statusWrites.successes, "the first success write was attempted")
				if tc.effect == earlyClientTimeout {
					assert.Zero(t, statusWrites.intents, "a client timeout alone does not authorize cleanup")
					assert.Empty(t, h.stops.list())
					assert.Contains(t, h.live(pod).Finalizers, restorePodFinalizer)
				}
				if tc.action == "HTTP" {
					assert.EqualValues(t, 1, posts.Load())
				}
				if tc.action == "file" {
					require.Positive(t, files.calls, "the file action ran")
				}
				previousFileCalls := files.calls

				t.Log("Reconcile at expiry and observe the durable result")
				<-deadlineCtx.Done()
				if tc.restart {
					h = h.crash()
				}
				assert.False(t, h.reconcile(pod))
				live := h.live(pod)
				result := findRestoredCondition(live)
				require.NotNil(t, result)
				assert.NotContains(t, live.Finalizers, restorePodFinalizer)
				if tc.wantSuccess {
					assert.Equal(t, podcontract.RestoreReasonSucceeded, result.Reason)
					assert.Empty(t, h.stops.list())
					assert.Zero(t, statusWrites.intents)
				} else {
					assert.Equal(t, podcontract.RestoreReasonFailed, result.Reason)
					assert.Equal(t, []string{firstDestination}, h.stops.list())
					assert.Positive(t, statusWrites.intents)
					assert.Equal(t, 1, statusWrites.successes)
				}
				if tc.action == "HTTP" {
					assert.EqualValues(t, 1, posts.Load(), "no POST after the deadline")
				}
				assert.Equal(t, previousFileCalls, files.calls, "no file check after the deadline")
			})
		})
	}
}

// TestLiveReleaseAfterNotificationDeadlineCleansUp preserves the live path
// when publication began before expiry but the first notification cannot start.
// See SNEP-411, Restore and release.
func TestLiveReleaseAfterNotificationDeadlineCleansUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		t.Log("Publish a released container, letting the notification context expire before the write returns")
		rg := newRestoreGroup(t)
		rg.restore.Spec.DeadlineSeconds = 60
		withPostRestore(rg, intstr.FromInt32(8000))
		pod := rg.pods[0]
		h := newRestoreHarness(t, rg)
		h.setup().join = (&notificationTestSession{}).join
		var notificationCtx context.Context
		h.setup().restore = func(ctx context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
			notificationCtx = ctx
			return executor.RestoreResult{RestoredPID: 42}, req.RecordMemberStarted(ctx)
		}
		posts := &atomic.Int32{}
		h.setup().hookHTTP = successfulGroupNotification(posts)
		h.markers.write = func(ctx context.Context, uid, container, name string, data []byte) error {
			if err := h.volumes.Write(ctx, uid, container, name, data); err != nil {
				return err
			}
			if name == podcontract.RestoreCompleteFile {
				<-notificationCtx.Done()
			}
			return nil
		}

		h.step()
		assert.False(t, h.reconcile(pod))
		marker, err := h.marker(pod, podcontract.RestoreCompleteFile)
		require.NoError(t, err)
		proof, err := podcontract.ParseRestoreComplete(marker)
		require.NoError(t, err)
		assert.Equal(t, firstDestination, proof.ContainerID)
		condition := findRestoredCondition(h.live(pod))
		require.NotNil(t, condition)
		assert.Equal(t, podcontract.RestoreReasonFailed, condition.Reason)
		assert.Contains(t, condition.Message, "could not start")
		assert.Zero(t, posts.Load())
		assert.Equal(t, []string{firstDestination}, h.stops.list())
	})
}

// notificationTestSession leaves session timing to the test's virtual clock.
// This case needs the restore context deadline, not real coordinator I/O.
type notificationTestSession struct {
	coordinator.Session
	done chan struct{}
}

func (s *notificationTestSession) join(_ context.Context, config coordinator.Config) (*group.Member, error) {
	s.done = make(chan struct{})
	return group.NewMember(s, config.Attempt, config.Member), nil
}
func (*notificationTestSession) Snapshot() coordinator.Store { return nil }
func (*notificationTestSession) Rank() int                   { return 0 }
func (s *notificationTestSession) Done() <-chan struct{}     { return s.done }
func (*notificationTestSession) Err() error                  { return nil }
func (*notificationTestSession) Close() error                { return nil }
func (s *notificationTestSession) Leave(context.Context) error {
	close(s.done)
	return nil
}

// TestStartedOrphanCleanupUsesTheRestoreProxy covers a released attempt's
// disappearance before a restarted agent can recover its runtime pin.
// See SNEP-324, Failure handling and recovery.
func TestStartedOrphanCleanupUsesTheRestoreProxy(t *testing.T) {
	for _, mode := range []string{"proxy", "inert command", "unknown volume"} {
		t.Run(mode, func(t *testing.T) {
			rg := newRestoreGroup(t)
			pod := rg.pods[0]
			markStarted(pod)
			h := newRestoreHarness(t, rg, withoutProxy(mode == "inert command"))
			require.NoError(t, h.snapshots.Delete(t.Context(), rg.restore))
			reads := 0
			var effects []string
			h.markers.read = func(uid, container, name string) ([]byte, error) {
				if mode == "unknown volume" {
					reads++
					return nil, errors.New("the volume could not be verified")
				}
				return h.volumes.Read(uid, container, name)
			}
			h.markers.write = func(ctx context.Context, uid, container, name string, data []byte) error {
				require.Equal(t, string(pod.UID), uid)
				require.Equal(t, podcontract.RestoreFailedFile, name)
				effects = append(effects, "marker")
				return h.volumes.Write(ctx, uid, container, name, data)
			}
			h.runtime.terminateContainerFn = func(ctx context.Context, id string) error {
				effects = append(effects, "stop")
				return h.stops.stop(ctx, id)
			}

			t.Log("Reconcile a started member with no recorded pin")
			h.step()
			retry := h.reconcile(pod)
			switch mode {
			case "proxy":
				assert.True(t, retry, "wait for the proxy to confirm exit")
				assert.Equal(t, []string{"marker"}, effects)
			case "inert command":
				assert.False(t, retry)
				assert.Equal(t, []string{"marker", "stop"}, effects)
				assert.Equal(t, []string{firstDestination}, h.stops.list())
			case "unknown volume":
				require.Positive(t, reads, "the verified volume read actually failed")
				assert.True(t, retry)
				assert.Empty(t, effects)
				assert.Equal(t, podcontract.RestoreReasonInProgress, findRestoredCondition(h.live(pod)).Reason)
			}
		})
	}
}

// TestExpiredNotificationFailsWhenItsContainerExited covers the recorded
// release and recovery rule: an exited container cannot prove notification.
// See SNEP-411, Restore and release.
func TestExpiredNotificationFailsWhenItsContainerExited(t *testing.T) {
	rg := newRestoreGroup(t)
	formed := metav1.NewTime(time.Now().Add(-time.Hour))
	rg.restore.Status.FormedTime = &formed
	pod := rg.pods[0]
	markStarted(pod)
	rg.contents[0].Spec.Containers = []snapshotv1alpha1.ContainerSnapshotConfig{{
		Name: "main", Lifecycle: &snapshotv1alpha1.SnapshotLifecycle{PostRestore: filePostRestoreSpec("/tmp/notified")},
	}}
	// Recovery needs the original settings even when the artifact is deleting.
	deleting := metav1.Now()
	rg.contents[0].DeletionTimestamp = &deleting
	rg.contents[0].Finalizers = []string{"test.example.com/hold"}
	h := newRestoreHarness(t, rg)
	h.release(pod, firstDestination)
	files := &postRestoreFileCalls{}
	h.setup().hookExec = files
	h.runtime.containerStateFn = func(_ context.Context, id string) (runtimeapi.ContainerState, error) {
		assert.Equal(t, firstDestination, id)
		return runtimeapi.ContainerState_CONTAINER_EXITED, nil
	}

	var writes []string
	h.prependPodReactor("patch", func(action clientgotesting.Action) (bool, apiruntime.Object, error) {
		if action.GetSubresource() == "status" {
			patch := action.(clientgotesting.PatchAction).GetPatch()
			for _, reason := range []string{podcontract.RestoreReasonPostRestoreCleanupPending, podcontract.RestoreReasonFailed} {
				if bytes.Contains(patch, []byte(reason)) {
					writes = append(writes, reason)
				}
			}
		}
		return false, nil, nil
	})

	t.Log("Apply the cleanup intent before reporting the already-exited container failed")
	h.step()
	h.reconcile(pod)
	assert.Equal(t, []string{podcontract.RestoreReasonPostRestoreCleanupPending, podcontract.RestoreReasonFailed}, writes)

	assert.Zero(t, files.calls)
	condition := findRestoredCondition(h.live(pod))
	require.NotNil(t, condition)
	assert.Equal(t, podcontract.RestoreReasonFailed, condition.Reason)
	assert.Empty(t, h.stops.list())
}

// TestReleasedMemberReportsMissingOriginalSettings covers the SNEP's recovery
// rule and the settled settings wait from the second production review.
// See SNEP-411, Restore and release.
func TestReleasedMemberReportsMissingOriginalSettings(t *testing.T) {
	for _, row := range []struct {
		name                     string
		replaced, nriReplacement bool
	}{
		{name: "deleted settings"},
		{name: "settings replaced under the same name", replaced: true},
		{name: "NRI sees a replacement before kubelet", nriReplacement: true},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Log("Recover a released destination whose original settings cannot be read")
			rg := newRestoreGroup(t)
			pod := rg.pods[0]
			markStarted(pod)
			pod.Finalizers = []string{restorePodFinalizer}
			h := newRestoreHarness(t, rg)
			h.release(pod, firstDestination)
			require.NoError(t, h.snapshots.Delete(t.Context(), rg.contents[0]))
			if row.replaced {
				replacement := rg.contents[0].DeepCopy()
				replacement.UID = "replacement"
				replacement.ResourceVersion = ""
				require.NoError(t, h.snapshots.Create(t.Context(), replacement))
			}
			snapshotReads := 0
			h.setSnapshotClient(withFailedReads(h.snapshots, func(obj client.Object) error {
				if _, pod := obj.(*corev1.Pod); !pod {
					snapshotReads++
				}
				return nil
			}))
			h.step()
			h.observeStart(pod, "engine", firstDestination)
			h.reconcile(pod)

			condition := findRestoredCondition(h.live(pod))
			require.NotNil(t, condition)
			assert.Equal(t, podcontract.RestoreReasonInProgress, condition.Reason)
			assert.Contains(t, condition.Message, "original post-restore settings are unavailable")
			events := eventsForReason(h.pods, podcontract.RestoreReasonInProgress)
			require.Len(t, events, 1)
			assert.Equal(t, corev1.EventTypeWarning, events[0].Type)

			t.Log("Step again after the informer observes the reported wait")
			h.observed(pod, func(cached *corev1.Pod) bool {
				c := findRestoredCondition(cached)
				return c != nil && c.Message == condition.Message
			})
			if row.nriReplacement {
				h.observeStart(pod, "engine", "replacement-engine")
			}
			h.pods.ClearActions()
			snapshotReads = 0
			h.reconcile(pod)
			if row.nriReplacement {
				assert.Contains(t, podActionVerbs(h.pods), "get", "the replacement must reach live ownership verification")
				live := h.live(pod)
				result := findRestoredCondition(live)
				require.NotNil(t, result)
				assert.Equal(t, podcontract.RestoreReasonFailed, result.Reason)
				assert.NotContains(t, live.Finalizers, restorePodFinalizer)
				assert.Empty(t, h.markers.written, "a released Pod gets no failure marker")
			} else {
				assert.Empty(t, podActionVerbs(h.pods), "the settled wait needs no Pod API request")
				assert.Zero(t, snapshotReads, "the settled wait needs no live attempt or artifact lookup")
			}
			assert.Empty(t, h.stops.list())
			assert.Empty(t, eventsForReason(h.pods, podcontract.RestoreReasonInProgress), "the warning is emitted once")
		})
	}
}

func podActionVerbs(pods *fake.Clientset) []string {
	var verbs []string
	for _, action := range pods.Actions() {
		if action.GetResource().Resource == "pods" && action.GetVerb() != "list" && action.GetVerb() != "watch" {
			verbs = append(verbs, action.GetVerb())
		}
	}
	return verbs
}

// TestGroupPublicationPinChange changes the Pod IP after reconstruction,
// the order in review thread r4813896332. Cleanup can still use the pin.
func TestGroupPublicationPinChange(t *testing.T) {
	t.Log("Change the Pod IP after reconstruction and before the release write")
	rg := newRestoreGroup(t)
	pod := rg.pods[0]
	h := newRestoreHarness(t, rg, withAttemptSession(restoreGroupUID))
	h.setup().restore = func(ctx context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
		if err := req.RecordMemberStarted(ctx); err != nil {
			return executor.RestoreResult{}, err
		}
		pods := h.pods.CoreV1().Pods(pod.Namespace)
		live := h.live(pod)
		live.Status.PodIP = "10.0.1.112"
		if _, err := pods.UpdateStatus(ctx, live, metav1.UpdateOptions{}); err != nil {
			return executor.RestoreResult{}, err
		}
		return executor.RestoreResult{RestoredPID: 42}, nil
	}

	h.step()
	h.reconcile(pod)

	live := h.live(pod)
	require.True(t, restoreStarted(live), "the IP change must follow reconstruction")
	require.Equal(t, []string{firstDestination}, h.stops.list())
	proof, err := h.volumes.Read(string(pod.UID), "engine", podcontract.RestoreCompleteFile)
	require.NoError(t, err)
	assert.Nil(t, proof)
	reason := h.condition(pod.Name, podcontract.GroupRestoreFailedCondition)
	require.NotNil(t, reason)
	assert.Equal(t, snapshotv1alpha1.PodGroupReasonPodIPChanged, reason.Reason)
}

// TestGroupRestoreUsesFinalizerPatchResponse checks the Pod carried into
// reconstruction after the finalizer write assigns a new resourceVersion.
func TestGroupRestoreUsesFinalizerPatchResponse(t *testing.T) {
	t.Log("Return a newer Pod when the restore worker adds its finalizer")
	rg := newRestoreGroup(t)
	pod := rg.pods[0]
	pod.ResourceVersion = "10"
	h := newRestoreHarness(t, rg, withAttemptSession(restoreGroupUID))
	written := pod.DeepCopy()
	written.ResourceVersion = "11"
	written.Finalizers = []string{restorePodFinalizer}
	patched := false
	h.prependPodReactor("patch", func(action clientgotesting.Action) (bool, apiruntime.Object, error) {
		if action.GetSubresource() != "" || action.(clientgotesting.PatchAction).GetName() != pod.Name || patched {
			return false, nil, nil
		}
		patched = true
		err := h.pods.Tracker().Update(corev1.SchemeGroupVersion.WithResource("pods"), written, written.Namespace)
		return true, written, err
	})

	executorFake := &memberRestore{pods: h.pods}
	var receivedVersion string
	h.setup().restore = func(ctx context.Context, rt snapshotruntime.Runtime, log logr.Logger, req executor.RestoreRequest, m executor.RestoreMounter) (executor.RestoreResult, error) {
		if req.PodName == pod.Name {
			receivedVersion = req.GroupDestination.(destination).pod.ResourceVersion
		}
		return executorFake.fn(ctx, rt, log, req, m)
	}
	h.step()

	t.Log("Carry the written Pod into the restore")
	assert.Equal(t, []bool{false, false}, h.reconcileTargets(rg.pods))
	require.True(t, patched)
	assert.Equal(t, written.ResourceVersion, receivedVersion)
}

// TestGroupCaptureWaitsForTheRecordedSource covers a restarted agent whose
// live Pod status is temporarily missing the container.
// See SNEP-324, Group checkpoint.
func TestGroupCaptureWaitsForTheRecordedSource(t *testing.T) {
	t.Log("Reconcile the SNEP's started capture after restart with no source container yet")
	g := newCaptureGroup()
	content, pod := g.contents[0], g.pods[0]
	recorded := pod.Status.ContainerStatuses
	content.Status.StartedContainerID = recorded[0].ContainerID
	meta.SetStatusCondition(&content.Status.Conditions, metav1.Condition{
		Type: snapshotv1alpha1.PodSnapshotConditionStarted, Status: metav1.ConditionTrue, Reason: "CheckpointStarted",
	})
	pod.Status.ContainerStatuses = nil
	fc := &fakeCheckpointer{}
	h := newCaptureHarness(t, g)
	h.setup().checkpointMember = fc.fnMember
	h.step()

	h.pods.ClearActions()
	h.capture(content.Name)
	require.Contains(t, podActionVerbs(h.pods), "get", "the restarted capture checked the live source")
	assert.False(t, isContentTerminal(h.liveContent(content.Name)))
	assert.Empty(t, h.stops.list())

	t.Log("Kubelet publishes the recorded ID, allowing cleanup without a second dump")
	live := h.live(pod)
	live.Status.ContainerStatuses = recorded
	h.apply(live)
	h.observed(pod, func(current *corev1.Pod) bool {
		return len(current.Status.ContainerStatuses) == 1 && current.Status.ContainerStatuses[0].ContainerID == recorded[0].ContainerID
	})
	h.capture(content.Name)
	assert.True(t, isContentTerminal(h.liveContent(content.Name)))
	assert.Equal(t, []string{"worker-0"}, h.stops.list())
	assert.False(t, fc.wasCalled())
}

// TestDeletingStartedMemberRecoversItsSource checks cleanup from the work
// order alone, with a fresh controller that holds no capture outcome.
func TestDeletingStartedMemberRecoversItsSource(t *testing.T) {
	for _, tc := range []struct {
		name        string
		replacement string
		wantStops   []string
	}{
		{name: "recorded container", wantStops: []string{"worker-0"}},
		{name: "replacement container", replacement: "container"},
		{name: "replacement Pod", replacement: "pod"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Log("Start a fresh agent with a deleting work order that recorded Started")
			g := newCaptureGroup()
			content, pod := g.contents[0], g.pods[0]
			content.Finalizers = []string{"test.example/hold"}
			content.Status.StartedContainerID = pod.Status.ContainerStatuses[0].ContainerID
			meta.SetStatusCondition(&content.Status.Conditions, metav1.Condition{
				Type: snapshotv1alpha1.PodSnapshotConditionStarted, Status: metav1.ConditionTrue, Reason: "CheckpointStarted",
			})
			switch tc.replacement {
			case "container":
				pod.Status.ContainerStatuses[0].ContainerID = "containerd://replacement"
			case "pod":
				pod.UID = "replacement-pod"
			}
			checkpointer := &fakeCheckpointer{}
			h := newCaptureHarness(t, g)
			h.setup().checkpointMember = checkpointer.fnMember
			require.NoError(t, h.snapshots.Delete(t.Context(), content))
			h.step()
			h.observedContent(content, func(current *snapshotv1alpha1.PodSnapshotContent) bool {
				return current.DeletionTimestamp != nil && contentStarted(current)
			})

			t.Log("Clean up the recorded source without starting another dump")
			h.capture(content.Name)
			assert.Equal(t, tc.wantStops, h.stops.list())
			assert.False(t, checkpointer.wasCalled())
		})
	}
}

// TestDeletingMemberKeepsItsSourceCleanupRecord makes the agent restart
// while a deleting member still owns a stop that failed.
func TestDeletingMemberKeepsItsSourceCleanupRecord(t *testing.T) {
	t.Log("Delete a started member and make its first stop fail")
	g := newCaptureGroup()
	content, pod := g.contents[0], g.pods[0]
	content.Finalizers = []string{snapshotv1alpha1.SnapshotSourceCleanupFinalizer}
	content.Status.StartedContainerID = pod.Status.ContainerStatuses[0].ContainerID
	meta.SetStatusCondition(&content.Status.Conditions, metav1.Condition{
		Type: snapshotv1alpha1.PodSnapshotConditionStarted, Status: metav1.ConditionTrue, Reason: "CheckpointStarted",
	})
	h := newCaptureHarness(t, g)
	h.stops.failFirst = wantContainerOperationAttempts
	require.NoError(t, h.snapshots.Delete(t.Context(), content))
	h.step()
	h.capture(content.Name)
	require.Len(t, h.stops.list(), wantContainerOperationAttempts)
	require.Positive(t, h.captureRetryCount(content.Name))
	live := h.liveContent(content.Name)
	require.Contains(t, live.Finalizers, snapshotv1alpha1.SnapshotSourceCleanupFinalizer)
	require.False(t, isContentTerminal(live))

	t.Log("Restart and settle the source before the content disappears")
	h = h.crash()
	h.capture(content.Name)
	require.Len(t, h.stops.list(), wantContainerOperationAttempts+1)
	for _, id := range h.stops.list() {
		assert.Equal(t, "worker-0", id)
	}
	err := h.snapshots.Get(h.ctx, client.ObjectKeyFromObject(content), live)
	assert.True(t, apierrors.IsNotFound(err), "cleanup released the finalizer: %v", err)
}

// TestDeletingMemberWithNoPodWaitsForExactContainerProof distinguishes
// disappearance from an unavailable runtime after deletion.
func TestDeletingMemberWithNoPodWaitsForExactContainerProof(t *testing.T) {
	t.Log("Keep the start record while the Pod is absent and the runtime is unavailable")
	g := newCaptureGroup()
	content, pod := g.contents[0], g.pods[0]
	content.Finalizers = []string{snapshotv1alpha1.SnapshotSourceCleanupFinalizer}
	content.Status.StartedContainerID = pod.Status.ContainerStatuses[0].ContainerID
	meta.SetStatusCondition(&content.Status.Conditions, metav1.Condition{
		Type: snapshotv1alpha1.PodSnapshotConditionStarted, Status: metav1.ConditionTrue, Reason: "CheckpointStarted",
	})
	h := newCaptureHarness(t, g)
	require.NoError(t, h.pods.CoreV1().Pods(pod.Namespace).Delete(t.Context(), pod.Name, metav1.DeleteOptions{}))
	h.runtime.containerStateFn = func(_ context.Context, id string) (runtimeapi.ContainerState, error) {
		assert.Equal(t, "worker-0", snapshotruntime.StripCRIScheme(id))
		return runtimeapi.ContainerState_CONTAINER_UNKNOWN, errors.New("runtime unavailable")
	}
	require.NoError(t, h.snapshots.Delete(t.Context(), content))
	h.step()
	h.capture(content.Name)
	require.Contains(t, h.liveContent(content.Name).Finalizers, snapshotv1alpha1.SnapshotSourceCleanupFinalizer)
	assert.Positive(t, h.captureRetryCount(content.Name))
	assert.Empty(t, h.stops.list())

	t.Log("Remove the finalizer when the runtime confirms the exact ID is gone")
	h.runtime.containerStateFn = func(_ context.Context, id string) (runtimeapi.ContainerState, error) {
		assert.Equal(t, "worker-0", snapshotruntime.StripCRIScheme(id))
		return runtimeapi.ContainerState_CONTAINER_UNKNOWN, status.Error(codes.NotFound, "container gone")
	}
	h.capture(content.Name)
	err := h.snapshots.Get(h.ctx, client.ObjectKeyFromObject(content), &snapshotv1alpha1.PodSnapshotContent{})
	assert.True(t, apierrors.IsNotFound(err), "cleanup released the finalizer: %v", err)
	assert.Empty(t, h.stops.list())
}

// TestCaptureSuccessorsWaitForTheSourceFinalizer exercises both capture
// paths after deletion arrived while the agent was stopped.
func TestCaptureSuccessorsWaitForTheSourceFinalizer(t *testing.T) {
	for _, grouped := range []bool{false, true} {
		t.Run(fmt.Sprintf("grouped=%t", grouped), func(t *testing.T) {
			t.Log("Restart with a deleting member which still holds the source")
			g := newCaptureGroup()
			successor, pod := g.contents[0], g.pods[0]
			if !grouped {
				successor.Spec.PodGroup = nil
			}
			predecessor := g.contents[1].DeepCopy()
			predecessor.Spec.Source.PodRef = successor.Spec.Source.PodRef
			predecessor.Finalizers = []string{snapshotv1alpha1.SnapshotSourceCleanupFinalizer}
			predecessor.Status.StartedContainerID = pod.Status.ContainerStatuses[0].ContainerID
			meta.SetStatusCondition(&predecessor.Status.Conditions, metav1.Condition{
				Type: snapshotv1alpha1.PodSnapshotConditionStarted, Status: metav1.ConditionTrue, Reason: "CheckpointStarted",
			})
			h := newCaptureHarness(t, g, withAttemptSession(captureGroupUID))
			h.apply(predecessor)
			require.NoError(t, h.snapshots.Delete(t.Context(), predecessor))
			checkpointer := &fakeCheckpointer{}
			h.setup().checkpoint = checkpointer.fn
			h.setup().checkpointMember = checkpointer.fnMember
			h.captureEnqueues = &queueAdds[string]{}
			h.step()

			t.Log("Drive the successor first while the retained predecessor is visible")
			h.capture(successor.Name)
			require.False(t, checkpointer.wasCalled())
			require.Empty(t, h.stops.list())
			enqueues := h.captureEnqueues.count(successor.Name)

			t.Log("The predecessor settles the source and a content event wakes the successor")
			h.capture(predecessor.Name)
			require.Equal(t, []string{"worker-0"}, h.stops.list())
			err := h.snapshots.Get(h.ctx, client.ObjectKeyFromObject(predecessor), &snapshotv1alpha1.PodSnapshotContent{})
			require.True(t, apierrors.IsNotFound(err), "cleanup released the deleting holder: %v", err)
			require.Eventually(t, func() bool { return h.captureEnqueues.count(successor.Name) > enqueues }, time.Second, time.Millisecond)
			h.capture(successor.Name)
			assert.True(t, checkpointer.wasCalled())
		})
	}
}

// TestGroupCaptureWaitForFinalizerIsWokenByReplacementOrDeadline checks
// that a watched replacement and a timer each end the wait.
func TestGroupCaptureWaitForFinalizerIsWokenByReplacementOrDeadline(t *testing.T) {
	for _, replace := range []bool{false, true} {
		t.Run(fmt.Sprintf("replace=%t", replace), func(t *testing.T) {
			t.Log("Block a group successor while kubelet has no source container ID")
			g := newCaptureGroup()
			successor, pod := g.contents[0], g.pods[0]
			predecessor := g.contents[1].DeepCopy()
			predecessor.Spec.Source.PodRef = successor.Spec.Source.PodRef
			predecessor.Finalizers = []string{snapshotv1alpha1.SnapshotSourceCleanupFinalizer}
			predecessor.Status.StartedContainerID = pod.Status.ContainerStatuses[0].ContainerID
			meta.SetStatusCondition(&predecessor.Status.Conditions, metav1.Condition{
				Type: snapshotv1alpha1.PodSnapshotConditionStarted, Status: metav1.ConditionTrue, Reason: "CheckpointStarted",
			})
			pod.Labels[snapshotv1alpha1.CaptureEligibleLabel] = "true"
			pod.Status.ContainerStatuses[0].ContainerID = ""
			h := newCaptureHarness(t, g, withAttemptSession(captureGroupUID))
			h.apply(predecessor)
			require.NoError(t, h.snapshots.Delete(t.Context(), predecessor))
			checkpointer := &fakeCheckpointer{}
			h.setup().checkpointMember = checkpointer.fnMember
			h.captureEnqueues = &queueAdds[string]{}
			h.captureSchedules = make(chan captureSchedule, 2)
			h.step()
			h.capture(successor.Name)
			require.False(t, checkpointer.wasCalled())
			select {
			case retry := <-h.captureSchedules:
				assert.Equal(t, successor.Name, retry.name)
				assert.Positive(t, retry.delay)
			default:
				t.Fatal("the successor did not schedule its deadline")
			}

			if replace {
				t.Log("Observe a replacement and wake the successor through the Pod watch")
				enqueues := h.captureEnqueues.count(successor.Name)
				live := h.live(pod)
				live.Status.ContainerStatuses[0].ContainerID = "containerd://replacement"
				h.apply(live)
				h.observed(pod, func(current *corev1.Pod) bool {
					return current.Status.ContainerStatuses[0].ContainerID == "containerd://replacement"
				})
				require.Eventually(t, func() bool { return h.captureEnqueues.count(successor.Name) > enqueues }, time.Second, time.Millisecond)
				h.capture(successor.Name)
				assert.True(t, checkpointer.wasCalled())
				assert.Empty(t, h.stops.list())
				return
			}

			t.Log("Expire only the successor and leave the predecessor's label")
			h.at(g.group.CreationTimestamp.Add(time.Hour))
			h.capture(successor.Name)
			failed := condition(h.liveContent(successor.Name), snapshotv1alpha1.PodSnapshotConditionFailed)
			require.NotNil(t, failed)
			assert.Equal(t, session.ReasonDeadlineExceeded, failed.Reason)
			assert.Contains(t, h.live(pod).Labels, snapshotv1alpha1.CaptureEligibleLabel)
			assert.Contains(t, h.liveContent(predecessor.Name).Finalizers, snapshotv1alpha1.SnapshotSourceCleanupFinalizer)
		})
	}
}

// TestCaptureSuccessorWakesWhenTheFailedOwnerReachesTheCache covers the
// second production review's live handoff. Only a content watch wakes it.
// See SNEP-324, Failure handling and recovery.
func TestCaptureSuccessorWakesWhenTheFailedOwnerReachesTheCache(t *testing.T) {
	t.Log("Run a successor while the old group work order still owns the source in the informer")
	g := newCaptureGroup()
	owner := g.contents[0]
	owner.CreationTimestamp = metav1.NewTime(time.Now().Add(-time.Minute))
	// This worker must observe the work order but cannot run the other node's capture.
	owner.Spec.Source.NodeName = "another-node"
	successor := makeWorkOrder("successor", "node-a", "successor")
	successor.CreationTimestamp = metav1.Now()
	successor.Spec.Source.PodRef.UID = g.pods[0].UID
	h := newCaptureHarness(t, g)
	h.apply(successor)
	fc := &fakeCheckpointer{}
	h.setup().checkpoint = fc.fn
	open := h.holdSnapshotUpdates()
	h.captureEnqueues = &queueAdds[string]{}
	h.step()
	require.Eventually(t, func() bool { return h.captureEnqueues.count(successor.Name) > 0 }, 5*time.Second, time.Millisecond)
	h.pods.ClearActions()
	h.capture(successor.Name)
	require.Contains(t, podActionVerbs(h.pods), "get")
	require.False(t, fc.wasCalled(), "the live source read did not grant the successor ownership")
	assert.Empty(t, h.stops.list())

	t.Log("Publish the failure, keeping its watch update held")
	failed := h.liveContent(owner.Name)
	meta.SetStatusCondition(&failed.Status.Conditions, metav1.Condition{
		Type: snapshotv1alpha1.PodSnapshotConditionFailed, Status: metav1.ConditionTrue, Reason: "CheckpointFailed",
	})
	require.NoError(t, h.snapshots.Status().Update(t.Context(), failed))
	h.pods.ClearActions()
	h.capture(successor.Name)
	require.Contains(t, podActionVerbs(h.pods), "get", "the successor tried while only the API shows the failure")
	assert.False(t, fc.wasCalled())

	t.Log("Deliver the failure, which is the only event that can wake the successor")
	adds := h.captureEnqueues.count(successor.Name)
	open()
	require.Eventually(t, func() bool { return h.captureEnqueues.count(successor.Name) > adds }, 5*time.Second, time.Millisecond)
	h.capture(successor.Name)
	require.True(t, fc.wasCalled())
	assert.Equal(t, string(successor.UID), fc.lastParams().ContentUID)
}

// TestCaptureSuccessorWakesAfterTheFailedOwnerReleasesItsClaim covers
// SNEP-324 failure handling when another work order names the same source.
func TestCaptureSuccessorWakesAfterTheFailedOwnerReleasesItsClaim(t *testing.T) {
	t.Log("Expire the original work order and pause it after publishing its failure")
	g := newCaptureGroup()
	owner := g.contents[0]
	owner.CreationTimestamp = metav1.NewTime(time.Now().Add(-time.Minute))
	successor := makeWorkOrder("successor", "node-a", "successor")
	successor.CreationTimestamp = metav1.Now()
	successor.Spec.Source.PodRef.UID = g.pods[0].UID
	h := newCaptureHarness(t, g)
	h.apply(successor)
	h.at(g.group.CreationTimestamp.Add(time.Hour))
	fc := &fakeCheckpointer{}
	h.setup().checkpoint = fc.fn
	h.captureEnqueues = &queueAdds[string]{}
	published := make(chan struct{})
	resume := make(chan struct{})
	h.setSnapshotClient(interceptor.NewClient(h.snapshots, interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			err := c.SubResource(sub).Patch(ctx, obj, patch, opts...)
			content, ok := obj.(*snapshotv1alpha1.PodSnapshotContent)
			if err == nil && ok && content.UID == owner.UID && isContentFailed(content) {
				close(published)
				select {
				case <-resume:
				case <-ctx.Done():
				}
			}
			return err
		},
	}))
	h.step()
	require.Eventually(t, func() bool { return h.captureEnqueues.count(successor.Name) > 0 }, 5*time.Second, time.Millisecond)
	initialAdds := h.captureEnqueues.count(successor.Name)
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.capture(owner.Name)
	}()
	select {
	case <-published:
	case <-time.After(5 * time.Second):
		t.Fatal("owner did not publish its failure")
	}
	h.observedContent(owner, isContentFailed)
	require.Eventually(t, func() bool { return h.captureEnqueues.count(successor.Name) > initialAdds }, 5*time.Second, time.Millisecond)

	t.Log("Try the successor while the failed owner still holds its in-process claim")
	h.pods.ClearActions()
	h.capture(successor.Name)
	require.Contains(t, podActionVerbs(h.pods), "get")
	require.False(t, fc.wasCalled())

	t.Log("Release the claim and observe a fresh enqueue for the successor")
	adds := h.captureEnqueues.count(successor.Name)
	release()
	<-done
	require.Greater(t, h.captureEnqueues.count(successor.Name), adds)
	h.capture(successor.Name)
	require.True(t, fc.wasCalled())
	assert.Equal(t, string(successor.UID), fc.lastParams().ContentUID)
}

// TestGroupReleaseUsesRecordedAttemptFailure checks the operator's recorded
// failure even though the coordinator has yet to deliver it to this member.
// See SNEP-324, Failure handling and recovery.
func TestGroupReleaseUsesRecordedAttemptFailure(t *testing.T) {
	t.Log("Record failure in the attempt before the session sends its outcome")
	rg := newRestoreGroup(t)
	pod := rg.pods[0]
	h := newRestoreHarness(t, rg, withAttemptSession(restoreGroupUID))
	h.setup().restore = func(ctx context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
		require.NoError(t, req.RecordMemberStarted(ctx))
		failRestoreAttempt(rg)
		h.apply(rg.restore)
		h.observedAttempt(rg.restore, func(current *snapshotv1alpha1.PodGroupRestore) bool {
			return meta.IsStatusConditionTrue(current.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed)
		})
		return executor.RestoreResult{RestoredPID: 42}, nil
	}

	h.step()
	h.reconcile(pod)
	result := findRestoredCondition(h.live(pod))
	require.NotNil(t, result)
	assert.Equal(t, podcontract.RestoreReasonFailed, result.Reason)
	complete, err := h.marker(pod, podcontract.RestoreCompleteFile)
	require.NoError(t, err)
	assert.Empty(t, complete)
	assert.Equal(t, []string{firstDestination}, h.stops.list())
}

// TestGroupProgressWriteIsBestEffort leaves the start write intact while
// rejecting the later diagnostic condition.
// See SNEP-324, Group restore.
func TestGroupProgressWriteIsBestEffort(t *testing.T) {
	t.Log("Fail the progress report after recording the member start")
	rg := newRestoreGroup(t)
	pod := rg.pods[0]
	h := newRestoreHarness(t, rg, withAttemptSession(restoreGroupUID))
	h.setup().restore = func(ctx context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
		return executor.RestoreResult{RestoredPID: 42}, req.RecordMemberStarted(ctx)
	}
	failedWrites := 0
	h.prependPodReactor("patch", func(action clientgotesting.Action) (bool, apiruntime.Object, error) {
		if action.GetSubresource() == "status" &&
			bytes.Contains(action.(clientgotesting.PatchAction).GetPatch(), []byte(podcontract.RestoreReasonInProgress)) {
			failedWrites++
			return true, nil, errors.New("the progress status write was refused")
		}
		return false, nil, nil
	})

	h.step()
	h.reconcile(pod)
	live := h.live(pod)
	require.Positive(t, failedWrites)
	assert.True(t, restoreStarted(live))
	assert.True(t, isRestoreSucceeded(live))
	assert.Empty(t, h.stops.list())
}

// TestFormerStandaloneRestoreStillReportsFailure protects the standalone
// dispatch order when an annotation is removed while the Pod is in the queue.
// See SNEP-324, Goals (standalone restore compatibility).
func TestFormerStandaloneRestoreStillReportsFailure(t *testing.T) {
	t.Log("Change the restore route and observe its terminal report")
	pod := restorePod(nil)
	pod.Finalizers = []string{restorePodFinalizer}
	w := makeTestController(t, pod)
	processQueuedRestorePod(t, w, pod)
	live := readTarget(t, w, pod)
	condition := findRestoredCondition(live)
	require.NotNil(t, condition)
	assert.Equal(t, podcontract.RestoreReasonFailed, condition.Reason)
	assert.NotContains(t, live.Finalizers, restorePodFinalizer)
}

// TestGroupPageBrokerFailureRetriesMarker calls the real marker operation
// before the fake executor returns. A temporary API outage cannot authorize
// either the marker or a stop.
func TestGroupPageBrokerFailureRetriesMarker(t *testing.T) {
	for _, outage := range []bool{false, true} {
		t.Run(fmt.Sprintf("API outage=%t", outage), func(t *testing.T) {
			t.Log("Have the executor call the real PageBroker failure marker (r4808161357)")
			rg := newRestoreGroup(t)
			pod := rg.pods[0]
			h := newRestoreHarness(t, rg, withAttemptSession(restoreGroupUID))
			failure := &pageBrokerMemberFailure{outage: outage}
			h.setup().restore = failure.restore
			h.prependPodReactor("get", failure.get)
			h.runtime.terminateContainerFn = func(ctx context.Context, id string) error {
				assert.True(t, failure.returned, "the controller stops only after the executor returns")
				marker, err := h.marker(pod, podcontract.RestoreFailedFile)
				assert.NoError(t, err)
				assert.NotEmpty(t, marker, "the marker precedes the stop")
				return h.stops.stop(ctx, id)
			}
			h.step()
			h.reconcile(pod)
			require.True(t, failure.returned)
			if outage {
				require.ErrorContains(t, failure.markErr, "API server unavailable")
				marker, err := h.marker(pod, podcontract.RestoreFailedFile)
				require.NoError(t, err)
				assert.Empty(t, marker)
				assert.Empty(t, h.stops.list())

				t.Log("Restore ownership verification and retry only the marker and stop")
				failure.blockReads = false
				h.observed(pod, restoreStarted)
				h.reconcile(pod)
			} else {
				require.NoError(t, failure.markErr)
			}

			result := findRestoredCondition(h.live(pod))
			require.NotNil(t, result)
			assert.Contains(t, result.Message, "PageBroker reconstruction failed")
			assert.Equal(t, []string{firstDestination}, h.stops.list())
			assert.Equal(t, 1, failure.calls)
		})
	}
}

type pageBrokerMemberFailure struct {
	outage, blockReads, returned bool
	markErr                      error
	calls                        int
}

func (f *pageBrokerMemberFailure) restore(ctx context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
	f.calls++
	defer func() { f.returned = true }()
	if err := req.RecordMemberStarted(ctx); err != nil {
		return executor.RestoreResult{}, err
	}
	f.blockReads = f.outage
	f.markErr = req.GroupDestination.MarkFailed(ctx)
	return executor.RestoreResult{}, errors.New("PageBroker reconstruction failed")
}

func (f *pageBrokerMemberFailure) get(clientgotesting.Action) (bool, apiruntime.Object, error) {
	if f.blockReads {
		return true, nil, errors.New("API server unavailable")
	}
	return false, nil, nil
}

// TestReleaseBindsItsMarkerAfterTheLastOwnershipRead is the producer side
// of r4813896334. TestRunRejectsAnotherContainersCompletion tests the proxy.
func TestReleaseBindsItsMarkerAfterTheLastOwnershipRead(t *testing.T) {
	t.Log("Replace the container at publication, after the last live ownership read")
	rg := newRestoreGroup(t)
	pod := rg.pods[0]
	h := newRestoreHarness(t, rg, withAttemptSession(restoreGroupUID))
	reconstruction := &successfulMemberRestore{}
	h.setup().restore = reconstruction.restore
	changed := &replaceAtPublication{h: h, pod: pod}
	h.markers.write = changed.write
	h.step()
	h.reconcile(pod)

	t.Log("Read the producer's marker, still bound to the original container")
	require.True(t, changed.replaced)
	assert.EqualValues(t, 1, reconstruction.calls.Load())
	marker, err := h.marker(pod, podcontract.RestoreCompleteFile)
	require.NoError(t, err)
	proof, err := podcontract.ParseRestoreComplete(marker)
	require.NoError(t, err)
	assert.Equal(t, podcontract.RestoreComplete{PID: 42, Attempt: restoreGroupUID, ContainerID: firstDestination}, proof)
	assert.Empty(t, h.stops.list())
}

type replaceAtPublication struct {
	h        *groupHarness
	pod      *corev1.Pod
	replaced bool
}

func (r *replaceAtPublication) write(ctx context.Context, uid, dest, name string, data []byte) error {
	if name == podcontract.RestoreCompleteFile && !r.replaced {
		r.h.observeStart(r.pod, dest, "replacement")
		r.replaced = true
	}
	return r.h.volumes.Write(ctx, uid, dest, name, data)
}

// TestGroupRejectsAnotherContainerCompletion checks the agent's release proof,
// independently of the proxy's check before signalling the restored PID.
// See SNEP-324, Failure handling and recovery.
func TestGroupRejectsAnotherContainerCompletion(t *testing.T) {
	t.Log("Recover a Pod using a completion marker written for an earlier container")
	rg := newRestoreGroup(t)
	pod := rg.pods[0]
	markStarted(pod)
	h := newRestoreHarness(t, rg)
	marker := podcontract.FormatRestoreComplete(podcontract.RestoreComplete{
		Attempt: restoreGroupUID, ContainerID: "original-replaced-container", PID: 42,
	})
	require.NoError(t, h.volumes.Write(t.Context(), string(pod.UID), "engine", podcontract.RestoreCompleteFile, marker))

	h.step()
	h.reconcile(pod)
	condition := findRestoredCondition(h.live(pod))
	require.NotNil(t, condition)
	assert.Equal(t, podcontract.RestoreReasonFailed, condition.Reason)
	assert.Contains(t, condition.Message, "completion marker belongs to container")
	assert.Empty(t, h.stops.list())
}

// TestStandaloneCaptureWithPodGroupsEnabled checks that an ordinary work order
// still reaches the standalone hook, even when the member worker is enabled.
// See SNEP-324, Group checkpoint.
func TestStandaloneCaptureWithPodGroupsEnabled(t *testing.T) {
	t.Log("Run standalone capture with pod groups enabled")
	g := newCaptureGroup()
	content := g.contents[0]
	content.Spec.PodGroup = nil
	fc := &fakeCheckpointer{}
	h := newCaptureHarness(t, g)
	h.setup().checkpoint = fc.fn
	h.step()
	h.capture(content.Name)
	require.True(t, fc.wasCalled())
	assert.True(t, isContentTerminal(h.liveContent(content.Name)))
}

// TestReleasedMemberUsesDeletingContentSettings checks SNEP-411's rule that
// notification uses the saved artifact settings across retries and restarts.
func TestReleasedMemberUsesDeletingContentSettings(t *testing.T) {
	for _, row := range []struct {
		name    string
		expired bool
	}{
		{name: "before the deadline"},
		{name: "after the deadline", expired: true},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Log("Recover a released destination while its original settings are still readable")
			rg := newRestoreGroup(t)
			if row.expired {
				formed := metav1.NewTime(time.Now().Add(-time.Hour))
				rg.restore.Status.FormedTime = &formed
			}
			pod := rg.pods[0]
			markStarted(pod)
			pod.Finalizers = []string{restorePodFinalizer}
			withPostRestore(rg, intstr.FromInt32(8000))
			content := rg.contents[0]
			content.Finalizers = []string{"snapshot.test/keep-settings"}
			h := newRestoreHarness(t, rg)
			require.NoError(t, h.snapshots.Delete(t.Context(), content))
			require.NotNil(t, h.liveContent(content.Name).DeletionTimestamp)
			h.release(pod, firstDestination)
			posts := &atomic.Int32{}
			h.setup().hookHTTP = successfulGroupNotification(posts)

			t.Log("Use the saved settings to finish the notification or enforce its deadline")
			h.step()
			assert.False(t, h.reconcile(pod))
			live := h.live(pod)
			result := findRestoredCondition(live)
			require.NotNil(t, result)
			assert.NotContains(t, live.Finalizers, restorePodFinalizer)
			if row.expired {
				assert.Equal(t, podcontract.RestoreReasonFailed, result.Reason)
				assert.Zero(t, posts.Load())
				assert.Equal(t, []string{firstDestination}, h.stops.list())
			} else {
				assert.Equal(t, podcontract.RestoreReasonSucceeded, result.Reason)
				assert.EqualValues(t, 1, posts.Load())
				assert.Empty(t, h.stops.list())
			}
		})
	}
}

// TestGroupRecoveryWaitsForItsSettings checks that a failed settings read
// never authorizes stopping an already released member.
// See SNEP-411, Restore and release.
func TestGroupRecoveryWaitsForItsSettings(t *testing.T) {
	for name, expired := range map[string]bool{"before the deadline": false, "after the deadline": true} {
		t.Run(name, func(t *testing.T) {
			rg := newRestoreGroup(t)
			pod := rg.pods[0]
			markStarted(pod)
			pod.Finalizers = []string{restorePodFinalizer}
			if expired {
				formed := metav1.NewTime(time.Now().Add(-24 * time.Hour))
				rg.restore.Status.FormedTime = &formed
			}
			h := newRestoreHarness(t, rg)
			h.release(pod, firstDestination)
			fault := &failedGroupContentRead{active: true}
			h.setSnapshotClient(interceptor.NewClient(h.snapshots, interceptor.Funcs{Get: fault.get}))
			h.step()
			h.observeStart(pod, "engine", firstDestination)
			t.Log("Throttling the settings read keeps the released member pending")
			assert.True(t, h.reconcile(pod))
			require.Positive(t, fault.calls, "the original settings read actually failed")
			live := h.live(pod)
			require.NotNil(t, findRestoredCondition(live))
			assert.Equal(t, podcontract.RestoreReasonInProgress, findRestoredCondition(live).Reason)
			assert.False(t, hasPostRestoreCleanup(live))
			assert.Contains(t, live.Finalizers, restorePodFinalizer)
			assert.Empty(t, h.stops.list())

			t.Log("The member completes after the settings read succeeds")
			fault.active = false
			h.reconcile(pod)
			live = h.live(pod)
			assert.True(t, isRestoreSucceeded(live))
			assert.Empty(t, h.stops.list())

		})
	}
}

type failedGroupContentRead struct {
	active bool
	calls  int
}

func (f *failedGroupContentRead) get(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, settings := obj.(*snapshotv1alpha1.PodGroupSnapshotContent); f.active && settings {
		f.calls++
		return apierrors.NewTooManyRequests("the settings read was throttled", 1)
	}
	return c.Get(ctx, key, obj, opts...)
}

// TestDeletingGroupPodCannotResurrectItsPendingReport delivers the delete
// event during a queue pass, before that pass tries to save a retry.
// See SNEP-324, Failure handling and recovery.
func TestDeletingGroupPodCannotResurrectItsPendingReport(t *testing.T) {
	for _, stopFails := range []bool{false, true} {
		t.Run(fmt.Sprintf("stop fails=%t", stopFails), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				t.Log("Delete a group target from the API while its failed attempt is being cleaned up")
				rg := newRestoreGroup(t)
				failRestoreAttempt(rg)
				pod := rg.pods[0]
				h := newRestoreHarness(t, rg)
				deletion := &deleteWhileStopping{h: h, pod: pod, stopFails: stopFails}
				h.runtime.terminateContainerFn = deletion.stop
				h.step()
				h.reconcile(pod)
				require.True(t, deletion.deleted)
				assert.False(t, h.hasPendingRestore(pod), "a pass must discard work whose Pod is gone")

				t.Log("A new Pod under the same name receives only its own pending report")
				replacement := pod.DeepCopy()
				replacement.UID = "replacement-uid"
				delete(replacement.Annotations, podcontract.RestoreGroupUIDAnnotation)
				h.apply(replacement)
				h.observed(replacement, func(*corev1.Pod) bool { return true })
				attempted := h.stops.list()
				assert.False(t, h.reconcile(replacement))
				result := findRestoredCondition(h.live(replacement))
				require.NotNil(t, result)
				assert.Equal(t, podcontract.RestoreReasonGroupPending, result.Reason)
				assert.Nil(t, restorePodCondition(h.live(replacement), podcontract.GroupRestoreFailedCondition))
				assert.Equal(t, attempted, h.stops.list())
			})
		})
	}
}

type deleteWhileStopping struct {
	h                  *groupHarness
	pod                *corev1.Pod
	stopFails, deleted bool
}

func (d *deleteWhileStopping) stop(ctx context.Context, id string) error {
	_ = d.h.stops.stop(ctx, id)
	if !d.deleted {
		if err := d.h.pods.CoreV1().Pods(d.pod.Namespace).Delete(ctx, d.pod.Name, metav1.DeleteOptions{}); err != nil {
			return err
		}
		d.deleted = true
		d.h.observedPodDeleted(d.pod)
		synctest.Wait()
	}
	if d.stopFails {
		return errors.New("the interrupted stop failed")
	}
	return nil
}

// TestReleasedCleanupStopsPinnedContainerWithoutVolume uses the durable
// cleanup condition when the released container's volume is gone.
// See SNEP-324, Failure handling and recovery.
func TestReleasedCleanupStopsPinnedContainerWithoutVolume(t *testing.T) {
	t.Log("Resume recorded post-restore cleanup after the control volume is removed")
	rg := newRestoreGroup(t)
	pod := rg.pods[0]
	markStarted(pod)
	setPodCondition(&pod.Status, corev1.PodCondition{
		Type: podcontract.RestoredCondition, Status: corev1.ConditionFalse,
		Reason: podcontract.RestoreReasonPostRestoreCleanupPending, Message: "notification failed",
	})
	h := newRestoreHarness(t, rg)
	require.NoError(t, os.RemoveAll(testRestoreVolumePath(h.volumes, string(pod.UID))))

	h.step()
	h.reconcile(pod)

	require.Equal(t, []string{firstDestination}, h.stops.list())
	assert.Equal(t, podcontract.RestoreReasonFailed, findRestoredCondition(h.live(pod)).Reason)
}

// TestReleasedCleanupWithNoVClusterPodDirectory uses the immutable pin and
// durable cleanup intent even when kubelet's Pod directory is gone.
func TestReleasedCleanupWithNoVClusterPodDirectory(t *testing.T) {
	for _, running := range []bool{false, true} {
		t.Run(fmt.Sprintf("running=%t", running), func(t *testing.T) {
			t.Log("Resume a pinned cleanup after the vCluster Pod directory disappears")
			rg := newRestoreGroup(t)
			pod := rg.pods[0]
			markStarted(pod)
			pod.Finalizers = []string{restorePodFinalizer}
			setPodCondition(&pod.Status, corev1.PodCondition{
				Type: podcontract.RestoredCondition, Status: corev1.ConditionFalse,
				Reason: podcontract.RestoreReasonPostRestoreCleanupPending, Message: "notification failed",
			})
			h := newRestoreHarness(t, rg)
			require.NoError(t, os.RemoveAll(filepath.Join(h.volumes.PodsDir, string(pod.UID))))
			h.runtime.podUIDFn = func(context.Context, string) (string, error) {
				if running {
					return "host-pod-uid", nil
				}
				return "", status.Error(codes.NotFound, "container gone")
			}
			h.runtime.containerStateFn = func(_ context.Context, id string) (runtimeapi.ContainerState, error) {
				assert.Equal(t, firstDestination, id)
				if running {
					return runtimeapi.ContainerState_CONTAINER_RUNNING, nil
				}
				return runtimeapi.ContainerState_CONTAINER_UNKNOWN, status.Error(codes.NotFound, "container gone")
			}
			h.step()

			t.Log("Settle only the pinned container and remove the finalizer")
			assert.False(t, h.reconcile(pod))
			live := h.live(pod)
			assert.Equal(t, podcontract.RestoreReasonFailed, findRestoredCondition(live).Reason)
			assert.NotContains(t, live.Finalizers, restorePodFinalizer)
			if running {
				assert.Equal(t, []string{firstDestination}, h.stops.list())
			} else {
				assert.Empty(t, h.stops.list())
			}
		})
	}
}

// TestReleasedCleanupRechecksTheClaimAfterRuntimeRead lets the claim change
// between reading the original container's state and sending the stop.
// See SNEP-324, Failure handling and recovery.
func TestReleasedCleanupRechecksTheClaimAfterRuntimeRead(t *testing.T) {
	rg := newRestoreGroup(t)
	pod := rg.pods[0]
	markStarted(pod)
	setPodCondition(&pod.Status, corev1.PodCondition{
		Type: podcontract.RestoredCondition, Status: corev1.ConditionFalse,
		Reason: podcontract.RestoreReasonPostRestoreCleanupPending, Message: "notification failed",
	})
	h := newRestoreHarness(t, rg)
	writeReleaseProof(t, h.volumes, pod, firstDestination)
	observed := false
	h.runtime.containerStateFn = func(ctx context.Context, id string) (runtimeapi.ContainerState, error) {
		require.Equal(t, firstDestination, id)
		live := h.live(pod)
		live.Annotations[podcontract.RestoreGroupUIDAnnotation] = "new-claim"
		_, err := h.pods.CoreV1().Pods(pod.Namespace).Update(ctx, live, metav1.UpdateOptions{})
		require.NoError(t, err)
		observed = true
		return runtimeapi.ContainerState_CONTAINER_RUNNING, nil
	}

	t.Log("A claim change during the CRI read invalidates the cleanup")
	h.step()
	h.reconcile(pod)

	require.True(t, observed)
	live := h.live(pod)
	assert.Equal(t, "new-claim", live.Annotations[podcontract.RestoreGroupUIDAnnotation])
	assert.True(t, hasPostRestoreCleanup(live))
	assert.Empty(t, h.stops.list())
}

// TestStartedGroupRestoreWaitsForACachedPin proves that an older informer
// record cannot turn a known attempt into an orphan.
// See SNEP-324, Failure handling and recovery.
func TestStartedGroupRestoreWaitsForACachedPin(t *testing.T) {
	for _, livePin := range []bool{false, true} {
		t.Run(fmt.Sprintf("live-pin=%t", livePin), func(t *testing.T) {
			rg := newRestoreGroup(t)
			pod := rg.pods[0]
			markStarted(pod)
			pod.Status.ContainerStatuses[0].ContainerID = "containerd://replacement"
			pinned := rg.restore.DeepCopy()
			rg.unpin()
			h := newRestoreHarness(t, rg)
			deliver := h.holdSnapshotUpdates()
			defer deliver()
			h.step()
			if livePin {
				h.apply(pinned)
			}

			t.Log("Confirm the attempt after observing a live start behind an older attempt cache")
			requeue := h.reconcile(pod)
			assert.Empty(t, h.stops.list())
			marker, err := h.marker(pod, podcontract.RestoreFailedFile)
			require.NoError(t, err)
			if livePin {
				assert.False(t, requeue)
				assert.NotEmpty(t, marker)
				assert.Equal(t, podcontract.RestoreReasonFailed, findRestoredCondition(h.live(pod)).Reason)
			} else {
				assert.True(t, requeue)
				assert.Empty(t, marker)
				assert.False(t, isRestoreTerminal(h.live(pod)))
			}
		})
	}
}
