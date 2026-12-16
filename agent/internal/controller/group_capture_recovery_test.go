// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/cache"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/ai-dynamo/snapshot/coordinator/session"
)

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
			require.Eventually(t, func() bool {
				cached, err := h.controller.cachedContent(predecessor.Name)
				return err == nil && cached == nil
			}, time.Second, time.Millisecond)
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
	for _, tc := range []struct {
		name         string
		standalone   bool
		releaseFirst bool
	}{
		{name: "group predecessor"},
		{name: "standalone terminal update after release", standalone: true, releaseFirst: true},
		{name: "standalone terminal update before release", standalone: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				if tc.standalone {
					t.Log("Fail the standalone predecessor and pause it after publishing its failure")
				} else {
					t.Log("Expire the original work order and pause it after publishing its failure")
				}
				g := newCaptureGroup()
				owner := g.contents[0]
				successor := makeWorkOrder("successor", "node-a", "successor")
				successor.Spec.Source.PodRef.UID = g.pods[0].UID
				if tc.standalone {
					owner, successor = successor, owner
				}
				owner.CreationTimestamp = metav1.NewTime(g.group.CreationTimestamp.Add(-time.Minute))
				successor.CreationTimestamp = g.group.CreationTimestamp
				h := newCaptureHarness(t, g)
				var deliverStatus func()
				if tc.standalone {
					h.apply(owner)
					h.at(g.group.CreationTimestamp.Time)
					h.runtime.resolveContainerPID = 0
					h.holdPodUpdates()
					if tc.releaseFirst {
						deliverStatus = h.holdSnapshotUpdates()
					}
				} else {
					h.apply(successor)
					h.at(g.group.CreationTimestamp.Add(time.Hour))
				}
				fc := &fakeCheckpointer{}
				h.setup().checkpoint = fc.fn
				h.captureEnqueues = &queueAdds[string]{}
				published := make(chan struct{})
				resume := make(chan struct{})
				h.setSnapshotClient(interceptor.NewClient(h.snapshots, interceptor.Funcs{
					SubResourcePatch: func(ctx context.Context, c client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
						err := c.SubResource(sub).Patch(ctx, obj, patch, opts...)
						content, ok := obj.(*snapshotv1alpha1.PodSnapshotContent)
						if err == nil && ok && content.UID == owner.UID && snapshotv1alpha1.IsPodSnapshotContentFailed(content) {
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
				if tc.standalone {
					t.Log("Confirm that the older work order blocks the group member")
					h.capture(successor.Name)
					assert.Zero(t, h.joins.Load())
				}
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
				if tc.releaseFirst {
					t.Log("Release first while the predecessor is still eligible in the cache")
					ownerAdds := h.captureEnqueues.count(owner.Name)
					release()
					<-done
					assert.Equal(t, ownerAdds, h.captureEnqueues.count(owner.Name))
					assert.Greater(t, h.captureEnqueues.count(successor.Name), initialAdds)
					h.capture(successor.Name)
					assert.Zero(t, h.joins.Load())

					t.Log("Deliver the terminal update and look for a separate watch wake")
					adds := h.captureEnqueues.count(successor.Name)
					deliverStatus()
					h.observedContent(owner, snapshotv1alpha1.IsPodSnapshotContentFailed)
					require.Eventually(t, func() bool { return h.captureEnqueues.count(successor.Name) > adds }, time.Second, time.Millisecond)
				} else {
					h.observedContent(owner, snapshotv1alpha1.IsPodSnapshotContentFailed)
					synctest.Wait()
					assert.Greater(t, h.captureEnqueues.count(successor.Name), initialAdds)

					t.Log("Try the successor while the failed owner still holds its in-process claim")
					h.pods.ClearActions()
					h.capture(successor.Name)
					require.Contains(t, podActionVerbs(h.pods), "get")
					require.False(t, fc.wasCalled())
					assert.Zero(t, h.joins.Load())

					t.Log("Release the claim and observe a fresh enqueue for the successor")
					adds := h.captureEnqueues.count(successor.Name)
					release()
					<-done
					require.Greater(t, h.captureEnqueues.count(successor.Name), adds)
				}

				t.Log("Drive the woken successor")
				if tc.standalone {
					h.runtime.resolveContainerPID = 7
				}
				h.capture(successor.Name)
				if tc.standalone {
					assert.EqualValues(t, 1, h.joins.Load())
				} else {
					require.True(t, fc.wasCalled())
					assert.Equal(t, string(successor.UID), fc.lastParams().ContentUID)
				}
			})
		})
	}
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

// TestRetiredSourceCleanupClaim drives deletion cleanup without a saved outcome.
func TestRetiredSourceCleanupClaim(t *testing.T) {
	for _, scenario := range []string{"deleted", "evicted then deleted", "different holder", "settled"} {
		t.Run(scenario, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				t.Log("Start a deleting work order and drive the original container's stop")
				g := newCaptureGroup()
				content, pod := g.contents[0], g.pods[0]
				content.Finalizers = []string{snapshotv1alpha1.SnapshotSourceCleanupFinalizer}
				content.Status.StartedContainerID = pod.Status.ContainerStatuses[0].ContainerID
				meta.SetStatusCondition(&content.Status.Conditions, metav1.Condition{
					Type: snapshotv1alpha1.PodSnapshotConditionStarted, Status: metav1.ConditionTrue, Reason: "CheckpointStarted",
				})
				successor := makeWorkOrder("successor", "node-a", "successor")
				successor.Spec.Source.PodRef = content.Spec.Source.PodRef
				successor.CreationTimestamp = metav1.NewTime(content.CreationTimestamp.Add(time.Second))
				h := newCaptureHarness(t, g)
				h.apply(successor)
				h.captureEnqueues = &queueAdds[string]{}
				if scenario != "settled" {
					h.stops.failFirst = wantContainerOperationAttempts
				}
				fc := &fakeCheckpointer{}
				h.setup().checkpoint = fc.fn
				var reads atomic.Int32
				h.setSnapshotClient(interceptor.NewClient(h.snapshots, interceptor.Funcs{
					Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
						if _, ok := obj.(*snapshotv1alpha1.PodSnapshotContent); ok && key.Name == content.Name {
							reads.Add(1)
						}
						return c.Get(ctx, key, obj, opts...)
					},
				}))
				require.NoError(t, h.snapshots.Delete(t.Context(), content))
				h.step()
				h.capture(content.Name)

				t.Log("Observe departure of the original work order")
				key := captureContainerKey(pod.UID, "main")
				holder, held := h.controller.capturingContainers.Load(key)
				require.Equal(t, scenario != "settled", held)
				_, saved := h.controller.memberCapture.captureOutcome(content.Name)
				require.False(t, saved, "deletion cleanup has no saved outcome")
				if scenario == "different holder" {
					holder = endingSourceClaim("another-uid")
					h.controller.capturingContainers.Store(key, holder)
				}
				if scenario == "evicted then deleted" {
					// A filtered watch delivers a delete for the previous matching object.
					// The harness drops nonmatching updates, so deliver that event explicitly.
					cached, exists, err := h.controller.contentIndexer.GetByKey(content.Name)
					require.NoError(t, err)
					require.True(t, exists)
					live := h.liveContent(content.Name)
					delete(live.Labels, snapshotv1alpha1.SnapshotNodeLabel)
					require.NoError(t, h.snapshots.Update(t.Context(), live))
					require.NoError(t, h.controller.contentIndexer.Delete(cached))
					h.controller.forgetContent(cache.DeletedFinalStateUnknown{Key: content.Name, Obj: cached})
					reads.Store(0)
					h.capture(content.Name)
					assert.Equal(t, int32(1), reads.Load())
					assert.Positive(t, h.captureRetryCount(content.Name))
					actual, held := h.controller.capturingContainers.Load(key)
					require.True(t, held)
					assert.Equal(t, holder, actual)
				}
				if scenario != "settled" {
					// The administrator verified the recorded container exited.
					live := h.liveContent(content.Name)
					live.Finalizers = nil
					require.NoError(t, h.snapshots.Update(t.Context(), live))
				}
				synctest.Wait()
				_, exists, err := h.controller.contentIndexer.GetByKey(content.Name)
				require.NoError(t, err)
				require.False(t, exists)

				t.Log("Retire the matching claim on the old key and wake the replacement")
				replaced := h.live(pod)
				replaced.Status.ContainerStatuses[0].ContainerID = "containerd://replacement"
				h.apply(replaced)
				synctest.Wait()
				adds := h.captureEnqueues.count(successor.Name)
				reads.Store(0)
				h.capture(content.Name)
				assert.Zero(t, h.captureRetryCount(content.Name))
				if scenario == "different holder" || scenario == "settled" {
					assert.Zero(t, reads.Load())
					actual, held := h.controller.capturingContainers.Load(key)
					assert.Equal(t, scenario == "different holder", held)
					assert.Equal(t, holder, actual)
					return
				}
				assert.Equal(t, int32(1), reads.Load())
				_, held = h.controller.capturingContainers.Load(key)
				assert.False(t, held)
				assert.Greater(t, h.captureEnqueues.count(successor.Name), adds)
				h.capture(successor.Name)
				assert.True(t, fc.wasCalled())
			})
		})
	}
}

// TestGroupCaptureClaimWaitExpires leaves the source with the predecessor.
func TestGroupCaptureClaimWaitExpires(t *testing.T) {
	t.Log("Let a pinned member reach the local claim while another work order holds it")
	g := newCaptureGroup()
	content, pod := g.contents[0], g.pods[0]
	pod.Labels[snapshotv1alpha1.CaptureEligibleLabel] = "true"
	h := newCaptureHarness(t, g)
	h.captureSchedules = make(chan captureSchedule, 1)
	start := g.group.CreationTimestamp.Truncate(time.Second)
	g.group.CreationTimestamp = metav1.NewTime(start)
	deadline := start.Add(time.Duration(g.group.Spec.DeadlineSeconds) * time.Second)
	h.at(start)
	h.step()
	key := captureContainerKey(pod.UID, "main")
	holder := endingSourceClaim("predecessor-uid")
	h.controller.capturingContainers.Store(key, holder)
	h.capture(content.Name)
	select {
	case retry := <-h.captureSchedules:
		assert.Equal(t, captureSchedule{name: content.Name, delay: deadline.Sub(start)}, retry)
	default:
		t.Error("the waiter did not schedule its deadline")
	}

	t.Log("Fail only the waiter when its deadline arrives")
	h.at(deadline)
	h.capture(content.Name)
	failed := condition(h.liveContent(content.Name), snapshotv1alpha1.PodSnapshotConditionFailed)
	require.NotNil(t, failed)
	assert.Equal(t, session.ReasonDeadlineExceeded, failed.Reason)
	actual, held := h.controller.capturingContainers.Load(key)
	require.True(t, held)
	assert.Equal(t, holder, actual)
	assert.Equal(t, "true", h.live(pod).Labels[snapshotv1alpha1.CaptureEligibleLabel])
	assert.Empty(t, h.stops.list())
}

// TestUnstartedDeletionWakesCapture uses only the old work order's delete event.
func TestUnstartedDeletionWakesCapture(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		t.Log("Observe a successor waiting for the unstarted owner of its source")
		g := newCaptureGroup()
		owner, pod := g.contents[0], g.pods[0]
		pod.Labels[snapshotv1alpha1.CaptureEligibleLabel] = "true"
		successor := makeWorkOrder("successor", "node-a", "successor")
		successor.Spec.Source.PodRef = owner.Spec.Source.PodRef
		successor.CreationTimestamp = metav1.NewTime(owner.CreationTimestamp.Add(time.Second))
		h := newCaptureHarness(t, g)
		h.apply(successor)
		h.captureEnqueues = &queueAdds[string]{}
		fc := &fakeCheckpointer{}
		h.setup().checkpoint = fc.fn
		h.step()
		synctest.Wait()
		h.capture(successor.Name)
		require.False(t, fc.wasCalled())

		t.Log("Delete the owner and observe the wakeup before any resync")
		adds := h.captureEnqueues.count(successor.Name)
		require.NoError(t, h.snapshots.Delete(t.Context(), owner))
		synctest.Wait()
		assert.Greater(t, h.captureEnqueues.count(successor.Name), adds)
		h.capture(owner.Name)
		assert.Equal(t, "true", h.live(pod).Labels[snapshotv1alpha1.CaptureEligibleLabel])
		h.capture(successor.Name)
		assert.True(t, fc.wasCalled())
	})
}

// TestMemberCleanupWithoutContainerStatus observes the recorded runtime ID without stopping it.
func TestMemberCleanupWithoutContainerStatus(t *testing.T) {
	for _, row := range []struct {
		name      string
		state     runtimeapi.ContainerState
		err       error
		missingID bool
		settled   bool
	}{
		{name: "exited", state: runtimeapi.ContainerState_CONTAINER_EXITED, settled: true},
		{name: "absent", err: status.Error(codes.NotFound, "container gone"), missingID: true, settled: true},
		{name: "running", state: runtimeapi.ContainerState_CONTAINER_RUNNING},
		{name: "runtime unavailable", err: errors.New("runtime unavailable"), missingID: true},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Log("Remove the Pod's observation of the recorded source, but keep the work order")
			g := newCaptureGroup()
			content, pod := g.contents[0], g.pods[0]
			content.Finalizers = []string{snapshotv1alpha1.SnapshotSourceCleanupFinalizer}
			content.Status.StartedContainerID = pod.Status.ContainerStatuses[0].ContainerID
			meta.SetStatusCondition(&content.Status.Conditions, metav1.Condition{
				Type: snapshotv1alpha1.PodSnapshotConditionStarted, Status: metav1.ConditionTrue, Reason: "CheckpointStarted",
			})
			if row.missingID {
				pod.Status.ContainerStatuses[0].ContainerID = ""
			} else {
				pod.Status.ContainerStatuses = nil
			}
			h := newCaptureHarness(t, g)
			var reads []string
			h.runtime.containerStateFn = func(_ context.Context, id string) (runtimeapi.ContainerState, error) {
				reads = append(reads, id)
				return row.state, row.err
			}
			require.NoError(t, h.snapshots.Delete(t.Context(), content))
			h.step()

			t.Log("Use an exact-ID runtime observation to settle the deleting member")
			h.capture(content.Name)
			assert.Equal(t, []string{content.Status.StartedContainerID}, reads)
			assert.Empty(t, h.stops.list())
			live := &snapshotv1alpha1.PodSnapshotContent{}
			err := h.snapshots.Get(h.ctx, client.ObjectKeyFromObject(content), live)
			if row.settled {
				assert.True(t, apierrors.IsNotFound(err), "cleanup released the finalizer: %v", err)
			} else {
				require.NoError(t, err)
				assert.Contains(t, live.Finalizers, snapshotv1alpha1.SnapshotSourceCleanupFinalizer)
				assert.Positive(t, h.captureRetryCount(content.Name))
			}
		})
	}
}

// TestGroupCaptureKeepsAnUnknownSource covers recovery and deletion when the
// work order recorded Started without a container ID.
func TestGroupCaptureKeepsAnUnknownSource(t *testing.T) {
	for _, deleting := range []bool{false, true} {
		name := "restart"
		if deleting {
			name = "deletion"
		}
		t.Run(name, func(t *testing.T) {
			t.Log("Observe a started predecessor with a cleanup finalizer but no container ID")
			g := newCaptureGroup()
			content, pod := g.contents[0], g.pods[0]
			content.Finalizers = []string{snapshotv1alpha1.SnapshotSourceCleanupFinalizer}
			meta.SetStatusCondition(&content.Status.Conditions, metav1.Condition{
				Type: snapshotv1alpha1.PodSnapshotConditionStarted, Status: metav1.ConditionTrue, Reason: "CheckpointStarted",
			})
			successor := makeWorkOrder("successor", "node-a", "successor")
			successor.Spec.Source.PodRef = content.Spec.Source.PodRef
			h := newCaptureHarness(t, g)
			h.apply(successor)
			if deleting {
				require.NoError(t, h.snapshots.Delete(t.Context(), content))
			}
			h.step()
			h.observedContent(content, func(c *snapshotv1alpha1.PodSnapshotContent) bool { return (c.DeletionTimestamp != nil) == deleting })
			h.observedContent(successor, func(*snapshotv1alpha1.PodSnapshotContent) bool { return true })

			t.Log("Reconcile the predecessor twice and verify that its hold remains")
			h.capture(content.Name)
			live := h.liveContent(content.Name)
			if !deleting {
				failed := condition(live, snapshotv1alpha1.PodSnapshotConditionFailed)
				require.NotNil(t, failed)
				assert.Equal(t, reasonCheckpointInterrupted, failed.Reason)
				assert.Contains(t, failed.Message, "no startedContainerID")
				h.observedContent(content, snapshotv1alpha1.IsPodSnapshotContentFailed)
			}
			h.capture(content.Name)
			assert.Zero(t, h.captureRetryCount(content.Name))
			assert.Empty(t, h.stops.list())
			live = h.liveContent(content.Name)
			assert.Contains(t, live.Finalizers, snapshotv1alpha1.SnapshotSourceCleanupFinalizer)
			owner, err := captureOwnerForPod(h.controller.contentIndexer, pod)
			require.NoError(t, err)
			assert.Equal(t, content.Name, owner)

			t.Log("Remove the finalizer manually and allow the successor to own the source")
			live.Finalizers = nil
			require.NoError(t, h.snapshots.Update(t.Context(), live))
			require.Eventually(t, func() bool {
				owner, err := captureOwnerForPod(h.controller.contentIndexer, pod)
				return err == nil && owner == successor.Name
			}, 5*time.Second, time.Millisecond)
		})
	}
}

// TestGroupCaptureWakesWhenEligibilityEnds checks both ways ordinary ownership
// can stop while another controller keeps the predecessor visible.
func TestGroupCaptureWakesWhenEligibilityEnds(t *testing.T) {
	for _, mode := range []string{"unstarted deletion", "terminal with old container protected", "terminal with current container protected"} {
		t.Run(mode, func(t *testing.T) {
			t.Log("Set up competing work orders for the same source Pod")
			g := newCaptureGroup()
			owner, pod := g.contents[0], g.pods[0]
			owner.CreationTimestamp = metav1.NewTime(time.Now().Add(-time.Minute))
			owner.Finalizers = []string{"example.test/keep"}
			if mode != "unstarted deletion" {
				owner.Finalizers = append(owner.Finalizers, snapshotv1alpha1.SnapshotSourceCleanupFinalizer)
				owner.Status.StartedContainerID = "containerd://old"
				if mode == "terminal with current container protected" {
					owner.Status.StartedContainerID = pod.Status.ContainerStatuses[0].ContainerID
				}
				meta.SetStatusCondition(&owner.Status.Conditions, metav1.Condition{
					Type: snapshotv1alpha1.PodSnapshotConditionStarted, Status: metav1.ConditionTrue, Reason: "CheckpointStarted",
				})
			}
			successor := makeWorkOrder("successor", "node-a", "successor")
			successor.Spec.Source.PodRef = owner.Spec.Source.PodRef
			h := newCaptureHarness(t, g)
			h.apply(successor)
			h.captureEnqueues = &queueAdds[string]{}
			h.step()
			h.observedContent(successor, func(*snapshotv1alpha1.PodSnapshotContent) bool { return true })
			require.Eventually(t, func() bool { return h.captureEnqueues.count(successor.Name) > 0 }, time.Second, time.Millisecond)
			initial := h.captureEnqueues.count(successor.Name)

			t.Log("Wake the successor from the predecessor update")
			if mode == "unstarted deletion" {
				require.NoError(t, h.snapshots.Delete(t.Context(), owner))
			} else {
				live := h.liveContent(owner.Name)
				meta.SetStatusCondition(&live.Status.Conditions, metav1.Condition{
					Type: snapshotv1alpha1.PodSnapshotConditionFailed, Status: metav1.ConditionTrue, Reason: "CheckpointFailed",
				})
				require.NoError(t, h.snapshots.Status().Update(t.Context(), live))
			}
			require.Eventually(t, func() bool { return h.captureEnqueues.count(successor.Name) > initial }, 2*time.Second, time.Millisecond)
			chosen, err := captureOwnerForPod(h.controller.contentIndexer, pod)
			require.NoError(t, err)
			if mode == "terminal with current container protected" {
				assert.Equal(t, owner.Name, chosen)
			} else {
				assert.Equal(t, successor.Name, chosen)
			}
		})
	}
}

// TestGroupCaptureWakesWhenTheLocalCleanupClaimSettles checks the wake when
// removing the durable finalizer itself produces no update.
func TestGroupCaptureWakesWhenTheLocalCleanupClaimSettles(t *testing.T) {
	t.Log("Set up a deleting member that protects an exited container")
	g := newCaptureGroup()
	content, pod := g.contents[0], g.pods[0]
	content.Finalizers = []string{snapshotv1alpha1.SnapshotSourceCleanupFinalizer}
	content.Status.StartedContainerID = "containerd://old"
	meta.SetStatusCondition(&content.Status.Conditions, metav1.Condition{
		Type: snapshotv1alpha1.PodSnapshotConditionStarted, Status: metav1.ConditionTrue, Reason: "CheckpointStarted",
	})
	successor := makeWorkOrder("successor", "node-a", "successor")
	successor.Spec.Source.PodRef = content.Spec.Source.PodRef
	h := newCaptureHarness(t, g)
	h.apply(successor)
	h.captureEnqueues = &queueAdds[string]{}
	h.runtime.containerStateFn = func(context.Context, string) (runtimeapi.ContainerState, error) {
		return runtimeapi.ContainerState_CONTAINER_EXITED, nil
	}
	h.setSnapshotClient(interceptor.NewClient(h.snapshots, interceptor.Funcs{
		Patch: func(_ context.Context, _ client.WithWatch, _ client.Object, _ client.Patch, _ ...client.PatchOption) error {
			return errors.New("finalizer patch failed")
		},
	}))
	require.NoError(t, h.snapshots.Delete(t.Context(), content))
	h.step()
	h.observedContent(content, func(c *snapshotv1alpha1.PodSnapshotContent) bool { return c.DeletionTimestamp != nil })
	h.observedContent(successor, func(*snapshotv1alpha1.PodSnapshotContent) bool { return true })
	require.Eventually(t, func() bool {
		return h.captureEnqueues.count(successor.Name) > 0
	}, time.Second, time.Millisecond)
	initial := h.captureEnqueues.count(successor.Name)

	t.Log("Clean up the old container and wake on the released local claim")
	h.capture(content.Name)
	assert.Positive(t, h.captureRetryCount(content.Name))
	assert.Greater(t, h.captureEnqueues.count(successor.Name), initial)
	assert.Contains(t, h.liveContent(content.Name).Finalizers, snapshotv1alpha1.SnapshotSourceCleanupFinalizer)
	owner, err := captureOwnerForPod(h.controller.contentIndexer, pod)
	require.NoError(t, err)
	assert.Equal(t, successor.Name, owner)
}

// TestGroupCaptureRetiresTwoDeletedUIDsWithOneName covers a replacement delete
// delivered before the capture queue runs the original item.
func TestGroupCaptureRetiresTwoDeletedUIDsWithOneName(t *testing.T) {
	t.Log("Record two deletions on the same queue key while the first UID owns cleanup")
	g := newCaptureGroup()
	first, pod := g.contents[0], g.pods[0]
	meta.SetStatusCondition(&first.Status.Conditions, metav1.Condition{
		Type: snapshotv1alpha1.PodSnapshotConditionStarted, Status: metav1.ConditionTrue, Reason: "CheckpointStarted",
	})
	second := first.DeepCopy()
	second.UID = "replacement"
	successor := makeWorkOrder("successor", "node-a", "successor")
	successor.Spec.Source.PodRef = first.Spec.Source.PodRef
	h := newGroupHarness(t)
	h.config.NodeName = first.Spec.Source.NodeName
	h.apply(successor)
	h.captureEnqueues = &queueAdds[string]{}
	h.step()
	h.observedContent(successor, func(*snapshotv1alpha1.PodSnapshotContent) bool { return true })
	initial := h.captureEnqueues.count(successor.Name)
	key := captureContainerKey(pod.UID, "main")
	h.controller.capturingContainers.Store(key, endingSourceClaim(first.UID))
	h.controller.memberCapture.enqueueDeleted(first)
	h.controller.memberCapture.enqueueDeleted(second)

	t.Log("Retire both records and release the first UID's claim")
	h.capture(first.Name)
	_, held := h.controller.capturingContainers.Load(key)
	assert.False(t, held)
	assert.False(t, h.controller.memberCapture.hasWork(first.Name, nil))
	assert.Greater(t, h.captureEnqueues.count(successor.Name), initial)
}
