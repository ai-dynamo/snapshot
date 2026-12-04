// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"sync"
	"sync/atomic"

	"testing"
	"testing/synctest"
	"time"

	"github.com/go-logr/logr/testr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/cache"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/ai-dynamo/snapshot/agent/internal/executor"
	"github.com/ai-dynamo/snapshot/agent/internal/group"
	"github.com/ai-dynamo/snapshot/agent/internal/nsmount"
	"github.com/ai-dynamo/snapshot/agent/internal/pagebroker"
	snapshottypes "github.com/ai-dynamo/snapshot/agent/internal/types"
	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/ai-dynamo/snapshot/coordinator"
	"github.com/ai-dynamo/snapshot/coordinator/coordinatortest"
	"github.com/ai-dynamo/snapshot/coordinator/server"
	"github.com/ai-dynamo/snapshot/coordinator/session"
)

const captureGroupUID = types.UID("capture-group-uid")

// captureGroup is a PodGroupSnapshot of two members, leader and worker, each
// with its PodSnapshot, its content on node-a and its source Pod.
type captureGroup struct {
	group        *snapshotv1alpha1.PodGroupSnapshot
	groupContent *snapshotv1alpha1.PodGroupSnapshotContent
	snaps        []*snapshotv1alpha1.PodSnapshot
	contents     []*snapshotv1alpha1.PodSnapshotContent
	pods         []*corev1.Pod
}

var captureMemberIDs = []string{"leader", "worker"}

func newCaptureGroup() *captureGroup {
	g := &captureGroup{group: &snapshotv1alpha1.PodGroupSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "pair", Namespace: "inference", UID: captureGroupUID,
			CreationTimestamp: metav1.Now()},
		Spec: snapshotv1alpha1.PodGroupSnapshotSpec{DeadlineSeconds: 600},
	}}
	g.groupContent = &snapshotv1alpha1.PodGroupSnapshotContent{
		ObjectMeta: metav1.ObjectMeta{Name: "group-content", UID: "group-content-uid"},
	}
	groupContentRef := snapshotv1alpha1.ObjectIdentity{Name: g.groupContent.Name, UID: g.groupContent.UID}
	g.group.Status.BoundGroupContentRef = &groupContentRef
	for rank, id := range captureMemberIDs {
		g.groupContent.Spec.Members = append(g.groupContent.Spec.Members, snapshotv1alpha1.PodGroupSnapshotContentMember{ID: id})
		podName := fmt.Sprintf("worker-%d", rank)
		podUID := types.UID(podName + "-uid")
		g.group.Spec.Members = append(g.group.Spec.Members, snapshotv1alpha1.PodGroupSnapshotMember{
			ID: id, Source: snapshotv1alpha1.PodSnapshotSource{PodRef: snapshotv1alpha1.PodReference{Name: podName, UID: podUID, Containers: []string{"main"}}},
		})
		g.group.Status.Members = append(g.group.Status.Members, snapshotv1alpha1.PodGroupSnapshotMemberStatus{
			ID: id, Rank: int32(rank),
			SourcePod: &snapshotv1alpha1.PodGroupMemberSourcePod{
				ObjectIdentity: snapshotv1alpha1.ObjectIdentity{Name: podName, UID: podUID},
				NodeName:       "node-a",
			},
		})
		snap := &snapshotv1alpha1.PodSnapshot{ObjectMeta: metav1.ObjectMeta{
			Name: "pair-" + id, Namespace: "inference", UID: types.UID("pair-" + id + "-uid"),
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(g.group,
				snapshotv1alpha1.GroupVersion.WithKind(snapshotv1alpha1.KindPodGroupSnapshot))},
		}}
		snap.Spec.PodGroup = &snapshotv1alpha1.PodGroupSnapshotMembership{
			ObjectIdentity: groupContentRef,
			MemberID:       id,
		}
		g.group.Status.Members[rank].PodSnapshot = &snapshotv1alpha1.ObjectIdentity{Name: snap.Name, UID: snap.UID}
		g.snaps = append(g.snaps, snap)
		content := makeWorkOrder("content-"+id, "node-a", id)
		content.Spec.PodSnapshotRef = snapshotv1alpha1.PodSnapshotReference{Namespace: "inference", Name: snap.Name, UID: snap.UID}
		content.Spec.Source.PodRef = snapshotv1alpha1.PodReference{Name: podName, UID: podUID, Containers: []string{"main"}}
		content.Spec.PodGroup = snap.Spec.PodGroup.DeepCopy()
		g.contents = append(g.contents, content)
		pod := makeSourcePod()
		pod.Name, pod.UID = podName, podUID
		pod.Status.PodIP = fmt.Sprintf("10.0.0.%d", rank+1)
		pod.Status.ContainerStatuses[0].ContainerID = "containerd://" + podName
		g.pods = append(g.pods, pod)
	}
	return g
}

func (g *captureGroup) objects() []client.Object {
	objs := []client.Object{g.group, g.groupContent}
	for i := range g.snaps {
		objs = append(objs, g.snaps[i], g.contents[i], g.pods[i])
	}
	return objs
}

// groupCaptureController is a controller with pod groups on, whose members
// join srv, and whose dumps checkpointFn runs.
func groupCaptureController(t *testing.T, srv *coordinatortest.Coordinator, g *captureGroup,
	checkpointFn func(context.Context, CheckpointParams) (*pagebroker.PublishedArtifact, error), funcs *interceptor.Funcs,
) *NodeController {
	t.Helper()
	w := makeNodeController(t, &fakeCheckpointer{}, g.objects()...)
	if funcs != nil {
		w.client = interceptor.NewClient(w.client.(client.WithWatch), *funcs)
	}
	w.checkpointFn = checkpointFn
	w.runtime = &fakeRuntime{resolveContainerPID: 7, resolveContainerPIDs: map[string]int{"worker-0": 7, "worker-1": 8}}
	w.log = testr.New(t)
	w.podGroups = &podGroups{
		configFn: func(ctx context.Context, attempt, member string, sessionNode group.SessionNode) (coordinator.Config, error) {
			node, err := sessionNode(ctx)
			if err != nil {
				return coordinator.Config{}, err
			}
			if node != "node-a" {
				return coordinator.Config{}, fmt.Errorf("the session's node is %q", node)
			}
			if srv == nil {
				return coordinator.Config{}, errors.New("no coordinator in this test")
			}
			return srv.Config(types.UID(attempt), member), nil
		},
		joinFn: group.Join,
	}
	return w
}

// ensureSession starts a coordinator holding the session of an attempt of the
// members, in rank order.
func ensureSession(t *testing.T, uid types.UID, members []string, modify ...func(*server.Config)) *coordinatortest.Coordinator {
	t.Helper()
	srv := coordinatortest.Start(t, modify...)
	spec := server.Spec{UID: uid, Deadline: time.Now().Add(time.Hour)}
	for rank, id := range members {
		spec.Members = append(spec.Members, session.Member{ID: id, Rank: rank})
	}
	require.NoError(t, srv.Ensure(within(t), spec))
	return srv
}

// refuseTwoMemberSession leaves room for one member and the shared library
// bucket. A two-member session exceeds the total budget.
func refuseTwoMemberSession(cfg *server.Config) {
	cfg.MemberBytes = 32 << 20
	cfg.MaxBytes = 64 << 20
}

func within(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// memberCheckpoint stands in for the executor's part in a group capture, as
// executor.Checkpoint plays it: admission, the admitted barrier, the commit
// callback, then the first irreversible step and the net-freeze barrier. A
// member that fails ends the attempt, as the executor does. refuse makes a
// member refuse at admission, panicsBeforeStart makes it panic before it
// starts, and panics makes it panic once it started.
type memberCheckpoint struct {
	w                 func() *NodeController
	refuse            map[string]bool
	panicsBeforeStart map[string]bool
	panics            map[string]bool
	mu                sync.Mutex
	timeline          []string
}

func (m *memberCheckpoint) record(step string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.timeline = append(m.timeline, step)
}

func (m *memberCheckpoint) steps() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.timeline...)
}

func (m *memberCheckpoint) fn(ctx context.Context, params CheckpointParams) (_ *pagebroker.PublishedArtifact, retErr error) {
	g := params.Group
	if g == nil {
		return nil, errors.New("a member's capture needs its group")
	}
	defer func() {
		if retErr != nil {
			_ = g.Fail(context.WithoutCancel(ctx))
		}
	}()
	id := g.ID()
	if m.refuse[id] {
		return nil, errors.New("the source is not safe to checkpoint")
	}
	if m.panicsBeforeStart[id] {
		panic("the capture panicked before the member started")
	}
	if err := g.Admit(ctx, group.Admission{PodIP: netip.MustParseAddr(params.Pod.Status.PodIP)}); err != nil {
		return nil, err
	}
	if err := g.Barrier(ctx, group.Admitted); err != nil {
		return nil, err
	}
	started, err := m.started(ctx, params.ContentUID)
	if err != nil {
		return nil, err
	}
	m.record(fmt.Sprintf("%s admitted, started recorded: %t", id, started))
	if err := params.RecordMemberStarted(ctx); err != nil {
		return nil, err
	}
	started, err = m.started(ctx, params.ContentUID)
	if err != nil {
		return nil, err
	}
	m.record(fmt.Sprintf("%s committed, started recorded: %t", id, started))
	if m.panics[id] {
		panic("the capture panicked after the member started")
	}
	if err := g.Barrier(ctx, group.NetFreeze); err != nil {
		return nil, fmt.Errorf("barrier: %w", err)
	}
	m.record(id + " dumped")
	return nil, nil
}

// started reports whether the content with uid records that its member
// started, as the API server has it.
func (m *memberCheckpoint) started(ctx context.Context, uid string) (bool, error) {
	list := &snapshotv1alpha1.PodSnapshotContentList{}
	if err := m.w().client.List(ctx, list); err != nil {
		return false, err
	}
	for i := range list.Items {
		if string(list.Items[i].UID) == uid {
			return contentStarted(&list.Items[i]), nil
		}
	}
	return false, nil
}

// captureBoth reconciles both members' contents at once, as the queue's
// per-key goroutines do, and waits for both to return.
func captureBoth(t *testing.T, w *NodeController, g *captureGroup) {
	t.Helper()
	var wg sync.WaitGroup
	for _, content := range g.contents {
		wg.Go(func() {
			assert.NoError(t, w.reconcileCapture(within(t), content.Name))
		})
	}
	wg.Wait()
}

func waitForLeaving(t *testing.T, w *NodeController) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		w.podGroups.leaving.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("the members did not leave their attempt")
	}
}

func condition(content *snapshotv1alpha1.PodSnapshotContent, conditionType string) *metav1.Condition {
	return meta.FindStatusCondition(content.Status.Conditions, conditionType)
}

func TestGroupCheckpointOfTwoMembersThroughTheirSession(t *testing.T) {
	g := newCaptureGroup()
	srv := ensureSession(t, captureGroupUID, captureMemberIDs)
	var w *NodeController
	executor := &memberCheckpoint{w: func() *NodeController { return w }}
	w = groupCaptureController(t, srv, g, executor.fn, nil)

	captureBoth(t, w, g)
	waitForLeaving(t, w)

	for i, content := range g.contents {
		got := getContent(t, w, content.Name)
		require.NotNil(t, condition(got, snapshotv1alpha1.PodSnapshotConditionReady), "member %s", captureMemberIDs[i])
		assert.Equal(t, metav1.ConditionTrue, condition(got, snapshotv1alpha1.PodSnapshotConditionReady).Status)
		started := condition(got, snapshotv1alpha1.PodSnapshotConditionStarted)
		require.NotNil(t, started, "the record is kept with Ready")
		assert.Equal(t, metav1.ConditionTrue, started.Status)
		assert.Equal(t, g.pods[i].Status.ContainerStatuses[0].ContainerID, got.Status.StartedContainerID)
	}
	assert.ElementsMatch(t, []string{
		"leader admitted, started recorded: false", "leader committed, started recorded: true", "leader dumped",
		"worker admitted, started recorded: false", "worker committed, started recorded: true", "worker dumped",
	}, executor.steps(), "Started is written between the admitted barrier and the member's next step")

}

func TestGroupCheckpointPassesTheDumpRetryBudget(t *testing.T) {
	g := newCaptureGroup()
	g.contents[0].Spec.CheckpointRetryLimit = ptr.To(int32(3))
	srv := ensureSession(t, captureGroupUID, captureMemberIDs)
	calls := 0
	w := groupCaptureController(t, srv, g, func(_ context.Context, params CheckpointParams) (*pagebroker.PublishedArtifact, error) {
		calls++
		assert.Equal(t, 3, params.DumpRetriesRemaining)
		assert.NotNil(t, params.DumpWorthRepeating)
		assert.NotNil(t, params.OnDumpRepeat)
		return nil, errors.New("dump failed")
	}, nil)
	w.config.Checkpoint.DefaultRetryLimit = ptr.To(2)

	require.NoError(t, w.reconcileCapture(within(t), g.contents[0].Name))
	failed := condition(getContent(t, w, g.contents[0].Name), snapshotv1alpha1.PodSnapshotConditionFailed)
	require.NotNil(t, failed)
	assert.Contains(t, failed.Message, "dump failed")
	assert.Equal(t, 1, calls)
}

func TestGroupCheckpointThatCannotRecordItsStartFailsTheAttempt(t *testing.T) {
	g := newCaptureGroup()
	srv := ensureSession(t, captureGroupUID, captureMemberIDs)
	var w *NodeController
	executor := &memberCheckpoint{w: func() *NodeController { return w }}
	funcs := &interceptor.Funcs{SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
		if content, ok := obj.(*snapshotv1alpha1.PodSnapshotContent); ok && content.Name == "content-worker" && contentStarted(content) {
			return errors.New("the API server is unavailable")
		}
		return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
	}}
	w = groupCaptureController(t, srv, g, executor.fn, funcs)

	stopped := recordContainerStops(w, 0)

	captureBoth(t, w, g)

	worker := getContent(t, w, "content-worker")
	assert.Equal(t, reasonCheckpointFailed, condition(worker, snapshotv1alpha1.PodSnapshotConditionFailed).Reason,
		"the member that could not record its start reports its own reason")
	assert.Nil(t, condition(worker, snapshotv1alpha1.PodSnapshotConditionStarted))
	assert.NotContains(t, getPod(t, w, "inference", "worker-1").Labels, snapshotv1alpha1.CaptureEligibleLabel,
		"a member that never started is left as found")

	leader := getContent(t, w, "content-leader")
	assert.Equal(t, session.ReasonMemberFailed, condition(leader, snapshotv1alpha1.PodSnapshotConditionFailed).Reason,
		"the leader reports the attempt's reason")
	assert.NotContains(t, executor.steps(), "leader dumped")

	// The leader may learn that the attempt failed before its admitted barrier
	// returns, and then never start. Both outcomes are legitimate; only a
	// member that started has its source terminated.
	if condition(leader, snapshotv1alpha1.PodSnapshotConditionStarted) != nil {
		assert.Equal(t, []string{leader.Status.StartedContainerID}, stopped(), "only the member that started has its source terminated")
	} else {
		assert.Empty(t, stopped(), "no member started, so no source is touched")
		assert.NotContains(t, getPod(t, w, "inference", "worker-0").Labels, snapshotv1alpha1.CaptureEligibleLabel,
			"a leader that never started is left as found")
	}
}

func TestGroupCheckpointFailureStopsTheRecordedContainer(t *testing.T) {
	for _, tc := range []struct {
		name             string
		failStops        int
		wantEvent        string
		cancelAfterStart bool
	}{
		{name: "stopped", wantEvent: reasonSourcePodTerminated},
		{name: "stop fails", failStops: wantContainerOperationAttempts, wantEvent: reasonSourcePodTerminationFailed},
		{name: "agent stopping", cancelAfterStart: true, wantEvent: reasonSourcePodTerminated},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(within(t))
			defer cancel()
			g := newCaptureGroup()
			srv := ensureSession(t, captureGroupUID, captureMemberIDs)
			w := groupCaptureController(t, srv, g, func(ctx context.Context, params CheckpointParams) (*pagebroker.PublishedArtifact, error) {
				if err := params.RecordMemberStarted(ctx); err != nil {
					return nil, err
				}
				if tc.cancelAfterStart {
					cancel()
				}
				return nil, errors.New("dump failed")
			}, nil)
			stopped := recordContainerStops(w, tc.failStops)

			err := w.reconcileCapture(ctx, g.contents[0].Name)

			content := getContent(t, w, g.contents[0].Name)
			if tc.cancelAfterStart && err != nil {
				assert.ErrorIs(t, err, context.Canceled)
			} else {
				require.NoError(t, err)
				assert.True(t, isContentFailed(content))
			}
			require.NotEmpty(t, content.Status.StartedContainerID)
			require.Len(t, stopped(), max(1, tc.failStops))
			for _, id := range stopped() {
				assert.Equal(t, content.Status.StartedContainerID, id)
			}

			events := eventsForReason(w.clientset.(*k8sfake.Clientset), tc.wantEvent)
			require.Len(t, events, 1)
			if tc.failStops > 0 {
				assert.Contains(t, events[0].Message, "may still be suspended")
			}
		})
	}
}

// TestGroupCheckpointRetriesAStopWhenReadingTheSourceFails covers both callers
// of the bounded stop. A failed read has the same budget as a failed CRI call.
func TestGroupCheckpointRetriesAStopWhenReadingTheSourceFails(t *testing.T) {
	for _, interrupted := range []bool{false, true} {
		for _, readFailures := range []int{1, wantContainerOperationAttempts} {
			t.Run(fmt.Sprintf("interrupted=%t/readFailures=%d", interrupted, readFailures), func(t *testing.T) {
				g := newCaptureGroup()
				content, pod := g.contents[0], g.pods[0]
				id := pod.Status.ContainerStatuses[0].ContainerID
				var srv *coordinatortest.Coordinator
				if interrupted {
					content.Status.StartedContainerID = id
					meta.SetStatusCondition(&content.Status.Conditions, metav1.Condition{
						Type: snapshotv1alpha1.PodSnapshotConditionStarted, Status: metav1.ConditionTrue,
						Reason: "CheckpointStarted",
					})
				} else {
					srv = ensureSession(t, captureGroupUID, captureMemberIDs)
				}
				stopping := false
				reads := 0
				intercept := &interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch,
					key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if _, ok := obj.(*corev1.Pod); ok && key == client.ObjectKeyFromObject(pod) {
						if stopping {
							reads++
							if reads <= readFailures {
								return errors.New("source Pod read failed")
							}
						}
						if interrupted {
							stopping = true
						}
					}
					return c.Get(ctx, key, obj, opts...)
				}}
				wantReason, wantMessage := reasonCheckpointInterrupted, "already recorded Started"
				if !interrupted {
					wantReason = classifyCaptureFailure(errors.New("dump failed")).reason
					wantMessage = "dump failed"
				}
				w := groupCaptureController(t, srv, g, func(ctx context.Context, params CheckpointParams) (*pagebroker.PublishedArtifact, error) {
					if err := params.RecordMemberStarted(ctx); err != nil {
						return nil, err
					}
					stopping = true
					return nil, errors.New("dump failed")
				}, intercept)
				stopped := recordContainerStops(w, 0)

				require.NoError(t, w.reconcileCapture(within(t), content.Name))

				failed := condition(getContent(t, w, content.Name), snapshotv1alpha1.PodSnapshotConditionFailed)
				require.NotNil(t, failed)
				assert.Equal(t, wantReason, failed.Reason)
				wantEvent := reasonSourcePodTerminated
				if readFailures == wantContainerOperationAttempts {
					assert.Empty(t, stopped())
					assert.Equal(t, wantContainerOperationAttempts, reads)
					wantEvent = reasonSourcePodTerminationFailed
					if interrupted {
						wantMessage = "may still be suspended"
					}
				} else {
					assert.Equal(t, []string{id}, stopped())
					assert.Equal(t, readFailures+1, reads)
				}
				assert.Contains(t, failed.Message, wantMessage)
				assert.Len(t, eventsForReason(w.clientset.(*k8sfake.Clientset), wantEvent), 1)
			})
		}
	}
}

func TestGroupCheckpointThatPanicsAfterItStartedFailsTheMember(t *testing.T) {
	g := newCaptureGroup()
	srv := ensureSession(t, captureGroupUID, captureMemberIDs)
	var w *NodeController
	executor := &memberCheckpoint{w: func() *NodeController { return w }, panics: map[string]bool{"leader": true}}
	w = groupCaptureController(t, srv, g, executor.fn, nil)

	stopped := recordContainerStops(w, 0)

	captureBoth(t, w, g)

	leader := getContent(t, w, "content-leader")
	failed := condition(leader, snapshotv1alpha1.PodSnapshotConditionFailed)
	require.NotNil(t, failed)
	assert.Equal(t, reasonAgentPanic, failed.Reason)
	assert.Contains(t, failed.Message, "panic")
	assert.NotNil(t, condition(leader, snapshotv1alpha1.PodSnapshotConditionStarted))

	worker := getContent(t, w, "content-worker")
	assert.Equal(t, session.ReasonMemberFailed, condition(worker, snapshotv1alpha1.PodSnapshotConditionFailed).Reason,
		"the attempt fails for the peer")
	// The worker may learn that the attempt failed before its admitted
	// barrier returns. Each member that started has its source terminated.
	terminated := []string{leader.Status.StartedContainerID}
	if condition(worker, snapshotv1alpha1.PodSnapshotConditionStarted) != nil {
		terminated = append(terminated, worker.Status.StartedContainerID)
	}
	assert.ElementsMatch(t, terminated, stopped())

}

func TestGroupCheckpointThatPanicsBeforeItStartedLeavesEveryPodAsFound(t *testing.T) {
	g := newCaptureGroup()
	srv := ensureSession(t, captureGroupUID, captureMemberIDs)
	var w *NodeController
	executor := &memberCheckpoint{w: func() *NodeController { return w }, panicsBeforeStart: map[string]bool{"leader": true}}
	w = groupCaptureController(t, srv, g, executor.fn, nil)

	stopped := recordContainerStops(w, 0)

	captureBoth(t, w, g)

	leader := getContent(t, w, "content-leader")
	assert.Equal(t, reasonAgentPanic, condition(leader, snapshotv1alpha1.PodSnapshotConditionFailed).Reason)
	assert.Equal(t, session.ReasonRefused,
		condition(getContent(t, w, "content-worker"), snapshotv1alpha1.PodSnapshotConditionFailed).Reason,
		"the panic fails the attempt before it commits")
	for i, content := range g.contents {
		assert.Nil(t, condition(getContent(t, w, content.Name), snapshotv1alpha1.PodSnapshotConditionStarted))
		assert.NotContains(t, getPod(t, w, "inference", g.pods[i].Name).Labels, snapshotv1alpha1.CaptureEligibleLabel)
	}
	assert.Empty(t, stopped())

}

func TestGroupCheckpointThatPanicsAfterItConcludedKeepsItsOutcome(t *testing.T) {
	g := newCaptureGroup()
	srv := ensureSession(t, captureGroupUID, captureMemberIDs)
	var w *NodeController
	executor := &memberCheckpoint{w: func() *NodeController { return w }}
	var panicking atomic.Bool
	panicking.Store(true)
	funcs := &interceptor.Funcs{SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
		if content, ok := obj.(*snapshotv1alpha1.PodSnapshotContent); ok && content.Name == "content-leader" &&
			isContentReady(content) && panicking.Load() {
			panic("recording Ready panicked")
		}
		return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
	}}
	w = groupCaptureController(t, srv, g, executor.fn, funcs)

	errs := make([]error, len(g.contents))
	var wg sync.WaitGroup
	for i, content := range g.contents {
		wg.Go(func() { errs[i] = w.reconcileCapture(within(t), content.Name) })
	}
	wg.Wait()
	waitForLeaving(t, w)

	require.ErrorContains(t, errs[0], "panic", "the outcome that could not be recorded is tried again")
	require.NoError(t, errs[1])
	leader := getContent(t, w, "content-leader")
	assert.Nil(t, condition(leader, snapshotv1alpha1.PodSnapshotConditionFailed), "a capture that concluded is not failed")

	panicking.Store(false)
	require.NoError(t, w.reconcileCapture(within(t), "content-leader"))
	ready := condition(getContent(t, w, "content-leader"), snapshotv1alpha1.PodSnapshotConditionReady)
	require.NotNil(t, ready, "the outcome held is recorded")
	assert.Equal(t, metav1.ConditionTrue, ready.Status)
	dumps := 0
	for _, step := range executor.steps() {
		if step == "leader dumped" {
			dumps++
		}
	}
	assert.Equal(t, 1, dumps, "the member is checkpointed once")
}

func TestGroupCheckpointRefusedBeforeItCommitsLeavesEveryPodAsFound(t *testing.T) {
	g := newCaptureGroup()
	srv := ensureSession(t, captureGroupUID, captureMemberIDs)
	var w *NodeController
	executor := &memberCheckpoint{w: func() *NodeController { return w }, refuse: map[string]bool{"worker": true}}
	w = groupCaptureController(t, srv, g, executor.fn, nil)

	stopped := recordContainerStops(w, 0)

	captureBoth(t, w, g)

	assert.Equal(t, reasonCheckpointFailed,
		condition(getContent(t, w, "content-worker"), snapshotv1alpha1.PodSnapshotConditionFailed).Reason)
	assert.Equal(t, "Refused",
		condition(getContent(t, w, "content-leader"), snapshotv1alpha1.PodSnapshotConditionFailed).Reason)
	for i, content := range g.contents {
		assert.Nil(t, condition(getContent(t, w, content.Name), snapshotv1alpha1.PodSnapshotConditionStarted))
		assert.NotContains(t, getPod(t, w, "inference", g.pods[i].Name).Labels, snapshotv1alpha1.CaptureEligibleLabel)
	}
	assert.Empty(t, stopped())

}

// TestGroupCheckpointWhenCoordinatorRefusedSession covers admission to a
// session the coordinator ended before the agent connected.
func TestGroupCheckpointWhenCoordinatorRefusedSession(t *testing.T) {
	g := newCaptureGroup()
	srv := ensureSession(t, captureGroupUID, captureMemberIDs, refuseTwoMemberSession)
	executor := &memberCheckpoint{}
	w := groupCaptureController(t, srv, g, executor.fn, nil)
	executor.w = func() *NodeController { return w }

	require.NoError(t, w.reconcileCapture(within(t), g.contents[0].Name))
	waitForLeaving(t, w)

	got := getContent(t, w, g.contents[0].Name)
	failed := condition(got, snapshotv1alpha1.PodSnapshotConditionFailed)
	require.NotNil(t, failed)
	assert.Equal(t, metav1.ConditionTrue, failed.Status)
	assert.Equal(t, session.ReasonRefused, failed.Reason)
	assert.Contains(t, failed.Message, "publish the admission")
	assert.Nil(t, condition(got, snapshotv1alpha1.PodSnapshotConditionStarted))

}

func TestGroupCheckpointWhenTheStartWriteConflicts(t *testing.T) {
	for _, recorded := range []bool{false, true} {
		name := "unrelated status update"
		if recorded {
			name = "another start is recorded on the final reread"
		}
		t.Run(name, func(t *testing.T) {
			g := newCaptureGroup()
			g.group.Spec.Members = g.group.Spec.Members[:1]
			g.group.Status.Members = g.group.Status.Members[:1]
			g.groupContent.Spec.Members = g.groupContent.Spec.Members[:1]
			srv := ensureSession(t, captureGroupUID, captureMemberIDs[:1])
			var w *NodeController
			executor := &memberCheckpoint{w: func() *NodeController { return w }}
			const earlierID = "containerd://earlier"
			g.pods[0].Status.ContainerStatuses[0].LastTerminationState.Terminated =
				&corev1.ContainerStateTerminated{ContainerID: earlierID}
			var writes []string
			conflicts := 1
			if recorded {
				conflicts = readyStatusConflictLimit
			}
			funcs := &interceptor.Funcs{SubResourcePatch: func(ctx context.Context, c client.Client, subResource string,
				obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
				content := obj.(*snapshotv1alpha1.PodSnapshotContent)
				if subResource == "status" && contentStarted(content) && !isContentTerminal(content) {
					writes = append(writes, content.Status.StartedContainerID)
					if len(writes) <= conflicts {
						if len(writes) == conflicts {
							live := &snapshotv1alpha1.PodSnapshotContent{}
							if err := c.Get(ctx, client.ObjectKeyFromObject(content), live); err != nil {
								return err
							}
							if recorded {
								live.Status.StartedContainerID = earlierID
								live.Status.Conditions = content.Status.Conditions
							} else {
								meta.SetStatusCondition(&live.Status.Conditions, metav1.Condition{
									Type: "External", Status: metav1.ConditionTrue, Reason: "OtherStatusUpdated",
								})
							}
							if err := c.Status().Update(ctx, live); err != nil {
								return err
							}
						}
						return apierrors.NewConflict(schema.GroupResource{Group: snapshotv1alpha1.GroupVersion.Group,
							Resource: "podsnapshotcontents"}, content.Name, errors.New("status changed"))
					}
				}
				return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
			}}
			w = groupCaptureController(t, srv, g, executor.fn, funcs)
			var stopped []string
			w.runtime.(*fakeRuntime).terminateContainerFn = func(_ context.Context, id string) error {
				stopped = append(stopped, id)
				return nil
			}
			require.NoError(t, w.reconcileCapture(within(t), g.contents[0].Name))
			waitForLeaving(t, w)

			got := getContent(t, w, g.contents[0].Name)
			id := g.pods[0].Status.ContainerStatuses[0].ContainerID
			if recorded {
				assert.Len(t, writes, conflicts)
				for _, written := range writes {
					assert.Equal(t, id, written)
				}
				assert.NotContains(t, executor.steps(), "leader dumped")
				assert.Equal(t, earlierID, got.Status.StartedContainerID)
				assert.Equal(t, []string{earlierID}, stopped)
				failed := condition(got, snapshotv1alpha1.PodSnapshotConditionFailed)
				require.NotNil(t, failed)
				assert.Equal(t, reasonCheckpointInterrupted, failed.Reason)
			} else {
				assert.Equal(t, []string{id, id}, writes)
				assert.Equal(t, id, got.Status.StartedContainerID)
				assert.NotNil(t, condition(got, "External"))
				assert.True(t, isContentReady(got))
				assert.Empty(t, stopped)
			}
		})
	}
}

func TestGroupCheckpointAfterARestart(t *testing.T) {
	for _, tc := range []struct {
		name         string
		recorded     string
		replacement  bool
		lastID       string
		errorsBefore int
		wantAttempts int
		wantEvent    string
	}{
		{name: "the recorded container still runs", recorded: "containerd://worker-0", wantAttempts: 1, wantEvent: reasonSourcePodTerminated},
		{name: "the recorded ID is the target's last termination", recorded: "containerd://worker-0", replacement: true,
			lastID: "containerd://worker-0", wantAttempts: 1, wantEvent: reasonSourcePodTerminated},
		{name: "the recorded ID cannot be verified", recorded: "containerd://worker-0", replacement: true},
		{name: "CRI error then success", recorded: "containerd://worker-0", errorsBefore: 1, wantAttempts: 2, wantEvent: reasonSourcePodTerminated},
		{name: "CRI errors exhaust retries", recorded: "containerd://worker-0",
			errorsBefore: wantContainerOperationAttempts, wantAttempts: wantContainerOperationAttempts, wantEvent: reasonSourcePodTerminationFailed},
		{name: "no recorded ID"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g := newCaptureGroup()
				content := g.contents[0]
				content.Status.StartedContainerID = tc.recorded
				now := metav1.Now()
				meta.SetStatusCondition(&content.Status.Conditions, metav1.Condition{
					Type: snapshotv1alpha1.PodSnapshotConditionStarted, Status: metav1.ConditionTrue,
					Reason: "CheckpointStarted", LastTransitionTime: now,
				})
				if tc.lastID != "" {
					g.pods[0].Status.ContainerStatuses[0].LastTerminationState.Terminated =
						&corev1.ContainerStateTerminated{ContainerID: tc.lastID}
				}
				if tc.replacement {
					g.pods[0].Status.ContainerStatuses[0].ContainerID = "containerd://replacement"
					g.pods[0].Status.ContainerStatuses[0].State.Running = &corev1.ContainerStateRunning{
						StartedAt: metav1.NewTime(now.Add(-time.Minute)),
					}
				}
				fc := &fakeCheckpointer{}
				w := groupCaptureController(t, nil, g, fc.fn, nil)
				var stopped []string
				w.runtime.(*fakeRuntime).terminateContainerFn = func(_ context.Context, id string) error {
					stopped = append(stopped, id)
					if len(stopped) <= tc.errorsBefore {
						return errors.New("CRI temporarily unavailable")
					}
					return nil
				}

				require.NoError(t, w.reconcileCapture(within(t), content.Name))

				assert.False(t, fc.wasCalled())

				assert.Len(t, stopped, tc.wantAttempts)
				for _, got := range stopped {
					assert.Equal(t, tc.recorded, got)
				}
				failed := condition(getContent(t, w, content.Name), snapshotv1alpha1.PodSnapshotConditionFailed)
				require.NotNil(t, failed)
				assert.Equal(t, reasonCheckpointInterrupted, failed.Reason)
				if tc.wantEvent != "" {
					assert.Len(t, eventsForReason(w.clientset.(*k8sfake.Clientset), tc.wantEvent), 1)
				}
				if tc.wantEvent == reasonSourcePodTerminationFailed {
					assert.Contains(t, failed.Message, "may still be suspended")
				}
			})
		})
	}

	t.Run("a member without the record joins the attempt", func(t *testing.T) {
		g := newCaptureGroup()
		fc := &fakeCheckpointer{}
		w := groupCaptureController(t, nil, g, fc.fn, nil)
		joined := false
		w.podGroups.joinFn = func(context.Context, coordinator.Config) (*group.Member, error) {
			joined = true
			return nil, errors.New("the coordinator refused the connection")
		}
		w.podGroups.configFn = func(context.Context, string, string, group.SessionNode) (coordinator.Config, error) {
			return coordinator.Config{}, nil
		}

		require.NoError(t, w.reconcileCapture(within(t), "content-leader"))
		assert.True(t, joined)
		assert.Equal(t, reasonCoordinatorUnreachable,
			condition(getContent(t, w, "content-leader"), snapshotv1alpha1.PodSnapshotConditionFailed).Reason)
	})

	t.Run("an outcome this agent holds is recorded again", func(t *testing.T) {
		g := newCaptureGroup()
		fc := &fakeCheckpointer{}
		w := groupCaptureController(t, nil, g, fc.fn, nil)
		w.podGroups.captureOutcomes.Store("content-leader", &captureOutcome{
			uid: g.contents[0].UID, reason: session.ReasonMemberFailed, cause: errors.New("a peer failed")})

		require.NoError(t, w.reconcileCapture(within(t), "content-leader"))
		assert.False(t, fc.wasCalled())
		assert.Equal(t, session.ReasonMemberFailed,
			condition(getContent(t, w, "content-leader"), snapshotv1alpha1.PodSnapshotConditionFailed).Reason)
	})
}

func TestStartedGroupCaptureRecoversWithoutMembership(t *testing.T) {
	for _, tc := range []struct {
		name       string
		disabled   bool
		artifact   bool
		patchFails bool
	}{
		{name: "the member snapshot is gone"},
		{name: "pod groups are off", disabled: true},
		{name: "the failure report is retried", disabled: true, patchFails: true},
		{name: "a committed artifact wins", artifact: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newCaptureGroup()
			content := g.contents[0]
			recordedID := g.pods[0].Status.ContainerStatuses[0].ContainerID
			content.Status.StartedContainerID = recordedID
			meta.SetStatusCondition(&content.Status.Conditions, metav1.Condition{
				Type: snapshotv1alpha1.PodSnapshotConditionStarted, Status: metav1.ConditionTrue, Reason: "CheckpointStarted",
			})
			failPatch := tc.patchFails
			fc := &fakeCheckpointer{}
			w := groupCaptureController(t, nil, g, fc.fn, &interceptor.Funcs{
				SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch,
					opts ...client.SubResourcePatchOption,
				) error {
					if failPatch {
						failPatch = false
						return errors.New("status write failed")
					}
					return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
				},
			})
			require.NoError(t, w.client.Delete(t.Context(), g.snaps[0]))
			if tc.disabled {
				w.podGroups = nil
			}
			var stopped []string
			w.runtime.(*fakeRuntime).terminateContainerFn = func(_ context.Context, id string) error {
				stopped = append(stopped, id)
				return nil
			}
			if tc.artifact {
				dir, err := nsmount.ResolveArtifactPath(w.config.Storage.BasePath, string(content.UID), "main")
				require.NoError(t, err)
				require.NoError(t, os.MkdirAll(dir, 0o750))
				require.NoError(t, snapshottypes.WriteManifest(dir, &snapshottypes.CheckpointManifest{
					Artifact: snapshottypes.ArtifactManifest{ContentUID: string(content.UID), ContainerName: "main"},
				}))
			}
			if tc.patchFails {
				require.ErrorContains(t, w.reconcileCapture(t.Context(), content.Name), "status write failed")
				assert.Equal(t, []string{recordedID}, stopped)
				assert.False(t, isContentTerminal(getContent(t, w, content.Name)))
			}

			require.NoError(t, w.reconcileCapture(t.Context(), content.Name))
			got := getContent(t, w, content.Name)
			assert.False(t, fc.wasCalled())

			if tc.artifact {
				assert.True(t, isContentReady(got))
				assert.Empty(t, stopped)
				return
			}
			failed := condition(got, snapshotv1alpha1.PodSnapshotConditionFailed)
			require.NotNil(t, failed)
			assert.Equal(t, reasonCheckpointInterrupted, failed.Reason)
			expectedStops := []string{recordedID}
			if tc.patchFails {
				expectedStops = append(expectedStops, recordedID)
			}
			assert.Equal(t, expectedStops, stopped)
		})
	}
}

func TestGroupCheckpointThatFailsBeforeItJoins(t *testing.T) {
	for name, tc := range map[string]struct {
		// modify sets up the failure, before the controller reads the group.
		modify func(*captureGroup)
		// fail sets it up on the controller.
		fail func(*NodeController)
		want string
	}{
		"the group deadline while waiting for readiness": {
			modify: func(g *captureGroup) {
				g.group.CreationTimestamp = metav1.NewTime(time.Now().Add(-time.Minute))
				g.group.Spec.DeadlineSeconds = 1
				g.pods[0].Status.ContainerStatuses[0].Ready = false
				g.pods[0].Labels[snapshotv1alpha1.CaptureEligibleLabel] = "true"
			},
			want: session.ReasonDeadlineExceeded,
		},
		"a misconfigured launcher after the source was labeled": {
			modify: func(g *captureGroup) {
				g.pods[0].Annotations = map[string]string{podcontract.CuInterposeAnnotation: "enabled"}
				g.pods[0].Spec.Containers = []corev1.Container{{Name: "main", Command: []string{"worker"}}}
				g.pods[0].Status.ContainerStatuses[0].Ready = false
				g.pods[0].Labels[snapshotv1alpha1.CaptureEligibleLabel] = "true"
			},
			want: "CuInterposeMisconfigured",
		},
		"a readiness probe that can never run": {
			modify: func(g *captureGroup) {
				g.contents[0].Spec.Containers = []snapshotv1alpha1.ContainerSnapshotConfig{{Name: "main",
					CheckpointReadinessProbe: &snapshotv1alpha1.CheckpointReadinessProbe{PeriodSeconds: 1, TimeoutSeconds: 1, SuccessThreshold: 1}}}
			},
			want: reasonInvalidCheckpointReadinessProbe,
		},
		"a container without an ID": {
			modify: func(g *captureGroup) { g.pods[0].Status.ContainerStatuses[0].ContainerID = "" },
			want:   "ContainerNotResolved",
		},
		"a container that cannot be resolved": {
			fail: func(w *NodeController) { w.runtime = &fakeRuntime{} },
			want: "ContainerNotResolved",
		},
		"an image too large for staging": {
			fail: func(w *NodeController) {
				w.config.PageBroker.StagingPath = "/staging"
				w.stagingCapacityFn = func(string) (int64, error) { return 1 << 30, nil }
				w.minimumImageSizeFn = func(string, []int) (int64, error) { return 4 << 30, nil }
			},
			want: reasonImageTooLarge,
		},
		"a checkpoint container that failed after an earlier reconcile labeled the source": {
			modify: func(g *captureGroup) {
				g.pods[0].Labels[snapshotv1alpha1.CaptureEligibleLabel] = "true"
				g.pods[0].Status.ContainerStatuses[0].State = corev1.ContainerState{
					Terminated: &corev1.ContainerStateTerminated{ExitCode: 1}}
			},
			want: "CheckpointContainerFailed",
		},
		"a panic": {
			fail: func(w *NodeController) {
				w.config.PageBroker.StagingPath = "/staging"
				w.stagingCapacityFn = func(string) (int64, error) { panic("staging could not be measured") }
			},
			want: reasonAgentPanic,
		},
	} {
		t.Run(name, func(t *testing.T) {
			g := newCaptureGroup()
			if tc.modify != nil {
				tc.modify(g)
			}
			fc := &fakeCheckpointer{}
			w := groupCaptureController(t, nil, g, fc.fn, nil)
			if tc.fail != nil {
				tc.fail(w)
			}
			joined := false
			w.podGroups.configFn = func(context.Context, string, string, group.SessionNode) (coordinator.Config, error) {
				joined = true
				return coordinator.Config{}, errors.New("the member started coordinator discovery")
			}

			w.processCaptureQueueItem(within(t), "content-leader")

			failed := condition(getContent(t, w, "content-leader"), snapshotv1alpha1.PodSnapshotConditionFailed)
			require.NotNil(t, failed, "the member reports its own failure")
			assert.Equal(t, tc.want, failed.Reason)
			assert.False(t, joined, "a member that fails before it joins does not join to fail the attempt")
			assert.False(t, fc.wasCalled())
			assert.NotContains(t, getPod(t, w, "inference", "worker-0").Labels, snapshotv1alpha1.CaptureEligibleLabel,
				"the source is left as found")

		})
	}
}

func TestGroupCheckpointWhoseContainerFailedLeavesTheOtherContainersRunning(t *testing.T) {
	g := newCaptureGroup()
	source := g.pods[0]
	source.Labels[snapshotv1alpha1.CaptureEligibleLabel] = "true"
	source.Status.ContainerStatuses[0].State = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1}}
	source.Status.ContainerStatuses = append(source.Status.ContainerStatuses, corev1.ContainerStatus{
		Name: "sidecar", ContainerID: "containerd://sidecar", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
	})
	fc := &fakeCheckpointer{}
	w := groupCaptureController(t, nil, g, fc.fn, nil)
	stopped := recordContainerStops(w, 0)
	joined := false
	w.podGroups.configFn = func(context.Context, string, string, group.SessionNode) (coordinator.Config, error) {
		joined = true
		return coordinator.Config{}, errors.New("the member started coordinator discovery")
	}

	w.processCaptureQueueItem(within(t), "content-leader")

	assert.Equal(t, "CheckpointContainerFailed",
		condition(getContent(t, w, "content-leader"), snapshotv1alpha1.PodSnapshotConditionFailed).Reason)
	assert.Empty(t, stopped(), "Snapshot leaves the group source and its siblings to the workload owner")

	assert.NotContains(t, getPod(t, w, "inference", "worker-0").Labels, snapshotv1alpha1.CaptureEligibleLabel,
		"the source is left as found")
	assert.False(t, joined, "a member that fails before it joins does not join to fail the attempt")
	assert.False(t, fc.wasCalled())
}

func TestGroupCheckpointThatCannotJoin(t *testing.T) {
	for name, tc := range map[string]struct {
		deadlineSeconds int64
		want            string
	}{
		"before the deadline": {deadlineSeconds: 600, want: reasonCoordinatorUnreachable},
		"after the deadline":  {deadlineSeconds: 1, want: session.ReasonDeadlineExceeded},
	} {
		t.Run(name, func(t *testing.T) {
			g := newCaptureGroup()
			g.group.Spec.DeadlineSeconds = tc.deadlineSeconds
			g.group.CreationTimestamp = metav1.NewTime(time.Now().Add(-time.Minute))
			fc := &fakeCheckpointer{}
			w := groupCaptureController(t, nil, g, fc.fn, nil)

			require.NoError(t, w.reconcileCapture(within(t), "content-leader"))
			assert.False(t, fc.wasCalled())
			assert.Equal(t, tc.want, condition(getContent(t, w, "content-leader"), snapshotv1alpha1.PodSnapshotConditionFailed).Reason)
			assert.NotContains(t, getPod(t, w, "inference", "worker-0").Labels, snapshotv1alpha1.CaptureEligibleLabel)

		})
	}
}

func TestGroupCheckpointIsBoundByTheGroupsDeadlineOnly(t *testing.T) {
	g := newCaptureGroup()
	srv := ensureSession(t, captureGroupUID, captureMemberIDs)
	var deadline time.Time
	w := groupCaptureController(t, srv, g, func(ctx context.Context, _ CheckpointParams) (*pagebroker.PublishedArtifact, error) {
		deadline, _ = ctx.Deadline()
		return nil, errors.New("stop once the deadline is read")
	}, nil)
	timeout := 60
	w.config.Checkpoint.TimeoutSeconds = &timeout
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	require.NoError(t, w.reconcileCapture(ctx, "content-leader"))
	assert.WithinDuration(t, g.group.CreationTimestamp.Add(600*time.Second), deadline, time.Second,
		"checkpoint.timeoutSeconds does not bound a member, so it fails as the group does")
}

func TestCaptureMemberOf(t *testing.T) {
	t.Run("a registered member", func(t *testing.T) {
		g := newCaptureGroup()
		w := groupCaptureController(t, nil, g, nil, nil)
		member, err := w.captureMemberOf(within(t), g.contents[1])
		require.NoError(t, err)
		require.NotNil(t, member)
		assert.True(t, member.pinned)
		assert.Equal(t, captureGroupUID, member.attempt)
		assert.Equal(t, "worker", member.id)
		assert.Equal(t, client.ObjectKey{Namespace: "inference", Name: "pair"}, member.group)
		assert.WithinDuration(t, g.group.CreationTimestamp.Add(600*time.Second), member.deadline, time.Second)
		node, err := w.captureSessionNode(member)(within(t))
		require.NoError(t, err)
		assert.Equal(t, "node-a", node)
	})

	t.Run("standalone recognition makes no API read", func(t *testing.T) {
		g := newCaptureGroup()
		g.contents[0].Spec.PodGroup = nil
		var reads int
		w := groupCaptureController(t, nil, g, nil, &interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				reads++
				return c.Get(ctx, key, obj, opts...)
			},
		})
		member, err := w.captureMemberOf(within(t), g.contents[0])
		require.NoError(t, err)
		assert.Nil(t, member)
		assert.Zero(t, reads)
	})

	t.Run("rank zero has no recorded source", func(t *testing.T) {
		g := newCaptureGroup()
		g.group.Status.Members[0].SourcePod = nil
		w := groupCaptureController(t, nil, g, nil, nil)
		member, err := w.captureMemberOf(within(t), g.contents[1])
		require.NoError(t, err)
		require.NotNil(t, member)
		node, err := w.captureSessionNode(member)(within(t))
		require.NoError(t, err)
		assert.Empty(t, node)
	})

	for name, tc := range map[string]struct {
		modify func(*captureGroup)
		off    bool
		want   string
	}{
		"replaced group content":              {modify: func(g *captureGroup) { g.groupContent.UID = "replacement" }, want: "has UID replacement"},
		"bound to another group content UID":  {modify: func(g *captureGroup) { g.group.Status.BoundGroupContentRef.UID = "replacement" }, want: "is not bound"},
		"recorded another source UID":         {modify: func(g *captureGroup) { g.group.Status.Members[0].SourcePod.UID = "replacement" }, want: "recorded source Pod"},
		"unowned child":                       {modify: func(g *captureGroup) { g.snaps[0].OwnerReferences = nil }, want: "has no PodGroupSnapshot controller"},
		"pod groups off":                      {off: true, want: "pod groups are off"},
		"missing group":                       {modify: func(g *captureGroup) { g.group.Name = "elsewhere" }, want: "is gone"},
		"replaced group":                      {modify: func(g *captureGroup) { g.group.UID = "replacement" }, want: "has UID replacement"},
		"unknown member":                      {modify: func(g *captureGroup) { g.contents[0].Spec.PodGroup.MemberID = "stranger" }, want: "no member"},
		"another source Pod":                  {modify: func(g *captureGroup) { g.group.Spec.Members[0].Source.PodRef.Name = "elsewhere" }, want: "source Pod"},
		"another source UID":                  {modify: func(g *captureGroup) { g.contents[0].Spec.Source.PodRef.UID = "replacement" }, want: "source Pod"},
		"another pinned snapshot":             {modify: func(g *captureGroup) { g.group.Status.Members[0].PodSnapshot.Name = "elsewhere" }, want: "pins PodSnapshot"},
		"same snapshot name with another UID": {modify: func(g *captureGroup) { g.group.Status.Members[0].PodSnapshot.UID = "replacement" }, want: "pins PodSnapshot"},
		"missing snapshot UID":                {modify: func(g *captureGroup) { g.contents[0].Spec.PodSnapshotRef.UID = "" }, want: "no PodSnapshot UID"},
	} {
		t.Run(name, func(t *testing.T) {
			g := newCaptureGroup()
			if tc.modify != nil {
				tc.modify(g)
			}
			fc := &fakeCheckpointer{}
			w := groupCaptureController(t, nil, g, fc.fn, nil)
			if tc.off {
				w.podGroups = nil
			}
			_, err := w.captureMemberOf(within(t), g.contents[0])
			require.ErrorContains(t, err, tc.want)
			require.ErrorAs(t, err, new(*invalidMemberError))
			require.NoError(t, w.reconcileCapture(within(t), "content-leader"))
			assert.False(t, fc.wasCalled())
			assert.Equal(t, reasonInvalidPodGroupMember,
				condition(getContent(t, w, "content-leader"), snapshotv1alpha1.PodSnapshotConditionFailed).Reason)
		})
	}
}

func TestCaptureWaitsForItsPinWithoutAnotherObjectEvent(t *testing.T) {
	g := newCaptureGroup()
	pin := g.group.Status.Members[0].PodSnapshot
	g.group.Status.Members[0].PodSnapshot = nil
	g.pods[0].Status.ContainerStatuses[0].Ready = false
	w := groupCaptureController(t, nil, g, nil, nil)
	var delays []time.Duration
	w.requeueCaptureFn = func(name string, after time.Duration) {
		delays = append(delays, after)
		w.captureQueue.Add(name)
	}
	require.NoError(t, w.reconcileCapture(within(t), "content-leader"))
	require.Equal(t, []time.Duration{captureMemberRetryInterval}, delays)
	assert.NotContains(t, getPod(t, w, "inference", "worker-0").Labels, snapshotv1alpha1.CaptureEligibleLabel)

	stored := &snapshotv1alpha1.PodGroupSnapshot{}
	require.NoError(t, w.client.Get(t.Context(), client.ObjectKeyFromObject(g.group), stored))
	stored.Status.Members[0].PodSnapshot = pin
	require.NoError(t, w.client.Update(t.Context(), stored))

	require.Eventually(t, func() bool { return w.captureQueue.Len() > 0 }, time.Second, time.Millisecond)
	name, shutdown := w.captureQueue.Get()
	require.False(t, shutdown)
	require.Equal(t, "content-leader", name)
	require.NoError(t, w.reconcileCapture(within(t), name))
	w.captureQueue.Done(name)
	assert.Equal(t, "true", getPod(t, w, "inference", "worker-0").Labels[snapshotv1alpha1.CaptureEligibleLabel],
		"the scheduled retry advances to readiness without a Pod or content event")
}

func TestCapturePinWaitIsBoundByDeadline(t *testing.T) {
	for _, remaining := range []time.Duration{250 * time.Millisecond, 0} {
		t.Run(remaining.String(), func(t *testing.T) {
			g := newCaptureGroup()
			g.group.CreationTimestamp = metav1.NewTime(time.Now().Truncate(time.Second))
			g.group.Status.Members[0].PodSnapshot = nil
			w := groupCaptureController(t, nil, g, nil, nil)
			deadline := g.group.CreationTimestamp.Add(time.Duration(g.group.Spec.DeadlineSeconds) * time.Second)
			w.nowFn = func() time.Time { return deadline.Add(-remaining) }
			var delays []time.Duration
			w.requeueCaptureFn = func(_ string, after time.Duration) { delays = append(delays, after) }
			require.NoError(t, w.reconcileCapture(within(t), "content-leader"))
			assert.NotContains(t, getPod(t, w, "inference", "worker-0").Labels, snapshotv1alpha1.CaptureEligibleLabel)
			if remaining > 0 {
				assert.Equal(t, []time.Duration{remaining}, delays)
			} else {
				assert.Empty(t, delays)
				assert.Equal(t, session.ReasonDeadlineExceeded,
					condition(getContent(t, w, "content-leader"), snapshotv1alpha1.PodSnapshotConditionFailed).Reason)
			}
		})
	}
}

func TestAttemptEndReason(t *testing.T) {
	deadline := time.Now()
	ended := fmt.Errorf("barrier net-freeze: %w", &session.AbortError{Reason: session.ReasonMemberFailed})
	assert.Equal(t, session.ReasonMemberFailed, attemptEndReason(ended, deadline, deadline.Add(-time.Minute)),
		"a member that failed because the attempt ended reports the attempt's reason")
	assert.Equal(t, session.ReasonCoordinatorLost, attemptEndReason(session.ErrCoordinatorLost, deadline, deadline.Add(-time.Minute)))
	assert.Empty(t, attemptEndReason(errors.New("CRIU failed"), deadline, deadline.Add(-time.Minute)),
		"a member that failed on its own reports its own reason")
	assert.Equal(t, session.ReasonDeadlineExceeded, attemptEndReason(context.DeadlineExceeded, deadline, deadline))
}

func TestDeletedCaptureMemberLeavesSourceAsFound(t *testing.T) {
	for _, finalizing := range []bool{false, true} {
		t.Run(fmt.Sprintf("finalizing-%t", finalizing), func(t *testing.T) {
			g := newCaptureGroup()
			g.pods[0].Status.ContainerStatuses[0].Ready = false
			var objects []runtime.Object
			for _, obj := range g.objects() {
				objects = append(objects, obj)
			}
			w := makeTestController(t, nil, objects...)
			w.config.NodeName = "node-a"
			w.podGroups = &podGroups{}
			content := mustUnstructured(t, g.contents[0])
			content.SetGroupVersionKind(snapshotv1alpha1.GroupVersion.WithKind("PodSnapshotContent"))
			dynClient := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
				map[schema.GroupVersionResource]string{
					podSnapshotContentGVR: "PodSnapshotContentList", podGroupRestoreGVR: "PodGroupRestoreList",
				}, content)
			w.dynClient = dynClient
			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan error, 1)
			go func() { done <- w.Run(ctx) }()
			t.Cleanup(func() {
				cancel()
				select {
				case err := <-done:
					assert.NoError(t, err)
				case <-time.After(5 * time.Second):
					t.Error("the controller did not stop")
				}
			})
			require.Eventually(t, func() bool {
				return getPod(t, w, "inference", "worker-0").Labels[snapshotv1alpha1.CaptureEligibleLabel] == "true"
			}, 5*time.Second, 10*time.Millisecond, "the member waits at its readiness gate")

			if finalizing {
				content.SetFinalizers([]string{"test.example.com/artifact-cleanup"})
				now := metav1.Now()
				content.SetDeletionTimestamp(&now)
				_, err := dynClient.Resource(podSnapshotContentGVR).Update(ctx, content, metav1.UpdateOptions{})
				require.NoError(t, err)
				require.Eventually(t, func() bool {
					_, labeled := getPod(t, w, "inference", "worker-0").Labels[snapshotv1alpha1.CaptureEligibleLabel]
					return !labeled
				}, 5*time.Second, 10*time.Millisecond, "the deleting update releases the source")
				require.NoError(t, w.client.Delete(ctx, g.snaps[0]))
				require.NoError(t, w.client.Delete(ctx, g.group))
			}

			require.NoError(t, dynClient.Resource(podSnapshotContentGVR).Delete(ctx, content.GetName(), metav1.DeleteOptions{}))
			require.Eventually(t, func() bool {
				_, labeled := getPod(t, w, "inference", "worker-0").Labels[snapshotv1alpha1.CaptureEligibleLabel]
				return !labeled
			}, 5*time.Second, 10*time.Millisecond, "the delete event releases the source label")
		})
	}
}

func TestGroupReadinessWaitRequeuesAtDeadline(t *testing.T) {
	g := newCaptureGroup()
	g.pods[0].Status.ContainerStatuses[0].Ready = false
	fc := &fakeCheckpointer{}
	w := groupCaptureController(t, nil, g, fc.fn, nil)
	now := g.group.CreationTimestamp.Time.Truncate(time.Second)
	w.nowFn = func() time.Time { return now }
	var delay time.Duration
	w.requeueCaptureFn = func(name string, after time.Duration) {
		assert.Equal(t, "content-leader", name)
		delay = after
	}

	require.NoError(t, w.reconcileCapture(within(t), "content-leader"))
	assert.Equal(t, 600*time.Second, delay)
	assert.False(t, fc.wasCalled())
}

func TestCaptureDeleteAfterCacheEviction(t *testing.T) {
	for _, started := range []bool{false, true} {
		t.Run(fmt.Sprintf("started-%t", started), func(t *testing.T) {
			g := newCaptureGroup()
			g.pods[0].Labels[snapshotv1alpha1.CaptureEligibleLabel] = "true"
			if started {
				meta.SetStatusCondition(&g.contents[0].Status.Conditions, metav1.Condition{
					Type: snapshotv1alpha1.PodSnapshotConditionStarted, Status: metav1.ConditionTrue, Reason: "Started",
				})
			}
			w := groupCaptureController(t, nil, g, nil, nil)
			content := mustUnstructured(t, g.contents[0])
			require.NoError(t, w.contentIndexer.Delete(content))
			require.NoError(t, w.client.Delete(t.Context(), g.snaps[0]))
			require.NoError(t, w.client.Delete(t.Context(), g.group))

			require.NoError(t, w.reconcileCapture(t.Context(), content.GetName()))
			w.forgetContent(t.Context(), cache.DeletedFinalStateUnknown{Key: content.GetName(), Obj: content})

			_, labeled := getPod(t, w, "inference", "worker-0").Labels[snapshotv1alpha1.CaptureEligibleLabel]
			assert.Equal(t, started, labeled, "only an unstarted member's source is released")
		})
	}
}

func TestCaptureWithoutContentForgetsItsOutcome(t *testing.T) {
	g := newCaptureGroup()
	w := groupCaptureController(t, nil, g, nil, nil)
	content := g.contents[0]
	outcome := &captureOutcome{uid: content.UID, ready: true}
	w.podGroups.captureOutcomes.Store(content.Name, outcome)
	require.Same(t, outcome, w.pendingCaptureOutcome(content))
	require.NoError(t, w.contentIndexer.Delete(mustUnstructured(t, content)))

	require.NoError(t, w.reconcileCapture(t.Context(), content.Name))
	assert.Nil(t, w.pendingCaptureOutcome(content))
}

func TestUnstartedMemberCleanupDoesNotNeedItsGroup(t *testing.T) {
	for _, samePod := range []bool{true, false} {
		t.Run(fmt.Sprintf("same-pod-%t", samePod), func(t *testing.T) {
			g := newCaptureGroup()
			g.pods[0].Labels[snapshotv1alpha1.CaptureEligibleLabel] = "true"
			if !samePod {
				g.pods[0].UID = "replacement"
			}
			w := groupCaptureController(t, nil, g, nil, nil)
			require.NoError(t, w.client.Delete(t.Context(), g.group))
			w.leaveUnstartedMemberSource(t.Context(), g.contents[0])
			_, labeled := getPod(t, w, "inference", "worker-0").Labels[snapshotv1alpha1.CaptureEligibleLabel]
			assert.Equal(t, !samePod, labeled, "cleanup only changes the pinned source Pod")
		})
	}
}

// TestGroupCaptureDoesNotStopAnEndedSource checks how the controller applies
// the executor's evidence for failures after a successful dump.
func TestGroupCaptureDoesNotStopAnEndedSource(t *testing.T) {
	for _, cause := range []error{
		&executor.StepError{Step: executor.StepCommitCheckpoint, Err: errors.New("commit failed")},
		errors.New("failed to write checkpoint manifest"),
		&executor.StepError{Step: executor.StepCaptureOverlay, Err: errors.New("overlay capture failed")},
	} {
		t.Run(cause.Error(), func(t *testing.T) {
			g := newCaptureGroup()
			srv := ensureSession(t, captureGroupUID, captureMemberIDs)
			w := groupCaptureController(t, srv, g, func(ctx context.Context, params CheckpointParams) (*pagebroker.PublishedArtifact, error) {
				if err := params.RecordMemberStarted(ctx); err != nil {
					return nil, err
				}
				return nil, executor.SourceEndedFailure(cause, 0)
			}, nil)
			stopped := recordContainerStops(w, 0)

			require.NoError(t, w.reconcileCapture(within(t), g.contents[0].Name))
			failed := getContent(t, w, g.contents[0].Name)
			require.True(t, isContentFailed(failed))
			require.NoError(t, w.contentIndexer.Update(mustUnstructured(t, failed)))
			require.NoError(t, w.reconcileCapture(within(t), g.contents[0].Name))
			assert.Equal(t, failed.Status.Conditions, getContent(t, w, g.contents[0].Name).Status.Conditions)
			assert.Empty(t, stopped())
			assert.False(t, sawEventReason(w.clientset.(*k8sfake.Clientset), reasonSourcePodTerminated))
		})
	}
}
