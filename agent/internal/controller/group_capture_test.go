// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"

	"testing"
	"testing/synctest"
	"time"

	"github.com/opencontainers/runtime-spec/specs-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	crfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/ai-dynamo/snapshot/agent/internal/executor"
	"github.com/ai-dynamo/snapshot/agent/internal/group"
	"github.com/ai-dynamo/snapshot/agent/internal/nsmount"
	"github.com/ai-dynamo/snapshot/agent/internal/pagebroker"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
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
			ID: id, Source: snapshotv1alpha1.PodSnapshotSource{PodRef: &snapshotv1alpha1.PodReference{Name: podName, UID: podUID, Containers: []string{"main"}}},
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
		content.Spec.PodSnapshotRef = &snapshotv1alpha1.PodSnapshotReference{Namespace: "inference", Name: snap.Name, UID: snap.UID}
		content.Spec.Source.PodRef = snapshotv1alpha1.PodReference{Name: podName, UID: podUID, Containers: []string{"main"}}
		content.Spec.PodGroup = snap.Spec.PodGroup.DeepCopy()
		snap.Status.BoundPodSnapshotContentName = ptr.To(content.Name)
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

// fnMember records the same test dump for the member executor hook.
func (fc *fakeCheckpointer) fnMember(ctx context.Context, params CheckpointParams) (executor.CheckpointResult, error) {
	artifact, err := fc.fn(ctx, params)
	return executor.CheckpointResult{Artifact: artifact}, err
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
	snapshots         client.Reader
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

func (m *memberCheckpoint) fn(ctx context.Context, params CheckpointParams) (_ executor.CheckpointResult, retErr error) {
	g := params.Group
	if g == nil {
		return executor.CheckpointResult{}, errors.New("a member's capture needs its group")
	}
	defer func() {
		if retErr != nil {
			_ = g.Fail(context.WithoutCancel(ctx))
		}
	}()
	id := g.ID()
	if m.refuse[id] {
		return executor.CheckpointResult{}, errors.New("the source is not safe to checkpoint")
	}
	if m.panicsBeforeStart[id] {
		panic("the capture panicked before the member started")
	}
	if err := g.Admit(ctx, group.Admission{PodIP: netip.MustParseAddr(params.Pod.Status.PodIP)}); err != nil {
		return executor.CheckpointResult{}, err
	}
	if err := g.Barrier(ctx, group.Admitted); err != nil {
		return executor.CheckpointResult{}, err
	}
	started, err := m.started(ctx, params.ContentUID)
	if err != nil {
		return executor.CheckpointResult{}, err
	}
	m.record(fmt.Sprintf("%s admitted, started recorded: %t", id, started))
	if err := params.RecordStarted(ctx); err != nil {
		return executor.CheckpointResult{}, err
	}
	started, err = m.started(ctx, params.ContentUID)
	if err != nil {
		return executor.CheckpointResult{}, err
	}
	m.record(fmt.Sprintf("%s committed, started recorded: %t", id, started))
	if m.panics[id] {
		panic("the capture panicked after the member started")
	}
	if err := g.Barrier(ctx, group.NetFreeze); err != nil {
		return executor.CheckpointResult{}, fmt.Errorf("barrier: %w", err)
	}
	m.record(id + " dumped")
	return executor.CheckpointResult{}, nil
}

// started reports whether the content with uid records that its member
// started, as the API server has it.
func (m *memberCheckpoint) started(ctx context.Context, uid string) (bool, error) {
	list := &snapshotv1alpha1.PodSnapshotContentList{}
	if err := m.snapshots.List(ctx, list); err != nil {
		return false, err
	}
	for i := range list.Items {
		if string(list.Items[i].UID) == uid {
			return contentStarted(&list.Items[i]), nil
		}
	}
	return false, nil
}

func condition(content *snapshotv1alpha1.PodSnapshotContent, conditionType string) *metav1.Condition {
	return meta.FindStatusCondition(content.Status.Conditions, conditionType)
}

// See SNEP-324, Group checkpoint.
func TestGroupCheckpointOfTwoMembersThroughTheirSession(t *testing.T) {
	g := newCaptureGroup()
	t.Log("Drive both members through the SNEP capture session")
	h := newCaptureHarness(t, g, withAttemptSession(captureGroupUID))
	executor := &memberCheckpoint{snapshots: h.snapshots}
	h.setup().checkpointMember = executor.fn

	h.step()
	h.captureMembers(g.contents)

	for i, content := range g.contents {
		got := h.liveContent(content.Name)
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

// See SNEP-324, Group checkpoint.
func TestGroupCheckpointPassesTheDumpRetryBudget(t *testing.T) {
	g := newCaptureGroup()
	g.contents[0].Spec.CheckpointRetryLimit = ptr.To(int32(3))
	calls := 0
	t.Log("Send the configured group dump retry budget to the member executor")
	h := newCaptureHarness(t, g, withAttemptSession(captureGroupUID))
	h.setup().checkpointMember = func(_ context.Context, params CheckpointParams) (executor.CheckpointResult, error) {
		calls++
		assert.Equal(t, 3, params.DumpRetriesRemaining)
		assert.NotNil(t, params.DumpWorthRepeating)
		assert.NotNil(t, params.OnDumpRepeat)
		return executor.CheckpointResult{}, errors.New("dump failed")
	}
	h.configureAgent().Checkpoint.DefaultRetryLimit = ptr.To(2)

	h.step()
	h.capture(g.contents[0].Name)
	failed := condition(h.liveContent(g.contents[0].Name), snapshotv1alpha1.PodSnapshotConditionFailed)
	require.NotNil(t, failed)
	assert.Contains(t, failed.Message, "dump failed")
	assert.Equal(t, 1, calls)
}

// See SNEP-999, Starting each restore without an earlier result.
func TestGroupCheckpointPassesThePostRestoreFile(t *testing.T) {
	g := newCaptureGroup()
	g.contents[0].Spec.Containers = []snapshotv1alpha1.ContainerSnapshotConfig{{
		Name: "main",
		Lifecycle: &snapshotv1alpha1.SnapshotLifecycle{PostRestore: &snapshotv1alpha1.PostRestoreAction{
			PostRestoreHandler: snapshotv1alpha1.PostRestoreHandler{File: &snapshotv1alpha1.ControlFileAction{Path: "/run/app/resume"}},
		}},
	}}
	var got string
	h := newCaptureHarness(t, g, withAttemptSession(captureGroupUID))
	h.setup().checkpointMember = func(_ context.Context, params CheckpointParams) (executor.CheckpointResult, error) {
		got = params.PostRestoreFile
		return executor.CheckpointResult{}, errors.New("dump failed")
	}

	h.step()
	h.capture(g.contents[0].Name)
	assert.Equal(t, "/run/app/resume", got)
}

// See SNEP-324, Group checkpoint.
func TestGroupCheckpointThatCannotRecordItsStartFailsTheAttempt(t *testing.T) {
	g := newCaptureGroup()
	t.Log("Drive both members through the SNEP capture session")
	h := newCaptureHarness(t, g, withAttemptSession(captureGroupUID))
	executor := &memberCheckpoint{snapshots: h.snapshots}
	funcs := &interceptor.Funcs{SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
		if content, ok := obj.(*snapshotv1alpha1.PodSnapshotContent); ok && content.Name == "content-worker" && contentStarted(content) {
			return errors.New("the API server is unavailable")
		}
		return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
	}}
	h.setSnapshotClient(interceptor.NewClient(h.snapshots, *funcs))
	h.setup().checkpointMember = executor.fn

	h.step()
	h.captureMembers(g.contents)

	worker := h.liveContent("content-worker")
	require.False(t, isContentTerminal(worker), "start must be verified before failure is reported")
	h.capture(worker.Name)
	worker = h.liveContent(worker.Name)
	require.True(t, snapshotv1alpha1.IsPodSnapshotContentFailed(worker))
	assert.Equal(t, reasonCheckpointFailed, condition(worker, snapshotv1alpha1.PodSnapshotConditionFailed).Reason,
		"the member that could not record its start reports its own reason")
	assert.Nil(t, condition(worker, snapshotv1alpha1.PodSnapshotConditionStarted))
	assert.NotContains(t, h.live(g.pods[1]).Labels, snapshotv1alpha1.CaptureEligibleLabel,
		"a member that never started is left as found")

	leader := h.liveContent("content-leader")
	assert.Equal(t, session.ReasonMemberFailed, condition(leader, snapshotv1alpha1.PodSnapshotConditionFailed).Reason,
		"the leader reports the attempt's reason")
	assert.NotContains(t, executor.steps(), "leader dumped")

	// The leader may learn that the attempt failed before its admitted barrier
	// returns, and then never start. Both outcomes are legitimate; only a
	// member that started has its source terminated.
	if condition(leader, snapshotv1alpha1.PodSnapshotConditionStarted) != nil {
		assert.Equal(t, []string{snapshotruntime.StripCRIScheme(leader.Status.StartedContainerID)}, h.stops.list(), "only the member that started has its source terminated")
	} else {
		assert.Empty(t, h.stops.list(), "no member started, so no source is touched")
		assert.NotContains(t, h.live(g.pods[0]).Labels, snapshotv1alpha1.CaptureEligibleLabel,
			"a leader that never started is left as found")
	}
}

// TestMemberRequiresTheStoredStart checks that neither a rejected write nor a
// mismatched response can authorize a checkpoint.
func TestMemberRequiresTheStoredStart(t *testing.T) {
	for _, tc := range []struct {
		name     string
		reject   bool
		storedID string
		noStart  bool
	}{
		{name: "strict rejection", reject: true},
		{name: "matching ID without Started", noStart: true},
		{name: "missing ID"},
		{name: "another ID", storedID: "containerd://another"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Log("Set up a member whose API cannot confirm the selected source ID")
			g := newCaptureGroup()
			content, pod := g.contents[0], g.pods[0]
			h := newCaptureHarness(t, g, withAttemptSession(captureGroupUID))
			var dumped, strict bool
			h.setSnapshotClient(interceptor.NewClient(h.snapshots, interceptor.Funcs{
				SubResourcePatch: func(ctx context.Context, c client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
					current := obj.(*snapshotv1alpha1.PodSnapshotContent)
					if sub == "status" && contentStarted(current) && !isContentTerminal(current) {
						options := (&client.SubResourcePatchOptions{}).ApplyOptions(opts).AsPatchOptions()
						strict = options.FieldValidation == metav1.FieldValidationStrict
						if tc.reject {
							return apierrors.NewBadRequest("unknown field status.startedContainerID")
						}
						if err := c.SubResource(sub).Patch(ctx, obj, patch, opts...); err != nil {
							return err
						}
						if tc.noStart {
							meta.RemoveStatusCondition(&current.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionStarted)
						} else {
							current.Status.StartedContainerID = tc.storedID
						}
						return c.Status().Update(ctx, current)
					}
					return c.SubResource(sub).Patch(ctx, obj, patch, opts...)
				},
			}))
			h.setup().checkpointMember = func(ctx context.Context, params CheckpointParams) (executor.CheckpointResult, error) {
				err := params.RecordStarted(ctx)
				dumped = err == nil
				return executor.CheckpointResult{}, err
			}
			h.step()

			t.Log("Abort before the dump and settle the unchanged source")
			h.capture(content.Name)
			assert.True(t, strict)
			assert.False(t, dumped)
			assert.Empty(t, h.stops.list())
			live := h.liveContent(content.Name)
			h.observedContent(live, func(c *snapshotv1alpha1.PodSnapshotContent) bool { return c.ResourceVersion == live.ResourceVersion })
			h.capture(content.Name)
			live = h.liveContent(content.Name)
			failed := condition(live, snapshotv1alpha1.PodSnapshotConditionFailed)
			require.NotNil(t, failed)
			assert.Empty(t, h.stops.list())
			assert.NotContains(t, h.live(pod).Labels, snapshotv1alpha1.CaptureEligibleLabel)
			if tc.reject {
				assert.Contains(t, failed.Message, "unknown field status.startedContainerID")
				assert.False(t, contentStarted(live))
				assert.NotContains(t, live.Finalizers, snapshotv1alpha1.SnapshotSourceCleanupFinalizer)
			}
		})
	}
}

// TestGroupCheckpointVerifiesAnUncertainStart uses a stale cache for the
// next member pass after a lost write response or a failed live reread.
func TestGroupCheckpointVerifiesAnUncertainStart(t *testing.T) {
	for _, tc := range []struct {
		name             string
		landed, failRead bool
	}{
		{name: "write dropped"},
		{name: "write landed", landed: true},
		{name: "live reread failed", failRead: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newCaptureGroup()
			content, pod := g.contents[0], g.pods[0]
			h := newCaptureHarness(t, g, withAttemptSession(captureGroupUID))
			var starts, checkpoints, failedReads int
			failNextRead := false
			h.setSnapshotClient(interceptor.NewClient(h.snapshots, interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if _, ok := obj.(*snapshotv1alpha1.PodSnapshotContent); ok && key.Name == content.Name && failNextRead {
						failNextRead = false
						failedReads++
						return errors.New("could not verify the start after a conflict")
					}
					return c.Get(ctx, key, obj, opts...)
				},
				SubResourcePatch: func(ctx context.Context, c client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
					current := obj.(*snapshotv1alpha1.PodSnapshotContent)
					if sub == "status" && contentStarted(current) && !isContentTerminal(current) {
						starts++
						if tc.failRead {
							failNextRead = true
							return apierrors.NewConflict(podSnapshotContentGVR.GroupResource(), current.Name, errors.New("work order changed"))
						}
						if tc.landed {
							if err := c.SubResource(sub).Patch(ctx, obj, patch, opts...); err != nil {
								return err
							}
						}
						return errors.New("lost the response to the start write")
					}
					return c.SubResource(sub).Patch(ctx, obj, patch, opts...)
				},
			}))
			h.setup().checkpointMember = func(ctx context.Context, params CheckpointParams) (executor.CheckpointResult, error) {
				checkpoints++
				if err := params.RecordStarted(ctx); err != nil {
					return executor.CheckpointResult{}, err
				}
				t.Error("a start with an unconfirmed write must not reach the dump")
				return executor.CheckpointResult{}, nil
			}
			h.step()
			cached, err := h.controller.cachedContent(content.Name)
			require.NoError(t, err)
			require.NotNil(t, cached)
			require.False(t, contentStarted(cached))
			h.capture(content.Name)

			live := h.liveContent(content.Name)
			require.Equal(t, 1, starts)
			require.Equal(t, tc.landed, contentStarted(live))
			assert.Equal(t, tc.failRead, failedReads == 1)
			require.False(t, isContentTerminal(live))
			require.Empty(t, h.stops.list())
			require.Positive(t, h.captureRetryCount(content.Name))

			t.Log("Settle the failure against the observed work order")
			if live.ResourceVersion != cached.ResourceVersion {
				assert.True(t, apierrors.IsConflict(h.controller.memberCapture.Reconcile(h.ctx, cached)))
				assert.Empty(t, h.stops.list())
				h.observedContent(live, func(current *snapshotv1alpha1.PodSnapshotContent) bool {
					return current.ResourceVersion == live.ResourceVersion
				})
				h.capture(content.Name)
			} else {
				require.NoError(t, h.controller.memberCapture.Reconcile(h.ctx, cached))
			}
			live = h.liveContent(content.Name)
			failed := condition(live, snapshotv1alpha1.PodSnapshotConditionFailed)
			require.NotNil(t, failed)
			assert.Equal(t, 1, starts)
			assert.Equal(t, 1, checkpoints)
			assert.Equal(t, reasonCheckpointFailed, failed.Reason)
			assert.Empty(t, h.stops.list())
			assert.NotContains(t, h.live(pod).Labels, snapshotv1alpha1.CaptureEligibleLabel)
		})
	}
}

// TestMemberStartProtectsCleanup checks the resource versions and the
// outcomes when the finalizer request is ambiguous or deletion wins.
func TestMemberStartProtectsCleanup(t *testing.T) {
	for _, scenario := range []string{"success", "lost reply", "lost reply and failed read", "delete before start"} {
		t.Run(scenario, func(t *testing.T) {
			g := newCaptureGroup()
			content := g.contents[0]
			h := newCaptureHarness(t, g, withAttemptSession(captureGroupUID))
			var finalizerVersion string
			var writes, dumps int
			failRead := false
			h.setSnapshotClient(interceptor.NewClient(h.snapshots, interceptor.Funcs{
				Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
					err := c.Patch(ctx, obj, patch, opts...)
					current, ok := obj.(*snapshotv1alpha1.PodSnapshotContent)
					if !ok || err != nil || !slices.Contains(current.Finalizers, snapshotv1alpha1.SnapshotSourceCleanupFinalizer) || finalizerVersion != "" {
						return err
					}
					finalizerVersion = current.ResourceVersion
					switch scenario {
					case "lost reply", "lost reply and failed read":
						failRead = scenario == "lost reply and failed read"
						return errors.New("lost finalizer patch reply")
					case "delete before start":
						// Observe the finalizer-only version first. It satisfies the
						// old predicate while deletion cleanup is still ineligible.
						h.observedContent(content, func(cached *snapshotv1alpha1.PodSnapshotContent) bool {
							return slices.Contains(cached.Finalizers, snapshotv1alpha1.SnapshotSourceCleanupFinalizer) &&
								cached.DeletionTimestamp == nil
						})
						return c.Delete(ctx, current.DeepCopy())
					default:
						return nil
					}
				},
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if _, ok := obj.(*snapshotv1alpha1.PodSnapshotContent); ok && key.Name == content.Name && failRead {
						failRead = false
						return errors.New("work order read failed")
					}
					return c.Get(ctx, key, obj, opts...)
				},
				SubResourcePatch: func(ctx context.Context, c client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
					current := obj.(*snapshotv1alpha1.PodSnapshotContent)
					if sub == "status" && contentStarted(current) && !isContentTerminal(current) {
						writes++
						assert.Equal(t, finalizerVersion, current.ResourceVersion)
						assert.NotEmpty(t, finalizerVersion)
					}
					return c.SubResource(sub).Patch(ctx, obj, patch, opts...)
				},
			}))
			h.setup().checkpointMember = func(ctx context.Context, params CheckpointParams) (executor.CheckpointResult, error) {
				if err := params.RecordStarted(ctx); err != nil {
					return executor.CheckpointResult{}, err
				}
				dumps++
				return executor.CheckpointResult{}, nil
			}

			t.Log("Record the finalizer and the start through the same callback")
			h.step()
			h.capture(content.Name)
			require.NotEmpty(t, finalizerVersion)
			if scenario != "lost reply and failed read" {
				assert.Equal(t, 1, writes)
			}
			if scenario == "success" || scenario == "lost reply" {
				assert.Equal(t, 1, dumps)
				assert.NotContains(t, h.liveContent(content.Name).Finalizers, snapshotv1alpha1.SnapshotSourceCleanupFinalizer)
				return
			}

			t.Log("Settle the failed or deleted work order without changing the source")
			assert.Zero(t, dumps)
			h.observedContent(content, func(live *snapshotv1alpha1.PodSnapshotContent) bool {
				return slices.Contains(live.Finalizers, snapshotv1alpha1.SnapshotSourceCleanupFinalizer) &&
					(scenario != "delete before start" || live.DeletionTimestamp != nil)
			})
			h.capture(content.Name)
			assert.Zero(t, dumps)
			assert.Empty(t, h.stops.list())
			live := &snapshotv1alpha1.PodSnapshotContent{}
			err := h.snapshots.Get(h.ctx, client.ObjectKeyFromObject(content), live)
			if scenario == "delete before start" {
				assert.True(t, apierrors.IsNotFound(err), "cleanup released the finalizer: %v", err)
			} else {
				require.NoError(t, err)
				assert.True(t, snapshotv1alpha1.IsPodSnapshotContentFailed(live))
				assert.NotContains(t, live.Finalizers, snapshotv1alpha1.SnapshotSourceCleanupFinalizer)
			}
		})
	}
}

// TestDeletingMemberWithALostStartReply preserves the known untouched source
// through a deletion in the same process and stops it after a restart.
func TestDeletingMemberWithALostStartReply(t *testing.T) {
	for _, restart := range []bool{false, true} {
		t.Run(fmt.Sprintf("restart=%t", restart), func(t *testing.T) {
			t.Log("Lose the start write's reply before the member touches its source")
			g := newCaptureGroup()
			content, pod := g.contents[0], g.pods[0]
			content.Finalizers = []string{"test.example/hold"}
			h := newCaptureHarness(t, g, withAttemptSession(captureGroupUID))
			h.setSnapshotClient(interceptor.NewClient(h.snapshots, interceptor.Funcs{
				SubResourcePatch: func(ctx context.Context, c client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
					err := c.SubResource(sub).Patch(ctx, obj, patch, opts...)
					if err == nil && sub == "status" && contentStarted(obj.(*snapshotv1alpha1.PodSnapshotContent)) {
						return errors.New("lost the start write reply")
					}
					return err
				},
			}))
			h.setup().checkpointMember = func(ctx context.Context, params CheckpointParams) (executor.CheckpointResult, error) {
				return executor.CheckpointResult{}, params.RecordStarted(ctx)
			}
			h.step()
			h.capture(content.Name)
			require.True(t, contentStarted(h.liveContent(content.Name)))
			require.Empty(t, h.stops.list())
			require.NoError(t, h.snapshots.Delete(h.ctx, content))

			t.Log("Settle the deleting work order")
			if restart {
				h = h.crash()
			}
			h.observedContent(content, func(live *snapshotv1alpha1.PodSnapshotContent) bool {
				return live.DeletionTimestamp != nil
			})
			h.capture(content.Name)
			if restart {
				assert.Equal(t, []string{snapshotruntime.StripCRIScheme(pod.Status.ContainerStatuses[0].ContainerID)}, h.stops.list())
			} else {
				assert.Empty(t, h.stops.list())
			}
		})
	}
}

// TestGroupCheckpointRecoversAnEarlierStartHiddenFromTheCache verifies the
// original container is recovered before a fresh start can be written.
func TestGroupCheckpointRecoversAnEarlierStartHiddenFromTheCache(t *testing.T) {
	t.Log("Hide an earlier Started record from the member's cached work order")
	g := newCaptureGroup()
	content, pod := g.contents[0], g.pods[0]
	h := newCaptureHarness(t, g, withAttemptSession(captureGroupUID))
	h.setup().checkpointMember = func(ctx context.Context, params CheckpointParams) (executor.CheckpointResult, error) {
		return executor.CheckpointResult{}, params.RecordStarted(ctx)
	}
	h.step()
	cached, err := h.controller.cachedContent(content.Name)
	require.NoError(t, err)
	require.NotNil(t, cached)
	require.False(t, contentStarted(cached))
	live := h.liveContent(content.Name)
	live.Status.StartedContainerID = pod.Status.ContainerStatuses[0].ContainerID
	meta.SetStatusCondition(&live.Status.Conditions, metav1.Condition{
		Type: snapshotv1alpha1.PodSnapshotConditionStarted, Status: metav1.ConditionTrue, Reason: "CheckpointStarted",
	})
	require.NoError(t, h.snapshots.Status().Update(h.ctx, live))

	t.Log("Recover that recorded container through the stale work order")
	require.NoError(t, h.controller.memberCapture.Reconcile(h.ctx, cached))
	failed := condition(h.liveContent(content.Name), snapshotv1alpha1.PodSnapshotConditionFailed)
	require.NotNil(t, failed)
	assert.Equal(t, reasonCheckpointInterrupted, failed.Reason)
	assert.Equal(t, []string{snapshotruntime.StripCRIScheme(live.Status.StartedContainerID)}, h.stops.list())
}

// See SNEP-324, Failure handling and recovery.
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
			g := newCaptureGroup()
			t.Log("Fail a dump after recording its exact source container")
			h := newCaptureHarness(t, g, withAttemptSession(captureGroupUID))
			if tc.cancelAfterStart {
				h.setSnapshotClient(interceptor.NewClient(h.snapshots, interceptor.Funcs{
					Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
						if _, pod := obj.(*corev1.Pod); pod {
							if err := ctx.Err(); err != nil {
								return err
							}
						}
						return c.Get(ctx, key, obj, opts...)
					},
				}))
			}
			h.setup().checkpointMember = func(ctx context.Context, params CheckpointParams) (executor.CheckpointResult, error) {
				if err := params.RecordStarted(ctx); err != nil {
					return executor.CheckpointResult{}, err
				}
				if tc.cancelAfterStart {
					h.cancel()
				}
				return executor.CheckpointResult{}, errors.New("dump failed")
			}
			h.stops.failFirst = tc.failStops
			h.step()
			h.capture(g.contents[0].Name)

			content := h.liveContent(g.contents[0].Name)
			if tc.failStops > 0 {
				require.Positive(t, h.captureRetryCount(content.Name))
				assert.False(t, isContentTerminal(content))
			} else if !tc.cancelAfterStart {
				require.Zero(t, h.captureRetryCount(content.Name))
				assert.True(t, snapshotv1alpha1.IsPodSnapshotContentFailed(content))
			}
			require.NotEmpty(t, content.Status.StartedContainerID)
			require.Len(t, h.stops.list(), max(1, tc.failStops))
			for _, id := range h.stops.list() {
				assert.Equal(t, snapshotruntime.StripCRIScheme(content.Status.StartedContainerID), id)
			}

			events := eventsForReason(h.pods, tc.wantEvent)
			if tc.failStops > 0 || !snapshotv1alpha1.IsPodSnapshotContentFailed(content) {
				assert.Empty(t, events, "retries do not report a terminal transition")
			} else {
				assert.Len(t, events, 1)
			}
		})
	}
}

// TestGroupCheckpointRetriesAStopWhenReadingTheSourceFails covers both callers
// of the bounded stop. A failed read has the same budget as a failed CRI call.
// See SNEP-324, Failure handling and recovery.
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
				t.Log("Fail live reads of the recorded source within its stop budget")
				h := newCaptureHarness(t, g, withCoordinator(srv))
				h.setSnapshotClient(interceptor.NewClient(h.snapshots, *intercept))
				h.setup().checkpointMember = func(ctx context.Context, params CheckpointParams) (executor.CheckpointResult, error) {
					if err := params.RecordStarted(ctx); err != nil {
						return executor.CheckpointResult{}, err
					}
					stopping = true
					return executor.CheckpointResult{}, errors.New("dump failed")
				}

				h.step()
				for range readFailures {
					h.capture(content.Name)
					require.Positive(t, h.captureRetryCount(content.Name))
					live := h.liveContent(content.Name)
					assert.False(t, isContentTerminal(live))
					assert.Empty(t, h.stops.list())
					h.observedContent(live, contentStarted)
				}
				h.capture(content.Name)

				failed := condition(h.liveContent(content.Name), snapshotv1alpha1.PodSnapshotConditionFailed)
				require.NotNil(t, failed)
				assert.Equal(t, wantReason, failed.Reason)
				assert.Contains(t, failed.Message, wantMessage)
				assert.Equal(t, []string{snapshotruntime.StripCRIScheme(id)}, h.stops.list())
				assert.Len(t, eventsForReason(h.pods, reasonSourcePodTerminated), 1)
			})
		}
	}
}

// See SNEP-324, Group checkpoint.
func TestGroupCheckpointThatPanicsAfterItStartedFailsTheMember(t *testing.T) {
	g := newCaptureGroup()
	t.Log("Drive the member's irreversible work through the SNEP capture session")
	h := newCaptureHarness(t, g, withAttemptSession(captureGroupUID))
	executor := &memberCheckpoint{snapshots: h.snapshots, panics: map[string]bool{"leader": true}}
	h.setup().checkpointMember = executor.fn

	h.step()
	h.captureMembers(g.contents)

	leader := h.liveContent("content-leader")
	assert.False(t, isContentTerminal(leader))
	assert.Positive(t, h.captureRetryCount(leader.Name))
	h.observedContent(leader, contentStarted)
	h.capture(leader.Name)
	leader = h.liveContent(leader.Name)
	failed := condition(leader, snapshotv1alpha1.PodSnapshotConditionFailed)
	require.NotNil(t, failed)
	assert.Equal(t, reasonCheckpointInterrupted, failed.Reason)
	assert.Contains(t, failed.Message, "already recorded Started")
	assert.NotNil(t, condition(leader, snapshotv1alpha1.PodSnapshotConditionStarted))

	worker := h.liveContent("content-worker")
	assert.Equal(t, session.ReasonMemberFailed, condition(worker, snapshotv1alpha1.PodSnapshotConditionFailed).Reason,
		"the attempt fails for the peer")
	// The worker may learn that the attempt failed before its admitted
	// barrier returns. Each member that started has its source terminated.
	terminated := []string{snapshotruntime.StripCRIScheme(leader.Status.StartedContainerID)}
	if condition(worker, snapshotv1alpha1.PodSnapshotConditionStarted) != nil {
		terminated = append(terminated, snapshotruntime.StripCRIScheme(worker.Status.StartedContainerID))
	}
	assert.ElementsMatch(t, terminated, h.stops.list())

}

// See SNEP-324, Group checkpoint.
func TestGroupCheckpointThatPanicsBeforeItStartedLeavesEveryPodAsFound(t *testing.T) {
	g := newCaptureGroup()
	t.Log("Drive both members through the SNEP capture session")
	h := newCaptureHarness(t, g, withAttemptSession(captureGroupUID))
	executor := &memberCheckpoint{snapshots: h.snapshots, panicsBeforeStart: map[string]bool{"leader": true}}
	h.setup().checkpointMember = executor.fn

	h.step()
	h.captureMembers(g.contents)

	leader := h.liveContent("content-leader")
	assert.False(t, isContentTerminal(leader))
	assert.Positive(t, h.captureRetryCount(leader.Name))
	assert.Equal(t, session.ReasonRefused,
		condition(h.liveContent("content-worker"), snapshotv1alpha1.PodSnapshotConditionFailed).Reason,
		"the panic fails the attempt before it commits")
	for _, content := range g.contents {
		assert.Nil(t, condition(h.liveContent(content.Name), snapshotv1alpha1.PodSnapshotConditionStarted))
	}
	assert.Empty(t, h.stops.list())

}

// See SNEP-324, Group checkpoint.
func TestGroupCheckpointThatPanicsAfterItConcludedKeepsItsOutcome(t *testing.T) {
	g := newCaptureGroup()
	t.Log("Drive the member's irreversible work through the SNEP capture session")
	h := newCaptureHarness(t, g, withAttemptSession(captureGroupUID))
	executor := &memberCheckpoint{snapshots: h.snapshots}
	var panicking atomic.Bool
	panicking.Store(true)
	funcs := &interceptor.Funcs{SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
		if content, ok := obj.(*snapshotv1alpha1.PodSnapshotContent); ok && content.Name == "content-leader" &&
			snapshotv1alpha1.IsPodSnapshotContentSucceeded(content) && panicking.Load() {
			panic("recording Ready panicked")
		}
		return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
	}}
	h.setSnapshotClient(interceptor.NewClient(h.snapshots, *funcs))
	h.setup().checkpointMember = executor.fn

	h.step()
	h.captureMembers(g.contents)
	require.Positive(t, h.captureRetryCount("content-leader"), "the outcome must be recorded again")
	require.Zero(t, h.captureRetryCount("content-worker"))
	leader := h.liveContent("content-leader")
	assert.Nil(t, condition(leader, snapshotv1alpha1.PodSnapshotConditionFailed), "a capture that concluded is not failed")

	panicking.Store(false)
	h.capture("content-leader")
	ready := condition(h.liveContent("content-leader"), snapshotv1alpha1.PodSnapshotConditionReady)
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

// See SNEP-324, Group checkpoint.
func TestGroupCheckpointRefusedBeforeItCommitsLeavesEveryPodAsFound(t *testing.T) {
	g := newCaptureGroup()
	t.Log("Drive both members through the SNEP capture session")
	h := newCaptureHarness(t, g, withAttemptSession(captureGroupUID))
	executor := &memberCheckpoint{snapshots: h.snapshots, refuse: map[string]bool{"worker": true}}
	h.setup().checkpointMember = executor.fn

	h.step()
	h.captureMembers(g.contents)

	assert.Equal(t, reasonCheckpointFailed,
		condition(h.liveContent("content-worker"), snapshotv1alpha1.PodSnapshotConditionFailed).Reason)
	assert.Equal(t, "Refused",
		condition(h.liveContent("content-leader"), snapshotv1alpha1.PodSnapshotConditionFailed).Reason)
	for i, content := range g.contents {
		assert.Nil(t, condition(h.liveContent(content.Name), snapshotv1alpha1.PodSnapshotConditionStarted))
		assert.NotContains(t, h.live(g.pods[i]).Labels, snapshotv1alpha1.CaptureEligibleLabel)
	}
	assert.Empty(t, h.stops.list())

}

// TestGroupCheckpointWhenCoordinatorRefusedSession covers admission to a
// session the coordinator ended before the agent connected.
// See SNEP-324, Session semantics.
func TestGroupCheckpointWhenCoordinatorRefusedSession(t *testing.T) {
	g := newCaptureGroup()
	srv := ensureSession(t, captureGroupUID, captureMemberIDs, refuseTwoMemberSession)
	executor := &memberCheckpoint{}
	t.Log("Try to join an attempt the coordinator already refused")
	h := newCaptureHarness(t, g, withCoordinator(srv))
	h.setup().checkpointMember = executor.fn

	h.step()
	h.capture(g.contents[0].Name)

	got := h.liveContent(g.contents[0].Name)
	failed := condition(got, snapshotv1alpha1.PodSnapshotConditionFailed)
	require.NotNil(t, failed)
	assert.Equal(t, metav1.ConditionTrue, failed.Status)
	assert.Equal(t, session.ReasonRefused, failed.Reason)
	assert.Contains(t, failed.Message, "publish the admission")
	assert.Nil(t, condition(got, snapshotv1alpha1.PodSnapshotConditionStarted))

}

// See SNEP-324, Group checkpoint.
func TestGroupCheckpointWhenTheStartWriteConflicts(t *testing.T) {
	for _, name := range []string{"unrelated status update", "another start is recorded on the final reread", "work order begins deleting"} {
		recorded := name == "another start is recorded on the final reread"
		deleting := name == "work order begins deleting"
		t.Run(name, func(t *testing.T) {
			g := newCaptureGroup()
			g.group.Spec.Members = g.group.Spec.Members[:1]
			g.group.Status.Members = g.group.Status.Members[:1]
			g.groupContent.Spec.Members = g.groupContent.Spec.Members[:1]
			srv := ensureSession(t, captureGroupUID, captureMemberIDs[:1])
			t.Log("Drive the member's irreversible work through the SNEP capture session")
			const earlierID = "containerd://earlier"
			g.pods[0].Status.ContainerStatuses[0].LastTerminationState.Terminated =
				&corev1.ContainerStateTerminated{ContainerID: earlierID}
			if deleting {
				g.contents[0].Finalizers = []string{"test.example/hold"}
			}
			h := newCaptureHarness(t, g, withCoordinator(srv))
			executor := &memberCheckpoint{snapshots: h.snapshots}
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
							if deleting {
								if err := c.Delete(ctx, live); err != nil {
									return err
								}
								return apierrors.NewConflict(podSnapshotContentGVR.GroupResource(), live.Name, errors.New("work order began deleting"))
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
			h.setSnapshotClient(interceptor.NewClient(h.snapshots, *funcs))
			h.setup().checkpointMember = executor.fn

			h.step()
			h.capture(g.contents[0].Name)

			got := h.liveContent(g.contents[0].Name)
			id := g.pods[0].Status.ContainerStatuses[0].ContainerID
			if deleting {
				t.Log("Reject the start after reading the deleting work order")
				require.NotNil(t, got.DeletionTimestamp)
				assert.Equal(t, []string{id}, writes)
				assert.False(t, contentStarted(got))
				assert.NotContains(t, executor.steps(), "leader dumped")
				assert.Nil(t, condition(got, snapshotv1alpha1.PodSnapshotConditionFailed))
				assert.NotContains(t, h.live(g.pods[0]).Labels, snapshotv1alpha1.CaptureEligibleLabel)
				assert.Empty(t, h.stops.list())
				require.Eventually(t, func() bool { return srv.State(captureGroupUID) == server.SessionEnded }, time.Second, time.Millisecond)
			} else if recorded {
				assert.Len(t, writes, conflicts)
				for _, written := range writes {
					assert.Equal(t, id, written)
				}
				assert.NotContains(t, executor.steps(), "leader dumped")
				assert.Equal(t, earlierID, got.Status.StartedContainerID)
				assert.Equal(t, []string{snapshotruntime.StripCRIScheme(earlierID)}, h.stops.list())
				failed := condition(got, snapshotv1alpha1.PodSnapshotConditionFailed)
				require.NotNil(t, failed)
				assert.Equal(t, reasonCheckpointInterrupted, failed.Reason)
			} else {
				assert.Equal(t, []string{id, id}, writes)
				assert.Equal(t, id, got.Status.StartedContainerID)
				assert.NotNil(t, condition(got, "External"))
				assert.True(t, snapshotv1alpha1.IsPodSnapshotContentSucceeded(got))
				assert.Empty(t, h.stops.list())
			}
		})
	}
}

// See SNEP-324, Failure handling and recovery.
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
				t.Log("Recover a durably started capture on a fresh agent")
				h := newCaptureHarness(t, g)
				h.setup().checkpointMember = fc.fnMember
				if tc.replacement && tc.lastID == "" {
					h.runtime.containerStateFn = func(context.Context, string) (runtimeapi.ContainerState, error) {
						return runtimeapi.ContainerState_CONTAINER_EXITED, nil
					}
				}
				h.stops.failFirst = tc.errorsBefore

				h.step()
				if tc.wantEvent == reasonSourcePodTerminationFailed {
					h.capture(content.Name)
					require.Positive(t, h.captureRetryCount(content.Name))
					assert.False(t, isContentTerminal(h.liveContent(content.Name)))
					assert.False(t, fc.wasCalled())
					assert.Len(t, h.stops.list(), wantContainerOperationAttempts)
					assert.Empty(t, eventsForReason(h.pods, reasonSourcePodTerminationFailed))
					h.capture(content.Name)
					assert.Len(t, h.stops.list(), wantContainerOperationAttempts+1)
					assert.True(t, snapshotv1alpha1.IsPodSnapshotContentFailed(h.liveContent(content.Name)))
					return
				}
				h.capture(content.Name)

				assert.False(t, fc.wasCalled())

				assert.Len(t, h.stops.list(), tc.wantAttempts)
				for _, got := range h.stops.list() {
					assert.Equal(t, snapshotruntime.StripCRIScheme(tc.recorded), got)
				}
				failed := condition(h.liveContent(content.Name), snapshotv1alpha1.PodSnapshotConditionFailed)
				require.NotNil(t, failed)
				assert.Equal(t, reasonCheckpointInterrupted, failed.Reason)
				if tc.wantEvent != "" {
					assert.Len(t, eventsForReason(h.pods, tc.wantEvent), 1)
				}
			})
		})
	}

	t.Run("an outcome this agent holds is recorded again", func(t *testing.T) {
		t.Log("Fail the member, then refuse its first failure report")
		g := newCaptureGroup()
		content := g.contents[0]
		h := newCaptureHarness(t, g, withAttemptSession(captureGroupUID))
		failures, attempts := 0, 0
		h.setSnapshotClient(interceptor.NewClient(h.snapshots, interceptor.Funcs{
			SubResourcePatch: func(ctx context.Context, c client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
				current, ok := obj.(*snapshotv1alpha1.PodSnapshotContent)
				if ok && snapshotv1alpha1.IsPodSnapshotContentFailed(current) && failures == 0 {
					failures++
					return errors.New("the first failure report was refused")
				}
				return c.SubResource(sub).Patch(ctx, obj, patch, opts...)
			},
		}))
		h.setup().checkpointMember = func(context.Context, CheckpointParams) (executor.CheckpointResult, error) {
			attempts++
			return executor.CheckpointResult{}, &session.AbortError{Reason: session.ReasonMemberFailed}
		}
		h.step()
		h.capture(content.Name)
		require.Equal(t, 1, failures)
		require.Positive(t, h.captureRetryCount(content.Name))

		t.Log("Retry the saved result and preserve the peer failure")
		h.capture(content.Name)
		failed := condition(h.liveContent(content.Name), snapshotv1alpha1.PodSnapshotConditionFailed)
		require.NotNil(t, failed)
		assert.Equal(t, session.ReasonMemberFailed, failed.Reason)
		assert.Equal(t, 1, attempts)
		assert.Empty(t, h.stops.list())
	})
}

// See SNEP-324, Group checkpoint.
func TestStartedGroupCaptureRecoversWithoutMembership(t *testing.T) {
	for _, tc := range []struct {
		name        string
		disabled    bool
		artifact    bool
		replaced    bool
		patchFails  bool
		lookupFails bool
	}{
		{name: "the member snapshot is gone"},
		{name: "pod groups are off", disabled: true},
		{name: "the failure report is retried", disabled: true, patchFails: true},
		{name: "an unreadable artifact lookup is retried", lookupFails: true},
		{name: "a committed artifact wins", artifact: true},
		{name: "a committed artifact survives a same-name replacement", artifact: true, replaced: true},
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
			if tc.replaced {
				g.pods[0].UID = "replacement-pod"
			}
			t.Log("Recover a started capture without valid group membership")
			h := newCaptureHarness(t, g, withPodGroups(!tc.disabled))
			h.setup().checkpointMember = fc.fnMember
			h.setSnapshotClient(interceptor.NewClient(h.snapshots, interceptor.Funcs{
				SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch,
					opts ...client.SubResourcePatchOption,
				) error {
					if failPatch {
						failPatch = false
						return errors.New("status write failed")
					}
					return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
				},
			}))
			require.NoError(t, h.snapshots.Delete(t.Context(), g.snaps[0]))
			dir, err := nsmount.ResolveArtifactPath(h.config.Storage.BasePath, string(content.UID), "main")
			require.NoError(t, err)
			if tc.lookupFails {
				require.NoError(t, os.MkdirAll(filepath.Dir(dir), 0o750))
				require.NoError(t, os.Symlink(filepath.Base(dir), dir))
			}
			if tc.artifact {
				require.NoError(t, os.MkdirAll(dir, 0o750))
				require.NoError(t, snapshottypes.WriteManifest(dir, &snapshottypes.CheckpointManifest{
					Artifact: snapshottypes.ArtifactManifest{ContentUID: string(content.UID), ContainerName: "main"},
				}))
			}
			h.step()
			if tc.lookupFails {
				h.capture(content.Name)
				require.Positive(t, h.captureRetryCount(content.Name))
				assert.Empty(t, h.stops.list())
				assert.False(t, isContentTerminal(h.liveContent(content.Name)))
				require.NoError(t, os.Remove(dir))
			}
			if tc.patchFails {
				h.capture(content.Name)
				require.Positive(t, h.captureRetryCount(content.Name))
				assert.False(t, failPatch, "the status patch failed once")
				assert.Equal(t, []string{snapshotruntime.StripCRIScheme(recordedID)}, h.stops.list())
				assert.False(t, isContentTerminal(h.liveContent(content.Name)))
			}

			before := h.live(g.pods[0])
			h.capture(content.Name)
			if tc.replaced {
				assert.Equal(t, before, h.live(g.pods[0]), "recovery leaves the replacement Pod untouched")
			}
			got := h.liveContent(content.Name)
			assert.False(t, fc.wasCalled())

			if tc.artifact {
				assert.True(t, snapshotv1alpha1.IsPodSnapshotContentSucceeded(got))
				assert.Empty(t, h.stops.list())
				return
			}
			failed := condition(got, snapshotv1alpha1.PodSnapshotConditionFailed)
			require.NotNil(t, failed)
			assert.Equal(t, reasonCheckpointInterrupted, failed.Reason)
			expectedStops := []string{snapshotruntime.StripCRIScheme(recordedID)}
			assert.Equal(t, expectedStops, h.stops.list())
		})
	}
}

// See SNEP-324, Group checkpoint.
func TestGroupCheckpointThatFailsBeforeItJoins(t *testing.T) {
	for name, tc := range map[string]struct {
		// modify sets up the failure, before the controller reads the group.
		modify func(*captureGroup)
		// fail sets it up on the controller.
		fail func(*groupHarness)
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
			fail: func(h *groupHarness) { h.runtime.resolveContainerPID = 0 },
			want: "ContainerNotResolved",
		},
		"a checkpoint container that failed after an earlier reconcile labeled the source": {
			modify: func(g *captureGroup) {
				g.pods[0].Labels[snapshotv1alpha1.CaptureEligibleLabel] = "true"
				g.pods[0].Status.ContainerStatuses[0].State = corev1.ContainerState{
					Terminated: &corev1.ContainerStateTerminated{ExitCode: 1}}
				g.pods[0].Status.ContainerStatuses = append(g.pods[0].Status.ContainerStatuses, corev1.ContainerStatus{
					Name: "sidecar", ContainerID: "containerd://sidecar", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
				})
			},
			want: "CheckpointContainerFailed",
		},
		"a panic during store lookup": {
			modify: func(g *captureGroup) {
				g.contents[0].Spec.Storage = &snapshotv1alpha1.CheckpointStorageBinding{StoreID: testStoreID}
			},
			fail: func(h *groupHarness) {
				h.setup().storage = &storeAccess{resolveStorage: testStoreResolver(func(*snapshotv1alpha1.CheckpointStorageBinding) (*snapshotv1alpha1.SnapshotStore, error) {
					panic("store could not be resolved")
				}, nil),
				}
			},
			want: "AgentPanic",
		},
	} {
		t.Run(name, func(t *testing.T) {
			g := newCaptureGroup()
			if tc.modify != nil {
				tc.modify(g)
			}
			fc := &fakeCheckpointer{}
			t.Log("Check a source that cannot join the capture session")
			h := newCaptureHarness(t, g)
			h.setup().checkpointMember = fc.fnMember
			if tc.fail != nil {
				tc.fail(h)
			}
			joined := false
			h.setup().sessionConfig = func(context.Context, string, string, group.SessionNode) (coordinator.Config, error) {
				joined = true
				return coordinator.Config{}, errors.New("the member started coordinator discovery")
			}

			h.step()
			h.capture(g.contents[0].Name)

			failed := condition(h.liveContent("content-leader"), snapshotv1alpha1.PodSnapshotConditionFailed)
			if tc.want == "AgentPanic" {
				assert.Nil(t, failed)
				assert.Positive(t, h.captureRetryCount("content-leader"))
				assert.False(t, joined)
				assert.False(t, fc.wasCalled())
				return
			}
			require.NotNil(t, failed, "the member reports its own failure")
			assert.Equal(t, tc.want, failed.Reason)
			assert.False(t, joined, "a member that fails before it joins does not join to fail the attempt")
			assert.False(t, fc.wasCalled())
			assert.Empty(t, h.stops.list(), "the member and its siblings are left to the owner")
			assert.NotContains(t, h.live(g.pods[0]).Labels, snapshotv1alpha1.CaptureEligibleLabel,
				"the source is left as found")

		})
	}
}

// See SNEP-324, Group checkpoint.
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
			t.Log("Attempt capture while the coordinator is unavailable")
			h := newCaptureHarness(t, g)
			h.setup().checkpointMember = fc.fnMember

			h.step()
			h.capture("content-leader")
			assert.False(t, fc.wasCalled())
			if tc.want == reasonCoordinatorUnreachable {
				assert.EqualValues(t, 1, h.joins.Load(), "the unstarted member attempted to join")
			} else {
				assert.Zero(t, h.joins.Load())
			}
			assert.Equal(t, tc.want, condition(h.liveContent("content-leader"), snapshotv1alpha1.PodSnapshotConditionFailed).Reason)
			assert.NotContains(t, h.live(g.pods[0]).Labels, snapshotv1alpha1.CaptureEligibleLabel)

		})
	}
}

// See SNEP-324, Deadlines.
func TestGroupCheckpointIsBoundByTheGroupsDeadlineOnly(t *testing.T) {
	g := newCaptureGroup()
	var deadline time.Time
	t.Log("Start capture with a standalone timeout shorter than the group deadline")
	h := newCaptureHarness(t, g, withAttemptSession(captureGroupUID))
	h.setup().checkpointMember = func(ctx context.Context, _ CheckpointParams) (executor.CheckpointResult, error) {
		deadline, _ = ctx.Deadline()
		return executor.CheckpointResult{}, errors.New("stop once the deadline is read")
	}
	timeout := 60
	h.configureAgent().Checkpoint.TimeoutSeconds = &timeout

	h.step()
	h.capture(g.contents[0].Name)
	assert.WithinDuration(t, g.group.CreationTimestamp.Add(600*time.Second), deadline, time.Second,
		"checkpoint.timeoutSeconds does not bound a member, so it fails as the group does")
}

// See SNEP-324, Group checkpoint.
func TestCaptureMemberOf(t *testing.T) {
	for _, rankZeroMissing := range []bool{false, true} {
		t.Run(fmt.Sprintf("rank zero missing=%t", rankZeroMissing), func(t *testing.T) {
			t.Log("Resolve the SNEP capture member and its coordinator placement from recorded bindings")
			g := newCaptureGroup()
			wantNode := "node-a"
			if rankZeroMissing {
				g.group.Status.Members[0].SourcePod = nil
				wantNode = ""
			}
			h := newCaptureHarness(t, g)
			var lookedUp bool
			h.setup().sessionConfig = func(ctx context.Context, attempt, member string, node group.SessionNode) (coordinator.Config, error) {
				lookedUp = true
				assert.Equal(t, string(captureGroupUID), attempt)
				assert.Equal(t, "worker", member)
				deadline, ok := ctx.Deadline()
				assert.True(t, ok)
				assert.Equal(t, g.group.CreationTimestamp.Add(600*time.Second).Unix(), deadline.Unix())
				placement, err := node.Node(ctx)
				require.NoError(t, err)
				assert.Equal(t, wantNode, placement)
				return coordinator.Config{}, errors.New("stop after reading the group's placement")
			}
			h.step()
			h.capture(g.contents[1].Name)
			require.True(t, lookedUp, "capture status: %+v", h.liveContent(g.contents[1].Name).Status.Conditions)
			assert.Equal(t, reasonCoordinatorUnreachable, condition(h.liveContent(g.contents[1].Name), snapshotv1alpha1.PodSnapshotConditionFailed).Reason)
		})
	}

	t.Run("standalone capture reads no pod group object", func(t *testing.T) {
		t.Log("Route a standalone work order through the same queue")
		g := newCaptureGroup()
		content := g.contents[0]
		content.Spec.PodGroup = nil
		h := newCaptureHarness(t, g)
		reads := 0
		h.setSnapshotClient(withFailedReads(h.snapshots, func(obj client.Object) error {
			switch obj.(type) {
			case *snapshotv1alpha1.PodGroupSnapshot, *snapshotv1alpha1.PodGroupSnapshotContent:
				reads++
			}
			return nil
		}))
		dump := &fakeCheckpointer{}
		h.setup().checkpoint = dump.fn
		h.step()
		h.capture(content.Name)
		require.True(t, dump.wasCalled())
		assert.Zero(t, reads)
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
			t.Log("Reconcile an invalid group membership and inspect the recorded failure")
			h := newCaptureHarness(t, g, withPodGroups(!tc.off))
			h.setup().checkpointMember = fc.fnMember
			h.step()
			h.capture(g.contents[0].Name)
			failure := condition(h.liveContent(g.contents[0].Name), snapshotv1alpha1.PodSnapshotConditionFailed)
			require.NotNil(t, failure)
			assert.Equal(t, reasonInvalidPodGroupMember, failure.Reason)
			assert.Contains(t, failure.Message, tc.want)
			assert.False(t, fc.wasCalled())
			assert.Zero(t, h.joins.Load())
		})
	}
}

// See SNEP-324, Group checkpoint.
func TestCaptureWaitsForItsPinWithoutAnotherObjectEvent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		t.Log("Observe the SNEP capture's retry while its member pin is missing")
		g := newCaptureGroup()
		pin := g.group.Status.Members[0].PodSnapshot
		g.group.Status.Members[0].PodSnapshot = nil
		pod := g.pods[0]
		pod.Status.ContainerStatuses[0].Ready = false
		h := newCaptureHarness(t, g)
		h.captureSchedules = make(chan captureSchedule, 16)
		h.start()
		select {
		case retry := <-h.captureSchedules:
			assert.Equal(t, captureSchedule{name: "content-leader", delay: captureMemberRetryInterval}, retry)
		case <-time.After(5 * time.Second):
			t.Fatal("the capture did not schedule the missing pin retry")
		}
		assert.NotContains(t, h.live(pod).Labels, snapshotv1alpha1.CaptureEligibleLabel)

		t.Log("Record the pin on the group only, and observe readiness after the queued retry")
		g.group.Status.Members[0].PodSnapshot = pin
		h.apply(g.group)
		require.Eventually(t, func() bool {
			live, err := h.savedPod(pod)
			return err == nil && live.Labels[snapshotv1alpha1.CaptureEligibleLabel] == "true"
		}, 5*time.Second, time.Millisecond)
	})
}

// See SNEP-324, Group checkpoint.
func TestCaptureQueueCapsRetryDelay(t *testing.T) {
	for _, grouped := range []bool{true, false} {
		t.Run(fmt.Sprintf("grouped=%t", grouped), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				t.Log("Observe fourteen live-read failures and the fifteenth delivery through the capture queue")
				g := newCaptureGroup()
				content := g.contents[0]
				if !grouped {
					content.Spec.PodGroup = nil
				}
				h := newCaptureHarness(t, g)
				h.captureSchedules = make(chan captureSchedule, 32)
				require.NoError(t, h.snapshots.Delete(t.Context(), g.contents[1]))
				h.setSnapshotClient(withFailedReads(h.snapshots, func(obj client.Object) error {
					switch obj.(type) {
					case *corev1.Pod, *snapshotv1alpha1.PodGroupSnapshotContent:
						return errors.New("source read unavailable")
					default:
						return nil
					}
				}))
				var longest time.Duration
				h.step()
				for retry := 1; retry <= 15; retry++ {
					longest = max(longest, h.captureRetryDelay(content))
					require.Equal(t, retry, h.captureRetryCount(content.Name), "capture status: %+v", h.liveContent(content.Name).Status.Conditions)
				}
				t.Log("Only a group member caps the backoff at five seconds")
				if grouped {
					require.Len(t, h.captureSchedules, 15)
					var last captureSchedule
					for len(h.captureSchedules) > 0 {
						last = <-h.captureSchedules
						assert.Equal(t, content.Name, last.name)
						assert.LessOrEqual(t, last.delay, 5*time.Second)
					}
					assert.Equal(t, 5*time.Second, last.delay)
				} else {
					assert.Greater(t, longest, 5*time.Second)
				}
			})
		})
	}
}

// See SNEP-324, Failure handling and recovery.
func TestDeletedMemberRetriesSourceCleanup(t *testing.T) {
	g := newCaptureGroup()
	content := g.contents[0]
	t.Log("A failed capture keeps ownership while its recorded container cannot stop")
	h := newCaptureHarness(t, g, withAttemptSession(captureGroupUID))
	h.captureEnqueues = &queueAdds[string]{}
	h.setup().checkpointMember = func(ctx context.Context, p CheckpointParams) (executor.CheckpointResult, error) {
		if err := p.RecordStarted(ctx); err != nil {
			return executor.CheckpointResult{}, err
		}
		return executor.CheckpointResult{}, errors.New("dump failed")
	}
	h.stops.failFirst = 2 * wantContainerOperationAttempts

	var competitorCalls int
	h.setup().checkpoint = func(_ context.Context, params CheckpointParams) (*pagebroker.PublishedArtifact, error) {
		require.Equal(t, "competitor-uid", params.ContentUID)
		competitorCalls++
		return nil, nil
	}
	h.step()
	h.capture(content.Name)
	started := h.liveContent(content.Name)
	require.True(t, contentStarted(started))
	require.Len(t, h.stops.list(), wantContainerOperationAttempts)

	before := h.captureEnqueues.count(content.Name)
	require.NoError(t, h.snapshots.Delete(t.Context(), started))
	require.Eventually(t, func() bool { return h.captureEnqueues.count(content.Name) > before }, 5*time.Second, time.Millisecond)

	// A second work order targets the same source while the first is deleting.
	// Its own dispatch cannot take the container from cleanup.
	competitor := content.DeepCopy()
	competitor.Name, competitor.UID, competitor.ResourceVersion = "competitor", "competitor-uid", ""
	competitor.Spec.PodGroup = nil

	h.apply(competitor)
	h.observedContent(competitor, func(*snapshotv1alpha1.PodSnapshotContent) bool { return true })
	h.capture(competitor.Name)
	assert.Zero(t, competitorCalls, "the old source's pending stop holds the capture reservation")

	t.Log("Retain the deleted work order across a failed retry")
	h.capture(content.Name)
	require.Len(t, h.stops.list(), 2*wantContainerOperationAttempts)
	deleting := h.liveContent(content.Name)
	assert.NotNil(t, deleting.DeletionTimestamp)
	assert.Contains(t, deleting.Finalizers, snapshotv1alpha1.SnapshotSourceCleanupFinalizer)
	assert.False(t, isContentTerminal(deleting))

	successorAdds := h.captureEnqueues.count(competitor.Name)
	h.capture(content.Name)
	err := h.snapshots.Get(h.ctx, client.ObjectKeyFromObject(content), &snapshotv1alpha1.PodSnapshotContent{})
	require.True(t, apierrors.IsNotFound(err), "the stopped source releases the finalizer: %v", err)
	final := h.stops.list()
	require.Len(t, final, 2*wantContainerOperationAttempts+1)
	for _, id := range final {
		assert.Equal(t, "worker-0", id)
	}

	t.Log("Source cleanup wakes the competitor and the informer observes the predecessor's deletion")
	require.Eventually(t, func() bool {
		cached, err := h.controller.cachedContent(content.Name)
		return err == nil && cached == nil && h.captureEnqueues.count(competitor.Name) > successorAdds
	}, time.Second, time.Millisecond)
	h.capture(competitor.Name)
	assert.Equal(t, 1, competitorCalls)
}

// See SNEP-324, Deadlines.
func TestCapturePinWaitIsBoundByDeadline(t *testing.T) {
	for _, remaining := range []time.Duration{250 * time.Millisecond, 0} {
		t.Run(remaining.String(), func(t *testing.T) {
			g := newCaptureGroup()
			g.group.CreationTimestamp = metav1.NewTime(time.Now().Truncate(time.Second))
			g.group.Status.Members[0].PodSnapshot = nil
			t.Log("Use the injected clock to bound the wait for an operator pin")
			h := newCaptureHarness(t, g)
			deadline := g.group.CreationTimestamp.Add(time.Duration(g.group.Spec.DeadlineSeconds) * time.Second)
			h.at(deadline.Add(-remaining))
			h.captureSchedules = make(chan captureSchedule, 2)
			h.step()
			h.capture(g.contents[0].Name)
			assert.NotContains(t, h.live(g.pods[0]).Labels, snapshotv1alpha1.CaptureEligibleLabel)
			if remaining > 0 {
				select {
				case retry := <-h.captureSchedules:
					assert.Equal(t, captureSchedule{name: "content-leader", delay: remaining}, retry)
				default:
					t.Fatal("capture failed to schedule its next pass")
				}
			} else {
				assert.Empty(t, h.captureSchedules)
				failed := condition(h.liveContent(g.contents[0].Name), snapshotv1alpha1.PodSnapshotConditionFailed)
				require.NotNil(t, failed)
				assert.Equal(t, session.ReasonDeadlineExceeded, failed.Reason)
			}
		})
	}
}

// See SNEP-324, Session semantics.
func TestAttemptEndReason(t *testing.T) {
	t.Log("Classify a failure as local or reported by the session")
	deadline := time.Now()
	ended := fmt.Errorf("barrier net-freeze: %w", &session.AbortError{Reason: session.ReasonMemberFailed})
	assert.Equal(t, session.ReasonMemberFailed, attemptEndReason(ended, deadline, deadline.Add(-time.Minute)),
		"a member that failed because the attempt ended reports the attempt's reason")
	assert.Equal(t, session.ReasonCoordinatorLost, attemptEndReason(session.ErrCoordinatorLost, deadline, deadline.Add(-time.Minute)))
	assert.Empty(t, attemptEndReason(errors.New("CRIU failed"), deadline, deadline.Add(-time.Minute)),
		"a member that failed on its own reports its own reason")
	assert.Equal(t, session.ReasonDeadlineExceeded, attemptEndReason(context.DeadlineExceeded, deadline, deadline))
}

// See SNEP-324, Failure handling and recovery.
func TestDeletedCaptureMemberLeavesSourceAsFound(t *testing.T) {
	for _, finalizing := range []bool{false, true} {
		t.Run(fmt.Sprintf("finalizing-%t", finalizing), func(t *testing.T) {
			t.Log("Let the SNEP capture member wait for its checkpoint readiness")
			g := newCaptureGroup()
			pod, content := g.pods[0], g.contents[0]
			pod.Status.ContainerStatuses[0].Ready = false
			h := newCaptureHarness(t, g)
			dump := &fakeCheckpointer{}
			h.setup().checkpointMember = dump.fnMember
			h.start()
			require.Eventually(t, func() bool {
				live, err := h.savedPod(pod)
				return err == nil && live.Labels[snapshotv1alpha1.CaptureEligibleLabel] == "true"
			}, 5*time.Second, time.Millisecond)

			t.Log("Remove the work order and observe the source lose its capture label")
			if finalizing {
				content = h.liveContent(content.Name)
				content.Finalizers = []string{"test.example.com/artifact-cleanup"}
				require.NoError(t, h.snapshots.Update(t.Context(), content))
			}
			require.NoError(t, h.snapshots.Delete(t.Context(), content))
			require.Eventually(t, func() bool {
				live, err := h.savedPod(pod)
				return err == nil && live.Labels[snapshotv1alpha1.CaptureEligibleLabel] == ""
			}, 5*time.Second, time.Millisecond)
			if finalizing {
				content = h.liveContent(content.Name)
				require.NotNil(t, content.DeletionTimestamp)
				require.NoError(t, h.snapshots.Delete(t.Context(), g.snaps[0]))
				require.NoError(t, h.snapshots.Delete(t.Context(), g.group))
				content.Finalizers = nil
				require.NoError(t, h.snapshots.Update(t.Context(), content))
			}
			h.stop()
			assert.False(t, dump.wasCalled())
			assert.Empty(t, h.stops.list())
		})
	}
}

// See SNEP-324, Deadlines.
func TestGroupReadinessWaitRequeuesAtDeadline(t *testing.T) {
	t.Log("A group member not ready to checkpoint schedules a pass at the group deadline")
	g := newCaptureGroup()
	g.pods[0].Status.ContainerStatuses[0].Ready = false
	fc := &fakeCheckpointer{}
	h := newCaptureHarness(t, g)
	h.setup().checkpointMember = fc.fnMember
	h.captureSchedules = make(chan captureSchedule, 2)
	h.at(g.group.CreationTimestamp.Time.Truncate(time.Second))
	h.step()
	h.capture(g.contents[0].Name)
	select {
	case retry := <-h.captureSchedules:
		assert.Equal(t, captureSchedule{name: "content-leader", delay: 600 * time.Second}, retry)
	default:
		t.Fatal("the capture did not schedule its deadline")
	}
	assert.False(t, fc.wasCalled())
}

// TestGroupReadinessProbeIsBoundedByTheDeadline exercises a blocked probe
// and a probe that reports ready after the attempt expired.
func TestGroupReadinessProbeIsBoundedByTheDeadline(t *testing.T) {
	for _, reportsReady := range []bool{false, true} {
		t.Run(fmt.Sprintf("ready=%t", reportsReady), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				t.Log("Probe the source with one second left in the attempt")
				g := newCaptureGroup()
				g.group.Spec.DeadlineSeconds = 1
				g.contents[0].Spec.Containers = []snapshotv1alpha1.ContainerSnapshotConfig{{
					Name: "main",
					CheckpointReadinessProbe: &snapshotv1alpha1.CheckpointReadinessProbe{
						PeriodSeconds: 1, TimeoutSeconds: 60, SuccessThreshold: 1,
						HTTPGet: &snapshotv1alpha1.HTTPGetAction{Path: "/status", Port: intstr.FromInt32(8000)},
					},
				}}
				h := newCaptureHarness(t, g)
				probes := 0
				h.setup().hookHTTP = &http.Client{Transport: roundTrip(func(req *http.Request) (*http.Response, error) {
					probes++
					if reportsReady {
						time.Sleep(2 * time.Second)
						return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
					}
					<-req.Context().Done()
					return nil, req.Context().Err()
				})}
				h.step()

				t.Log("Expire the attempt before resolving a container for capture")
				deadline := g.group.CreationTimestamp.Add(time.Second)
				h.capture(g.contents[0].Name)
				if !reportsReady {
					assert.WithinDuration(t, deadline, time.Now(), 0)
				}
				require.Equal(t, 1, probes)
				assert.Empty(t, h.runtime.resolvedContainerIDs)
				live := h.liveContent(g.contents[0].Name)
				failed := condition(live, snapshotv1alpha1.PodSnapshotConditionFailed)
				require.NotNil(t, failed)
				assert.Equal(t, session.ReasonDeadlineExceeded, failed.Reason)
				assert.False(t, contentStarted(live))
			})
		})
	}
}

// TestCaptureDeleteAfterCacheEviction covers removing an original source's
// label after an informer removes the work order from its index.

// See SNEP-324, Group checkpoint.
func TestCaptureDeleteAfterCacheEviction(t *testing.T) {
	for _, tc := range []struct {
		name                             string
		started, replacement, patchFails bool
	}{
		{name: "unstarted"},
		{name: "started", started: true},
		{name: "source Pod replaced", replacement: true},
		{name: "label cleanup retries", patchFails: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newCaptureGroup()
			pod, content := g.pods[0], g.contents[0]
			pod.Labels[snapshotv1alpha1.CaptureEligibleLabel] = "true"
			if tc.started {
				meta.SetStatusCondition(&content.Status.Conditions, metav1.Condition{
					Type: snapshotv1alpha1.PodSnapshotConditionStarted, Status: metav1.ConditionTrue, Reason: "Started",
				})
			}
			if tc.replacement {
				pod.UID = "replacement"
			}
			failOnce := tc.patchFails
			h := newCaptureHarness(t, g)
			h.captureEnqueues = &queueAdds[string]{}
			h.setSnapshotClient(interceptor.NewClient(h.snapshots, interceptor.Funcs{
				Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
					if _, ok := obj.(*corev1.Pod); ok && failOnce {
						failOnce = false
						return errors.New("the API server could not remove the label")
					}
					return c.Patch(ctx, obj, patch, opts...)
				},
			}))
			t.Log("Wait for deletion to remove the work order from the informer")
			h.step()
			before := h.captureEnqueues.count(content.Name)
			require.NoError(t, h.snapshots.Delete(t.Context(), content))
			require.Eventually(t, func() bool { return h.captureEnqueues.count(content.Name) > before }, 5*time.Second, time.Millisecond)
			require.NoError(t, h.snapshots.Delete(t.Context(), g.snaps[0]))
			require.NoError(t, h.snapshots.Delete(t.Context(), g.group))

			t.Log("The deletion work carries the original source identity")
			h.capture(content.Name)
			if tc.patchFails {
				require.Positive(t, h.captureRetryCount(content.Name))
				assert.Contains(t, h.live(pod).Labels, snapshotv1alpha1.CaptureEligibleLabel)
				h.capture(content.Name)
			}

			_, labeled := h.live(pod).Labels[snapshotv1alpha1.CaptureEligibleLabel]
			assert.Equal(t, tc.started || tc.replacement, labeled)
		})
	}
}

// TestGroupCaptureDoesNotStopAnEndedSource checks how the controller applies
// the executor's evidence for failures after a successful dump.
// See SNEP-324, Group checkpoint.
func TestGroupCaptureDoesNotStopAnEndedSource(t *testing.T) {
	for _, cause := range []error{
		&executor.StepError{Step: executor.StepCommitCheckpoint, Err: errors.New("commit failed")},
		errors.New("failed to write checkpoint manifest"),
		&executor.StepError{Step: executor.StepCaptureOverlay, Err: errors.New("overlay capture failed")},
	} {
		t.Run(cause.Error(), func(t *testing.T) {
			g := newCaptureGroup()
			t.Log("Report a dump failure after its source has already ended")
			h := newCaptureHarness(t, g, withAttemptSession(captureGroupUID))
			h.setup().checkpointMember = func(ctx context.Context, params CheckpointParams) (executor.CheckpointResult, error) {
				if err := params.RecordStarted(ctx); err != nil {
					return executor.CheckpointResult{}, err
				}
				return executor.CheckpointResult{SourceEnded: true}, cause
			}

			h.step()
			h.capture(g.contents[0].Name)
			failed := h.liveContent(g.contents[0].Name)
			require.True(t, snapshotv1alpha1.IsPodSnapshotContentFailed(failed))
			h.observedContent(failed, snapshotv1alpha1.IsPodSnapshotContentFailed)
			h.capture(g.contents[0].Name)
			assert.Equal(t, failed.Status.Conditions, h.liveContent(g.contents[0].Name).Status.Conditions)
			assert.Empty(t, h.stops.list())
			assert.False(t, sawEventReason(h.pods, reasonSourcePodTerminated))
		})
	}
}

type testGroupJoiner struct {
	config func(context.Context, string, string, group.SessionNode) (coordinator.Config, error)
	join   func(context.Context, coordinator.Config) (*group.Member, error)
}

func (j *testGroupJoiner) Join(ctx context.Context, attempt, member string, node group.SessionNode) (*group.Member, error) {
	cfg, err := j.config(ctx, attempt, member, node)
	if err != nil {
		return nil, err
	}
	return j.join(ctx, cfg)
}

// TestCaptureRankZeroNode checks the same rank convention as the coordinator.
// See SNEP-324, Session semantics.
func TestCaptureRankZeroNode(t *testing.T) {
	t.Log("Look up the coordinator from the saved rank-zero source node")
	for _, tc := range []struct {
		name    string
		members []snapshotv1alpha1.PodGroupSnapshotMemberStatus
		want    string
	}{
		{name: "spec order wins over status order", members: []snapshotv1alpha1.PodGroupSnapshotMemberStatus{
			{ID: "peer", Rank: 1, SourcePod: &snapshotv1alpha1.PodGroupMemberSourcePod{NodeName: "node-peer"}},
			{ID: "leader", Rank: 0, SourcePod: &snapshotv1alpha1.PodGroupMemberSourcePod{NodeName: "node-leader"}},
		}, want: "node-leader"},
		{name: "rank zero has not been recorded", members: []snapshotv1alpha1.PodGroupSnapshotMemberStatus{
			{ID: "peer", Rank: 1, SourcePod: &snapshotv1alpha1.PodGroupMemberSourcePod{NodeName: "node-peer"}},
		}},
		{name: "rank zero has no source pin", members: []snapshotv1alpha1.PodGroupSnapshotMemberStatus{
			{ID: "leader", Rank: 0},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newCaptureGroup()
			g.group.Status.Members = tc.members
			reader := crfake.NewClientBuilder().WithScheme(contentScheme(t)).WithObjects(g.group).Build()
			node := captureSessionNode{reader: reader, key: client.ObjectKeyFromObject(g.group), uid: g.group.UID}
			got, err := node.Node(t.Context())
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

// TestGroupCaptureLeavesAReplacementSourceLabel protects the replacement Pod
// when a group work order still names the original UID.
// See SNEP-324, Failure handling and recovery.
func TestGroupCaptureLeavesAReplacementSourceLabel(t *testing.T) {
	g := newCaptureGroup()
	pod := g.pods[0]
	pod.UID = "replacement"
	pod.Labels[snapshotv1alpha1.CaptureEligibleLabel] = "true"
	fc := &fakeCheckpointer{}
	t.Log("Reconcile a work order after a different Pod replaces its source")
	h := newCaptureHarness(t, g)
	h.setup().checkpointMember = fc.fnMember

	h.step()
	h.capture(g.contents[0].Name)

	assert.Equal(t, "true", h.live(pod).Labels[snapshotv1alpha1.CaptureEligibleLabel])
	assert.False(t, fc.wasCalled())
}

// TestGroupCaptureDoesNotPublishReadyToAReplacement fences the conflict
// retry on the UID that produced the checkpoint.
// See SNEP-324, Failure handling and recovery.
func TestGroupCaptureDoesNotPublishReadyToAReplacement(t *testing.T) {
	g := newCaptureGroup()
	content := g.contents[0]
	replaced := false
	t.Log("Replace the work order while the Ready write is in flight")
	h := newCaptureHarness(t, g, withAttemptSession(captureGroupUID))
	h.setup().checkpointMember = func(ctx context.Context, params CheckpointParams) (executor.CheckpointResult, error) {
		return executor.CheckpointResult{}, params.RecordStarted(ctx)
	}
	h.setSnapshotClient(interceptor.NewClient(h.snapshots, interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			current, ok := obj.(*snapshotv1alpha1.PodSnapshotContent)
			if !ok || sub != "status" || !snapshotv1alpha1.IsPodSnapshotContentSucceeded(current) || replaced {
				return c.SubResource(sub).Patch(ctx, obj, patch, opts...)
			}
			var original snapshotv1alpha1.PodSnapshotContent
			require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(current), &original))
			require.NoError(t, c.Delete(ctx, &original))
			// Simulate an authorized removal of the finalizer before the
			// replacement is created. The Ready write must still use its UID.
			require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(current), &original))
			original.Finalizers = nil
			require.NoError(t, c.Update(ctx, &original))
			original.DeletionTimestamp = nil
			replacement := original.DeepCopy()
			replacement.ResourceVersion = ""
			replacement.UID = "replacement-content"
			replacement.Status = snapshotv1alpha1.PodSnapshotContentStatus{}
			require.NoError(t, c.Create(ctx, replacement))
			replaced = true
			return apierrors.NewConflict(podSnapshotContentGVR.GroupResource(), current.Name, errors.New("the work order was replaced"))
		},
	}))

	h.step()
	h.capture(content.Name)
	require.True(t, replaced)
	replacement := h.liveContent(content.Name)
	assert.Equal(t, "replacement-content", string(replacement.UID))
	assert.Empty(t, replacement.Status.Conditions)
	assert.Zero(t, h.captureRetryCount(content.Name))
}

// TestDeletedMemberPreservesTheNextCaptureWakeup checks both orders in which
// the new work order can appear around the old member's label cleanup.
// See SNEP-324, Failure handling and recovery.
func TestDeletedMemberPreservesTheNextCaptureWakeup(t *testing.T) {
	for _, duringPatch := range []bool{false, true} {
		t.Run(fmt.Sprintf("arrives-during-patch=%t", duringPatch), func(t *testing.T) {
			t.Log("Delete the original work order while a successor races label cleanup")
			g := newCaptureGroup()
			old, pod := g.contents[0], g.pods[0]
			pod.Labels[snapshotv1alpha1.CaptureEligibleLabel] = "true"
			h := newCaptureHarness(t, g)
			h.captureEnqueues = &queueAdds[string]{}
			next := old.DeepCopy()
			next.Name, next.UID, next.ResourceVersion = "next-content", "next-content-uid", ""
			arrival := &captureDuringLabelPatch{h: h, next: next}
			if duringPatch {
				h.setSnapshotClient(interceptor.NewClient(h.snapshots, interceptor.Funcs{Patch: arrival.patch}))
			}
			h.step()
			before := h.captureEnqueues.count(old.Name)
			require.NoError(t, h.snapshots.Delete(t.Context(), old))
			require.Eventually(t, func() bool { return h.captureEnqueues.count(old.Name) > before }, 5*time.Second, time.Millisecond)
			if !duringPatch {
				h.apply(next)
				h.observedContent(next, func(*snapshotv1alpha1.PodSnapshotContent) bool { return true })
			}
			h.capture(old.Name)

			if duringPatch {
				require.True(t, arrival.arrived)
				require.GreaterOrEqual(t, h.captureEnqueues.count(next.Name), 2, "the controller wakes the successor after its own add event")
			} else {
				assert.Equal(t, "true", h.live(pod).Labels[snapshotv1alpha1.CaptureEligibleLabel])
			}
		})
	}
}

type captureDuringLabelPatch struct {
	h       *groupHarness
	next    *snapshotv1alpha1.PodSnapshotContent
	arrived bool
}

func (a *captureDuringLabelPatch) patch(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	if _, pod := obj.(*corev1.Pod); pod && !a.arrived {
		a.arrived = true
		a.h.apply(a.next)
		a.h.observedContent(a.next, func(*snapshotv1alpha1.PodSnapshotContent) bool { return true })
		require.Eventually(a.h.t, func() bool { return a.h.captureEnqueues.count(a.next.Name) == 1 }, 5*time.Second, time.Millisecond)
	}
	return c.Patch(ctx, obj, patch, opts...)
}

// TestGroupCaptureWaitsForBinding covers the pre-admission binding fence.
func TestGroupCaptureWaitsForBinding(t *testing.T) {
	for _, tc := range []struct {
		name   string
		bound  *string
		expire bool
	}{
		{name: "unset, then bound"},
		{name: "bound to another content", bound: ptr.To("other")},
		{name: "unset at deadline", expire: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Log("Observe a pinned member whose child does not name its content")
			g := newCaptureGroup()
			child, content, pod := g.snaps[0], g.contents[0], g.pods[0]
			child.Status.BoundPodSnapshotContentName = tc.bound
			h := newCaptureHarness(t, g, withAttemptSession(captureGroupUID))
			fc := &fakeCheckpointer{}
			h.setup().checkpointMember = fc.fnMember
			h.captureSchedules = make(chan captureSchedule, 2)
			if tc.expire {
				h.at(g.group.CreationTimestamp.Add(time.Duration(g.group.Spec.DeadlineSeconds) * time.Second))
			}
			h.step()
			h.capture(content.Name)

			t.Log("Check that the member left the source alone before admission")
			live := h.liveContent(content.Name)
			assert.Zero(t, h.joins.Load())
			assert.False(t, fc.wasCalled())
			assert.Nil(t, condition(live, snapshotv1alpha1.PodSnapshotConditionStarted))
			assert.NotContains(t, h.live(pod).Labels, snapshotv1alpha1.CaptureEligibleLabel)
			assert.Empty(t, h.stops.list())
			if tc.expire {
				failed := condition(live, snapshotv1alpha1.PodSnapshotConditionFailed)
				require.NotNil(t, failed)
				assert.Equal(t, session.ReasonDeadlineExceeded, failed.Reason)
				assert.Empty(t, h.captureSchedules)
				return
			}

			require.Len(t, h.captureSchedules, 1)
			assert.Equal(t, captureSchedule{name: content.Name, delay: captureMemberRetryInterval}, <-h.captureSchedules)
			assert.Nil(t, condition(live, snapshotv1alpha1.PodSnapshotConditionFailed))

			t.Log("Bind the child to the work order and observe the next pass")
			require.NoError(t, h.snapshots.Get(t.Context(), client.ObjectKeyFromObject(child), child))
			child.Status.BoundPodSnapshotContentName = ptr.To(content.Name)
			require.NoError(t, h.snapshots.Update(t.Context(), child))
			h.capture(content.Name)
			assert.EqualValues(t, 1, h.joins.Load())
			assert.True(t, fc.wasCalled())
		})
	}
}

// TestGroupCaptureContainerLookupDeadline checks that an expired lookup never
// joins the group or reports the lookup result as the checkpoint outcome.
func TestGroupCaptureContainerLookupDeadline(t *testing.T) {
	for _, tc := range []struct {
		name      string
		lookupErr error
	}{
		{name: "lookup failed", lookupErr: errors.New("runtime unavailable")},
		{name: "lookup succeeded"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Log("Let the lookup cross the member deadline")
			g := newCaptureGroup()
			content := g.contents[0]
			h := newCaptureHarness(t, g, withAttemptSession(captureGroupUID))
			deadline := g.group.CreationTimestamp.Time.Truncate(time.Second).Add(time.Duration(g.group.Spec.DeadlineSeconds) * time.Second)
			var observed time.Time
			h.runtime.resolveContainerFn = func(ctx context.Context, _ string) (int, *specs.Spec, error) {
				observed, _ = ctx.Deadline()
				h.at(deadline)
				return 1, &specs.Spec{}, tc.lookupErr
			}
			h.step()
			h.capture(content.Name)

			t.Log("Verify the member reported expiry without joining")
			assert.True(t, deadline.Equal(observed), "expected %v, got %v", deadline, observed)
			failed := condition(h.liveContent(content.Name), snapshotv1alpha1.PodSnapshotConditionFailed)
			require.NotNil(t, failed)
			assert.Equal(t, session.ReasonDeadlineExceeded, failed.Reason)
			assert.Zero(t, h.joins.Load())
		})
	}
}
