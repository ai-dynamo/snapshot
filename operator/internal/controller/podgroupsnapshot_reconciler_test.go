// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-logr/logr/funcr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

const (
	pgNamespace      = "inference"
	pgAgentNamespace = "snapshot-system"
)

func testNodeAgentLabels() labels.Set {
	return labels.Set{"app.kubernetes.io/component": "snapshot-agent", "app.kubernetes.io/instance": "snapshot"}
}

func checkpointStore(objects ...client.Object) client.WithWatch {
	objects = slices.Clone(objects)
	for i, obj := range objects {
		objects[i] = obj.DeepCopyObject().(client.Object)
	}
	return fake.NewClientBuilder().WithScheme(snapshotReconcilerScheme()).WithObjects(objects...).
		WithStatusSubresource(&snapshotv1alpha1.PodGroupSnapshot{}, &snapshotv1alpha1.PodGroupSnapshotContent{},
			&snapshotv1alpha1.PodSnapshot{}, &snapshotv1alpha1.PodSnapshotContent{}, &snapshotv1alpha1.PodGroupRestore{}).
		WithIndex(&snapshotv1alpha1.PodSnapshot{}, podSnapshotBoundContentField, podSnapshotBoundContentIndexValues).
		WithIndex(&snapshotv1alpha1.PodGroupSnapshot{}, podGroupBoundContentField, podGroupBoundContentIndex).
		WithIndex(&snapshotv1alpha1.PodGroupSnapshot{}, podGroupUIDField, podGroupUIDIndex).
		WithIndex(&snapshotv1alpha1.PodGroupSnapshot{}, podGroupSnapshotSourceField, podGroupSnapshotSourceIndex).
		WithIndex(&snapshotv1alpha1.PodGroupSnapshot{}, podGroupAgentWaitField, podGroupSnapshotAgentWaitIndex).
		WithIndex(&snapshotv1alpha1.PodGroupRestore{}, podGroupRestoreSnapshotUIDField, podGroupRestoreSnapshotUIDIndex).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if obj.GetUID() == "" {
					obj.SetUID(types.UID(obj.GetName() + "-uid"))
				}
				return c.Create(ctx, obj, opts...)
			},
		}).Build()
}

func checkpointReconciler(cache client.Client, api client.Reader) (*PodGroupSnapshotReconciler, *record.FakeRecorder) {
	recorder := record.NewFakeRecorder(100)
	return &PodGroupSnapshotReconciler{
		Client: cache, NonCacheReadClient: api, Recorder: recorder,
		AgentNamespace: pgAgentNamespace, AgentSelector: labels.SelectorFromSet(testNodeAgentLabels()),
	}, recorder
}

// checkpointRequest is a PodGroupSnapshot named "group" whose members a, b, ... name the
// source Pods pod-a, pod-b, ...; it already holds its finalizer.
func checkpointRequest(ids ...string) *snapshotv1alpha1.PodGroupSnapshot {
	return &snapshotv1alpha1.PodGroupSnapshot{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "group",
			Namespace:         pgNamespace,
			UID:               "group-uid",
			CreationTimestamp: metav1.NewTime(time.Now().Add(-time.Minute).Truncate(time.Second)),
			Finalizers:        []string{snapshotv1alpha1.PodGroupInUseFinalizer},
		},
		Spec: *checkpointSpec(ids...),
	}
}

func checkpointRecord(group *snapshotv1alpha1.PodGroupSnapshot) *snapshotv1alpha1.PodGroupSnapshotContent {
	name := groupContentName(group)
	record := &snapshotv1alpha1.PodGroupSnapshotContent{
		ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID(name + "-uid")},
	}
	for _, member := range group.Spec.Members {
		record.Spec.Members = append(record.Spec.Members, snapshotv1alpha1.PodGroupSnapshotContentMember{ID: member.ID})
	}
	return record
}

func checkpointChild(group *snapshotv1alpha1.PodGroupSnapshot, rank int) *snapshotv1alpha1.PodSnapshot {
	return renderMemberPodSnapshot(group, rank, checkpointRecord(group), group.Spec.Members[rank].Source.PodRef.UID)
}

func getGroupContent(t *testing.T, r *PodGroupSnapshotReconciler) *snapshotv1alpha1.PodGroupSnapshotContent {
	t.Helper()
	record := &snapshotv1alpha1.PodGroupSnapshotContent{}
	require.NoError(t, r.Get(t.Context(), client.ObjectKey{Name: groupContentName(checkpointRequest())}, record))
	return record
}

func checkpointSourcePod(id, node string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "pod-" + id, Namespace: pgNamespace, UID: types.UID("pod-uid-" + id)},
		Spec:       corev1.PodSpec{NodeName: node},
	}
}

// testNodeAgent is a node agent Pod on node. protocols nil omits the annotation.
func testNodeAgent(node string, ready bool, protocols *string) *corev1.Pod {
	status := corev1.ConditionFalse
	if ready {
		status = corev1.ConditionTrue
	}
	agent := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "agent-" + node, Namespace: pgAgentNamespace, Labels: testNodeAgentLabels()},
		Spec:       corev1.PodSpec{NodeName: node},
		Status:     corev1.PodStatus{Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: status}}},
	}
	if protocols != nil {
		agent.Annotations = map[string]string{snapshotv1alpha1.PodGroupProtocolsAnnotation: *protocols}
	}
	return agent
}

func reconcileGroup(t *testing.T, r *PodGroupSnapshotReconciler) ctrl.Result {
	t.Helper()
	res, err := r.Reconcile(context.Background(),
		ctrl.Request{NamespacedName: types.NamespacedName{Namespace: pgNamespace, Name: "group"}})
	require.NoError(t, err)
	return res
}

func getGroup(t *testing.T, r *PodGroupSnapshotReconciler) *snapshotv1alpha1.PodGroupSnapshot {
	t.Helper()
	group := &snapshotv1alpha1.PodGroupSnapshot{}
	require.NoError(t, r.Get(context.Background(), types.NamespacedName{Namespace: pgNamespace, Name: "group"}, group))
	return group
}

func listMemberPodSnapshots(t *testing.T, r *PodGroupSnapshotReconciler) []snapshotv1alpha1.PodSnapshot {
	t.Helper()
	var snaps snapshotv1alpha1.PodSnapshotList
	require.NoError(t, r.List(context.Background(), &snaps, client.InNamespace(pgNamespace)))
	return snaps.Items
}

// drainEvents returns the events recorded so far.
func drainEvents(recorder *record.FakeRecorder) []string {
	var events []string
	for {
		select {
		case e := <-recorder.Events:
			events = append(events, e)
		default:
			return events
		}
	}
}

// reportCheckpointMember plays the agent and the PodSnapshot controller for member id: it
// binds the member's PodSnapshot to a content with contentConditions, and
// gives the PodSnapshot snapConditions.
func reportCheckpointMember(t *testing.T, r *PodGroupSnapshotReconciler, id string, contentConditions, snapConditions []metav1.Condition) {
	t.Helper()
	ctx := context.Background()
	snap := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(ctx, types.NamespacedName{Namespace: pgNamespace, Name: "group." + id}, snap))

	content := &snapshotv1alpha1.PodSnapshotContent{}
	err := r.Get(ctx, types.NamespacedName{Name: "content-" + id}, content)
	if apierrors.IsNotFound(err) {
		content = &snapshotv1alpha1.PodSnapshotContent{
			ObjectMeta: metav1.ObjectMeta{Name: "content-" + id},
			Spec: snapshotv1alpha1.PodSnapshotContentSpec{
				PodSnapshotRef: &snapshotv1alpha1.PodSnapshotReference{Namespace: pgNamespace, Name: snap.Name, UID: snap.UID},
				PodGroup:       snap.Spec.PodGroup.DeepCopy(),
				Source: &snapshotv1alpha1.PodSnapshotContentSource{
					PodRef: *snap.Spec.Source.PodRef, NodeName: "node-1",
				},
			},
		}
		require.NoError(t, r.Create(ctx, content))
	} else {
		require.NoError(t, err)
	}
	content.Status.Conditions = contentConditions
	require.NoError(t, r.Status().Update(ctx, content))

	snap.Status.BoundPodSnapshotContentName = ptr.To(content.Name)
	snap.Status.Conditions = snapConditions
	require.NoError(t, r.Status().Update(ctx, snap))
}

func TestPodGroupSnapshotReconciler_AddsFinalizerFirst(t *testing.T) {
	group := checkpointRequest("a")
	group.Finalizers = nil
	r, _ := checkpointReconciler(sharedCheckpointClients(newCheckpointFixture(group, withReadyCheckpointSources).objects()...))

	reconcileGroup(t, r)

	assert.Equal(t, []string{snapshotv1alpha1.PodGroupInUseFinalizer}, getGroup(t, r).Finalizers)
	assert.Empty(t, listMemberPodSnapshots(t, r), "the finalizer pass creates nothing")
}

// TestCreateMemberPodSnapshotsUsesRecordedRank checks that creation uses each
// member's recorded rank and source together.
func TestCreateMemberPodSnapshotsUsesRecordedRank(t *testing.T) {
	fixture := newCheckpointFixture(checkpointRequest("a", "b"), withCheckpointBinding)
	group := fixture.group
	members := group.Status.Members
	members[0], members[1] = members[1], members[0]
	r, _ := checkpointReconciler(sharedCheckpointClients(fixture.objects()...))
	observed := podGroupSnapshotObservation{
		groupContent: fixture.content,
		deadline:     time.Now().Add(time.Minute),
		members:      make([]podGroupMemberObservation, len(group.Spec.Members)),
	}
	require.NoError(t, r.createMemberPodSnapshots(t.Context(), getGroup(t, r), observed))
	for _, member := range group.Spec.Members {
		snap := &snapshotv1alpha1.PodSnapshot{}
		key := client.ObjectKey{Namespace: group.Namespace, Name: podGroupMemberPodSnapshotName(group, &member)}
		require.NoError(t, r.Get(t.Context(), key, snap))
		require.NotNil(t, snap.Spec.PodGroup)
		assert.Equal(t, member.Source.PodRef, snap.Spec.Source.PodRef)
		assert.Equal(t, member.ID, snap.Spec.PodGroup.MemberID)
	}
}

func TestPodGroupSnapshotReconciler_CreatesMembersWithDistinctNames(t *testing.T) {
	first := checkpointRequest("c")
	first.Name, first.UID = "a-b", "first-group"
	second := checkpointRequest("b-c")
	second.Name, second.UID = "a", "second-group"
	f := newCheckpointFixture(first, withReadyCheckpointSources)
	r, _ := checkpointReconciler(sharedCheckpointClients(append(f.objects(), second, checkpointSourcePod("b-c", "node-1"))...))

	for _, tc := range []struct {
		group *snapshotv1alpha1.PodGroupSnapshot
		child string
	}{
		{first, "a-b.c"},
		{second, "a.b-c"},
	} {
		for range 2 {
			_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(tc.group)})
			require.NoError(t, err)
		}
		child := &snapshotv1alpha1.PodSnapshot{}
		require.NoError(t, r.Get(t.Context(), client.ObjectKey{Namespace: pgNamespace, Name: tc.child}, child))
		assert.True(t, metav1.IsControlledBy(child, tc.group))
	}
}

func TestPodGroupSnapshotReconciler_CreatesMembersWithTheirOwnSettings(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		group := checkpointRequest("head", "worker")
		group.Spec.PodSnapshotMetadata = &snapshotv1alpha1.PodSnapshotTemplateMetadata{
			Labels:      map[string]string{"app": "model"},
			Annotations: map[string]string{"note": "serves HTTP"},
		}
		group.Spec.Members[0].PodSnapshotTemplate = &snapshotv1alpha1.PodGroupMemberTemplate{
			Containers: containerSettings("main"),
		}
		f := newCheckpointFixture(group, withReadyCheckpointSources)
		f.sources[1].Spec.NodeName = "node-2"
		r, recorder := checkpointReconciler(sharedCheckpointClients(append(f.objects(), testNodeAgent("node-2", true, ptr.To("v1,"+podGroupProtocolVersion)))...))

		reconcileGroup(t, r)
		res := reconcileGroup(t, r)

		snaps := listMemberPodSnapshots(t, r)
		require.Len(t, snaps, 2)
		byName := map[string]snapshotv1alpha1.PodSnapshot{snaps[0].Name: snaps[0], snaps[1].Name: snaps[1]}
		head, worker := byName["group.head"], byName["group.worker"]
		for _, snap := range []snapshotv1alpha1.PodSnapshot{head, worker} {
			require.NotEmpty(t, snap.Name)
			assert.True(t, metav1.IsControlledBy(&snap, group), snap.Name)
			assert.Equal(t, group.Spec.PodSnapshotMetadata.Labels, snap.Labels)
			assert.Equal(t, group.Spec.PodSnapshotMetadata.Annotations, snap.Annotations)
		}
		record := getGroupContent(t, r)
		assert.Equal(t, []snapshotv1alpha1.PodGroupSnapshotContentMember{{ID: "head"}, {ID: "worker"}}, record.Spec.Members)
		assert.Equal(t, groupContentName(group), record.Name)
		assert.Empty(t, record.OwnerReferences)
		assert.Empty(t, record.Finalizers)
		assert.Equal(t, &snapshotv1alpha1.PodGroupSnapshotMembership{
			ObjectIdentity: snapshotv1alpha1.ObjectIdentity{Name: record.Name, UID: record.UID},
			MemberID:       "head",
		}, head.Spec.PodGroup)
		assert.Equal(t, group.Spec.Members[0].Source, head.Spec.Source)
		assert.Equal(t, containerSettings("main"), head.Spec.Containers)

		assert.Equal(t, &snapshotv1alpha1.PodGroupSnapshotMembership{
			ObjectIdentity: snapshotv1alpha1.ObjectIdentity{Name: record.Name, UID: record.UID},
			MemberID:       "worker",
		}, worker.Spec.PodGroup)
		assert.Equal(t, group.Spec.Members[1].Source, worker.Spec.Source)
		assert.Nil(t, worker.Spec.Containers)

		got := getGroup(t, r)
		assert.Equal(t, &snapshotv1alpha1.ObjectIdentity{Name: record.Name, UID: record.UID}, got.Status.BoundGroupContentRef)
		admitted := requirePodGroupCondition(t, got.Status.Conditions, snapshotv1alpha1.PodGroupConditionAdmitted)
		assert.Equal(t, snapshotv1alpha1.PodGroupReasonAdmitting, admitted.Reason)
		assert.Equal(t, time.Until(got.CreationTimestamp.Add(600*time.Second)), res.RequeueAfter,
			"requeues at the deadline")

		// The PodSnapshots' events pin them.
		reconcileGroup(t, r)
		got = getGroup(t, r)
		require.Len(t, got.Status.Members, 2)
		for i, m := range got.Status.Members {
			assert.Equal(t, snapshotv1alpha1.CheckpointPhaseAdmitted, m.Phase, m.ID)
			assert.Equal(t, int32(i), m.Rank, m.ID)
			require.NotNil(t, m.PodSnapshot, m.ID)
			assert.Equal(t, "group."+m.ID, m.PodSnapshot.Name)
			assert.Equal(t, types.UID("group."+m.ID+"-uid"), m.PodSnapshot.UID)
		}
		assert.Equal(t, "node-1", got.Status.Members[0].SourcePod.NodeName)
		assert.Equal(t, "node-2", got.Status.Members[1].SourcePod.NodeName)
		assert.Empty(t, drainEvents(recorder), "nothing has turned True yet")
	})
}

func TestPodGroupSnapshotReconciler_RefusesBeforeCreatingAnything(t *testing.T) {
	otherSnap := func() *snapshotv1alpha1.PodSnapshot {
		return &snapshotv1alpha1.PodSnapshot{ObjectMeta: metav1.ObjectMeta{Name: "group.b", Namespace: pgNamespace, UID: "other"}}
	}
	for _, tc := range []struct {
		name                  string
		mutate                func(group *snapshotv1alpha1.PodGroupSnapshot) []client.Object
		wantReason            string
		wantInMsg             string
		phase                 corev1.PodPhase
		deleting, unscheduled bool
	}{
		{name: "succeeded", phase: corev1.PodSucceeded, wantReason: snapshotv1alpha1.PodGroupReasonRefused, wantInMsg: `member "b": source Pod "pod-b" is Succeeded`},
		{name: "failed", phase: corev1.PodFailed, wantReason: snapshotv1alpha1.PodGroupReasonRefused, wantInMsg: `member "b": source Pod "pod-b" is Failed`},
		{name: "being deleted", deleting: true, wantReason: snapshotv1alpha1.PodGroupReasonRefused, wantInMsg: `member "b": source Pod "pod-b" is being deleted`},
		{name: "being deleted before it is scheduled", deleting: true, unscheduled: true, wantReason: snapshotv1alpha1.PodGroupReasonRefused, wantInMsg: `member "b": source Pod "pod-b" is being deleted`},
		{
			name: "duplicate source Pods",
			mutate: func(group *snapshotv1alpha1.PodGroupSnapshot) []client.Object {
				group.Spec.Members[1].Source = group.Spec.Members[0].Source
				return nil
			},
			wantReason: snapshotv1alpha1.PodGroupReasonRefused,
			wantInMsg:  `members "a" and "b" name the same source Pod "pod-a"`,
		},
		{
			name: "a missing source Pod",
			mutate: func(group *snapshotv1alpha1.PodGroupSnapshot) []client.Object {
				group.Spec.Members[1].Source.PodRef.Name = "gone"
				return nil
			},
			wantReason: snapshotv1alpha1.PodGroupReasonRefused,
			wantInMsg:  `member "b": source Pod "gone" not found`,
		},
		{
			name: "a UID mismatch",
			mutate: func(group *snapshotv1alpha1.PodGroupSnapshot) []client.Object {
				group.Spec.Members[1].Source.PodRef.UID = "recreated"
				return nil
			},
			wantReason: snapshotv1alpha1.PodGroupReasonRefused,
			wantInMsg:  `member "b": ` + errPodSnapshotStalePodRef.Error(),
		},
		{
			name: "a name collision",
			mutate: func(*snapshotv1alpha1.PodGroupSnapshot) []client.Object {
				return []client.Object{otherSnap()}
			},
			wantReason: snapshotv1alpha1.PodGroupReasonRefused,
			wantInMsg:  `member "b": PodSnapshot "group.b" already exists and does not belong to this PodGroupSnapshot`,
		},
		{
			name: "a name collision with a PodSnapshot another PodGroupSnapshot controls",
			mutate: func(group *snapshotv1alpha1.PodGroupSnapshot) []client.Object {
				other := group.DeepCopy()
				other.Name, other.UID = "other", "other-uid"
				snap := checkpointChild(other, 1)
				snap.Name = "group.b"
				return []client.Object{snap}
			},
			wantReason: snapshotv1alpha1.PodGroupReasonRefused,
			wantInMsg:  `PodSnapshot "group.b" already exists`,
		},
		{
			name: "group metadata sets the SnapshotJob label",
			mutate: func(group *snapshotv1alpha1.PodGroupSnapshot) []client.Object {
				group.Spec.PodSnapshotMetadata = &snapshotv1alpha1.PodSnapshotTemplateMetadata{
					Labels: map[string]string{snapshotv1alpha1.SnapshotJobOwnerLabel: "x"},
				}
				return nil
			},
			wantReason: snapshotv1alpha1.ReasonInvalidSpec,
			wantInMsg:  "spec.podSnapshotMetadata.labels[" + snapshotv1alpha1.SnapshotJobOwnerLabel + "]: Forbidden: label is controller-owned",
		},
		{
			name: "group metadata sets the SnapshotJob UID label",
			mutate: func(group *snapshotv1alpha1.PodGroupSnapshot) []client.Object {
				group.Spec.PodSnapshotMetadata = &snapshotv1alpha1.PodSnapshotTemplateMetadata{
					Labels: map[string]string{snapshotv1alpha1.SnapshotJobOwnerUIDLabel: "x"},
				}
				return nil
			},
			wantReason: snapshotv1alpha1.ReasonInvalidSpec,
			wantInMsg:  "spec.podSnapshotMetadata.labels[" + snapshotv1alpha1.SnapshotJobOwnerUIDLabel + "]: Forbidden: label is controller-owned",
		},
		{
			name: "group metadata has an invalid label value",
			mutate: func(group *snapshotv1alpha1.PodGroupSnapshot) []client.Object {
				group.Spec.PodSnapshotMetadata = &snapshotv1alpha1.PodSnapshotTemplateMetadata{
					Labels: map[string]string{"role": "not a value"},
				}
				return nil
			},
			wantReason: snapshotv1alpha1.ReasonInvalidSpec,
			wantInMsg:  `spec.podSnapshotMetadata.labels: Invalid value: "not a value"`,
		},
		{
			name: "group metadata has an invalid annotation",
			mutate: func(group *snapshotv1alpha1.PodGroupSnapshot) []client.Object {
				group.Spec.PodSnapshotMetadata = &snapshotv1alpha1.PodSnapshotTemplateMetadata{
					Annotations: map[string]string{"bad annotation": "x"},
				}
				return nil
			},
			wantReason: snapshotv1alpha1.ReasonInvalidSpec,
			wantInMsg:  `spec.podSnapshotMetadata.annotations: Invalid value: "bad annotation"`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			group := checkpointRequest("a", "b")
			pod := checkpointSourcePod("b", "node-1")
			objs := []client.Object{group, checkpointSourcePod("a", "node-1"), pod}
			var extra []client.Object
			if tc.mutate != nil {
				// These refusals must win even with no agent available.
				extra = tc.mutate(group)
				objs = append(objs, extra...)
			} else {
				// Only the source Pod keeps the group from passing.
				pod.Status.Phase = tc.phase
				if tc.deleting {
					pod.DeletionTimestamp = ptr.To(metav1.Now())
					pod.Finalizers = []string{"test/hold"}
				}
				if tc.unscheduled {
					pod.Spec.NodeName = ""
				}
				objs = append(objs, testNodeAgent("node-1", true, ptr.To(podGroupProtocolVersion)))
			}
			r, recorder := checkpointReconciler(sharedCheckpointClients(objs...))

			res := reconcileGroup(t, r)

			assert.Zero(t, res.RequeueAfter)
			snaps := listMemberPodSnapshots(t, r)
			assert.Len(t, snaps, len(extra), "nothing is created")
			got := getGroup(t, r)
			assert.Nil(t, got.Status.BoundGroupContentRef)
			err := r.Get(t.Context(), client.ObjectKey{Name: groupContentName(got)}, &snapshotv1alpha1.PodGroupSnapshotContent{})
			assert.True(t, apierrors.IsNotFound(err), "group content lookup: %v", err)
			failed := requirePodGroupCondition(t, got.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed)
			assert.Equal(t, tc.wantReason, failed.Reason)
			if tc.mutate == nil {
				assert.Equal(t, tc.wantInMsg, failed.Message)
			} else {
				assert.Contains(t, failed.Message, tc.wantInMsg)
			}
			admitted := requirePodGroupCondition(t, got.Status.Conditions, snapshotv1alpha1.PodGroupConditionAdmitted)
			assert.Equal(t, metav1.ConditionFalse, admitted.Status)
			assert.Equal(t, tc.wantReason, admitted.Reason)
			for _, m := range got.Status.Members {
				assert.Equal(t, snapshotv1alpha1.CheckpointPhaseFailed, m.Phase, m.ID)
				assert.Equal(t, tc.wantReason, m.Reason, m.ID)
			}
			events := drainEvents(recorder)
			require.Len(t, events, 1)
			assert.True(t, strings.HasPrefix(events[0], "Warning "+tc.wantReason+" "), events[0])

			// Refused is final: nothing changes on the next pass.
			reconcileGroup(t, r)
			assert.Equal(t, got.ResourceVersion, getGroup(t, r).ResourceVersion)
		})
	}
}

func TestPodGroupSnapshotReconciler_AgentGate(t *testing.T) {
	otherRelease := testNodeAgent("node-1", true, ptr.To(podGroupProtocolVersion))
	otherRelease.Name = "agent-of-another-release"
	otherRelease.Labels = labels.Set{"app.kubernetes.io/component": "snapshot-agent", "app.kubernetes.io/instance": "other"}
	terminating := testNodeAgent("node-1", true, ptr.To(podGroupProtocolVersion))
	terminating.DeletionTimestamp = ptr.To(metav1.Now())
	terminating.Finalizers = []string{"test.example.com/hold"}

	for _, tc := range []struct {
		name      string
		agents    []client.Object
		wantInMsg string
	}{
		{
			name:      "no agent on the node",
			agents:    []client.Object{testNodeAgent("node-2", true, ptr.To(podGroupProtocolVersion)), otherRelease},
			wantInMsg: `node "node-1": no node agent Pod runs on it`,
		},
		{
			name:      "an agent that is not Ready",
			agents:    []client.Object{testNodeAgent("node-1", false, ptr.To(podGroupProtocolVersion))},
			wantInMsg: `node "node-1": agent Pod "agent-node-1" is not Ready`,
		},
		{
			name:      "a terminating agent that is still Ready",
			agents:    []client.Object{terminating},
			wantInMsg: `node "node-1": agent Pod "agent-node-1" is terminating`,
		},
		{
			name:      "an agent without the annotation",
			agents:    []client.Object{testNodeAgent("node-1", true, nil)},
			wantInMsg: `node "node-1": agent Pod "agent-node-1" does not support pod groups`,
		},
		{
			name:      "an agent without the current group protocol",
			agents:    []client.Object{testNodeAgent("node-1", true, ptr.To("v1"))},
			wantInMsg: `node "node-1": agent Pod "agent-node-1" supports group protocols "v1", not ` + podGroupProtocolVersion,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			objs := append([]client.Object{checkpointRequest("a", "b"), checkpointSourcePod("a", "node-1"), checkpointSourcePod("b", "node-1")}, tc.agents...)
			r, recorder := checkpointReconciler(sharedCheckpointClients(objs...))

			res := reconcileGroup(t, r)

			assert.Greater(t, res.RequeueAfter, 10*time.Second)
			assert.Empty(t, listMemberPodSnapshots(t, r))
			got := getGroup(t, r)
			admitted := requirePodGroupCondition(t, got.Status.Conditions, snapshotv1alpha1.PodGroupConditionAdmitted)
			assert.Equal(t, metav1.ConditionFalse, admitted.Status)
			assert.Equal(t, snapshotv1alpha1.PodGroupReasonAgentNotReady, admitted.Reason)
			assert.Equal(t, "waiting for the node agent on 1 node(s): "+tc.wantInMsg, admitted.Message)
			assert.Nil(t, meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed))
			for _, m := range got.Status.Members {
				assert.Equal(t, snapshotv1alpha1.CheckpointPhasePending, m.Phase, m.ID)
			}
			assert.Empty(t, drainEvents(recorder))
		})
	}

	t.Run("a rolling upgrade blocks work on both nodes", func(t *testing.T) {
		r, _ := checkpointReconciler(sharedCheckpointClients(checkpointRequest("a", "b"),
			checkpointSourcePod("a", "node-1"), checkpointSourcePod("b", "node-2"),
			testNodeAgent("node-1", true, ptr.To(podGroupProtocolVersion)),
			testNodeAgent("node-2", true, ptr.To("v2"))))
		reconcileGroup(t, r)
		reconcileGroup(t, r)
		admitted := requirePodGroupCondition(t, getGroup(t, r).Status.Conditions, snapshotv1alpha1.PodGroupConditionAdmitted)
		assert.Equal(t, snapshotv1alpha1.PodGroupReasonAgentNotReady, admitted.Reason)
		assert.Contains(t, admitted.Message, `node "node-2"`)
		assert.Empty(t, listMemberPodSnapshots(t, r))
	})

	t.Run("an agent that lists multiple compatible protocols passes", func(t *testing.T) {
		r, _ := checkpointReconciler(sharedCheckpointClients(checkpointRequest("a", "b"), checkpointSourcePod("a", "node-1"), checkpointSourcePod("b", "node-2"),
			testNodeAgent("node-1", true, ptr.To("v1,"+podGroupProtocolVersion)), testNodeAgent("node-2", true, ptr.To(podGroupProtocolVersion+", v1"))))
		reconcileGroup(t, r)
		reconcileGroup(t, r)
		assert.Len(t, listMemberPodSnapshots(t, r), 2)
	})

	t.Run("the first unready agent is stable across list order", func(t *testing.T) {
		first := testNodeAgent("node-1", false, ptr.To(podGroupProtocolVersion))
		last := first.DeepCopy()
		first.Name, last.Name = "agent-a", "agent-z"
		firstListed := last.Name
		store := checkpointStore(checkpointRequest("a"), checkpointSourcePod("a", "node-1"), first, last)
		observedCache := interceptor.NewClient(store, interceptor.Funcs{
			List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				if err := c.List(ctx, list, opts...); err != nil {
					return err
				}
				if pods, ok := list.(*corev1.PodList); ok {
					if len(pods.Items) != 2 {
						return fmt.Errorf("expected two agent Pods, got %d", len(pods.Items))
					}
					if pods.Items[0].Name != firstListed {
						pods.Items[0], pods.Items[1] = pods.Items[1], pods.Items[0]
					}
				}
				return nil
			},
		})
		r, _ := checkpointReconciler(observedCache, observedCache)

		reconcileGroup(t, r)

		got := getGroup(t, r)
		admitted := requirePodGroupCondition(t, got.Status.Conditions, snapshotv1alpha1.PodGroupConditionAdmitted)
		assert.Equal(t, snapshotv1alpha1.PodGroupReasonAgentNotReady, admitted.Reason)
		assert.Equal(t, `waiting for the node agent on 1 node(s): node "node-1": agent Pod "agent-a" is not Ready`, admitted.Message)

		firstListed = first.Name
		reconcileGroup(t, r)

		again := getGroup(t, r)
		assert.Equal(t, got.Status, again.Status)
		assert.Equal(t, got.ResourceVersion, again.ResourceVersion)
	})

	t.Run("every blocking node is named", func(t *testing.T) {
		r, _ := checkpointReconciler(sharedCheckpointClients(checkpointRequest("a", "b", "c"),
			checkpointSourcePod("a", "node-2"), checkpointSourcePod("b", "node-1"), checkpointSourcePod("c", "node-3"),
			testNodeAgent("node-1", false, ptr.To(podGroupProtocolVersion)), testNodeAgent("node-3", true, ptr.To(podGroupProtocolVersion))))
		reconcileGroup(t, r)
		admitted := requirePodGroupCondition(t, getGroup(t, r).Status.Conditions, snapshotv1alpha1.PodGroupConditionAdmitted)
		assert.Equal(t, `waiting for the node agent on 2 node(s): node "node-1": agent Pod "agent-node-1" is not Ready; `+
			`node "node-2": no node agent Pod runs on it`, admitted.Message)
	})
}

func TestPodGroupSnapshotReconciler_WaitsForAPreviousIncarnation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		group := checkpointRequest("a", "b")
		previous := group.DeepCopy()
		previous.UID = "previous-group-uid"
		leftover := checkpointChild(previous, 1)
		leftover.UID = "leftover-uid"
		r, recorder := checkpointReconciler(sharedCheckpointClients(append(newCheckpointFixture(group, withReadyCheckpointSources).objects(), leftover)...))

		res := reconcileGroup(t, r)

		assert.Equal(t, time.Until(group.CreationTimestamp.Add(600*time.Second)), res.RequeueAfter,
			"no polling: the leftover's deletion reconciles the group through Owns, which maps by owner name")
		assert.Len(t, listMemberPodSnapshots(t, r), 1, "nothing is created while the earlier group's PodSnapshot remains")
		got := getGroup(t, r)
		admitted := requirePodGroupCondition(t, got.Status.Conditions, snapshotv1alpha1.PodGroupConditionAdmitted)
		assert.Equal(t, snapshotv1alpha1.PodGroupReasonPreviousGroupCleanup, admitted.Reason)
		assert.Equal(t, `member "b": PodSnapshot "group.b" of an earlier PodGroupSnapshot "group" (uid "previous-group-uid") is being deleted`,
			admitted.Message)
		assert.Nil(t, meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed))
		assert.Empty(t, drainEvents(recorder))

		// Garbage collection removes it; admission then passes.
		require.NoError(t, r.Delete(context.Background(), leftover))
		reconcileGroup(t, r)
		reconcileGroup(t, r)
		snaps := listMemberPodSnapshots(t, r)
		require.Len(t, snaps, 2)
		for _, snap := range snaps {
			assert.True(t, metav1.IsControlledBy(&snap, group), snap.Name)
		}
	})
}

func TestPodGroupSnapshotReconciler_WaitsForUnscheduledSourcePod(t *testing.T) {
	f := newCheckpointFixture(checkpointRequest("a", "b"), withReadyCheckpointSources)
	f.sources[1].Spec.NodeName = ""
	r, _ := checkpointReconciler(sharedCheckpointClients(f.objects()...))

	res := reconcileGroup(t, r)

	assert.Greater(t, res.RequeueAfter, 10*time.Second)
	assert.Empty(t, listMemberPodSnapshots(t, r))
	admitted := requirePodGroupCondition(t, getGroup(t, r).Status.Conditions, snapshotv1alpha1.PodGroupConditionAdmitted)
	assert.Equal(t, snapshotv1alpha1.PodGroupReasonSourcePodUnscheduled, admitted.Reason)
	assert.Equal(t, `member "b": source Pod "pod-b" is not scheduled to a node yet`, admitted.Message)
}

func TestPodGroupSnapshotReconciler_DeadlineWhileWaiting(t *testing.T) {
	group := checkpointRequest("a")
	group.Spec.DeadlineSeconds = 120
	r, recorder := checkpointReconciler(sharedCheckpointClients(group, checkpointSourcePod("a", "node-1")))
	res := reconcileGroup(t, r)
	require.Greater(t, res.RequeueAfter, 10*time.Second)

	// Move the creation time back past the deadline.
	got := getGroup(t, r)
	got.CreationTimestamp = metav1.NewTime(got.CreationTimestamp.Add(-time.Hour))
	require.NoError(t, r.Update(context.Background(), got))
	res = reconcileGroup(t, r)

	assert.Zero(t, res.RequeueAfter)
	got = getGroup(t, r)
	failed := requirePodGroupCondition(t, got.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed)
	assert.Equal(t, snapshotv1alpha1.PodGroupReasonDeadlineExceeded, failed.Reason)
	assert.Equal(t, `the deadline of 120 seconds passed before admission completed; last admission check: `+
		`waiting for the node agent on 1 node(s): node "node-1": no node agent Pod runs on it`, failed.Message)
	assert.Equal(t, snapshotv1alpha1.CheckpointPhaseFailed, got.Status.Members[0].Phase)
	assert.Empty(t, listMemberPodSnapshots(t, r))
	assert.Equal(t, []string{"Warning DeadlineExceeded " + failed.Message}, drainEvents(recorder))
}

func TestPodGroupSnapshotReconciler_RestartMidwayCreatesTheRest(t *testing.T) {
	group := checkpointRequest("a", "b", "c")
	existing := checkpointChild(group, 0)
	existing.UID = "group-a-uid"
	group.Spec.Members[2].Source.PodRef.UID = ""
	replaced := checkpointSourcePod("c", "other-node")
	replaced.UID = "replacement-c"
	fixture := newCheckpointFixture(group, withCheckpointBinding)
	group = fixture.group
	var sourceReads []client.ObjectKey
	store := checkpointStore(append(fixture.objects(), existing, replaced)...)
	observedCache := interceptor.NewClient(store, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*corev1.Pod); ok {
				sourceReads = append(sourceReads, key)
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	r, recorder := checkpointReconciler(observedCache, observedCache)

	reconcileGroup(t, r)
	reconcileGroup(t, r)

	assert.Empty(t, sourceReads, "creation uses the recorded source pins")
	pins := map[string]types.UID{}
	for _, snap := range listMemberPodSnapshots(t, r) {
		pins[snap.Name] = snap.Spec.Source.PodRef.UID
	}
	assert.Equal(t, map[string]types.UID{"group.a": "pod-uid-a", "group.b": "pod-uid-b", "group.c": "pod-uid-c"}, pins)
	got := getGroup(t, r)
	assert.Equal(t, snapshotv1alpha1.CheckpointPhasePending, got.Status.Members[1].Phase)
	assert.Nil(t, got.Status.Members[1].PodSnapshot)
	assert.Equal(t, group.Status.Members[2].SourcePod, got.Status.Members[2].SourcePod)
	assert.Nil(t, meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed))
	admitted := requirePodGroupCondition(t, got.Status.Conditions, snapshotv1alpha1.PodGroupConditionAdmitted)
	assert.Equal(t, snapshotv1alpha1.PodGroupReasonAdmitting, admitted.Reason)
	assert.Equal(t, snapshotv1alpha1.CheckpointPhaseAdmitted, got.Status.Members[0].Phase)
	assert.Empty(t, drainEvents(recorder))
}

// The cache misses the pinned PodSnapshot. The live observation still sees
// it, so the operator keeps its phase and creates only the missing member.
func TestPodGroupSnapshotReconciler_NeverRefusesAGroupWhoseMemberWorkExists(t *testing.T) {
	group := checkpointRequest("a", "b")
	memberA := checkpointChild(group, 0)
	memberA.UID = "group-a-uid"
	group.Status.Members = []snapshotv1alpha1.PodGroupSnapshotMemberStatus{{
		ID: "a", PodSnapshot: &snapshotv1alpha1.ObjectIdentity{Name: memberA.Name, UID: memberA.UID},
		Phase: snapshotv1alpha1.CheckpointPhaseAdmitted,
	}}
	r, recorder := checkpointReconciler(checkpointClients(append(newCheckpointFixture(group, withCheckpointBinding).objects(), checkpointSourcePod("b", "node-1")),
		append(newCheckpointFixture(group, withCheckpointBinding).objects(), memberA.DeepCopy(), checkpointSourcePod("b", "node-1")),
	))

	reconcileGroup(t, r)
	reconcileGroup(t, r)

	got := getGroup(t, r)
	assert.Nil(t, meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed), "member work exists")
	for _, m := range got.Status.Members {
		assert.NotEqual(t, snapshotv1alpha1.CheckpointPhaseFailed, m.Phase, m.ID)
	}
	assert.Equal(t, snapshotv1alpha1.CheckpointPhaseAdmitted, got.Status.Members[0].Phase)
	assert.Equal(t, &snapshotv1alpha1.ObjectIdentity{Name: "group.a", UID: "group-a-uid"}, got.Status.Members[0].PodSnapshot)
	snaps := listMemberPodSnapshots(t, r)
	require.Len(t, snaps, 1, "member a's PodSnapshot is the API server's; only member b's is created")
	assert.Equal(t, "group.b", snaps[0].Name)
	assert.Empty(t, drainEvents(recorder))

	// The cache catches up: nothing changes.
	require.NoError(t, r.Create(context.Background(), memberA.DeepCopy()))
	reconcileGroup(t, r)
	got = getGroup(t, r)
	assert.Nil(t, meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed))
	assert.Equal(t, snapshotv1alpha1.CheckpointPhaseAdmitted, got.Status.Members[0].Phase)
	assert.Equal(t, &snapshotv1alpha1.ObjectIdentity{Name: "group.a", UID: "group-a-uid"}, got.Status.Members[0].PodSnapshot)
	assert.Len(t, listMemberPodSnapshots(t, r), 2)
}

func TestPodGroupSnapshotReconciler_AdmissionFindsOwnedMember(t *testing.T) {
	group := checkpointRequest("a")
	group.Status.TotalMembers = 1
	group.Status.Members = []snapshotv1alpha1.PodGroupSnapshotMemberStatus{
		checkpointMemberStatus("a", 0, snapshotv1alpha1.CheckpointPhasePending),
	}
	member := checkpointChild(group, 0)
	member.UID = "group-a-uid"
	source := checkpointSourcePod("a", "node-1")
	source.Status.Phase = corev1.PodFailed
	r, recorder := checkpointReconciler(sharedCheckpointClients(group, member, source))

	t.Log("Keep the unbound request pending while its own member exists")
	reconcileGroup(t, r)

	got := getGroup(t, r)
	assert.Nil(t, got.Status.BoundGroupContentRef)
	assert.Nil(t, meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed))
	require.Len(t, got.Status.Members, 1)
	assert.Equal(t, snapshotv1alpha1.CheckpointPhasePending, got.Status.Members[0].Phase)
	assert.Empty(t, drainEvents(recorder))
}

func TestPodGroupSnapshotReconciler_CreateMemberRequiresSourcePod(t *testing.T) {
	group := checkpointRequest("a")
	r, _ := checkpointReconciler(sharedCheckpointClients())

	err := r.createMemberPodSnapshot(t.Context(), group, 0, checkpointRecord(group), nil)

	require.EqualError(t, err, `member "a" has no recorded source Pod`)
	assert.Empty(t, listMemberPodSnapshots(t, r))
}

func TestPodGroupSnapshotReconciler_WaitsForWatchAfterANameRace(t *testing.T) {
	fixture := newCheckpointFixture(checkpointRequest("a"), withCheckpointBinding)
	group := fixture.group
	resource := snapshotv1alpha1.GroupVersion.WithResource("podsnapshots").GroupResource()
	store := checkpointStore(fixture.objects()...)
	observedCache := interceptor.NewClient(store, interceptor.Funcs{
		Create: func(_ context.Context, _ client.WithWatch, obj client.Object, _ ...client.CreateOption) error {
			return apierrors.NewAlreadyExists(resource, obj.GetName())
		},
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*snapshotv1alpha1.PodSnapshot); ok {
				return apierrors.NewForbidden(resource, key.Name, errors.New("denied"))
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	r, _ := checkpointReconciler(observedCache, observedCache)

	err := r.createMemberPodSnapshot(t.Context(), group, 0, checkpointRecord(group), group.Status.Members[0].SourcePod)

	require.NoError(t, err, "the attempt relies on the name watch after AlreadyExists")
}

func TestPodGroupSnapshotReconciler_DeletedPodSnapshotFailsItsMember(t *testing.T) {
	live := checkpointStore(newCheckpointFixture(checkpointRequest("a", "b"), withReadyCheckpointSources).objects()...)
	hideChild := false
	cache := interceptor.NewClient(live, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*snapshotv1alpha1.PodSnapshot); ok && hideChild && key.Name == "group.b" {
				return apierrors.NewNotFound(snapshotv1alpha1.GroupVersion.WithResource("podsnapshots").GroupResource(), key.Name)
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	r, recorder := checkpointReconciler(cache, live)
	reconcileGroup(t, r)
	reconcileGroup(t, r)
	reconcileGroup(t, r)
	require.Len(t, listMemberPodSnapshots(t, r), 2)
	ctx := context.Background()
	memberB := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(ctx, types.NamespacedName{Namespace: pgNamespace, Name: "group.b"}, memberB))

	t.Log("A cache miss alone changes nothing")
	hideChild = true

	reconcileGroup(t, r)
	assert.Equal(t, snapshotv1alpha1.CheckpointPhaseAdmitted, getGroup(t, r).Status.Members[1].Phase)

	require.NoError(t, r.Delete(ctx, memberB))
	res := reconcileGroup(t, r)

	snaps := listMemberPodSnapshots(t, r)
	require.Len(t, snaps, 1, "a member is never recreated")
	assert.Equal(t, "group.a", snaps[0].Name)
	got := getGroup(t, r)
	assert.Equal(t, snapshotv1alpha1.CheckpointPhaseFailed, got.Status.Members[1].Phase)
	assert.Equal(t, snapshotv1alpha1.ReasonPodSnapshotDeleted, got.Status.Members[1].Reason)
	assert.Equal(t, `PodSnapshot "group.b" was deleted before the member was checkpointed`, got.Status.Members[1].Message)
	assert.Nil(t, meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed),
		"the operator does not fail the group: member a's agent reports, or the deadline ends it")
	assert.Positive(t, res.RequeueAfter, "the deadline still applies")
	assert.Empty(t, drainEvents(recorder))
}

// TestPodGroupSnapshotReconciler_Lifecycle drives a group from admission to
// Ready and checks, at every step, that a freshly started reconciler derives
// the same status and emits nothing.
func TestPodGroupSnapshotReconciler_Lifecycle(t *testing.T) {
	r, recorder := checkpointReconciler(sharedCheckpointClients(newCheckpointFixture(checkpointRequest("a", "b"), withReadyCheckpointSources).objects()...))
	ready := groupTestCondition(snapshotv1alpha1.PodSnapshotConditionReady, "Ready")

	restartChecks := func(step string) {
		t.Helper()
		before := getGroup(t, r)
		fresh, freshRecorder := checkpointReconciler(r.Client, r.NonCacheReadClient)
		reconcileGroup(t, fresh)
		assert.Equal(t, before.ResourceVersion, getGroup(t, r).ResourceVersion, step)
		assert.Empty(t, drainEvents(freshRecorder), step)
	}

	t.Log("Publish the binding and create the members")
	reconcileGroup(t, r)
	reconcileGroup(t, r)
	reconcileGroup(t, r)
	admitting := getGroup(t, r).Status
	assert.Equal(t, ptr.To(int32(0)), admitting.CheckpointedMembers)
	assert.Equal(t, int32(2), admitting.TotalMembers)
	restartChecks("admitting")

	t.Log("Persist the first start report")
	reportCheckpointMember(t, r, "a", []metav1.Condition{checkpointStartedReport()}, nil)
	reconcileGroup(t, r)
	got := getGroup(t, r)
	assert.Equal(t, snapshotv1alpha1.CheckpointPhaseCheckpointing, got.Status.Members[0].Phase)
	assert.Equal(t, testMemberStartTime().Unix(), got.Status.Members[0].StartedAt.Unix())
	assert.Equal(t, []string{"Normal Committed the agents passed their admitted barrier, and the checkpoint has started"},
		drainEvents(recorder))
	restartChecks("committed")

	t.Log("Advance checkpoint progress as the artifacts become ready")
	reportCheckpointMember(t, r, "a", []metav1.Condition{checkpointStartedReport(), ready}, nil)
	reconcileGroup(t, r)
	partial := getGroup(t, r).Status
	assert.Equal(t, ptr.To(int32(1)), partial.CheckpointedMembers)
	assert.Equal(t, int32(2), partial.TotalMembers)

	reportCheckpointMember(t, r, "b", []metav1.Condition{checkpointStartedReport(), ready}, nil)
	res := reconcileGroup(t, r)
	assert.Zero(t, res.RequeueAfter, "no deadline requeue once every member is final")
	got = getGroup(t, r)
	readyCond := requirePodGroupCondition(t, got.Status.Conditions, snapshotv1alpha1.PodGroupConditionReady)
	assert.Equal(t, metav1.ConditionTrue, readyCond.Status)
	assert.Equal(t, ptr.To(int32(2)), got.Status.CheckpointedMembers)
	assert.Equal(t, int32(2), got.Status.TotalMembers)
	record := getGroupContent(t, r)
	contentReady := requirePodGroupCondition(t, record.Status.Conditions, snapshotv1alpha1.PodGroupConditionReady)
	assert.Equal(t, metav1.ConditionTrue, contentReady.Status)
	bindings := podGroupContentBindings(record.Status.Members)
	require.Len(t, bindings, 2)
	for _, m := range got.Status.Members {
		assert.Equal(t, snapshotv1alpha1.CheckpointPhaseCheckpointed, m.Phase, m.ID)
		assert.Equal(t, snapshotv1alpha1.ObjectIdentity{
			Name: "content-" + m.ID, UID: types.UID("content-" + m.ID + "-uid"),
		}, bindings[m.ID])
	}
	assert.Equal(t, []string{"Normal Checkpointed all 2 members are checkpointed"}, drainEvents(recorder))
	restartChecks("ready")

	t.Log("Withdraw readiness when a bound artifact disappears")
	require.NoError(t, r.Delete(context.Background(),
		&snapshotv1alpha1.PodSnapshotContent{ObjectMeta: metav1.ObjectMeta{Name: "content-b"}}))
	reconcileGroup(t, r)
	readyCond = requirePodGroupCondition(t, getGroup(t, r).Status.Conditions, snapshotv1alpha1.PodGroupConditionReady)
	assert.Equal(t, metav1.ConditionFalse, readyCond.Status)
	assert.Equal(t, snapshotv1alpha1.PodGroupReasonArtifactUnavailable, readyCond.Reason)
	withdrawn := getGroupContent(t, r)
	assert.Equal(t, record.Status.Members, withdrawn.Status.Members)
	contentReady = requirePodGroupCondition(t, withdrawn.Status.Conditions, snapshotv1alpha1.PodGroupConditionReady)
	assert.Equal(t, metav1.ConditionFalse, contentReady.Status)
	assert.Equal(t, readyCond.Reason, contentReady.Reason)
	assert.Equal(t, readyCond.Message, contentReady.Message)
	assert.Equal(t, []string{`Warning ArtifactUnavailable member "b" (rank 1) cannot be restored: its PodSnapshotContent is gone`},
		drainEvents(recorder))
	assert.Len(t, listMemberPodSnapshots(t, r), 2, "never recaptured")
	restartChecks("withdrawn")

	t.Log("Ignore a replacement with the same artifact name")
	replacement := memberContentReport("b", checkpointReadyReport())
	replacement.UID = "replacement-content-uid"
	require.NoError(t, r.Create(t.Context(), replacement))
	reconcileGroup(t, r)
	assert.Equal(t, withdrawn.Status, getGroupContent(t, r).Status, "a same-name replacement is not adopted")
	assert.Equal(t, readyCond, meta.FindStatusCondition(getGroup(t, r).Status.Conditions, snapshotv1alpha1.PodGroupConditionReady))
}

func TestPodGroupSnapshotReconciler_DoesNotRecreateLostRecord(t *testing.T) {
	group := checkpointRequest("a")
	r, recorder := checkpointReconciler(sharedCheckpointClients(newCheckpointFixture(group, withReadyCheckpointSources).objects()...))
	reconcileGroup(t, r)
	reconcileGroup(t, r)
	reconcileGroup(t, r)
	reportCheckpointMember(t, r, "a", []metav1.Condition{checkpointReadyReport()}, nil)
	reconcileGroup(t, r)
	assert.True(t, meta.IsStatusConditionTrue(getGroup(t, r).Status.Conditions, snapshotv1alpha1.PodGroupConditionReady))
	drainEvents(recorder)
	record := getGroupContent(t, r)
	require.NoError(t, r.Delete(t.Context(), record))

	reconcileGroup(t, r)

	got := getGroup(t, r)
	assert.Equal(t, &snapshotv1alpha1.ObjectIdentity{Name: record.Name, UID: record.UID}, got.Status.BoundGroupContentRef)
	assert.Equal(t, snapshotv1alpha1.CheckpointPhaseCheckpointed, got.Status.Members[0].Phase)
	ready := requirePodGroupCondition(t, got.Status.Conditions, snapshotv1alpha1.PodGroupConditionReady)
	assert.Equal(t, metav1.ConditionFalse, ready.Status)
	assert.Equal(t, snapshotv1alpha1.PodGroupReasonArtifactUnavailable, ready.Reason)
	assert.Equal(t, "the PodGroupSnapshotContent is gone", ready.Message)
	assert.True(t, apierrors.IsNotFound(r.Get(t.Context(), client.ObjectKeyFromObject(record), record)))
	require.Len(t, listMemberPodSnapshots(t, r), 1)
}

func TestPodGroupSnapshotReconciler_LeavesReplacementRecord(t *testing.T) {
	t.Run("a cached record cannot authorize member work", func(t *testing.T) {
		group := checkpointRequest("a")
		seed, _ := checkpointReconciler(sharedCheckpointClients(newCheckpointFixture(group, withCheckpointBinding).objects()...))

		t.Log("Persist the waiting status so the next pass can attempt creation")
		reconcileGroup(t, seed)
		group = getGroup(t, seed)
		record := getGroupContent(t, seed)
		replacement := record.DeepCopy()
		replacement.UID = "replacement-record-uid"
		r, _ := checkpointReconciler(checkpointClients([]client.Object{group, record}, []client.Object{group.DeepCopy(), replacement}))

		t.Log("Reject the cached record after checking its live UID")
		var logs []string
		logger := funcr.New(func(_, line string) { logs = append(logs, line) }, funcr.Options{Verbosity: 1})
		_, err := r.Reconcile(log.IntoContext(t.Context(), logger), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(group)})
		require.NoError(t, err)
		assert.Contains(t, strings.Join(logs, "\n"), "bound record UID changed")
		assert.Empty(t, listMemberPodSnapshots(t, r))
		assert.Equal(t, group.Status.BoundGroupContentRef, getGroup(t, r).Status.BoundGroupContentRef)
	})

	t.Run("a replacement cannot supply readiness and survives deletion", func(t *testing.T) {
		group := checkpointRequest("a")
		group.Status.Members = []snapshotv1alpha1.PodGroupSnapshotMemberStatus{
			checkpointMemberStatus("a", 0, snapshotv1alpha1.CheckpointPhaseCheckpointed),
		}
		group.Status.Conditions = []metav1.Condition{groupTestCondition(snapshotv1alpha1.PodGroupConditionReady, "Checkpointed")}
		fixture := newCheckpointFixture(group, withCheckpointBinding)
		group = fixture.group
		objs := fixture.objects()
		replacement := fixture.content
		replacement.UID = "replacement-record-uid"
		content := memberContentReport("a", checkpointReadyReport())
		replacement.Status = snapshotv1alpha1.PodGroupSnapshotContentStatus{
			Conditions: []metav1.Condition{groupTestCondition(snapshotv1alpha1.PodGroupConditionReady, "Checkpointed")},
			Members: []snapshotv1alpha1.PodGroupSnapshotContentMemberStatus{{
				ID: "a", Content: snapshotv1alpha1.ObjectIdentity{Name: content.Name, UID: content.UID},
			}},
		}
		var deletedKey client.ObjectKey
		var preconditions *metav1.Preconditions
		deleteAttempts := 0
		store := checkpointStore(append(objs, content)...)
		observedCache := interceptor.NewClient(store, interceptor.Funcs{
			Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
				if record, ok := obj.(*snapshotv1alpha1.PodGroupSnapshotContent); ok {
					deleteAttempts++
					deletedKey = client.ObjectKeyFromObject(record)
					preconditions = (&client.DeleteOptions{}).ApplyOptions(opts).Preconditions
					resource := snapshotv1alpha1.GroupVersion.WithResource("podgroupsnapshotcontents").GroupResource()
					return apierrors.NewConflict(resource, record.Name, errors.New("UID precondition failed"))
				}
				return c.Delete(ctx, obj, opts...)
			},
		})
		r, _ := checkpointReconciler(observedCache, store)

		reconcileGroup(t, r)

		stored := getGroup(t, r)
		ready := requirePodGroupCondition(t, stored.Status.Conditions, snapshotv1alpha1.PodGroupConditionReady)
		assert.Equal(t, metav1.ConditionFalse, ready.Status)
		assert.Equal(t, snapshotv1alpha1.PodGroupReasonArtifactUnavailable, ready.Reason)
		assert.Equal(t, "the PodGroupSnapshotContent is gone", ready.Message)
		assert.Equal(t, group.Status.BoundGroupContentRef, stored.Status.BoundGroupContentRef)
		assert.Equal(t, replacement.Status, getGroupContent(t, r).Status)

		require.NoError(t, r.Delete(t.Context(), stored))
		reconcileGroup(t, r)

		assert.Equal(t, group.Status.BoundGroupContentRef.Name, deletedKey.Name)
		require.NotNil(t, preconditions)
		require.NotNil(t, preconditions.UID)
		assert.Equal(t, group.Status.BoundGroupContentRef.UID, *preconditions.UID)
		assert.Equal(t, 1, deleteAttempts)
		assert.True(t, apierrors.IsNotFound(r.Get(t.Context(), client.ObjectKeyFromObject(group), group)))
		assert.Equal(t, replacement.UID, getGroupContent(t, r).UID)
	})
}

func TestPodGroupSnapshotReconciler_MemberFailure(t *testing.T) {
	failed := groupTestCondition(snapshotv1alpha1.PodSnapshotConditionFailed, "SourcePodGone")
	setup := func(t *testing.T) (*PodGroupSnapshotReconciler, *record.FakeRecorder) {
		r, recorder := checkpointReconciler(sharedCheckpointClients(newCheckpointFixture(checkpointRequest("a", "b"), withReadyCheckpointSources).objects()...))
		reconcileGroup(t, r)
		reconcileGroup(t, r)

		// Member b fails before any member is seen to start. Member a may
		// still start, so the group is not Refused yet.
		reportCheckpointMember(t, r, "b", []metav1.Condition{failed}, []metav1.Condition{failed})
		reconcileGroup(t, r)
		got := getGroup(t, r)
		require.Equal(t, snapshotv1alpha1.CheckpointPhaseFailed, got.Status.Members[1].Phase)
		assert.Equal(t, ptr.To(int32(0)), got.Status.CheckpointedMembers)
		assert.Equal(t, int32(2), got.Status.TotalMembers)
		require.Nil(t, meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed))
		require.Empty(t, drainEvents(recorder))
		return r, recorder
	}

	t.Run("then a's Started arrives: MemberFailed", func(t *testing.T) {
		r, recorder := setup(t)
		reportCheckpointMember(t, r, "a", []metav1.Condition{checkpointStartedReport()}, nil)
		reconcileGroup(t, r)

		cond := requirePodGroupCondition(t, getGroup(t, r).Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed)
		assert.Equal(t, snapshotv1alpha1.PodGroupReasonMemberFailed, cond.Reason)
		assert.Equal(t, `member "b" (rank 1) failed with SourcePodGone: SourcePodGone message`, cond.Message)
		assert.Equal(t, []string{
			"Normal Committed the agents passed their admitted barrier, and the checkpoint has started",
			"Warning MemberFailed " + cond.Message,
		}, drainEvents(recorder))
	})

	t.Run("then a reports the session's Refused: Refused, naming b", func(t *testing.T) {
		r, recorder := setup(t)
		refused := groupTestCondition(snapshotv1alpha1.PodSnapshotConditionFailed, "Refused")
		reportCheckpointMember(t, r, "a", []metav1.Condition{refused}, []metav1.Condition{refused})
		reconcileGroup(t, r)

		cond := requirePodGroupCondition(t, getGroup(t, r).Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed)
		assert.Equal(t, snapshotv1alpha1.PodGroupReasonRefused, cond.Reason)
		assert.Equal(t, `member "b" (rank 1) failed with SourcePodGone: SourcePodGone message`, cond.Message)
		assert.Equal(t, []string{"Warning Refused " + cond.Message}, drainEvents(recorder))
	})

	t.Run("a checkpointed member counts despite its peer failing", func(t *testing.T) {
		r, _ := setup(t)
		reportCheckpointMember(t, r, "a", []metav1.Condition{checkpointStartedReport(), checkpointReadyReport()}, nil)
		reconcileGroup(t, r)

		got := getGroup(t, r)
		assert.Equal(t, ptr.To(int32(1)), got.Status.CheckpointedMembers)
		assert.Equal(t, int32(2), got.Status.TotalMembers)
		failed := requirePodGroupCondition(t, got.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed)
		assert.Equal(t, snapshotv1alpha1.PodGroupReasonMemberFailed, failed.Reason)
	})
}

func TestPodGroupSnapshotRequeue(t *testing.T) {
	for _, tc := range []struct {
		name     string
		untilEnd time.Duration
		phases   []snapshotv1alpha1.CheckpointPhase
		want     time.Duration
	}{
		{"admission waits", time.Hour, []snapshotv1alpha1.CheckpointPhase{"Pending"}, time.Hour},
		{"admission waits near the deadline", 3 * time.Second, []snapshotv1alpha1.CheckpointPhase{"Pending"}, 3 * time.Second},
		{"a member runs", time.Hour, []snapshotv1alpha1.CheckpointPhase{"Checkpointing"}, time.Hour},
		{"failed while a member runs", time.Hour, []snapshotv1alpha1.CheckpointPhase{"Failed", "Checkpointing"}, time.Hour},
		{"ended", time.Hour, []snapshotv1alpha1.CheckpointPhase{"Failed", "Failed"}, 0},
		{"past the deadline", -time.Second, []snapshotv1alpha1.CheckpointPhase{"Checkpointing"}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var members []snapshotv1alpha1.PodGroupSnapshotMemberStatus
			for _, phase := range tc.phases {
				members = append(members, snapshotv1alpha1.PodGroupSnapshotMemberStatus{Phase: phase})
			}
			synctest.Test(t, func(t *testing.T) {
				now := time.Now()
				assert.Equal(t, tc.want, podGroupDeadlineRequeue(now.Add(tc.untilEnd), now, podGroupSnapshotMemberViews(members)))
			})
		})
	}
}

func TestPodGroupSnapshotReconciler_Deletion(t *testing.T) {
	started := []metav1.Condition{checkpointStartedReport()}
	ready := []metav1.Condition{checkpointStartedReport(), checkpointReadyReport()}
	cancelled := []metav1.Condition{checkpointFailedReport("Cancelled")}
	dumpFailed := []metav1.Condition{checkpointStartedReport(), checkpointFailedReport("CriuDumpFailed")}
	lost := []metav1.Condition{checkpointStartedReport(), checkpointFailedReport("CoordinatorLost")}
	type report struct {
		id                string
		content, snapshot []metav1.Condition
	}
	type step struct {
		name                    string
		reports                 []report
		deleteMember            string
		expire, released, ready bool
		reason, message         string
		wantPhases              []snapshotv1alpha1.CheckpointPhase
		children                *int
		wantRequeue             bool
		events                  []string
	}
	for _, tc := range []struct {
		name                         string
		sourceReady, hold, committed bool
		beforeDelete                 []report
		steps                        []step
	}{
		{name: "no member work", hold: true, steps: []step{{
			name: "cancel and release", released: true, reason: snapshotv1alpha1.PodGroupReasonCancelled,
			events: []string{"Warning Cancelled " + podGroupCancelledMessage},
		}}},
		{name: "members with work must all report", sourceReady: true, steps: []step{
			{name: "wait for reports", children: ptr.To(2),
				wantPhases: []snapshotv1alpha1.CheckpointPhase{snapshotv1alpha1.CheckpointPhaseAdmitted, snapshotv1alpha1.CheckpointPhaseAdmitted}},
			{name: "one report is not enough", reports: []report{{id: "a", snapshot: cancelled}}},
			{name: "every member reported", reports: []report{{id: "b", snapshot: cancelled}}, released: true},
		}},
		{name: "members start after deletion and succeed", sourceReady: true, hold: true, steps: []step{
			{name: "wait for reports"},
			{name: "both members start", reports: []report{{id: "a", content: started}, {id: "b", content: started}}},
			{name: "both are ready", reports: []report{{id: "a", content: ready}, {id: "b", content: ready}}, released: true, ready: true},
		}},
		{name: "members start after deletion and one fails", sourceReady: true, hold: true, steps: []step{
			{name: "wait for reports"},
			{name: "both members start", reports: []report{{id: "a", content: started}, {id: "b", content: started}}},
			{name: "one reports failure", reports: []report{{"a", dumpFailed, dumpFailed}, {id: "b", content: ready}},
				released: true, reason: snapshotv1alpha1.PodGroupReasonMemberFailed},
		}},
		{name: "the deadline ends the wait", sourceReady: true, steps: []step{
			{name: "wait for reports"},
			{name: "deadline passes", expire: true, released: true},
		}},
		{name: "held while a started member runs", sourceReady: true, beforeDelete: []report{{id: "a", content: started}}, steps: []step{
			{name: "wait with the deadline still running", wantRequeue: true, children: ptr.To(2)},
			{name: "both are ready", reports: []report{{id: "a", content: ready}, {id: "b", content: ready}}, released: true},
		}},
		{name: "foreground deletion of a committed group", sourceReady: true, committed: true,
			beforeDelete: []report{{id: "a", content: started}, {id: "b", content: started}}, steps: []step{
				{name: "one child is garbage-collected", deleteMember: "a",
					wantPhases: []snapshotv1alpha1.CheckpointPhase{snapshotv1alpha1.CheckpointPhaseFailed, snapshotv1alpha1.CheckpointPhaseCheckpointing},
					reason:     snapshotv1alpha1.PodGroupReasonMemberFailed,
					message:    `member "a" (rank 0) failed with PodSnapshotDeleted: PodSnapshot "group.a" was deleted before the member was checkpointed`},
				{name: "all children are garbage-collected", deleteMember: "b", released: true},
			}},
		{name: "a member continues dumping after the group fails", sourceReady: true,
			beforeDelete: []report{{"a", dumpFailed, dumpFailed}, {id: "b", content: started}}, steps: []step{
				{name: "wait for the running member", reason: snapshotv1alpha1.PodGroupReasonMemberFailed},
				{name: "the last member reports", reports: []report{{"b", lost, lost}}, released: true},
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			group := checkpointRequest("a", "b")
			if tc.hold {
				group.Finalizers = append(group.Finalizers, "test.example.com/observe")
			}
			f := newCheckpointFixture(group, withReadyCheckpointSources)
			if !tc.sourceReady {
				f.agent = nil
			}
			r, recorder := checkpointReconciler(sharedCheckpointClients(f.objects()...))
			reconcileGroup(t, r)
			if tc.sourceReady {
				reconcileGroup(t, r)
			} else {
				require.Empty(t, listMemberPodSnapshots(t, r))
			}
			for _, report := range tc.beforeDelete {
				reportCheckpointMember(t, r, report.id, report.content, report.snapshot)
			}
			if tc.committed {
				reconcileGroup(t, r)
			}
			require.NoError(t, r.Delete(t.Context(), getGroup(t, r)))
			drainEvents(recorder)

			for _, step := range tc.steps {
				if len(tc.steps) > 1 {
					t.Log(step.name)
				}
				for _, report := range step.reports {
					reportCheckpointMember(t, r, report.id, report.content, report.snapshot)
				}
				if step.deleteMember != "" {
					require.NoError(t, r.Delete(t.Context(), &snapshotv1alpha1.PodSnapshot{
						ObjectMeta: metav1.ObjectMeta{Name: "group." + step.deleteMember, Namespace: pgNamespace},
					}))
				}
				if step.expire {
					got := getGroup(t, r)
					got.CreationTimestamp = metav1.NewTime(got.CreationTimestamp.Add(-time.Hour))
					require.NoError(t, r.Update(t.Context(), got))
				}
				result := reconcileGroup(t, r)
				if step.released && !tc.hold {
					err := r.Get(t.Context(), client.ObjectKeyFromObject(group), &snapshotv1alpha1.PodGroupSnapshot{})
					assert.True(t, apierrors.IsNotFound(err), "released: %v", err)
					continue
				}
				got := getGroup(t, r)
				assert.Equal(t, !step.released, slices.Contains(got.Finalizers, snapshotv1alpha1.PodGroupInUseFinalizer))
				if step.reason == "" {
					assert.Nil(t, meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed))
				} else {
					failed := requirePodGroupCondition(t, got.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed)
					assert.Equal(t, step.reason, failed.Reason)
					if step.message != "" {
						assert.Equal(t, step.message, failed.Message)
						assert.Equal(t, []string{"Warning MemberFailed " + failed.Message}, drainEvents(recorder))
					}
				}
				if step.ready {
					assert.True(t, meta.IsStatusConditionTrue(got.Status.Conditions, snapshotv1alpha1.PodGroupConditionReady))
				}
				if step.wantPhases != nil {
					require.Len(t, got.Status.Members, len(step.wantPhases))
					for i, phase := range step.wantPhases {
						assert.Equal(t, phase, got.Status.Members[i].Phase, got.Status.Members[i].ID)
					}
				}
				if step.children != nil {
					assert.Len(t, listMemberPodSnapshots(t, r), *step.children)
				}
				if step.wantRequeue {
					assert.Positive(t, result.RequeueAfter)
				}
				if step.events != nil {
					assert.Equal(t, step.events, drainEvents(recorder))
				}
			}
			if tc.hold {
				got := getGroup(t, r)
				got.Finalizers = nil
				require.NoError(t, r.Update(t.Context(), got))
				err := r.Get(t.Context(), client.ObjectKeyFromObject(group), &snapshotv1alpha1.PodGroupSnapshot{})
				assert.True(t, apierrors.IsNotFound(err), "released: %v", err)
			}
		})
	}

	t.Run("a member with work keeps the group before its start is cached", func(t *testing.T) {
		group := checkpointRequest("a", "b")
		group.DeletionTimestamp = ptr.To(metav1.Now())
		group.Status.Members = []snapshotv1alpha1.PodGroupSnapshotMemberStatus{
			checkpointMemberStatus("a", 0, snapshotv1alpha1.CheckpointPhaseAdmitted),
			checkpointMemberStatus("b", 1, snapshotv1alpha1.CheckpointPhaseAdmitted),
		}
		fixture := newCheckpointFixture(group, withCheckpointBinding)
		group = fixture.group
		objs := fixture.objects()
		record := fixture.content
		for _, id := range []string{"a", "b"} {
			content := memberContentReport(id)
			record.Status.Members = append(record.Status.Members, snapshotv1alpha1.PodGroupSnapshotContentMemberStatus{
				ID: id, Content: snapshotv1alpha1.ObjectIdentity{Name: content.Name, UID: content.UID},
			})
		}
		r, recorder := checkpointReconciler(checkpointClients(slices.Concat(objs, newCheckpointMemberFixture(group, 0, nil, nil).objects(), newCheckpointMemberFixture(group, 1, nil, nil).objects()),
			slices.Concat(objs,
				newCheckpointMemberFixture(group, 0, nil, []metav1.Condition{checkpointStartedReport()}).objects(), newCheckpointMemberFixture(group, 1, nil, nil).objects()),
		))

		res := reconcileGroup(t, r)

		got := getGroup(t, r)
		assert.Contains(t, got.Finalizers, snapshotv1alpha1.PodGroupInUseFinalizer, "the finalizer is kept")
		assert.Nil(t, meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed), "no Cancelled")
		assert.Equal(t, snapshotv1alpha1.CheckpointPhaseAdmitted, got.Status.Members[0].Phase)
		assert.Nil(t, got.Status.Members[0].StartedAt)
		assert.Positive(t, res.RequeueAfter, "the deadline still applies")
		assert.Empty(t, drainEvents(recorder), "waiting on work makes no final decision that needs live confirmation")
	})
}

func TestPodGroupSnapshotReconciler_PinsSourcesFromLiveAdmission(t *testing.T) {
	group := checkpointRequest("a", "b")
	for i := range group.Spec.Members {
		group.Spec.Members[i].Source.PodRef.UID = ""
	}
	replacement := checkpointSourcePod("a", "node-1")
	replacement.UID = "replacement-source"
	live := []client.Object{replacement, checkpointSourcePod("b", "node-1"), testNodeAgent("node-1", true, ptr.To(podGroupProtocolVersion))}
	r, _ := checkpointReconciler(checkpointClients(newCheckpointFixture(group, withReadyCheckpointSources).objects(),
		slices.Concat([]client.Object{group}, live),
	))

	reconcileGroup(t, r)
	reconcileGroup(t, r)

	pins := map[string]types.UID{}
	for _, snap := range listMemberPodSnapshots(t, r) {
		pins[snap.Name] = snap.Spec.Source.PodRef.UID
	}
	assert.Equal(t, map[string]types.UID{"group.a": replacement.UID, "group.b": "pod-uid-b"}, pins)
	assert.Empty(t, getGroup(t, r).Spec.Members[0].Source.PodRef.UID, "the pin is on the child")
}

func TestPodGroupSnapshotReconciler_KeepsCheckedUIDAcrossRecordCreation(t *testing.T) {
	group := checkpointRequest("a")
	group.Spec.Members[0].Source.PodRef.UID = ""
	store := checkpointStore(newCheckpointFixture(group, withReadyCheckpointSources).objects()...)
	observedCache := interceptor.NewClient(store, interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if err := c.Create(ctx, obj, opts...); err != nil {
				return err
			}
			if _, ok := obj.(*snapshotv1alpha1.PodGroupSnapshotContent); ok {
				pod := checkpointSourcePod("a", "node-1")
				if err := c.Delete(ctx, pod); err != nil {
					return err
				}
				pod.UID = "replacement-source"
				return c.Create(ctx, pod)
			}
			return nil
		},
	})
	r, _ := checkpointReconciler(observedCache, observedCache)

	reconcileGroup(t, r)
	reconcileGroup(t, r)

	snaps := listMemberPodSnapshots(t, r)
	require.Len(t, snaps, 1)
	assert.Equal(t, types.UID("pod-uid-a"), snaps[0].Spec.Source.PodRef.UID)

	member := &PodSnapshotReconciler{Client: r.Client, NonCacheReadClient: r.NonCacheReadClient, Recorder: r.Recorder}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(&snaps[0])}
	for range 2 {
		_, err := member.Reconcile(t.Context(), req)
		require.NoError(t, err)
	}
	stored := listMemberPodSnapshots(t, r)
	require.Len(t, stored, 1)
	failed := requirePodGroupCondition(t, stored[0].Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed)
	assert.Equal(t, "StalePodReference", failed.Reason)
	assert.Nil(t, stored[0].Status.BoundPodSnapshotContentName)
}

func TestPodGroupSnapshotReconciler_RecordsContentBeforeCreatingMembers(t *testing.T) {
	group := checkpointRequest("a", "b")
	sourceA := checkpointSourcePod("a", "node-a")
	sourceB := checkpointSourcePod("b", "node-b")
	store := checkpointStore(group, sourceA, sourceB,
		testNodeAgent("node-a", true, ptr.To(podGroupProtocolVersion)), testNodeAgent("node-b", true, ptr.To(podGroupProtocolVersion)))
	var groupWrites []*snapshotv1alpha1.PodGroupSnapshot
	var recordWhenBinding snapshotv1alpha1.PodGroupSnapshotContent
	cache := interceptor.NewClient(store, interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object,
			patch client.Patch, opts ...client.SubResourcePatchOption,
		) error {
			if request, ok := obj.(*snapshotv1alpha1.PodGroupSnapshot); ok && subResource == "status" {
				groupWrites = append(groupWrites, request.DeepCopy())
				if err := c.Get(ctx, client.ObjectKey{Name: groupContentName(group)}, &recordWhenBinding); err != nil {
					return err
				}
			}
			return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
		},
	})

	var reads int
	api := interceptor.NewClient(store, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*snapshotv1alpha1.PodGroupSnapshot); ok {
				reads++
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	r, _ := checkpointReconciler(cache, api)

	t.Log("Confirm the group and publish the binding")
	reconcileGroup(t, r)
	require.Equal(t, 1, reads)
	require.Len(t, groupWrites, 1)
	status := groupWrites[0].Status
	assert.Equal(t, &snapshotv1alpha1.ObjectIdentity{Name: recordWhenBinding.Name, UID: recordWhenBinding.UID}, status.BoundGroupContentRef)
	require.Len(t, status.Members, 2)
	admitted := requirePodGroupCondition(t, status.Conditions, snapshotv1alpha1.PodGroupConditionAdmitted)
	assert.Equal(t, snapshotv1alpha1.PodGroupReasonAdmitting, admitted.Reason)
	assert.Equal(t, "creating member PodSnapshots and waiting for the agents to complete admission", admitted.Message)
	for rank, source := range []*corev1.Pod{sourceA, sourceB} {
		assert.Equal(t, &snapshotv1alpha1.PodGroupMemberSourcePod{
			ObjectIdentity: snapshotv1alpha1.ObjectIdentity{Name: source.Name, UID: source.UID},
			NodeName:       source.Spec.NodeName,
		}, status.Members[rank].SourcePod)
	}
	require.Empty(t, listMemberPodSnapshots(t, r), "the binding pass creates no children")

	t.Log("Confirm the group again before creating its children")
	reconcileGroup(t, r)
	require.Equal(t, 2, reads, "one confirmation before each batch of creates")
	require.Len(t, groupWrites, 1)
	children := listMemberPodSnapshots(t, r)
	require.Len(t, children, 2)
	sourceByID := map[string]types.UID{"a": sourceA.UID, "b": sourceB.UID}
	for _, child := range children {
		require.NotNil(t, child.Spec.PodGroup)
		assert.Equal(t, status.BoundGroupContentRef.UID, child.Spec.PodGroup.UID)
		assert.Equal(t, sourceByID[child.Spec.PodGroup.MemberID], child.Spec.Source.PodRef.UID)
	}
}

// TestPodGroupSnapshotReconciler_ConfirmsBeforeStartingWork exercises deletion
// between publishing the binding and the first pass that could create a child.
func TestPodGroupSnapshotReconciler_ConfirmsBeforeStartingWork(t *testing.T) {
	for _, tc := range []struct {
		name          string
		deleteRequest bool
	}{
		{name: "request", deleteRequest: true},
		{name: "record"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const hold = "example.com/hold"
			group := checkpointRequest("a")
			group.Finalizers = append(group.Finalizers, hold)
			recordKey := client.ObjectKey{Name: groupContentName(group)}
			var injected, released bool
			var recordAtReleaseErr error
			store := checkpointStore(newCheckpointFixture(group, withReadyCheckpointSources).objects()...)
			observedCache := interceptor.NewClient(store, interceptor.Funcs{
				SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object,
					patch client.Patch, opts ...client.SubResourcePatchOption,
				) error {
					if err := c.SubResource(subResource).Patch(ctx, obj, patch, opts...); err != nil {
						return err
					}
					request, ok := obj.(*snapshotv1alpha1.PodGroupSnapshot)
					if !ok || request.Status.BoundGroupContentRef == nil || injected {
						return nil
					}
					injected = true
					if tc.deleteRequest {
						return c.Delete(ctx, request)
					}
					return c.Delete(ctx, &snapshotv1alpha1.PodGroupSnapshotContent{
						ObjectMeta: metav1.ObjectMeta{Name: recordKey.Name},
					})
				},
				Patch: func(ctx context.Context, c client.WithWatch, obj client.Object,
					patch client.Patch, opts ...client.PatchOption,
				) error {
					if obj.GetName() == group.Name {
						released = true
						recordAtReleaseErr = c.Get(ctx, recordKey, &snapshotv1alpha1.PodGroupSnapshotContent{})
					}
					return c.Patch(ctx, obj, patch, opts...)
				},
			})
			r, _ := checkpointReconciler(observedCache, observedCache)

			t.Log("Publish the binding and inject deletion")
			reconcileGroup(t, r)
			require.True(t, injected)
			assert.Equal(t, recordKey.Name, getGroup(t, r).Status.BoundGroupContentRef.Name)
			assert.Empty(t, listMemberPodSnapshots(t, r), "the binding pass never creates a child")

			t.Log("Observe deletion on the next reconcile")
			reconcileGroup(t, r)
			assert.Empty(t, listMemberPodSnapshots(t, r), "deletion after binding prevents member work")
			if tc.deleteRequest {
				got := getGroup(t, r)
				failed := requirePodGroupCondition(t, got.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed)
				assert.Equal(t, metav1.ConditionTrue, failed.Status)
				assert.Equal(t, snapshotv1alpha1.PodGroupReasonCancelled, failed.Reason)
				assert.Equal(t, []string{hold}, got.Finalizers)
				assert.True(t, released)
				assert.True(t, apierrors.IsNotFound(recordAtReleaseErr), "the record is deleted before finalizer release")
			}
		})
	}
}

func TestPodGroupSnapshotReconciler_StopsCreatingMembersAtDeadline(t *testing.T) {
	for _, tt := range []struct {
		name                     string
		expireDuringConfirmation bool
		wantCreates              []string
	}{
		{name: "during live confirmation", expireDuringConfirmation: true},
		{name: "during first create", wantCreates: []string{"group.a"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				group := checkpointRequest("a", "b")
				group.CreationTimestamp = metav1.NewTime(time.Now())
				group.Spec.DeadlineSeconds = 1
				deadline := group.CreationTimestamp.Add(time.Second)
				var startOfDelay time.Time
				var creates []string
				store := checkpointStore(newCheckpointFixture(group, withCheckpointBinding).objects()...)
				observedAPI := interceptor.NewClient(store, interceptor.Funcs{
					Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
						if _, ok := obj.(*snapshotv1alpha1.PodGroupSnapshot); ok && tt.expireDuringConfirmation {
							startOfDelay = time.Now()
							time.Sleep(time.Until(deadline) + time.Second)
						}
						return c.Get(ctx, key, obj, opts...)
					},
				})
				observedCache := interceptor.NewClient(store, interceptor.Funcs{
					Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
						if _, ok := obj.(*snapshotv1alpha1.PodSnapshot); ok {
							creates = append(creates, obj.GetName())
							if len(creates) == 1 && !tt.expireDuringConfirmation {
								startOfDelay = time.Now()
								time.Sleep(time.Until(deadline) + time.Second)
							}
						}
						return c.Create(ctx, obj, opts...)
					},
				})
				r, _ := checkpointReconciler(observedCache, observedAPI)

				reconcileGroup(t, r)
				result := reconcileGroup(t, r)

				assert.True(t, time.Now().After(deadline), "the injected delay passed the deadline")
				assert.Positive(t, result.RequeueAfter, "the deadline still needs a fresh read")
				assert.Less(t, result.RequeueAfter, time.Second, "the follow-up runs promptly")
				assert.True(t, startOfDelay.Before(deadline), "the injected delay starts before expiry")
				assert.Equal(t, tt.wantCreates, creates)
				assert.Len(t, listMemberPodSnapshots(t, r), len(tt.wantCreates))
			})
		})
	}
}

// TestPodGroupSnapshotReconciler_RequeuesIfBindingWriteCrossesDeadline
// preserves the immediate deadline check when the binding pass defers work.
func TestPodGroupSnapshotReconciler_RequeuesIfBindingWriteCrossesDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		group := checkpointRequest("a")
		group.CreationTimestamp = metav1.NewTime(time.Now())
		group.Spec.DeadlineSeconds = 1
		store := checkpointStore(newCheckpointFixture(group, withReadyCheckpointSources).objects()...)
		observedCache := interceptor.NewClient(store, interceptor.Funcs{
			SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object,
				patch client.Patch, opts ...client.SubResourcePatchOption,
			) error {
				if _, ok := obj.(*snapshotv1alpha1.PodGroupSnapshot); ok && subResource == "status" {
					time.Sleep(2 * time.Second)
				}
				return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
			},
		})
		r, _ := checkpointReconciler(observedCache, store)

		t.Log("Let the binding write run past the capture deadline")
		result := reconcileGroup(t, r)
		assert.Equal(t, time.Nanosecond, result.RequeueAfter)
		assert.Empty(t, listMemberPodSnapshots(t, r))
		require.NotNil(t, getGroup(t, r).Status.BoundGroupContentRef)
	})
}

func TestPodGroupSnapshotReconciler_LaggingRequestDoesNotRecreateRecord(t *testing.T) {
	cached := checkpointRequest("a")
	cached.ResourceVersion = "1"
	live := cached.DeepCopy()
	live.ResourceVersion = cached.ResourceVersion // Isolate the recorded-binding guard.
	live = newCheckpointFixture(live, withCheckpointBinding).group
	cachedFixture := newCheckpointFixture(cached, withReadyCheckpointSources)
	liveFixture := newCheckpointFixture(live, withReadyCheckpointSources)
	r, _ := checkpointReconciler(checkpointClients(cachedFixture.objects(), liveFixture.objects()))

	reconcileGroup(t, r)

	record := &snapshotv1alpha1.PodGroupSnapshotContent{}
	assert.True(t, apierrors.IsNotFound(r.Get(t.Context(), client.ObjectKey{Name: groupContentName(cached)}, record)))
	assert.Empty(t, listMemberPodSnapshots(t, r), "the live request already started capture")
}

func TestPodGroupSnapshotReconciler_LaggingRequestDoesNotRecreateMember(t *testing.T) {
	cached := checkpointRequest("a")
	cached.ResourceVersion = "1"
	cached.Status.TotalMembers = 1
	cached.Status.CheckpointedMembers = ptr.To(int32(0))
	cached.Status.Members = []snapshotv1alpha1.PodGroupSnapshotMemberStatus{
		checkpointMemberStatus("a", 0, snapshotv1alpha1.CheckpointPhasePending),
	}
	live := cached.DeepCopy()
	live.ResourceVersion = "2"
	live.Status.Members[0] = checkpointMemberStatus("a", 0, snapshotv1alpha1.CheckpointPhaseAdmitted)
	cachedFixture := newCheckpointFixture(cached, withCheckpointBinding)
	liveFixture := newCheckpointFixture(live, withCheckpointBinding)
	cached = cachedFixture.group
	cache, liveAPI := checkpointClients(cachedFixture.objects(), liveFixture.objects())
	groupReads := 0
	api := interceptor.NewClient(liveAPI, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*snapshotv1alpha1.PodGroupSnapshot); ok {
				groupReads++
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	r, _ := checkpointReconciler(cache, api)
	reconcileGroup(t, r) // Record the cached content condition before the fence pass.
	groupReads = 0

	var logs []string
	logger := funcr.New(func(_, line string) { logs = append(logs, line) }, funcr.Options{Verbosity: 1})
	_, err := r.Reconcile(log.IntoContext(t.Context(), logger), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cached)})
	require.NoError(t, err)

	assert.Contains(t, strings.Join(logs, "\n"), "group resourceVersion changed")
	assert.Equal(t, 1, groupReads, "member creation checked the live request")
	assert.Empty(t, listMemberPodSnapshots(t, r), "the live request has already pinned the deleted child")
	got := getGroup(t, r)
	assert.Equal(t, cached.Status, got.Status)
	assert.Equal(t, cached.ResourceVersion, got.ResourceVersion, "the status patch was a no-op")
}

// TestPodGroupSnapshotReconciler_AdoptsUnrecordedContent checks both ways
// an existing record can outlive its first binding attempt.
func TestPodGroupSnapshotReconciler_AdoptsUnrecordedContent(t *testing.T) {
	checkAdoption := func(t *testing.T, r *PodGroupSnapshotReconciler, record *snapshotv1alpha1.PodGroupSnapshotContent) {
		t.Helper()
		t.Log("Adopt the existing record and create its child on the following pass")
		reconcileGroup(t, r)
		assert.Equal(t, &snapshotv1alpha1.ObjectIdentity{Name: record.Name, UID: record.UID}, getGroup(t, r).Status.BoundGroupContentRef)
		assert.Equal(t, record.UID, getGroupContent(t, r).UID)
		assert.Empty(t, listMemberPodSnapshots(t, r))
		reconcileGroup(t, r)
		snaps := listMemberPodSnapshots(t, r)
		require.Len(t, snaps, 1)
		assert.Equal(t, groupContentMembership(record, "a"), snaps[0].Spec.PodGroup)
	}

	t.Run("record left before restart", func(t *testing.T) {
		group := checkpointRequest("a")
		record := checkpointRecord(group)
		record.UID = "record-from-before-restart"
		r, _ := checkpointReconciler(sharedCheckpointClients(append(newCheckpointFixture(group, withReadyCheckpointSources).objects(), record)...))

		checkAdoption(t, r, record)
	})

	t.Run("binding conflict", func(t *testing.T) {
		group := checkpointRequest("a")
		conflict := true
		store := checkpointStore(newCheckpointFixture(group, withReadyCheckpointSources).objects()...)
		observedCache := interceptor.NewClient(store, interceptor.Funcs{
			SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object,
				patch client.Patch, opts ...client.SubResourcePatchOption,
			) error {
				if request, ok := obj.(*snapshotv1alpha1.PodGroupSnapshot); ok && request.Status.BoundGroupContentRef != nil && conflict {
					conflict = false
					return apierrors.NewConflict(snapshotv1alpha1.GroupVersion.WithResource("podgroupsnapshots").GroupResource(),
						request.Name, errors.New("binding conflict"))
				}
				return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
			},
		})
		r, _ := checkpointReconciler(observedCache, store)

		t.Log("Create the record and lose the binding update")
		_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(group)})
		require.NoError(t, err, "the binding retries on the record or request watch")
		record := getGroupContent(t, r)
		require.Nil(t, getGroup(t, r).Status.BoundGroupContentRef)
		require.Empty(t, listMemberPodSnapshots(t, r))

		checkAdoption(t, r, record)
	})
}

func TestPodGroupSnapshotReconciler_LeavesForeignRecord(t *testing.T) {
	group := checkpointRequest("a", "b")
	record := checkpointRecord(group)
	record.Spec.Members[0], record.Spec.Members[1] = record.Spec.Members[1], record.Spec.Members[0]
	var creates int
	store := checkpointStore(append(newCheckpointFixture(group, withReadyCheckpointSources).objects(), record)...)
	observedCache := interceptor.NewClient(store, interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			creates++
			return c.Create(ctx, obj, opts...)
		},
	})
	r, recorder := checkpointReconciler(observedCache, store)

	t.Log("Refuse the request while its record name holds a foreign object")
	reconcileGroup(t, r)
	reconcileGroup(t, r)
	got := getGroup(t, r)
	assert.Nil(t, got.Status.BoundGroupContentRef)
	failed := requirePodGroupCondition(t, got.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed)
	assert.Equal(t, snapshotv1alpha1.PodGroupReasonRefused, failed.Reason)
	assert.Equal(t, metav1.ConditionTrue, failed.Status)
	assert.Empty(t, listMemberPodSnapshots(t, r))
	assert.Zero(t, creates)
	assert.Equal(t, []string{fmt.Sprintf("Warning Refused PodGroupSnapshotContent %q already exists with different members",
		record.Name)}, drainEvents(recorder))

	t.Log("Delete the request without removing the foreign record")
	require.NoError(t, r.Delete(t.Context(), getGroup(t, r)))
	reconcileGroup(t, r)
	assert.True(t, apierrors.IsNotFound(r.Get(t.Context(), client.ObjectKeyFromObject(group), group)))
	assert.Equal(t, record.UID, getGroupContent(t, r).UID)
}

func TestPodGroupSnapshotReconciler_WaitsForMemberName(t *testing.T) {
	group := checkpointRequest("a")
	foreign := checkpointChild(group, 0)
	foreign.UID = "foreign-snapshot"
	foreign.OwnerReferences, foreign.Spec.PodGroup = nil, nil
	fixture := newCheckpointFixture(group, withCheckpointBinding)
	group = fixture.group
	var creates int
	store := checkpointStore(append(fixture.objects(), foreign)...)
	observedCache := interceptor.NewClient(store, interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			creates++
			return c.Create(ctx, obj, opts...)
		},
	})
	r, recorder := checkpointReconciler(observedCache, store)

	t.Log("Record the name conflict once and wait through its watch")
	reconcileGroup(t, r)
	res := reconcileGroup(t, r)
	got := getGroup(t, r)
	assert.Nil(t, got.Status.Members[0].PodSnapshot)
	admitted := requirePodGroupCondition(t, got.Status.Conditions, snapshotv1alpha1.PodGroupConditionAdmitted)
	assert.Equal(t, metav1.ConditionFalse, admitted.Status)
	assert.Equal(t, snapshotv1alpha1.ReasonPodSnapshotNameConflict, admitted.Reason)
	assert.Greater(t, res.RequeueAfter, 10*time.Second)
	assert.Equal(t, []string{"Warning " + admitted.Reason + " " + admitted.Message}, drainEvents(recorder))
	assert.Zero(t, creates)

	t.Log("Free the name and create the correct member")
	require.NoError(t, r.Delete(t.Context(), foreign))
	assert.Equal(t, []reconcile.Request{{NamespacedName: client.ObjectKeyFromObject(group)}},
		memberToPodGroupSnapshot(t.Context(), foreign))
	reconcileGroup(t, r)
	reconcileGroup(t, r)
	snap := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(t.Context(), client.ObjectKeyFromObject(foreign), snap))
	assert.NotEqual(t, foreign.UID, snap.UID)
	assert.True(t, metav1.IsControlledBy(snap, group))
	assert.Equal(t, group.Status.Members[0].SourcePod.UID, snap.Spec.Source.PodRef.UID)
}

func TestPodGroupSnapshotReconciler_BindingsRequireRecordedChild(t *testing.T) {
	group := checkpointRequest("a")
	objs := append(newCheckpointFixture(group, withCheckpointBinding).objects(), newCheckpointMemberFixture(group, 0, nil, []metav1.Condition{checkpointReadyReport()}).objects()...)
	store := checkpointStore(objs...)
	var phaseAtWrite snapshotv1alpha1.CheckpointPhase
	var bindingsAtWrite map[string]snapshotv1alpha1.ObjectIdentity
	cache := interceptor.NewClient(store, interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object,
			patch client.Patch, opts ...client.SubResourcePatchOption,
		) error {
			if request, ok := obj.(*snapshotv1alpha1.PodGroupSnapshot); ok && subResource == "status" {
				phaseAtWrite = request.Status.Members[0].Phase
				var stored snapshotv1alpha1.PodGroupSnapshotContent
				if err := c.Get(ctx, client.ObjectKey{Name: groupContentName(group)}, &stored); err != nil {
					return err
				}
				bindingsAtWrite = podGroupContentBindings(stored.Status.Members)
			}
			return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
		},
	})
	r, _ := checkpointReconciler(cache, store)

	reconcileGroup(t, r)

	require.NotNil(t, getGroup(t, r).Status.Members[0].PodSnapshot)
	assert.Equal(t, snapshotv1alpha1.CheckpointPhaseAdmitted, getGroup(t, r).Status.Members[0].Phase)
	record := getGroupContent(t, r)
	assert.Empty(t, record.Status.Members)
	ready := requirePodGroupCondition(t, record.Status.Conditions, snapshotv1alpha1.PodGroupConditionReady)
	assert.Equal(t, metav1.ConditionFalse, ready.Status)
	assert.Contains(t, ready.Message, `member "a" (rank 0) cannot be restored: its PodSnapshotContent is not bound`)

	reconcileGroup(t, r)

	assert.Equal(t, snapshotv1alpha1.CheckpointPhaseCheckpointed, phaseAtWrite)
	assert.Equal(t, snapshotv1alpha1.ObjectIdentity{Name: "content-a", UID: "content-uid-a"}, bindingsAtWrite["a"])
	assert.Equal(t, snapshotv1alpha1.CheckpointPhaseCheckpointed, getGroup(t, r).Status.Members[0].Phase)
	assert.Equal(t, snapshotv1alpha1.ObjectIdentity{Name: "content-a", UID: "content-uid-a"},
		podGroupContentBindings(getGroupContent(t, r).Status.Members)["a"])
}

func TestPodGroupSnapshotReconciler_BindingsCheckBackReferences(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*snapshotv1alpha1.PodSnapshot, *snapshotv1alpha1.PodSnapshotContent)
	}{
		{"content only names the group record", func(snap *snapshotv1alpha1.PodSnapshot, _ *snapshotv1alpha1.PodSnapshotContent) {
			snap.Status.BoundPodSnapshotContentName = nil
		}},
		{"different snapshot name", func(_ *snapshotv1alpha1.PodSnapshot, content *snapshotv1alpha1.PodSnapshotContent) {
			content.Spec.PodSnapshotRef.Name = "other-snapshot"
		}},
		{"different snapshot namespace", func(_ *snapshotv1alpha1.PodSnapshot, content *snapshotv1alpha1.PodSnapshotContent) {
			content.Spec.PodSnapshotRef.Namespace = "other-namespace"
		}},
		{"different snapshot UID", func(_ *snapshotv1alpha1.PodSnapshot, content *snapshotv1alpha1.PodSnapshotContent) {
			content.Spec.PodSnapshotRef.UID = "other-snapshot-uid"
		}},
		{"different membership", func(_ *snapshotv1alpha1.PodSnapshot, content *snapshotv1alpha1.PodSnapshotContent) {
			content.Spec.PodGroup.MemberID = "other-member"
		}},
		{"earlier record UID", func(snap *snapshotv1alpha1.PodSnapshot, content *snapshotv1alpha1.PodSnapshotContent) {
			snap.Spec.PodGroup.UID = "old-record-uid"
			content.Spec.PodGroup.UID = "old-record-uid"
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			group := checkpointRequest("a")
			group.Status.Members = []snapshotv1alpha1.PodGroupSnapshotMemberStatus{
				checkpointMemberStatus("a", 0, snapshotv1alpha1.CheckpointPhaseAdmitted),
			}
			member := newCheckpointMemberFixture(group, 0, []metav1.Condition{checkpointReadyReport()}, []metav1.Condition{checkpointReadyReport()})
			tc.change(member.snapshot, member.content)
			objs := member.objects()
			r, _ := checkpointReconciler(sharedCheckpointClients(append(newCheckpointFixture(group, withCheckpointBinding).objects(), objs...)...))

			reconcileGroup(t, r)

			record := getGroupContent(t, r)
			assert.Empty(t, record.Status.Members)
			assert.Equal(t, snapshotv1alpha1.CheckpointPhaseAdmitted, getGroup(t, r).Status.Members[0].Phase)
			ready := requirePodGroupCondition(t, record.Status.Conditions, snapshotv1alpha1.PodGroupConditionReady)
			assert.Equal(t, snapshotv1alpha1.PodGroupReasonArtifactUnavailable, ready.Reason)
			assert.Contains(t, ready.Message, "its PodSnapshotContent is not bound")
		})
	}
}

func TestPodGroupSnapshotReconciler_RemovesRecordBeforeFinalizer(t *testing.T) {
	for _, bound := range []bool{true, false} {
		t.Run(fmt.Sprintf("recorded=%t", bound), func(t *testing.T) {
			group := checkpointRequest("a")
			record := checkpointRecord(group)
			if bound {
				group.Status.BoundGroupContentRef = &snapshotv1alpha1.ObjectIdentity{Name: record.Name, UID: record.UID}
			}
			var preconditions *metav1.Preconditions
			var finalizers []string
			store := checkpointStore(group, record)
			observedCache := interceptor.NewClient(store, interceptor.Funcs{
				Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
					if _, ok := obj.(*snapshotv1alpha1.PodGroupSnapshotContent); ok {
						var stored snapshotv1alpha1.PodGroupSnapshot
						if err := c.Get(ctx, client.ObjectKeyFromObject(group), &stored); err != nil {
							return err
						}
						finalizers = stored.Finalizers
						preconditions = (&client.DeleteOptions{}).ApplyOptions(opts).Preconditions
					}
					return c.Delete(ctx, obj, opts...)
				},
			})
			r, _ := checkpointReconciler(observedCache, store)
			require.NoError(t, r.Delete(t.Context(), group))

			reconcileGroup(t, r)

			assert.Contains(t, finalizers, snapshotv1alpha1.PodGroupInUseFinalizer)
			require.NotNil(t, preconditions)
			require.NotNil(t, preconditions.UID)
			assert.Equal(t, record.UID, *preconditions.UID)
			assert.True(t, apierrors.IsNotFound(r.Get(t.Context(), client.ObjectKeyFromObject(record), record)))
			assert.True(t, apierrors.IsNotFound(r.Get(t.Context(), client.ObjectKeyFromObject(group), group)))
		})
	}
}

// TestPodGroupRestoreHoldEvents wakes the snapshot only when a restore can
// release its hold, including if it is deleted before reaching an outcome.
func TestPodGroupRestoreHoldEvents(t *testing.T) {
	running := &snapshotv1alpha1.PodGroupRestore{}
	running.Status.Members = []snapshotv1alpha1.PodGroupRestoreMemberStatus{
		{ID: "a", Phase: snapshotv1alpha1.RestorePhaseRestoring},
	}
	failed := running.DeepCopy()
	failed.Status.Conditions = []metav1.Condition{groupTestCondition(snapshotv1alpha1.PodGroupConditionFailed, "MemberFailed")}
	finished := failed.DeepCopy()
	finished.Status.Members[0].Phase = snapshotv1alpha1.RestorePhaseReleased

	p := podGroupRestoreHoldEvents()
	assert.False(t, p.Create(event.CreateEvent{Object: running}))
	assert.False(t, p.Update(event.UpdateEvent{ObjectOld: running, ObjectNew: failed}), "failed peers can still be running")
	assert.True(t, p.Update(event.UpdateEvent{ObjectOld: failed, ObjectNew: finished}))
	assert.False(t, p.Update(event.UpdateEvent{ObjectOld: finished, ObjectNew: finished.DeepCopy()}))
	assert.True(t, p.Delete(event.DeleteEvent{Object: running}))
}

// TestPodGroupSnapshotReconciler_ConfirmsRestoreHold keeps the snapshot and
// its record when the cache misses a restore, then releases both on the last
// member's report. Only the exact snapshot reference keeps the hold.
func TestPodGroupSnapshotReconciler_ConfirmsRestoreHold(t *testing.T) {
	ctx := t.Context()
	group := checkpointRequest("a")
	group.DeletionTimestamp = ptr.To(metav1.Now())
	group.Status.Conditions = []metav1.Condition{groupTestCondition(snapshotv1alpha1.PodGroupConditionReady, "Checkpointed")}
	group.Status.Members = []snapshotv1alpha1.PodGroupSnapshotMemberStatus{checkpointMemberStatus("a", 0, snapshotv1alpha1.CheckpointPhaseCheckpointed)}
	fixture := newCheckpointFixture(group, withCheckpointBinding)
	group = fixture.group
	objects := fixture.objects()
	record := fixture.content
	record.Status.Members = []snapshotv1alpha1.PodGroupSnapshotContentMemberStatus{{
		ID: "a", Content: snapshotv1alpha1.ObjectIdentity{Name: "content-a", UID: "content-uid-a"},
	}}
	objects = append(objects, newCheckpointMemberFixture(group, 0, []metav1.Condition{checkpointReadyReport()}, []metav1.Condition{checkpointReadyReport()}).objects()...)

	restore := &snapshotv1alpha1.PodGroupRestore{
		ObjectMeta: metav1.ObjectMeta{Namespace: group.Namespace, Name: "restore"},
		Spec: snapshotv1alpha1.PodGroupRestoreSpec{
			SnapshotRef: snapshotv1alpha1.ObjectIdentity{Name: group.Name, UID: group.UID},
		},
		Status: snapshotv1alpha1.PodGroupRestoreStatus{
			Conditions: []metav1.Condition{groupTestCondition(snapshotv1alpha1.PodGroupConditionFailed, "MemberFailed")},
			Members: []snapshotv1alpha1.PodGroupRestoreMemberStatus{
				{ID: "a", Phase: snapshotv1alpha1.RestorePhaseFailed},
				{ID: "b", Phase: snapshotv1alpha1.RestorePhaseRestoring},
			},
		},
	}
	wrongUID, wrongName, wrongNamespace := restore.DeepCopy(), restore.DeepCopy(), restore.DeepCopy()
	wrongUID.Name, wrongUID.Spec.SnapshotRef.UID = "earlier-restore", "earlier-snapshot-uid"
	wrongName.Name, wrongName.Spec.SnapshotRef.Name = "other-restore", "other-snapshot"
	wrongNamespace.Namespace = "other-namespace"
	unrelated := []client.Object{wrongUID, wrongName, wrongNamespace}
	live, _ := checkpointReconciler(sharedCheckpointClients(slices.Concat(unrelated, []client.Object{restore})...))
	store := checkpointStore(slices.Concat(objects, unrelated)...)
	var cacheLists, liveLists []client.ListOptions
	cache := interceptor.NewClient(store, interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if _, ok := list.(*snapshotv1alpha1.PodGroupRestoreList); ok {
				cacheLists = append(cacheLists, *(&client.ListOptions{}).ApplyOptions(opts))
			}
			return c.List(ctx, list, opts...)
		},
	})
	api := interceptor.NewClient(store, interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if _, ok := list.(*snapshotv1alpha1.PodGroupRestoreList); ok {
				liveLists = append(liveLists, *(&client.ListOptions{}).ApplyOptions(opts))
				return live.List(ctx, list, opts...)
			}
			return c.List(ctx, list, opts...)
		},
	})
	r, _ := checkpointReconciler(cache, api)

	res := reconcileGroup(t, r)
	assert.Contains(t, getGroup(t, r).Finalizers, snapshotv1alpha1.PodGroupInUseFinalizer)
	assert.Equal(t, record.UID, getGroupContent(t, r).UID)
	assert.Zero(t, res.RequeueAfter, "the restore watch wakes the snapshot")

	require.NoError(t, live.Get(ctx, client.ObjectKeyFromObject(restore), restore))
	restore.Status.Members[1].Phase = snapshotv1alpha1.RestorePhaseReleased
	require.NoError(t, live.Status().Update(ctx, restore))
	requests := podGroupRestoreToPodGroupSnapshot(ctx, restore)
	require.Equal(t, []reconcile.Request{{NamespacedName: client.ObjectKeyFromObject(group)}}, requests)
	_, err := r.Reconcile(ctx, requests[0])
	require.NoError(t, err)
	assert.True(t, apierrors.IsNotFound(r.Get(ctx, client.ObjectKeyFromObject(record), record)))
	assert.True(t, apierrors.IsNotFound(r.Get(ctx, client.ObjectKeyFromObject(group), group)))
	require.Len(t, cacheLists, 2)
	require.Len(t, liveLists, 2)
	for _, options := range cacheLists {
		assert.Equal(t, group.Namespace, options.Namespace)
		require.NotNil(t, options.FieldSelector)
		assert.Equal(t, podGroupRestoreSnapshotUIDField+"="+string(group.UID), options.FieldSelector.String())
	}
	for _, options := range liveLists {
		assert.Equal(t, group.Namespace, options.Namespace)
		assert.Nil(t, options.FieldSelector, "the UID index only exists in the cache")
	}
}

func TestPodGroupSnapshotReconciler_KeepsFinalizerOnRecordDeleteConflict(t *testing.T) {
	fixture := newCheckpointFixture(checkpointRequest("a"), withCheckpointBinding)
	group := fixture.group
	store := checkpointStore(fixture.objects()...)
	resource := snapshotv1alpha1.GroupVersion.WithResource("podgroupsnapshotcontents").GroupResource()
	conflict := apierrors.NewConflict(resource, group.Status.BoundGroupContentRef.Name, errors.New("delete conflict"))
	cache := interceptor.NewClient(store, interceptor.Funcs{
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if _, ok := obj.(*snapshotv1alpha1.PodGroupSnapshotContent); ok {
				return conflict
			}
			return c.Delete(ctx, obj, opts...)
		},
	})
	r, _ := checkpointReconciler(cache, store)
	require.NoError(t, r.Delete(t.Context(), group))

	_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(group)})

	require.ErrorIs(t, err, conflict)
	assert.Contains(t, getGroup(t, r).Finalizers, snapshotv1alpha1.PodGroupInUseFinalizer)
	assert.Equal(t, group.Status.BoundGroupContentRef.UID, getGroupContent(t, r).UID)
}

func TestPodGroupSnapshotReconciler_MapsContentToGroup(t *testing.T) {
	group := checkpointRequest("a")
	r, _ := checkpointReconciler(sharedCheckpointClients(newCheckpointFixture(group, withCheckpointBinding).objects()...))
	record := getGroupContent(t, r)
	content := &snapshotv1alpha1.PodSnapshotContent{Spec: snapshotv1alpha1.PodSnapshotContentSpec{
		PodSnapshotRef: &snapshotv1alpha1.PodSnapshotReference{Namespace: pgNamespace, Name: "deleted-member"},
		PodGroup:       groupContentMembership(record, "a"),
	}}
	want := []reconcile.Request{{NamespacedName: client.ObjectKeyFromObject(group)}}
	assert.Equal(t, want, r.groupContentToPodGroupSnapshot(t.Context(), content))
	assert.Equal(t, want, r.groupContentToPodGroupSnapshot(t.Context(), record))
	content.Spec.PodGroup = nil
	assert.Empty(t, r.groupContentToPodGroupSnapshot(t.Context(), content))
}

func expiredCheckpointRequest(members ...snapshotv1alpha1.PodGroupSnapshotMemberStatus) *snapshotv1alpha1.PodGroupSnapshot {
	ids := make([]string, len(members))
	for i, m := range members {
		ids[i] = m.ID
	}
	group := checkpointRequest(ids...)
	group.CreationTimestamp = metav1.NewTime(time.Now().Add(-time.Hour).Truncate(time.Second))
	group.Status.Members = members
	group.Status.Conditions = []metav1.Condition{{
		Type: snapshotv1alpha1.PodGroupConditionAdmitted, Status: metav1.ConditionTrue,
		Reason:             snapshotv1alpha1.PodGroupReasonCommitted,
		Message:            podGroupSnapshotKind.committedMessage,
		LastTransitionTime: metav1.NewTime(group.CreationTimestamp.Add(time.Second)),
	}}
	return group
}

// TestPodGroupSnapshotReconciler_ConfirmsTheDeadline: at the deadline, the
// cache still shows member a checkpointing, while the API server has it
// Checkpointed. The status is derived again from the persisted one, so the
// cached pass's DeadlineExceeded for a does not stick; b, unfinished on both,
// still fails.
func TestPodGroupSnapshotReconciler_ConfirmsTheDeadline(t *testing.T) {
	group := expiredCheckpointRequest(
		checkpointMemberStatus("a", 0, snapshotv1alpha1.CheckpointPhaseCheckpointing),
		checkpointMemberStatus("b", 1, snapshotv1alpha1.CheckpointPhaseCheckpointing),
	)
	started := []metav1.Condition{checkpointStartedReport()}
	r, recorder := checkpointReconciler(checkpointClients(slices.Concat(newCheckpointFixture(group, withCheckpointBinding).objects(), newCheckpointMemberFixture(group, 0, nil, started).objects(), newCheckpointMemberFixture(group, 1, nil, started).objects()),
		slices.Concat(newCheckpointFixture(group, withCheckpointBinding).objects(),
			newCheckpointMemberFixture(group, 0, nil, []metav1.Condition{checkpointStartedReport(), checkpointReadyReport()}).objects(),
			newCheckpointMemberFixture(group, 1, nil, started).objects()),
	))

	reconcileGroup(t, r)

	got := getGroup(t, r)
	assert.Equal(t, snapshotv1alpha1.CheckpointPhaseCheckpointed, got.Status.Members[0].Phase, "not failed from the stale view")
	assert.Equal(t, snapshotv1alpha1.ObjectIdentity{Name: "content-a", UID: "content-uid-a"},
		podGroupContentBindings(getGroupContent(t, r).Status.Members)["a"])
	assert.Equal(t, snapshotv1alpha1.CheckpointPhaseFailed, got.Status.Members[1].Phase)
	assert.Equal(t, snapshotv1alpha1.PodGroupReasonDeadlineExceeded, got.Status.Members[1].Reason)
	failed := requirePodGroupCondition(t, got.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed)
	assert.Equal(t, snapshotv1alpha1.PodGroupReasonDeadlineExceeded, failed.Reason)
	assert.Equal(t, []string{"Warning DeadlineExceeded " + failed.Message}, drainEvents(recorder))
}

func TestPodGroupSnapshotReconciler_ReadyContentCompletesGroupAtDeadline(t *testing.T) {
	group := expiredCheckpointRequest(checkpointMemberStatus("a", 0, snapshotv1alpha1.CheckpointPhaseCheckpointing))
	fixture := newCheckpointFixture(group, withCheckpointBinding)
	group = fixture.group
	objs := fixture.objects()
	fixture.content.Status.Members = []snapshotv1alpha1.PodGroupSnapshotContentMemberStatus{{
		ID: "a", Content: snapshotv1alpha1.ObjectIdentity{Name: "content-a", UID: "content-uid-a"},
	}}
	objs = append(objs, newCheckpointMemberFixture(group, 0, nil, []metav1.Condition{checkpointStartedReport(), checkpointReadyReport()}).objects()...)
	r, _ := checkpointReconciler(sharedCheckpointClients(objs...))

	reconcileGroup(t, r)

	got := getGroup(t, r)
	require.Len(t, got.Status.Members, 1)
	assert.Equal(t, snapshotv1alpha1.CheckpointPhaseCheckpointed, got.Status.Members[0].Phase)
	assert.Nil(t, meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed))
	record := getGroupContent(t, r)
	ready := requirePodGroupCondition(t, record.Status.Conditions, snapshotv1alpha1.PodGroupConditionReady)
	assert.Equal(t, metav1.ConditionTrue, ready.Status)
	gotReady := requirePodGroupCondition(t, got.Status.Conditions, snapshotv1alpha1.PodGroupConditionReady)
	assert.Equal(t, ready.Status, gotReady.Status)
	assert.Equal(t, ready.Reason, gotReady.Reason)
	assert.Equal(t, ready.Message, gotReady.Message)
}

// TestPodGroupSnapshotReconciler_ConfirmsAMemberOfAFailedGroup: the group
// already failed on member a. At the deadline, the cache still shows member b
// checkpointing, while the API server has it Checkpointed. The group's Failed
// condition does not change, yet b's final phase is still confirmed.
func TestPodGroupSnapshotReconciler_ConfirmsAMemberOfAFailedGroup(t *testing.T) {
	memberA := checkpointMemberStatus("a", 0, snapshotv1alpha1.CheckpointPhaseFailed)
	memberA.StartedAt = ptr.To(testMemberStartTime())
	memberA.Reason, memberA.Message = "CriuDumpFailed", "CriuDumpFailed message"
	group := expiredCheckpointRequest(memberA, checkpointMemberStatus("b", 1, snapshotv1alpha1.CheckpointPhaseCheckpointing))
	firstCause := metav1.Condition{
		Type: snapshotv1alpha1.PodGroupConditionFailed, Status: metav1.ConditionTrue,
		Reason: snapshotv1alpha1.PodGroupReasonMemberFailed, Message: "the first cause",
		LastTransitionTime: metav1.NewTime(time.Now().Add(-time.Minute).Truncate(time.Second)),
	}
	group.Status.Conditions = append(group.Status.Conditions, firstCause)
	failedA := newCheckpointMemberFixture(group, 0, []metav1.Condition{checkpointFailedReport("CriuDumpFailed")},
		[]metav1.Condition{checkpointStartedReport(), checkpointFailedReport("CriuDumpFailed")})
	r, recorder := checkpointReconciler(checkpointClients(slices.Concat(newCheckpointFixture(group, withCheckpointBinding).objects(), failedA.objects(), newCheckpointMemberFixture(group, 1, nil, []metav1.Condition{checkpointStartedReport()}).objects()),
		slices.Concat(newCheckpointFixture(group, withCheckpointBinding).objects(), failedA.objects(),
			newCheckpointMemberFixture(group, 1, nil, []metav1.Condition{checkpointStartedReport(), checkpointReadyReport()}).objects()),
	))

	reconcileGroup(t, r)

	got := getGroup(t, r)
	assert.Equal(t, snapshotv1alpha1.CheckpointPhaseCheckpointed, got.Status.Members[1].Phase, "not failed from the stale view")
	failed := requirePodGroupCondition(t, got.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed)
	assert.Equal(t, firstCause.Reason, failed.Reason)
	assert.Equal(t, firstCause.Message, failed.Message)
	assert.Empty(t, drainEvents(recorder))
}

func TestPodGroupSnapshotReconciler_ConfirmsNewBindings(t *testing.T) {
	group := checkpointRequest("a")
	group.Status.Members = []snapshotv1alpha1.PodGroupSnapshotMemberStatus{
		checkpointMemberStatus("a", 0, snapshotv1alpha1.CheckpointPhaseAdmitted),
	}
	fixture := newCheckpointFixture(group, withCheckpointBinding)
	group = fixture.group
	record := fixture.objects()
	member := newCheckpointMemberFixture(group, 0, nil, nil)
	r, _ := checkpointReconciler(checkpointClients(slices.Concat(record, member.objects()), slices.Concat(record, []client.Object{member.snapshot})))

	reconcileGroup(t, r)

	got := getGroupContent(t, r)
	assert.Empty(t, got.Status.Members, "the API server no longer has the cached member content")
	ready := requirePodGroupCondition(t, got.Status.Conditions, snapshotv1alpha1.PodGroupConditionReady)
	assert.Contains(t, ready.Message, "its PodSnapshotContent is not bound")
	assert.Equal(t, snapshotv1alpha1.CheckpointPhaseAdmitted, getGroup(t, r).Status.Members[0].Phase)
}

func TestCheckpointConfirmsReadinessAcrossSeparateWatches(t *testing.T) {
	for _, tc := range []struct {
		name      string
		published bool
		want      metav1.ConditionStatus
	}{
		{"group cache newer than record cache", true, metav1.ConditionTrue},
		{"record cached ready but artifact already gone", false, metav1.ConditionFalse},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Log("Place the request, record, and member artifact at different watch positions")
			f := newCheckpointFixture(checkpointRequest("a"), withCheckpointBinding)
			child := newCheckpointMemberFixture(f.group, 0, nil, []metav1.Condition{checkpointReadyReport()})
			f.group.Status.Members[0].PodSnapshot = &snapshotv1alpha1.ObjectIdentity{Name: child.snapshot.Name, UID: child.snapshot.UID}
			f.group.Status.Members[0].Phase = snapshotv1alpha1.CheckpointPhaseCheckpointed
			ready := groupTestCondition(snapshotv1alpha1.PodGroupConditionReady, "Checkpointed")
			f.content.Status.Conditions = []metav1.Condition{ready}
			f.content.Status.Members = []snapshotv1alpha1.PodGroupSnapshotContentMemberStatus{{
				ID: "a", Content: snapshotv1alpha1.ObjectIdentity{Name: child.content.Name, UID: child.content.UID},
			}}
			var cached, live []client.Object
			if tc.published {
				f.group.Status.Conditions = []metav1.Condition{ready}
				older := f.content.DeepCopy()
				older.Status = snapshotv1alpha1.PodGroupSnapshotContentStatus{}
				cached = []client.Object{f.group, older, child.snapshot}
				live = append(f.objects(), child.objects()...)
			} else {
				f.group.Status.Conditions = []metav1.Condition{{
					Type: snapshotv1alpha1.PodGroupConditionReady, Status: metav1.ConditionFalse,
					Reason: snapshotv1alpha1.PodGroupReasonArtifactUnavailable,
				}}
				cached = append(f.objects(), child.objects()...)
				live = append(f.objects(), child.snapshot)
			}
			r, _ := checkpointReconciler(checkpointClients(slices.Concat(cached), slices.Concat(live)))

			t.Log("Publish Ready only when the current record and artifact support it")
			reconcileGroup(t, r)
			condition := requirePodGroupCondition(t, getGroup(t, r).Status.Conditions, snapshotv1alpha1.PodGroupConditionReady)
			assert.Equal(t, tc.want, condition.Status)
			if tc.published {
				assert.Empty(t, drainEvents(r.Recorder.(*record.FakeRecorder)))
			} else {
				assert.Equal(t, snapshotv1alpha1.PodGroupReasonArtifactUnavailable, condition.Reason)
				assert.Contains(t, condition.Message, "its PodSnapshotContent is gone")
			}
		})
	}
}

// TestCheckpointDoesNotPublishReadyForDeletedRecord covers a record status
// write that would be a no-op even though the bound record is gone.
func TestCheckpointDoesNotPublishReadyForDeletedRecord(t *testing.T) {
	f := newCheckpointFixture(checkpointRequest("a"), withCheckpointBinding)
	child := newCheckpointMemberFixture(f.group, 0, nil, []metav1.Condition{checkpointReadyReport()})
	f.group.Status.Members[0].PodSnapshot = &snapshotv1alpha1.ObjectIdentity{Name: child.snapshot.Name, UID: child.snapshot.UID}
	f.group.Status.Members[0].Phase = snapshotv1alpha1.CheckpointPhaseCheckpointed
	ready := groupTestCondition(snapshotv1alpha1.PodGroupConditionReady, podGroupReasonCheckpointed)
	ready.Message = "all 1 members are checkpointed"
	f.content.Status.Conditions = []metav1.Condition{ready}
	f.content.Status.Members = []snapshotv1alpha1.PodGroupSnapshotContentMemberStatus{{
		ID: "a", Content: snapshotv1alpha1.ObjectIdentity{Name: child.content.Name, UID: child.content.UID},
	}}
	cached := append(f.objects(), child.objects()...)
	live := append([]client.Object{f.group}, child.objects()...)
	r, _ := checkpointReconciler(checkpointClients(cached, live))

	reconcileGroup(t, r)

	got := getGroup(t, r)
	condition := requirePodGroupCondition(t, got.Status.Conditions, snapshotv1alpha1.PodGroupConditionReady)
	assert.Equal(t, metav1.ConditionFalse, condition.Status)
	assert.Equal(t, snapshotv1alpha1.PodGroupReasonArtifactUnavailable, condition.Reason)
	assert.Contains(t, condition.Message, "the PodGroupSnapshotContent is gone")
	assert.Equal(t, snapshotv1alpha1.CheckpointPhaseCheckpointed, got.Status.Members[0].Phase)
}

func TestPodGroupSnapshotReconciler_ConfirmsRecordReadiness(t *testing.T) {
	group := checkpointRequest("a")
	group.Status.Members = []snapshotv1alpha1.PodGroupSnapshotMemberStatus{
		checkpointMemberStatus("a", 0, snapshotv1alpha1.CheckpointPhaseAdmitted),
	}
	fixture := newCheckpointFixture(group, withCheckpointBinding)
	group = fixture.group
	record := fixture.objects()
	fixture.content.Status.Members = []snapshotv1alpha1.PodGroupSnapshotContentMemberStatus{{
		ID: "a", Content: snapshotv1alpha1.ObjectIdentity{Name: "content-a", UID: "content-uid-a"},
	}}
	member := newCheckpointMemberFixture(group, 0, nil, []metav1.Condition{checkpointReadyReport()})
	r, _ := checkpointReconciler(checkpointClients(slices.Concat(record, member.objects()), slices.Concat(record, []client.Object{member.snapshot})))

	reconcileGroup(t, r)

	got := getGroupContent(t, r)
	ready := requirePodGroupCondition(t, got.Status.Conditions, snapshotv1alpha1.PodGroupConditionReady)
	assert.Equal(t, metav1.ConditionFalse, ready.Status)
	assert.Equal(t, snapshotv1alpha1.PodGroupReasonArtifactUnavailable, ready.Reason)
	assert.Contains(t, ready.Message, "its PodSnapshotContent is gone")
	assert.Equal(t, snapshotv1alpha1.CheckpointPhaseAdmitted, getGroup(t, r).Status.Members[0].Phase)
}

// TestPodGroupSnapshotReconciler_RecordsNothingWhenTheConfirmationFails: a
// live read fails while confirming the deadline, so nothing is recorded.
func TestPodGroupSnapshotReconciler_RecordsNothingWhenTheConfirmationFails(t *testing.T) {
	group := expiredCheckpointRequest(
		checkpointMemberStatus("a", 0, snapshotv1alpha1.CheckpointPhaseCheckpointing),
		checkpointMemberStatus("b", 1, snapshotv1alpha1.CheckpointPhaseCheckpointing),
	)
	// The previous pass already recorded counts for these unfinished members.
	group.Status.TotalMembers = 2
	group.Status.CheckpointedMembers = ptr.To(int32(0))
	started := []metav1.Condition{checkpointStartedReport()}
	objs := func() []client.Object {
		return slices.Concat(newCheckpointFixture(group, withCheckpointBinding).objects(), newCheckpointMemberFixture(group, 0, nil, started).objects(), newCheckpointMemberFixture(group, 1, nil, started).objects())
	}
	cache, api := checkpointClients(objs(), objs())
	observedAPI := interceptor.NewClient(api, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*snapshotv1alpha1.PodSnapshot); ok {
				return apierrors.NewInternalError(errors.New("unavailable"))
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	r, recorder := checkpointReconciler(cache, observedAPI)
	before := getGroup(t, r)

	_, err := r.Reconcile(context.Background(),
		ctrl.Request{NamespacedName: types.NamespacedName{Namespace: pgNamespace, Name: "group"}})

	require.Error(t, err)
	assert.True(t, apierrors.IsInternalError(err), "the live read's error is returned: %v", err)
	after := getGroup(t, r)
	assert.Equal(t, before.ResourceVersion, after.ResourceVersion, "nothing is recorded")
	assert.Equal(t, before.Status, after.Status)
	assert.Empty(t, drainEvents(recorder))
}

func TestPodGroupSnapshotReconciler_DoesNotAdoptForeignMember(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*snapshotv1alpha1.PodGroupSnapshot, *snapshotv1alpha1.PodSnapshot)
	}{
		{"name", func(_ *snapshotv1alpha1.PodGroupSnapshot, child *snapshotv1alpha1.PodSnapshot) {
			child.Spec.PodGroup.Name = "another"
		}},
		{"uid", func(_ *snapshotv1alpha1.PodGroupSnapshot, child *snapshotv1alpha1.PodSnapshot) {
			child.Spec.PodGroup.UID = "another"
		}},
		{"memberID", func(_ *snapshotv1alpha1.PodGroupSnapshot, child *snapshotv1alpha1.PodSnapshot) {
			child.Spec.PodGroup.MemberID = "another"
		}},
		{"absent", func(_ *snapshotv1alpha1.PodGroupSnapshot, child *snapshotv1alpha1.PodSnapshot) {
			child.Spec.PodGroup = nil
		}},
		{"source UID", func(group *snapshotv1alpha1.PodGroupSnapshot, child *snapshotv1alpha1.PodSnapshot) {
			group.Spec.Members[0].Source.PodRef.UID = ""
			child.Spec.Source.PodRef.UID = "wrong-source-uid"
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			group := checkpointRequest("a")
			existing := checkpointChild(group, 0)
			tc.change(group, existing)
			existing.UID = "existing-snapshot"
			r, recorder := checkpointReconciler(sharedCheckpointClients(append(newCheckpointFixture(group, withCheckpointBinding).objects(), existing)...))
			reconcileGroup(t, r)
			reconcileGroup(t, r)
			stored := getGroup(t, r)
			assert.Nil(t, meta.FindStatusCondition(stored.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed))
			assert.Nil(t, stored.Status.Members[0].PodSnapshot)
			snaps := listMemberPodSnapshots(t, r)
			require.Len(t, snaps, 1)
			assert.Equal(t, existing.UID, snaps[0].UID)
			assert.Equal(t, []string{fmt.Sprintf("Warning %s member %q: PodSnapshot %q holds its name",
				snapshotv1alpha1.ReasonPodSnapshotNameConflict, "a", existing.Name)}, drainEvents(recorder))
		})
	}
}

// TestPodGroupSnapshotReconciler_ConfirmsGroupBeforeCreatingMembers keeps a
// stale active group from creating member work after deletion or replacement.
func TestPodGroupSnapshotReconciler_ConfirmsGroupBeforeCreatingMembers(t *testing.T) {
	deleting := checkpointRequest("a", "b")
	deleting.DeletionTimestamp = ptr.To(metav1.Now())
	replaced := checkpointRequest("a", "b")
	replaced.UID = "replacement-group-uid"
	readErr := errors.New("group read unavailable")

	for _, tc := range []struct {
		name         string
		liveGroup    *snapshotv1alpha1.PodGroupSnapshot
		readErr      error
		membersExist bool
		wantMembers  int
		wantReads    int
	}{
		{name: "deleting group", liveGroup: deleting, wantReads: 1},
		{name: "replaced group", liveGroup: replaced, wantReads: 1},
		{name: "missing group", wantReads: 1},
		{name: "group read fails", liveGroup: checkpointRequest("a", "b"), readErr: readErr, wantReads: 1},
		{name: "all members exist", liveGroup: checkpointRequest("a", "b"), membersExist: true, wantMembers: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			group := checkpointRequest("a", "b")
			cachedFixture := newCheckpointFixture(group, withReadyCheckpointSources)
			liveFixture := newCheckpointFixture(group, withReadyCheckpointSources)
			liveFixture.group = tc.liveGroup
			if tc.membersExist {
				withCheckpointBinding(&cachedFixture)
				withCheckpointBinding(&liveFixture)
			}
			cached, live := cachedFixture.objects(), liveFixture.objects()
			if tc.membersExist {
				for rank := range group.Spec.Members {
					cached = append(cached, newCheckpointMemberFixture(group, rank, nil, nil).objects()...)
					live = append(live, newCheckpointMemberFixture(group, rank, nil, nil).objects()...)
				}
			}
			reads := 0
			cache, api := checkpointClients(cached, live)
			observedAPI := interceptor.NewClient(api, interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if _, ok := obj.(*snapshotv1alpha1.PodGroupSnapshot); ok {
						reads++
						if tc.readErr != nil {
							return tc.readErr
						}
					}
					return c.Get(ctx, key, obj, opts...)
				},
			})
			r, _ := checkpointReconciler(cache, observedAPI)

			req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(group)}
			_, err := r.Reconcile(t.Context(), req)

			if tc.readErr != nil {
				require.ErrorIs(t, err, tc.readErr)
			} else {
				require.NoError(t, err)
			}
			assert.Len(t, listMemberPodSnapshots(t, r), tc.wantMembers)
			assert.Equal(t, tc.wantReads, reads, "one confirmation before each batch of creates")
		})
	}
}

// TestPodGroupSnapshotReconciler_KeepsPinnedOrphan observes an existing
// child after orphan deletion removes its owner reference.
func TestPodGroupSnapshotReconciler_KeepsPinnedOrphan(t *testing.T) {
	group := checkpointRequest("a", "b")
	fixture := newCheckpointFixture(group, withCheckpointBinding)
	group = fixture.group
	bound := fixture.objects()
	child := checkpointChild(group, 0)
	child.UID = "child-a"
	child.OwnerReferences = nil
	group.Generation = 1
	group.DeletionTimestamp = ptr.To(metav1.Now())
	group.Status.Members[0].PodSnapshot = &snapshotv1alpha1.ObjectIdentity{Name: child.Name, UID: child.UID}
	group.Status.Members[0].Phase = snapshotv1alpha1.CheckpointPhaseAdmitted
	child.Status.Conditions = []metav1.Condition{checkpointFailedReport("AgentFailure")}
	other := checkpointChild(group, 1)
	other.UID = "child-b"
	group.Status.Members[1].PodSnapshot = &snapshotv1alpha1.ObjectIdentity{Name: other.Name, UID: other.UID}
	group.Status.Members[1].Phase = snapshotv1alpha1.CheckpointPhaseAdmitted
	r, _ := checkpointReconciler(sharedCheckpointClients(append(bound, child, other)...))

	t.Log("Record the orphan's failure and hold the group while the other member finishes")
	reconcileGroup(t, r)
	got := getGroup(t, r)
	require.Len(t, got.Status.Members, 2)
	assert.Equal(t, snapshotv1alpha1.CheckpointPhaseFailed, got.Status.Members[0].Phase)
	assert.Equal(t, "AgentFailure", got.Status.Members[0].Reason)
	assert.Equal(t, group.Status.Members[0].PodSnapshot, got.Status.Members[0].PodSnapshot)
	assert.Contains(t, got.Finalizers, snapshotv1alpha1.PodGroupInUseFinalizer)
	for _, condition := range got.Status.Conditions {
		assert.Equal(t, group.Generation, condition.ObservedGeneration, condition.Type)
	}
}

func TestCheckpointRequiresEveryAgentOnTheNode(t *testing.T) {
	fixture := newCheckpointFixture(checkpointRequest("a"), withReadyCheckpointSources)
	lagging := testNodeAgent(fixture.agent.Spec.NodeName, true, nil)
	lagging.Name = "second-agent"
	r, _ := checkpointReconciler(sharedCheckpointClients(append(fixture.objects(), lagging)...))
	reconcileGroup(t, r)
	condition := requirePodGroupCondition(t, getGroup(t, r).Status.Conditions, snapshotv1alpha1.PodGroupConditionAdmitted)
	assert.Equal(t, snapshotv1alpha1.PodGroupReasonAgentNotReady, condition.Reason)
	assert.Contains(t, condition.Message, lagging.Name)
	assert.Empty(t, listMemberPodSnapshots(t, r))

	t.Log("Publish support for the second agent and admit the group")
	require.NoError(t, r.Get(t.Context(), client.ObjectKeyFromObject(lagging), lagging))
	lagging.Annotations = map[string]string{snapshotv1alpha1.PodGroupProtocolsAnnotation: podGroupProtocolVersion}
	require.NoError(t, r.Update(t.Context(), lagging))
	reconcileGroup(t, r)
	reconcileGroup(t, r)
	require.Len(t, listMemberPodSnapshots(t, r), 1)
}

func TestCheckpointConfirmsNamesAndAgentsBeforeBinding(t *testing.T) {
	for _, tc := range []struct {
		name, condition, reason, message string
		change                           func(*checkpointFixture) []client.Object
	}{
		{"foreign child", snapshotv1alpha1.PodGroupConditionFailed, snapshotv1alpha1.PodGroupReasonRefused, "group.b",
			func(f *checkpointFixture) []client.Object {
				child := checkpointChild(f.group, 1)
				child.OwnerReferences = nil
				return []client.Object{child}
			}},
		{"terminating agent", snapshotv1alpha1.PodGroupConditionAdmitted, snapshotv1alpha1.PodGroupReasonAgentNotReady, "is terminating",
			func(f *checkpointFixture) []client.Object {
				f.agent.DeletionTimestamp = ptr.To(metav1.Now())
				f.agent.Finalizers = []string{"example.com/hold"}
				return nil
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			group := checkpointRequest("a", "b")
			cached := newCheckpointFixture(group, withReadyCheckpointSources)
			live := newCheckpointFixture(group, withReadyCheckpointSources)
			extra := tc.change(&live)
			r, _ := checkpointReconciler(checkpointClients(cached.objects(), append(live.objects(), extra...)))

			reconcileGroup(t, r)
			got := getGroup(t, r)
			condition := requirePodGroupCondition(t, got.Status.Conditions, tc.condition)
			assert.Equal(t, tc.reason, condition.Reason)
			assert.Contains(t, condition.Message, tc.message)
			assert.Nil(t, got.Status.BoundGroupContentRef)
			assert.Empty(t, listMemberPodSnapshots(t, r))
		})
	}
}

func TestCheckpointCancellationConfirmsUnpinnedChild(t *testing.T) {
	originalRecordUID := checkpointRecord(checkpointRequest("a")).UID
	pin := &snapshotv1alpha1.ObjectIdentity{Name: "group.a", UID: "snap-uid-a"}
	for _, tc := range []struct {
		name         string
		cachedRecord bool
		memberRecord types.UID
		wantPin      *snapshotv1alpha1.ObjectIdentity
		wantPhase    snapshotv1alpha1.CheckpointPhase
		wantFailure  string
	}{
		{"matching child missed by cache", true, originalRecordUID, pin, snapshotv1alpha1.CheckpointPhaseAdmitted, ""},
		{"record and matching child missed by cache", false, originalRecordUID, pin, snapshotv1alpha1.CheckpointPhaseAdmitted, ""},
		{"foreign occupant", true, "foreign-record", nil, snapshotv1alpha1.CheckpointPhaseFailed, snapshotv1alpha1.PodGroupReasonCancelled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newCheckpointFixture(checkpointRequest("a"), withCheckpointBinding)
			f.group.DeletionTimestamp = ptr.To(metav1.Now())
			f.group.Finalizers = append(f.group.Finalizers, "example.com/hold")
			member := newCheckpointMemberFixture(f.group, 0, nil, nil)
			member.snapshot.Spec.PodGroup.UID = tc.memberRecord
			cached := []client.Object{f.group}
			if tc.cachedRecord {
				cached = append(cached, f.content)
			}
			r, _ := checkpointReconciler(checkpointClients(cached, append(f.objects(), member.snapshot)))

			reconcileGroup(t, r)

			got := getGroup(t, r)
			require.Len(t, got.Status.Members, 1)
			assert.Equal(t, tc.wantPin, got.Status.Members[0].PodSnapshot)
			assert.Equal(t, tc.wantPhase, got.Status.Members[0].Phase)
			assert.Equal(t, tc.wantPin != nil, slices.Contains(got.Finalizers, snapshotv1alpha1.PodGroupInUseFinalizer))
			failed := meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed)
			assert.Equal(t, tc.wantFailure == "", failed == nil)
			assert.Equal(t, tc.wantFailure, ptr.Deref(failed, metav1.Condition{}).Reason)
		})
	}
}

func TestCheckpointDeadlineRecordsPeersBeforeReturningReadError(t *testing.T) {
	group := expiredCheckpointRequest(
		checkpointMemberStatus("a", 0, snapshotv1alpha1.CheckpointPhaseCheckpointing),
		checkpointMemberStatus("b", 1, snapshotv1alpha1.CheckpointPhaseCheckpointing),
	)
	f := newCheckpointFixture(group, withCheckpointBinding)
	b := newCheckpointMemberFixture(f.group, 1, nil, []metav1.Condition{checkpointStartedReport(), checkpointReadyReport()})
	a := newCheckpointMemberFixture(f.group, 0, nil, []metav1.Condition{checkpointStartedReport()})
	readErr := errors.New("first member read failed")
	store := checkpointStore(append(append(f.objects(), a.objects()...), b.objects()...)...)
	observedAPI := interceptor.NewClient(store, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if key == client.ObjectKeyFromObject(a.snapshot) {
				return readErr
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	r, _ := checkpointReconciler(store, observedAPI)

	before := getGroup(t, r)
	_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(f.group)})
	require.ErrorIs(t, err, readErr)
	got := getGroup(t, r)
	require.Len(t, got.Status.Members, 2)
	assert.Equal(t, before.Status.Members[0], got.Status.Members[0])
	assert.Equal(t, snapshotv1alpha1.CheckpointPhaseCheckpointed, got.Status.Members[1].Phase)
	assert.Equal(t, ptr.To(int32(1)), got.Status.CheckpointedMembers)
	assert.Nil(t, meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed))
	assert.Nil(t, meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodGroupConditionReady))
	assert.Contains(t, got.Finalizers, snapshotv1alpha1.PodGroupInUseFinalizer)
	assert.Contains(t, podGroupContentBindings(getGroupContent(t, r).Status.Members), "b")
}

func TestCheckpointLostRecordDoesNotReportOwnChildAsForeign(t *testing.T) {
	for _, tc := range []struct {
		name, reason string
		recordUID    types.UID
		wantEvents   []string
	}{
		{"matching child", snapshotv1alpha1.PodGroupReasonAdmitting, checkpointRecord(checkpointRequest("a")).UID, nil},
		{"wrong membership", snapshotv1alpha1.ReasonPodSnapshotNameConflict, "foreign-record",
			[]string{`Warning PodSnapshotNameConflict member "a": PodSnapshot "group.a" holds its name`}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newCheckpointFixture(checkpointRequest("a"), withCheckpointBinding)
			child := newCheckpointMemberFixture(f.group, 0, nil, nil)
			child.snapshot.Spec.PodGroup.UID = tc.recordUID
			r, recorder := checkpointReconciler(sharedCheckpointClients(f.group, child.snapshot))

			reconcileGroup(t, r)

			admitted := requirePodGroupCondition(t, getGroup(t, r).Status.Conditions, snapshotv1alpha1.PodGroupConditionAdmitted)
			assert.Equal(t, metav1.ConditionFalse, admitted.Status)
			assert.Equal(t, tc.reason, admitted.Reason)
			assert.Equal(t, tc.wantEvents, drainEvents(recorder))
		})
	}
}

func TestCheckpointAdoptionUsesTheLiveRecord(t *testing.T) {
	current := checkpointRecord(checkpointRequest("a"))
	current.UID = "current-record"
	foreign := current.DeepCopy()
	foreign.Spec.Members[0].ID = "other-member"
	for _, tc := range []struct {
		name string
		live *snapshotv1alpha1.PodGroupSnapshotContent
		want *snapshotv1alpha1.ObjectIdentity
	}{
		{"matching replacement", current, &snapshotv1alpha1.ObjectIdentity{Name: current.Name, UID: current.UID}},
		{"record gone", nil, nil},
		{"foreign replacement", foreign, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newCheckpointFixture(checkpointRequest("a"), withReadyCheckpointSources)
			cachedRecord := checkpointRecord(f.group)
			cached := append(slices.Concat(f.objects()), cachedRecord)
			live := slices.Concat(f.objects())
			if tc.live != nil {
				live = append(live, tc.live)
			}
			r, _ := checkpointReconciler(checkpointClients(cached, live))

			reconcileGroup(t, r)

			binding := getGroup(t, r).Status.BoundGroupContentRef
			assert.Equal(t, tc.want, binding)
			assert.Empty(t, listMemberPodSnapshots(t, r))
		})
	}
}

func TestCheckpointDeadlineRequeueAccountsForTimeSpentReading(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newCheckpointFixture(checkpointRequest("a"), withReadyCheckpointSources)
		store := checkpointStore(f.objects()...)
		observedAPI := interceptor.NewClient(store, interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*corev1.Pod); ok {
					time.Sleep(2 * time.Second)
				}
				return c.Get(ctx, key, obj, opts...)
			},
		})
		r, _ := checkpointReconciler(store, observedAPI)

		result := reconcileGroup(t, r)
		deadline := f.group.CreationTimestamp.Add(time.Duration(f.group.Spec.DeadlineSeconds) * time.Second)
		assert.Equal(t, time.Until(deadline), result.RequeueAfter)
	})
}

func TestCheckpointDeadlineRetryKeepsItsCause(t *testing.T) {
	for _, tc := range []struct {
		name                        string
		phase                       snapshotv1alpha1.CheckpointPhase
		conditions, groupConditions []metav1.Condition
	}{
		{name: "before commit", phase: snapshotv1alpha1.CheckpointPhaseAdmitted},
		{name: "after commit", phase: snapshotv1alpha1.CheckpointPhaseCheckpointing,
			conditions:      []metav1.Condition{checkpointStartedReport()},
			groupConditions: []metav1.Condition{groupTestCondition(snapshotv1alpha1.PodGroupConditionAdmitted, snapshotv1alpha1.PodGroupReasonCommitted)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			group := expiredCheckpointRequest(checkpointMemberStatus("a", 0, tc.phase), checkpointMemberStatus("b", 1, tc.phase))
			group.Status.Conditions = tc.groupConditions
			f := newCheckpointFixture(group, withCheckpointBinding)
			a := newCheckpointMemberFixture(f.group, 0, nil, tc.conditions)
			b := newCheckpointMemberFixture(f.group, 1, nil, tc.conditions)
			objects := slices.Concat(f.objects(), a.objects(), b.objects())
			clean := checkpointStore(objects...)
			cleanRun, _ := checkpointReconciler(clean, clean)
			reconcileGroup(t, cleanRun)
			want := requirePodGroupCondition(t, getGroup(t, cleanRun).Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed)
			require.Equal(t, snapshotv1alpha1.PodGroupReasonDeadlineExceeded, want.Reason)

			store := checkpointStore(objects...)
			readErr := errors.New("member confirmation unavailable")
			fail := true
			api := interceptor.NewClient(store, interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if fail && key == client.ObjectKeyFromObject(a.snapshot) {
						return readErr
					}
					return c.Get(ctx, key, obj, opts...)
				},
			})
			r, _ := checkpointReconciler(store, api)

			t.Log("Only verified member reports are persisted on the incomplete pass")
			_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(f.group)})
			require.ErrorIs(t, err, readErr)
			partial := getGroup(t, r)
			assert.Nil(t, meta.FindStatusCondition(partial.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed))
			for _, member := range partial.Status.Members {
				assert.Equal(t, tc.phase, member.Phase)
				assert.Empty(t, member.Reason)
			}

			t.Log("The retry agrees with a complete first observation")
			fail = false
			reconcileGroup(t, r)
			got := requirePodGroupCondition(t, getGroup(t, r).Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed)
			assert.Equal(t, want.Reason, got.Reason)
			assert.Equal(t, want.Message, got.Message)
		})
	}
}

func TestCheckpointReadinessSurvivesPartialObservation(t *testing.T) {
	for _, tc := range []struct {
		name        string
		conditions  []metav1.Condition
		uid         types.UID
		want        metav1.ConditionStatus
		wantMessage string
	}{
		{name: "artifact gone", want: metav1.ConditionFalse, wantMessage: "its PodSnapshotContent is gone"},
		{name: "artifact replaced", uid: "replacement", conditions: []metav1.Condition{checkpointReadyReport()},
			want: metav1.ConditionFalse, wantMessage: "its PodSnapshotContent is gone"},
		{name: "artifact unready", uid: "content-uid-a", conditions: []metav1.Condition{checkpointStartedReport()},
			want: metav1.ConditionFalse, wantMessage: `PodSnapshotContent "content-a" is not Ready`},
		{name: "artifact ready", uid: "content-uid-a", conditions: []metav1.Condition{checkpointReadyReport()}, want: metav1.ConditionTrue, wantMessage: "Checkpointed message"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newCheckpointFixture(checkpointRequest("a", "b", "c"), withCheckpointBinding)
			ready := groupTestCondition(snapshotv1alpha1.PodGroupConditionReady, podGroupReasonCheckpointed)
			f.group.Status.Conditions = []metav1.Condition{ready}
			f.content.Status.Conditions = []metav1.Condition{ready}
			a := newCheckpointMemberFixture(f.group, 0, nil, tc.conditions)
			b := newCheckpointMemberFixture(f.group, 1, nil, []metav1.Condition{checkpointReadyReport()})
			c := newCheckpointMemberFixture(f.group, 2, nil, []metav1.Condition{checkpointStartedReport(), checkpointReadyReport()})
			for rank, child := range []checkpointMemberFixture{a, b, c} {
				member := &f.group.Status.Members[rank]
				member.PodSnapshot = &snapshotv1alpha1.ObjectIdentity{Name: child.snapshot.Name, UID: child.snapshot.UID}
				member.Phase = snapshotv1alpha1.CheckpointPhaseCheckpointed
				f.content.Status.Members = append(f.content.Status.Members, snapshotv1alpha1.PodGroupSnapshotContentMemberStatus{
					ID: member.ID, Content: snapshotv1alpha1.ObjectIdentity{Name: child.content.Name, UID: child.content.UID},
				})
			}
			cached := append(f.objects(), a.snapshot, b.snapshot, c.snapshot, c.content)
			live := slices.Concat(cached, []client.Object{b.content})
			if tc.uid != "" {
				a.content.UID = tc.uid
				live = append(live, a.content)
			}
			cache, api := checkpointClients(cached, live)
			readErr := errors.New("peer artifact confirmation unavailable")
			observedAPI := interceptor.NewClient(api, interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if _, ok := obj.(*snapshotv1alpha1.PodSnapshotContent); ok && key.Name == b.content.Name {
						return readErr
					}
					return c.Get(ctx, key, obj, opts...)
				},
			})
			r, _ := checkpointReconciler(cache, observedAPI)

			_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(f.group)})
			require.ErrorIs(t, err, readErr)
			got := getGroup(t, r)
			for _, conditions := range [][]metav1.Condition{got.Status.Conditions, getGroupContent(t, r).Status.Conditions} {
				condition := requirePodGroupCondition(t, conditions, snapshotv1alpha1.PodGroupConditionReady)
				assert.Equal(t, tc.want, condition.Status)
				assert.Contains(t, condition.Message, tc.wantMessage)
				assert.NotContains(t, condition.Message, `member "b"`)
			}
			assert.NotNil(t, got.Status.Members[2].StartedAt, "verified peer progress is recorded")
		})
	}
}

func TestCheckpointDeadlinePinsChildWhileRecordCacheLags(t *testing.T) {
	group := expiredCheckpointRequest(checkpointMemberStatus("a", 0, snapshotv1alpha1.CheckpointPhasePending))
	group.Status.Conditions = nil
	f := newCheckpointFixture(group, withCheckpointBinding)
	child := newCheckpointMemberFixture(f.group, 0, nil, []metav1.Condition{checkpointStartedReport()})
	r, _ := checkpointReconciler(checkpointClients([]client.Object{f.group}, append(f.objects(), child.objects()...)))

	reconcileGroup(t, r)

	got := getGroup(t, r)
	require.Len(t, got.Status.Members, 1)
	member := got.Status.Members[0]
	assert.Equal(t, &snapshotv1alpha1.ObjectIdentity{Name: child.snapshot.Name, UID: child.snapshot.UID}, member.PodSnapshot)
	require.NotNil(t, member.StartedAt)
	assert.True(t, member.StartedAt.Equal(ptr.To(testMemberStartTime())))
	assert.Equal(t, snapshotv1alpha1.PodGroupReasonDeadlineExceeded, member.Reason)
}

func TestCheckpointDeadlineUsesLiveBindings(t *testing.T) {
	for _, failRead := range []bool{false, true} {
		t.Run(fmt.Sprintf("recordReadFails=%t", failRead), func(t *testing.T) {
			group := expiredCheckpointRequest(checkpointMemberStatus("a", 0, snapshotv1alpha1.CheckpointPhaseCheckpointing))
			f := newCheckpointFixture(group, withCheckpointBinding)
			member := newCheckpointMemberFixture(f.group, 0, nil, []metav1.Condition{checkpointReadyReport()})
			f.content.Status.Members = []snapshotv1alpha1.PodGroupSnapshotContentMemberStatus{{
				ID: "a", Content: snapshotv1alpha1.ObjectIdentity{Name: member.content.Name, UID: member.content.UID},
			}}
			cache, api := checkpointClients([]client.Object{f.group, member.snapshot}, append(f.objects(), member.objects()...))
			readErr := errors.New("bound record read failed")
			reads := 0
			reader := interceptor.NewClient(api, interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if _, ok := obj.(*snapshotv1alpha1.PodGroupSnapshotContent); ok {
						reads++
						if failRead {
							return readErr
						}
					}
					return c.Get(ctx, key, obj, opts...)
				},
			})
			r, _ := checkpointReconciler(cache, reader)

			before := getGroup(t, r).Status
			_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(f.group)})
			assert.Equal(t, 1, reads)
			got := getGroup(t, r)
			assert.Nil(t, meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed))
			if failRead {
				require.ErrorIs(t, err, readErr)
				assert.Equal(t, before, got.Status)
			} else {
				require.NoError(t, err)
				assert.Equal(t, snapshotv1alpha1.CheckpointPhaseCheckpointed, got.Status.Members[0].Phase)
				assert.True(t, meta.IsStatusConditionTrue(got.Status.Conditions, snapshotv1alpha1.PodGroupConditionReady))
			}
		})
	}
}

func TestCheckpointConfirmsFirstFinalMemberPhase(t *testing.T) {
	for _, artifactGone := range []bool{false, true} {
		t.Run(fmt.Sprintf("artifactGone=%t", artifactGone), func(t *testing.T) {
			f := newCheckpointFixture(checkpointRequest("a", "b"), withCheckpointBinding)
			member := newCheckpointMemberFixture(f.group, 0, nil, []metav1.Condition{checkpointReadyReport()})
			f.group.Status.Members[0].PodSnapshot = &snapshotv1alpha1.ObjectIdentity{Name: member.snapshot.Name, UID: member.snapshot.UID}
			f.group.Status.Members[0].Phase = snapshotv1alpha1.CheckpointPhaseAdmitted
			f.content.Status.Members = []snapshotv1alpha1.PodGroupSnapshotContentMemberStatus{{
				ID: "a", Content: snapshotv1alpha1.ObjectIdentity{Name: member.content.Name, UID: member.content.UID},
			}}
			live := append(f.objects(), member.snapshot)
			want := snapshotv1alpha1.CheckpointPhaseAdmitted
			if !artifactGone {
				live = append(live, member.content)
				want = snapshotv1alpha1.CheckpointPhaseCheckpointed
			}
			r, _ := checkpointReconciler(checkpointClients(append(f.objects(), member.objects()...), live))

			reconcileGroup(t, r)
			got := getGroup(t, r)
			require.Len(t, got.Status.Members, 2)
			assert.Equal(t, want, got.Status.Members[0].Phase)
			assert.Equal(t, snapshotv1alpha1.CheckpointPhasePending, got.Status.Members[1].Phase)
			assert.False(t, meta.IsStatusConditionTrue(got.Status.Conditions, snapshotv1alpha1.PodGroupConditionReady))
		})
	}
}

func TestCheckpointCancellationDiscardsStaleCachedChild(t *testing.T) {
	f := newCheckpointFixture(checkpointRequest("a"), withCheckpointBinding)
	f.group.DeletionTimestamp = ptr.To(metav1.Now())
	f.group.Finalizers = append(f.group.Finalizers, "example.com/hold")
	child := newCheckpointMemberFixture(f.group, 0, nil, nil)
	r, _ := checkpointReconciler(checkpointClients(append(f.objects(), child.snapshot), f.objects()))

	reconcileGroup(t, r)

	got := getGroup(t, r)
	require.Len(t, got.Status.Members, 1)
	assert.Nil(t, got.Status.Members[0].PodSnapshot)
	assert.NotContains(t, got.Finalizers, snapshotv1alpha1.PodGroupInUseFinalizer)
	failed := requirePodGroupCondition(t, got.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed)
	assert.Equal(t, snapshotv1alpha1.PodGroupReasonCancelled, failed.Reason)
}

func TestCheckpointReadyPublicationConfirmsEveryArtifact(t *testing.T) {
	f := newCheckpointFixture(checkpointRequest("a", "b"), withCheckpointBinding)
	a := newCheckpointMemberFixture(f.group, 0, nil, []metav1.Condition{checkpointReadyReport()})
	b := newCheckpointMemberFixture(f.group, 1, nil, []metav1.Condition{checkpointReadyReport()})
	for rank, child := range []checkpointMemberFixture{a, b} {
		member := &f.group.Status.Members[rank]
		member.Phase = snapshotv1alpha1.CheckpointPhaseAdmitted
		member.PodSnapshot = &snapshotv1alpha1.ObjectIdentity{Name: child.snapshot.Name, UID: child.snapshot.UID}
	}
	f.group.Status.Members[1].Phase = snapshotv1alpha1.CheckpointPhaseCheckpointed
	aBinding := snapshotv1alpha1.ObjectIdentity{Name: a.content.Name, UID: a.content.UID}
	bBinding := snapshotv1alpha1.ObjectIdentity{Name: b.content.Name, UID: b.content.UID}
	f.content.Status.Members = []snapshotv1alpha1.PodGroupSnapshotContentMemberStatus{{ID: "b", Content: bBinding}}
	cachedA := a.content.DeepCopy()
	cachedA.Status.Conditions = nil
	cache, live := checkpointClients(
		append(f.objects(), a.snapshot, cachedA, b.snapshot, b.content),
		append(f.objects(), a.snapshot, a.content, b.snapshot, b.content),
	)
	var reads []string
	api := interceptor.NewClient(live, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*snapshotv1alpha1.PodSnapshotContent); ok {
				reads = append(reads, key.Name)
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	r, _ := checkpointReconciler(cache, api)

	t.Log("Bind the artifact that became Ready before the cache observed it")
	reconcileGroup(t, r)
	record := getGroupContent(t, r)
	assert.Equal(t, []string{a.content.Name}, reads)
	assert.Equal(t, map[string]snapshotv1alpha1.ObjectIdentity{"a": aBinding, "b": bBinding}, podGroupContentBindings(record.Status.Members))
	assert.False(t, meta.IsStatusConditionTrue(record.Status.Conditions, snapshotv1alpha1.PodGroupConditionReady))
	assert.False(t, meta.IsStatusConditionTrue(getGroup(t, r).Status.Conditions, snapshotv1alpha1.PodGroupConditionReady))

	t.Log("Deliver the artifact watch and confirm both contents before publishing")
	require.NoError(t, cache.Get(t.Context(), client.ObjectKeyFromObject(cachedA), cachedA))
	cachedA.Status = a.content.Status
	require.NoError(t, cache.Status().Update(t.Context(), cachedA))
	reads = nil
	reconcileGroup(t, r)
	assert.ElementsMatch(t, []string{a.content.Name, b.content.Name}, reads)
	assert.True(t, meta.IsStatusConditionTrue(getGroupContent(t, r).Status.Conditions, snapshotv1alpha1.PodGroupConditionReady))
	assert.True(t, meta.IsStatusConditionTrue(getGroup(t, r).Status.Conditions, snapshotv1alpha1.PodGroupConditionReady))
}

// TestPodGroupSnapshotReconciler_RefusesOverlappingSources checks that a group
// binds all of its source Pods before a competitor can create member work.
func TestPodGroupSnapshotReconciler_RefusesOverlappingSources(t *testing.T) {
	t.Log("Prepare two groups with the same Pods on different nodes and opposite member order")
	winner, loser := checkpointRequest("a", "b"), checkpointRequest("b", "a")
	winner.Name, winner.UID = "winner", "winner-uid"
	f := newCheckpointFixture(winner, withReadyCheckpointSources)
	f.sources[1].Spec.NodeName = "node-2"
	r, _ := checkpointReconciler(sharedCheckpointClients(append(f.objects(), loser, testNodeAgent("node-2", true, ptr.To(podGroupProtocolVersion)))...))

	t.Log("Bind the first group and then reconcile both contenders")
	for _, group := range []*snapshotv1alpha1.PodGroupSnapshot{winner, loser, winner} {
		_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(group)})
		require.NoError(t, err)
	}

	t.Log("Verify only the winner bound sources and dispatched members")
	bound := &snapshotv1alpha1.PodGroupSnapshot{}
	require.NoError(t, r.Get(t.Context(), client.ObjectKeyFromObject(winner), bound))
	require.NotNil(t, bound.Status.BoundGroupContentRef)
	failed := getGroup(t, r)
	assert.Nil(t, failed.Status.BoundGroupContentRef)
	condition := meta.FindStatusCondition(failed.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed)
	require.NotNil(t, condition)
	assert.Equal(t, snapshotv1alpha1.PodGroupReasonRefused, condition.Reason)
	assert.Contains(t, condition.Message, `source Pod "pod-a" is held by unfinished PodGroupSnapshot "winner"`)
	children := listMemberPodSnapshots(t, r)
	require.Len(t, children, 2)
	for i := range children {
		assert.True(t, metav1.IsControlledBy(&children[i], bound))
	}
	assert.True(t, apierrors.IsNotFound(r.Get(t.Context(), client.ObjectKey{Name: groupContentName(loser)}, &snapshotv1alpha1.PodGroupSnapshotContent{})))
}

// TestPodGroupSnapshotReconciler_ChecksLiveSourceOwnership exercises the live
// binding read while the competing group's state is still absent from the cache.
func TestPodGroupSnapshotReconciler_ChecksLiveSourceOwnership(t *testing.T) {
	for _, tc := range []struct {
		name      string
		finished  string
		recreated bool
		refused   bool
	}{
		{name: "live unfinished holder", refused: true},
		{name: "ready holder", finished: snapshotv1alpha1.PodGroupConditionReady},
		{name: "failed holder", finished: snapshotv1alpha1.PodGroupConditionFailed},
		{name: "Pod recreated", recreated: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Log("Place an existing binding in the live API only")
			holder := checkpointRequest("a")
			holder.Name, holder.UID = "holder", "holder-uid"
			first := newCheckpointFixture(holder, withCheckpointBinding)
			if tc.finished != "" {
				meta.SetStatusCondition(&first.group.Status.Conditions, metav1.Condition{
					Type: tc.finished, Status: metav1.ConditionTrue, Reason: "TestFinished",
				})
			}
			candidate := newCheckpointFixture(checkpointRequest("a", "b"), withReadyCheckpointSources)
			if tc.recreated {
				candidate.sources[0].UID = "recreated"
				candidate.group.Spec.Members[0].Source.PodRef.UID = candidate.sources[0].UID
			}
			cached := candidate.objects()
			cache, api := checkpointClients(cached, append(slices.Clone(cached), first.objects()...))
			r, _ := checkpointReconciler(cache, api)

			t.Log("Use the live group status and the source UID to decide the binding")
			reconcileGroup(t, r)
			current := getGroup(t, r)
			assert.Equal(t, !tc.refused, current.Status.BoundGroupContentRef != nil)
			assert.Equal(t, tc.refused, meta.IsStatusConditionTrue(current.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed))
			if tc.refused {
				assert.Empty(t, listMemberPodSnapshots(t, r))
			}
		})
	}
}
