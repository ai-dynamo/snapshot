// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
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

var pgAgentLabels = labels.Set{"app.kubernetes.io/component": "snapshot-agent", "app.kubernetes.io/instance": "snapshot"}

// makePodGroupReconciler builds a reconciler on a fake client that, like the
// API server, gives every created object a UID.
func makePodGroupReconciler(t *testing.T, objs ...client.Object) (*PodGroupSnapshotReconciler, *record.FakeRecorder) {
	t.Helper()
	c := fake.NewClientBuilder().WithScheme(snapshotReconcilerScheme()).WithObjects(objs...).
		WithStatusSubresource(&snapshotv1alpha1.PodGroupSnapshot{}, &snapshotv1alpha1.PodGroupSnapshotContent{},
			&snapshotv1alpha1.PodSnapshot{}, &snapshotv1alpha1.PodSnapshotContent{}, &snapshotv1alpha1.PodGroupRestore{}).
		WithIndex(&snapshotv1alpha1.PodGroupSnapshot{}, podGroupBoundContentField, podGroupBoundContentIndex).
		WithIndex(&snapshotv1alpha1.PodGroupRestore{}, podGroupRestoreSnapshotUIDField, podGroupRestoreSnapshotUIDIndex).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if obj.GetUID() == "" {
					obj.SetUID(types.UID(obj.GetName() + "-uid"))
				}
				return c.Create(ctx, obj, opts...)
			},
		}).Build()
	recorder := record.NewFakeRecorder(100)
	return &PodGroupSnapshotReconciler{
		Client:             c,
		NonCacheReadClient: c,
		Recorder:           recorder,
		AgentNamespace:     pgAgentNamespace,
		AgentSelector:      labels.SelectorFromSet(pgAgentLabels),
	}, recorder
}

// pgGroup is a PodGroupSnapshot named "group" whose members a, b, ... name the
// source Pods pod-a, pod-b, ...; it already holds its finalizer.
func pgGroup(ids ...string) *snapshotv1alpha1.PodGroupSnapshot {
	return &snapshotv1alpha1.PodGroupSnapshot{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "group",
			Namespace:         pgNamespace,
			UID:               "group-uid",
			CreationTimestamp: metav1.NewTime(time.Now().Add(-time.Minute).Truncate(time.Second)),
			Finalizers:        []string{snapshotv1alpha1.PodGroupInUseFinalizer},
		},
		Spec: *pgSpec(ids...),
	}
}

func pgGroupContent(group *snapshotv1alpha1.PodGroupSnapshot) *snapshotv1alpha1.PodGroupSnapshotContent {
	name := groupContentName(group)
	record := &snapshotv1alpha1.PodGroupSnapshotContent{
		ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID(name + "-uid")},
	}
	for _, member := range group.Spec.Members {
		record.Spec.Members = append(record.Spec.Members, snapshotv1alpha1.PodGroupSnapshotContentMember{ID: member.ID})
	}
	return record
}

func pgMemberSnapshot(group *snapshotv1alpha1.PodGroupSnapshot, rank int) *snapshotv1alpha1.PodSnapshot {
	return buildMemberPodSnapshot(group, rank, pgGroupContent(group), group.Spec.Members[rank].Source.PodRef.UID)
}

func pgBoundGroup(group *snapshotv1alpha1.PodGroupSnapshot) []client.Object {
	record := pgGroupContent(group)
	group.Status.BoundGroupContentRef = &snapshotv1alpha1.ObjectIdentity{Name: record.Name, UID: record.UID}
	for rank, member := range group.Spec.Members {
		if rank == len(group.Status.Members) {
			group.Status.Members = append(group.Status.Members, pgPinned(member.ID, int32(rank), snapshotv1alpha1.CheckpointPhasePending))
		}
		group.Status.Members[rank].SourcePod = &snapshotv1alpha1.PodGroupMemberSourcePod{
			ObjectIdentity: snapshotv1alpha1.ObjectIdentity{Name: member.Source.PodRef.Name, UID: types.UID("pod-uid-" + member.ID)},
			NodeName:       "node-1",
		}
	}
	return []client.Object{group, record}
}

func getGroupContent(t *testing.T, r *PodGroupSnapshotReconciler) *snapshotv1alpha1.PodGroupSnapshotContent {
	t.Helper()
	record := &snapshotv1alpha1.PodGroupSnapshotContent{}
	require.NoError(t, r.Get(t.Context(), client.ObjectKey{Name: groupContentName(pgGroup())}, record))
	return record
}

func pgSourcePod(id, node string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "pod-" + id, Namespace: pgNamespace, UID: types.UID("pod-uid-" + id)},
		Spec:       corev1.PodSpec{NodeName: node},
	}
}

// pgAgent is a node agent Pod on node. protocols nil omits the annotation.
func pgAgent(node string, ready bool, protocols *string) *corev1.Pod {
	status := corev1.ConditionFalse
	if ready {
		status = corev1.ConditionTrue
	}
	agent := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "agent-" + node, Namespace: pgAgentNamespace, Labels: pgAgentLabels},
		Spec:       corev1.PodSpec{NodeName: node},
		Status:     corev1.PodStatus{Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: status}}},
	}
	if protocols != nil {
		agent.Annotations = map[string]string{snapshotv1alpha1.PodGroupProtocolsAnnotation: *protocols}
	}
	return agent
}

// pgReadyCluster returns source Pods for ids on node-1, with a group-capable agent there.
func pgReadyCluster(ids ...string) []client.Object {
	objs := []client.Object{pgAgent("node-1", true, ptr.To("v1"))}
	for _, id := range ids {
		objs = append(objs, pgSourcePod(id, "node-1"))
	}
	return objs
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

func groupCondition(t *testing.T, group *snapshotv1alpha1.PodGroupSnapshot, condType string) *metav1.Condition {
	t.Helper()
	return meta.FindStatusCondition(group.Status.Conditions, condType)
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

// pgReport plays the agent and the PodSnapshot controller for member id: it
// binds the member's PodSnapshot to a content with contentConditions, and
// gives the PodSnapshot snapConditions.
func pgReport(t *testing.T, r *PodGroupSnapshotReconciler, id string, contentConditions, snapConditions []metav1.Condition) {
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
				PodSnapshotRef: snapshotv1alpha1.PodSnapshotReference{Namespace: pgNamespace, Name: snap.Name, UID: snap.UID},
				PodGroup:       snap.Spec.PodGroup.DeepCopy(),
				Source: snapshotv1alpha1.PodSnapshotContentSource{
					PodRef: snap.Spec.Source.PodRef, NodeName: "node-1",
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
	group := pgGroup("a")
	group.Finalizers = nil
	r, _ := makePodGroupReconciler(t, append(pgReadyCluster("a"), group)...)

	reconcileGroup(t, r)

	assert.Equal(t, []string{snapshotv1alpha1.PodGroupInUseFinalizer}, getGroup(t, r).Finalizers)
	assert.Empty(t, listMemberPodSnapshots(t, r), "the finalizer pass creates nothing")
}

// TestCreateMemberPodSnapshotsUsesRecordedRank checks that creation uses each
// member's recorded rank and source together.
func TestCreateMemberPodSnapshotsUsesRecordedRank(t *testing.T) {
	for _, tc := range []struct {
		name         string
		rankMismatch bool
	}{
		{"reordered status", false},
		{"rank does not match ID", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			group := pgGroup("a", "b")
			objects := pgBoundGroup(group)
			if tc.rankMismatch {
				group.Status.Members[1].Rank = 0
			} else {
				members := group.Status.Members
				members[0], members[1] = members[1], members[0]
			}

			r, _ := makePodGroupReconciler(t, objects...)
			observed := podGroupSnapshotObservation{
				groupContent: objects[1].(*snapshotv1alpha1.PodGroupSnapshotContent),
				deadline:     time.Now().Add(time.Minute),
			}
			group = getGroup(t, r)
			nameConflict, err := r.createMemberPodSnapshots(t.Context(), group, observed)
			assert.False(t, nameConflict)
			if tc.rankMismatch {
				require.ErrorContains(t, err, `member "b" has rank 0`)
				assert.Empty(t, listMemberPodSnapshots(t, r))
				return
			}
			require.NoError(t, err)
			for _, member := range group.Spec.Members {
				snap := &snapshotv1alpha1.PodSnapshot{}
				key := client.ObjectKey{Namespace: group.Namespace, Name: podGroupMemberPodSnapshotName(group, &member)}
				require.NoError(t, r.Get(t.Context(), key, snap))
				want := member.Source.PodRef
				want.UID = types.UID("pod-uid-" + member.ID)
				assert.Equal(t, want, snap.Spec.Source.PodRef)
				assert.Equal(t, member.ID, snap.Spec.PodGroup.MemberID)
			}
		})
	}
}

// TestPodGroupSnapshotReconciler_CreatesMembersWithDistinctNames checks
// that two independent groups can use IDs that share a name suffix.
func TestPodGroupSnapshotReconciler_CreatesMembersWithDistinctNames(t *testing.T) {
	first := pgGroup("c")
	first.Name, first.UID = "a-b", "first-group"
	second := pgGroup("b-c")
	second.Name, second.UID = "a", "second-group"
	r, _ := makePodGroupReconciler(t, append(pgReadyCluster("c", "b-c"), first, second)...)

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
	group := pgGroup("head", "worker")
	group.Spec.PodSnapshotMetadata = &snapshotv1alpha1.PodSnapshotTemplateMetadata{
		Labels:      map[string]string{"app": "model"},
		Annotations: map[string]string{"note": "serves HTTP"},
	}
	group.Spec.Members[0].PodSnapshotTemplate = &snapshotv1alpha1.PodGroupMemberTemplate{
		Containers: containerSettings("main"),
	}
	objs := append(pgReadyCluster("head"), group, pgSourcePod("worker", "node-2"), pgAgent("node-2", true, ptr.To("v1,v2")))
	r, recorder := makePodGroupReconciler(t, objs...)

	reconcileGroup(t, r)
	res := reconcileGroup(t, r)

	snaps := listMemberPodSnapshots(t, r)
	require.Len(t, snaps, 2)
	byName := map[string]snapshotv1alpha1.PodSnapshot{snaps[0].Name: snaps[0], snaps[1].Name: snaps[1]}
	head, worker := byName["group.head"], byName["group.worker"]
	for _, snap := range []snapshotv1alpha1.PodSnapshot{head, worker} {
		require.NotEmpty(t, snap.Name)
		assert.True(t, metav1.IsControlledBy(&snap, group), snap.Name)
		assert.NotContains(t, snap.Labels, "nvidia.com/snapshot-podgroup")
		assert.NotContains(t, snap.Labels, "nvidia.com/snapshot-podgroup-member")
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
	admitted := groupCondition(t, got, snapshotv1alpha1.PodGroupConditionAdmitted)
	require.NotNil(t, admitted)
	assert.Equal(t, snapshotv1alpha1.PodGroupReasonAdmitting, admitted.Reason)
	assert.InDelta(t, time.Until(got.CreationTimestamp.Add(600*time.Second)).Seconds(), res.RequeueAfter.Seconds(), 5,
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
}

func TestPodGroupSnapshotReconciler_RefusesAnEndedSourcePod(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(pod *corev1.Pod)
		want   string
	}{
		{"succeeded", func(pod *corev1.Pod) { pod.Status.Phase = corev1.PodSucceeded }, `source Pod "pod-b" is Succeeded`},
		{"failed", func(pod *corev1.Pod) { pod.Status.Phase = corev1.PodFailed }, `source Pod "pod-b" is Failed`},
		{"being deleted", func(pod *corev1.Pod) {
			pod.DeletionTimestamp = ptr.To(metav1.Now())
			pod.Finalizers = []string{"test/hold"}
		}, `source Pod "pod-b" is being deleted`},
		{"being deleted before it is scheduled", func(pod *corev1.Pod) {
			pod.Spec.NodeName = ""
			pod.DeletionTimestamp = ptr.To(metav1.Now())
			pod.Finalizers = []string{"test/hold"}
		}, `source Pod "pod-b" is being deleted`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pod := pgSourcePod("b", "node-1")
			tc.mutate(pod)
			// The agent is ready: only the source Pod keeps the group from passing.
			r, _ := makePodGroupReconciler(t, append(pgReadyCluster("a"), pgGroup("a", "b"), pod)...)

			res := reconcileGroup(t, r)

			assert.Zero(t, res.RequeueAfter)
			assert.Empty(t, listMemberPodSnapshots(t, r), "nothing is created")
			got := getGroup(t, r)
			assert.Nil(t, got.Status.BoundGroupContentRef)
			err := r.Get(t.Context(), client.ObjectKey{Name: groupContentName(got)}, &snapshotv1alpha1.PodGroupSnapshotContent{})
			assert.True(t, apierrors.IsNotFound(err), "group content lookup: %v", err)
			failed := groupCondition(t, got, snapshotv1alpha1.PodGroupConditionFailed)
			require.NotNil(t, failed)
			assert.Equal(t, snapshotv1alpha1.PodGroupReasonRefused, failed.Reason)
			assert.Equal(t, `member "b": `+tc.want, failed.Message)
		})
	}
}

func TestPodGroupSnapshotReconciler_RefusesBeforeCreatingAnything(t *testing.T) {
	otherSnap := func() *snapshotv1alpha1.PodSnapshot {
		return &snapshotv1alpha1.PodSnapshot{ObjectMeta: metav1.ObjectMeta{Name: "group.b", Namespace: pgNamespace, UID: "other"}}
	}
	for _, tc := range []struct {
		name       string
		mutate     func(group *snapshotv1alpha1.PodGroupSnapshot) []client.Object
		wantReason string
		wantInMsg  string
	}{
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
				snap := pgMemberSnapshot(other, 1)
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
			group := pgGroup("a", "b")
			extra := tc.mutate(group)
			// No agent runs anywhere: a refusal never waits for one.
			objs := append([]client.Object{group, pgSourcePod("a", "node-1"), pgSourcePod("b", "node-1")}, extra...)
			r, recorder := makePodGroupReconciler(t, objs...)

			res := reconcileGroup(t, r)

			assert.Zero(t, res.RequeueAfter)
			snaps := listMemberPodSnapshots(t, r)
			assert.Len(t, snaps, len(extra), "nothing is created")
			got := getGroup(t, r)
			assert.Nil(t, got.Status.BoundGroupContentRef)
			err := r.Get(t.Context(), client.ObjectKey{Name: groupContentName(got)}, &snapshotv1alpha1.PodGroupSnapshotContent{})
			assert.True(t, apierrors.IsNotFound(err), "group content lookup: %v", err)
			failed := groupCondition(t, got, snapshotv1alpha1.PodGroupConditionFailed)
			require.NotNil(t, failed)
			assert.Equal(t, tc.wantReason, failed.Reason)
			assert.Contains(t, failed.Message, tc.wantInMsg)
			admitted := groupCondition(t, got, snapshotv1alpha1.PodGroupConditionAdmitted)
			require.NotNil(t, admitted)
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
	otherRelease := pgAgent("node-1", true, ptr.To("v1"))
	otherRelease.Name = "agent-of-another-release"
	otherRelease.Labels = labels.Set{"app.kubernetes.io/component": "snapshot-agent", "app.kubernetes.io/instance": "other"}
	terminating := pgAgent("node-1", true, ptr.To("v1"))
	terminating.DeletionTimestamp = ptr.To(metav1.Now())
	terminating.Finalizers = []string{"test.example.com/hold"}

	for _, tc := range []struct {
		name      string
		agents    []client.Object
		wantInMsg string
	}{
		{
			name:      "no agent on the node",
			agents:    []client.Object{pgAgent("node-2", true, ptr.To("v1")), otherRelease},
			wantInMsg: `node "node-1": no node agent Pod runs on it`,
		},
		{
			name:      "an agent that is not Ready",
			agents:    []client.Object{pgAgent("node-1", false, ptr.To("v1"))},
			wantInMsg: `node "node-1": agent Pod "agent-node-1" is not Ready`,
		},
		{
			name:      "a terminating agent that is still Ready",
			agents:    []client.Object{terminating},
			wantInMsg: `node "node-1": agent Pod "agent-node-1" is terminating`,
		},
		{
			name:      "an agent without the annotation",
			agents:    []client.Object{pgAgent("node-1", true, nil)},
			wantInMsg: `node "node-1": agent Pod "agent-node-1" does not support pod groups`,
		},
		{
			name:      "an agent that supports only v2",
			agents:    []client.Object{pgAgent("node-1", true, ptr.To("v2"))},
			wantInMsg: `node "node-1": agent Pod "agent-node-1" supports group protocols "v2", not v1`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			objs := append([]client.Object{pgGroup("a", "b"), pgSourcePod("a", "node-1"), pgSourcePod("b", "node-1")}, tc.agents...)
			r, recorder := makePodGroupReconciler(t, objs...)

			res := reconcileGroup(t, r)

			assert.Equal(t, podGroupAdmissionRequeue, res.RequeueAfter)
			assert.Empty(t, listMemberPodSnapshots(t, r))
			got := getGroup(t, r)
			admitted := groupCondition(t, got, snapshotv1alpha1.PodGroupConditionAdmitted)
			require.NotNil(t, admitted)
			assert.Equal(t, metav1.ConditionFalse, admitted.Status)
			assert.Equal(t, snapshotv1alpha1.PodGroupReasonAgentNotReady, admitted.Reason)
			assert.Equal(t, "waiting for the node agent on 1 node(s): "+tc.wantInMsg, admitted.Message)
			assert.Nil(t, groupCondition(t, got, snapshotv1alpha1.PodGroupConditionFailed))
			for _, m := range got.Status.Members {
				assert.Equal(t, snapshotv1alpha1.CheckpointPhasePending, m.Phase, m.ID)
			}
			assert.Empty(t, drainEvents(recorder))
		})
	}

	t.Run("an agent that supports v1 and v2 passes", func(t *testing.T) {
		r, _ := makePodGroupReconciler(t, pgGroup("a", "b"), pgSourcePod("a", "node-1"), pgSourcePod("b", "node-2"),
			pgAgent("node-1", true, ptr.To("v1,v2")), pgAgent("node-2", true, ptr.To("v2, v1")))
		reconcileGroup(t, r)
		reconcileGroup(t, r)
		assert.Len(t, listMemberPodSnapshots(t, r), 2)
	})

	t.Run("the first unready agent is stable across list order", func(t *testing.T) {
		first := pgAgent("node-1", false, ptr.To("v1"))
		last := first.DeepCopy()
		first.Name, last.Name = "agent-a", "agent-z"
		r, _ := makePodGroupReconciler(t, pgGroup("a"), pgSourcePod("a", "node-1"), first, last)
		firstListed := last.Name
		r.Client = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
			List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				if err := c.List(ctx, list, opts...); err != nil {
					return err
				}
				if pods, ok := list.(*corev1.PodList); ok {
					require.Len(t, pods.Items, 2)
					if pods.Items[0].Name != firstListed {
						pods.Items[0], pods.Items[1] = pods.Items[1], pods.Items[0]
					}
				}
				return nil
			},
		})
		r.NonCacheReadClient = r.Client

		reconcileGroup(t, r)

		got := getGroup(t, r)
		admitted := groupCondition(t, got, snapshotv1alpha1.PodGroupConditionAdmitted)
		require.NotNil(t, admitted)
		assert.Equal(t, snapshotv1alpha1.PodGroupReasonAgentNotReady, admitted.Reason)
		assert.Equal(t, `waiting for the node agent on 1 node(s): node "node-1": agent Pod "agent-a" is not Ready`, admitted.Message)

		firstListed = first.Name
		reconcileGroup(t, r)

		again := getGroup(t, r)
		assert.Equal(t, got.Status, again.Status)
		assert.Equal(t, got.ResourceVersion, again.ResourceVersion)
	})

	t.Run("every blocking node is named", func(t *testing.T) {
		r, _ := makePodGroupReconciler(t, pgGroup("a", "b", "c"),
			pgSourcePod("a", "node-2"), pgSourcePod("b", "node-1"), pgSourcePod("c", "node-3"),
			pgAgent("node-1", false, ptr.To("v1")), pgAgent("node-3", true, ptr.To("v1")))
		reconcileGroup(t, r)
		admitted := groupCondition(t, getGroup(t, r), snapshotv1alpha1.PodGroupConditionAdmitted)
		require.NotNil(t, admitted)
		assert.Equal(t, `waiting for the node agent on 2 node(s): node "node-1": agent Pod "agent-node-1" is not Ready; `+
			`node "node-2": no node agent Pod runs on it`, admitted.Message)
	})
}

func TestPodGroupSnapshotReconciler_WaitsForAPreviousIncarnation(t *testing.T) {
	group := pgGroup("a", "b")
	previous := group.DeepCopy()
	previous.UID = "previous-group-uid"
	leftover := pgMemberSnapshot(previous, 1)
	leftover.UID = "leftover-uid"
	r, recorder := makePodGroupReconciler(t, append(pgReadyCluster("a", "b"), group, leftover)...)

	res := reconcileGroup(t, r)

	assert.InDelta(t, time.Until(group.CreationTimestamp.Add(600*time.Second)).Seconds(), res.RequeueAfter.Seconds(), 5,
		"no polling: the leftover's deletion reconciles the group through Owns, which maps by owner name")
	assert.Len(t, listMemberPodSnapshots(t, r), 1, "nothing is created while the earlier group's PodSnapshot remains")
	got := getGroup(t, r)
	admitted := groupCondition(t, got, snapshotv1alpha1.PodGroupConditionAdmitted)
	require.NotNil(t, admitted)
	assert.Equal(t, snapshotv1alpha1.PodGroupReasonPreviousGroupCleanup, admitted.Reason)
	assert.Equal(t, `member "b": PodSnapshot "group.b" of an earlier PodGroupSnapshot "group" (uid "previous-group-uid") is being deleted`,
		admitted.Message)
	assert.Nil(t, groupCondition(t, got, snapshotv1alpha1.PodGroupConditionFailed))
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
}

func TestPodGroupSnapshotReconciler_WaitsForUnscheduledSourcePod(t *testing.T) {
	r, _ := makePodGroupReconciler(t, append(pgReadyCluster("a"), pgGroup("a", "b"), pgSourcePod("b", ""))...)

	res := reconcileGroup(t, r)

	assert.Equal(t, podGroupAdmissionRequeue, res.RequeueAfter)
	assert.Empty(t, listMemberPodSnapshots(t, r))
	admitted := groupCondition(t, getGroup(t, r), snapshotv1alpha1.PodGroupConditionAdmitted)
	require.NotNil(t, admitted)
	assert.Equal(t, snapshotv1alpha1.PodGroupReasonSourcePodUnscheduled, admitted.Reason)
	assert.Equal(t, `member "b": source Pod "pod-b" is not scheduled to a node yet`, admitted.Message)
}

func TestPodGroupSnapshotReconciler_DeadlineWhileWaiting(t *testing.T) {
	group := pgGroup("a")
	group.Spec.DeadlineSeconds = 120
	r, recorder := makePodGroupReconciler(t, group, pgSourcePod("a", "node-1"))
	res := reconcileGroup(t, r)
	require.Equal(t, podGroupAdmissionRequeue, res.RequeueAfter)

	// Move the creation time back past the deadline.
	got := getGroup(t, r)
	got.CreationTimestamp = metav1.NewTime(got.CreationTimestamp.Add(-time.Hour))
	require.NoError(t, r.Update(context.Background(), got))
	res = reconcileGroup(t, r)

	assert.Zero(t, res.RequeueAfter)
	got = getGroup(t, r)
	failed := groupCondition(t, got, snapshotv1alpha1.PodGroupConditionFailed)
	require.NotNil(t, failed)
	assert.Equal(t, snapshotv1alpha1.PodGroupReasonDeadlineExceeded, failed.Reason)
	assert.Equal(t, `the deadline of 120 seconds passed before admission completed; last admission check: `+
		`waiting for the node agent on 1 node(s): node "node-1": no node agent Pod runs on it`, failed.Message)
	assert.Equal(t, snapshotv1alpha1.CheckpointPhaseFailed, got.Status.Members[0].Phase)
	assert.Empty(t, listMemberPodSnapshots(t, r))
	assert.Equal(t, []string{"Warning DeadlineExceeded " + failed.Message}, drainEvents(recorder))
}

func TestPodGroupSnapshotReconciler_RestartMidwayCreatesTheRest(t *testing.T) {
	group := pgGroup("a", "b", "c")
	existing := pgMemberSnapshot(group, 0)
	existing.UID = "group-a-uid"
	group.Spec.Members[2].Source.PodRef.UID = ""
	replaced := pgSourcePod("c", "other-node")
	replaced.UID = "replacement-c"
	r, recorder := makePodGroupReconciler(t, append(pgBoundGroup(group), existing, replaced)...)
	r.Client = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*corev1.Pod); ok {
				t.Fatalf("source Pod read after admission: %s", key)
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	r.NonCacheReadClient = r.Client

	reconcileGroup(t, r)
	reconcileGroup(t, r)

	pins := map[string]types.UID{}
	for _, snap := range listMemberPodSnapshots(t, r) {
		pins[snap.Name] = snap.Spec.Source.PodRef.UID
	}
	assert.Equal(t, map[string]types.UID{"group.a": "pod-uid-a", "group.b": "pod-uid-b", "group.c": "pod-uid-c"}, pins)
	got := getGroup(t, r)
	assert.Equal(t, snapshotv1alpha1.CheckpointPhasePending, got.Status.Members[1].Phase)
	assert.Nil(t, got.Status.Members[1].PodSnapshot)
	assert.Equal(t, group.Status.Members[2].SourcePod, got.Status.Members[2].SourcePod)
	assert.Nil(t, groupCondition(t, got, snapshotv1alpha1.PodGroupConditionFailed))
	admitted := groupCondition(t, got, snapshotv1alpha1.PodGroupConditionAdmitted)
	require.NotNil(t, admitted)
	assert.Equal(t, snapshotv1alpha1.PodGroupReasonAdmitting, admitted.Reason)
	assert.Equal(t, snapshotv1alpha1.CheckpointPhaseAdmitted, got.Status.Members[0].Phase)
	assert.Empty(t, drainEvents(recorder))
}

// The cache misses the pinned PodSnapshot. The live observation still sees
// it, so the operator keeps its phase and creates only the missing member.
func TestPodGroupSnapshotReconciler_NeverRefusesAGroupWhoseMemberWorkExists(t *testing.T) {
	group := pgGroup("a", "b")
	memberA := pgMemberSnapshot(group, 0)
	memberA.UID = "group-a-uid"
	group.Status.Members = []snapshotv1alpha1.PodGroupSnapshotMemberStatus{{
		ID: "a", PodSnapshot: &snapshotv1alpha1.ObjectIdentity{Name: memberA.Name, UID: memberA.UID},
		Phase: snapshotv1alpha1.CheckpointPhaseAdmitted,
	}}
	recreated := pgSourcePod("a", "node-1")
	recreated.UID = "recreated"
	r, recorder := makeLaggingPodGroupReconciler(t,
		append(pgBoundGroup(group.DeepCopy()), recreated, pgSourcePod("b", "node-1")),
		append(pgBoundGroup(group.DeepCopy()), memberA.DeepCopy(), pgSourcePod("b", "node-1")),
	)

	reconcileGroup(t, r)
	reconcileGroup(t, r)

	got := getGroup(t, r)
	assert.Nil(t, groupCondition(t, got, snapshotv1alpha1.PodGroupConditionFailed), "member work exists")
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
	assert.Nil(t, groupCondition(t, got, snapshotv1alpha1.PodGroupConditionFailed))
	assert.Equal(t, snapshotv1alpha1.CheckpointPhaseAdmitted, got.Status.Members[0].Phase)
	assert.Equal(t, &snapshotv1alpha1.ObjectIdentity{Name: "group.a", UID: "group-a-uid"}, got.Status.Members[0].PodSnapshot)
	assert.Len(t, listMemberPodSnapshots(t, r), 2)
}

func TestPodGroupSnapshotReconciler_AdmissionFindsOwnedMember(t *testing.T) {
	group := pgGroup("a")
	group.Status.TotalMembers = 1
	group.Status.Members = []snapshotv1alpha1.PodGroupSnapshotMemberStatus{
		pgPinned("a", 0, snapshotv1alpha1.CheckpointPhasePending),
	}
	member := pgMemberSnapshot(group, 0)
	member.UID = "group-a-uid"
	source := pgSourcePod("a", "node-1")
	source.Status.Phase = corev1.PodFailed
	r, recorder := makeLaggingPodGroupReconciler(t,
		[]client.Object{group, source},
		append(pgBoundGroup(group.DeepCopy()), member, source.DeepCopy()),
	)
	memberReads, sourceReads := 0, 0
	r.NonCacheReadClient = interceptor.NewClient(r.NonCacheReadClient.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			switch obj.(type) {
			case *snapshotv1alpha1.PodSnapshot:
				memberReads++
				if memberReads == 1 {
					// The child appears after observeMember's read and before admit's.
					return apierrors.NewNotFound(snapshotv1alpha1.GroupVersion.WithResource("podsnapshots").GroupResource(), key.Name)
				}
			case *corev1.Pod:
				sourceReads++
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})

	reconcileGroup(t, r)

	assert.Equal(t, 2, memberReads, "observeMember and admit both looked up the child")
	assert.Zero(t, sourceReads, "the owned child stops admission before checking the failed source")
	assert.Nil(t, groupCondition(t, getGroup(t, r), snapshotv1alpha1.PodGroupConditionFailed))
	assert.Empty(t, drainEvents(recorder))
}

func TestPodGroupSnapshotReconciler_CreateMemberRequiresSourcePod(t *testing.T) {
	group := pgGroup("a")
	r, _ := makePodGroupReconciler(t)

	_, err := r.createMemberPodSnapshot(t.Context(), group, 0, pgGroupContent(group), nil)

	require.EqualError(t, err, `member "a" has no recorded source Pod`)
	assert.Empty(t, listMemberPodSnapshots(t, r))
}

func TestPodGroupSnapshotReconciler_KeepsTheReadErrorAfterANameRace(t *testing.T) {
	group := pgGroup("a")
	r, _ := makePodGroupReconciler(t, pgBoundGroup(group)...)
	resource := snapshotv1alpha1.GroupVersion.WithResource("podsnapshots").GroupResource()
	r.Client = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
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

	r.NonCacheReadClient = r.Client

	_, err := r.createMemberPodSnapshot(t.Context(), group, 0, pgGroupContent(group), group.Status.Members[0].SourcePod)

	require.Error(t, err)
	assert.True(t, apierrors.IsForbidden(err), "the read's error is kept: %v", err)
	assert.False(t, apierrors.IsAlreadyExists(err), "the create's AlreadyExists is not: %v", err)
}

func TestPodGroupSnapshotReconciler_DeletedPodSnapshotFailsItsMember(t *testing.T) {
	r, recorder := makePodGroupReconciler(t, append(pgReadyCluster("a", "b"), pgGroup("a", "b"))...)
	reconcileGroup(t, r)
	reconcileGroup(t, r)
	reconcileGroup(t, r)
	require.Len(t, listMemberPodSnapshots(t, r), 2)
	ctx := context.Background()
	memberB := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(ctx, types.NamespacedName{Namespace: pgNamespace, Name: "group.b"}, memberB))

	t.Run("a cache miss alone changes nothing", func(t *testing.T) {
		live := r.Client
		r.Client = interceptor.NewClient(live.(client.WithWatch), interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*snapshotv1alpha1.PodSnapshot); ok && key.Name == "group.b" {
					return apierrors.NewNotFound(snapshotv1alpha1.GroupVersion.WithResource("podsnapshots").GroupResource(), key.Name)
				}
				return c.Get(ctx, key, obj, opts...)
			},
		})
		defer func() { r.Client = live }()

		reconcileGroup(t, r)
		assert.Equal(t, snapshotv1alpha1.CheckpointPhaseAdmitted, getGroup(t, r).Status.Members[1].Phase)
	})

	require.NoError(t, r.Delete(ctx, memberB))
	res := reconcileGroup(t, r)

	snaps := listMemberPodSnapshots(t, r)
	require.Len(t, snaps, 1, "a member is never recreated")
	assert.Equal(t, "group.a", snaps[0].Name)
	got := getGroup(t, r)
	assert.Equal(t, snapshotv1alpha1.CheckpointPhaseFailed, got.Status.Members[1].Phase)
	assert.Equal(t, snapshotv1alpha1.ReasonPodSnapshotDeleted, got.Status.Members[1].Reason)
	assert.Equal(t, `PodSnapshot "group.b" was deleted before the member was checkpointed`, got.Status.Members[1].Message)
	assert.Nil(t, groupCondition(t, got, snapshotv1alpha1.PodGroupConditionFailed),
		"the operator does not fail the group: member a's agent reports, or the deadline ends it")
	assert.Positive(t, res.RequeueAfter, "the deadline still applies")
	assert.Empty(t, drainEvents(recorder))
}

// TestPodGroupSnapshotReconciler_Lifecycle drives a group from admission to
// Ready and checks, at every step, that a freshly started reconciler derives
// the same status and emits nothing.
func TestPodGroupSnapshotReconciler_Lifecycle(t *testing.T) {
	r, recorder := makePodGroupReconciler(t, append(pgReadyCluster("a", "b"), pgGroup("a", "b"))...)
	ready := pgCondition(snapshotv1alpha1.PodSnapshotConditionReady, "Ready")

	restartChecks := func(step string) {
		t.Helper()
		before := getGroup(t, r)
		fresh, freshRecorder := makePodGroupReconciler(t)
		fresh.Client, fresh.NonCacheReadClient = r.Client, r.NonCacheReadClient
		reconcileGroup(t, fresh)
		assert.Equal(t, before.ResourceVersion, getGroup(t, r).ResourceVersion, step)
		assert.Empty(t, drainEvents(freshRecorder), step)
	}

	reconcileGroup(t, r)
	reconcileGroup(t, r)
	reconcileGroup(t, r)
	admitting := getGroup(t, r).Status
	assert.Equal(t, ptr.To(int32(0)), admitting.CheckpointedMembers)
	assert.Equal(t, int32(2), admitting.TotalMembers)
	restartChecks("admitting")

	pgReport(t, r, "a", []metav1.Condition{pgStarted}, nil)
	reconcileGroup(t, r)
	got := getGroup(t, r)
	assert.Equal(t, snapshotv1alpha1.CheckpointPhaseCheckpointing, got.Status.Members[0].Phase)
	assert.Equal(t, pgStartedAt.Unix(), got.Status.Members[0].StartedAt.Unix())
	assert.Equal(t, []string{"Normal Committed the agents passed their admitted barrier, and the checkpoint has started"},
		drainEvents(recorder))
	restartChecks("committed")

	pgReport(t, r, "a", []metav1.Condition{pgStarted, ready}, nil)
	reconcileGroup(t, r)
	partial := getGroup(t, r).Status
	assert.Equal(t, ptr.To(int32(1)), partial.CheckpointedMembers)
	assert.Equal(t, int32(2), partial.TotalMembers)

	pgReport(t, r, "b", []metav1.Condition{pgStarted, ready}, nil)
	res := reconcileGroup(t, r)
	assert.Zero(t, res.RequeueAfter, "no deadline requeue once every member is final")
	got = getGroup(t, r)
	readyCond := groupCondition(t, got, snapshotv1alpha1.PodGroupConditionReady)
	require.NotNil(t, readyCond)
	assert.Equal(t, metav1.ConditionTrue, readyCond.Status)
	assert.Equal(t, ptr.To(int32(2)), got.Status.CheckpointedMembers)
	assert.Equal(t, int32(2), got.Status.TotalMembers)
	record := getGroupContent(t, r)
	contentReady := meta.FindStatusCondition(record.Status.Conditions, snapshotv1alpha1.PodGroupConditionReady)
	require.NotNil(t, contentReady)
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

	require.NoError(t, r.Delete(context.Background(),
		&snapshotv1alpha1.PodSnapshotContent{ObjectMeta: metav1.ObjectMeta{Name: "content-b"}}))
	reconcileGroup(t, r)
	readyCond = groupCondition(t, getGroup(t, r), snapshotv1alpha1.PodGroupConditionReady)
	require.NotNil(t, readyCond)
	assert.Equal(t, metav1.ConditionFalse, readyCond.Status)
	assert.Equal(t, snapshotv1alpha1.PodGroupReasonArtifactUnavailable, readyCond.Reason)
	withdrawn := getGroupContent(t, r)
	assert.Equal(t, record.Status.Members, withdrawn.Status.Members)
	contentReady = meta.FindStatusCondition(withdrawn.Status.Conditions, snapshotv1alpha1.PodGroupConditionReady)
	require.NotNil(t, contentReady)
	assert.Equal(t, metav1.ConditionFalse, contentReady.Status)
	assert.Equal(t, readyCond.Reason, contentReady.Reason)
	assert.Equal(t, readyCond.Message, contentReady.Message)
	assert.Equal(t, []string{`Warning ArtifactUnavailable member "b" (rank 1) cannot be restored: its PodSnapshotContent is gone`},
		drainEvents(recorder))
	assert.Len(t, listMemberPodSnapshots(t, r), 2, "never recaptured")
	restartChecks("withdrawn")

	replacement := pgContent("b", pgReady)
	replacement.UID = "replacement-content-uid"
	require.NoError(t, r.Create(t.Context(), replacement))
	reconcileGroup(t, r)
	assert.Equal(t, withdrawn.Status, getGroupContent(t, r).Status, "a same-name replacement is not adopted")
	assert.Equal(t, readyCond, groupCondition(t, getGroup(t, r), snapshotv1alpha1.PodGroupConditionReady))
}

func TestPodGroupSnapshotReconciler_DoesNotRecreateLostRecord(t *testing.T) {
	group := pgGroup("a")
	r, recorder := makePodGroupReconciler(t, append(pgReadyCluster("a"), group)...)
	reconcileGroup(t, r)
	reconcileGroup(t, r)
	reconcileGroup(t, r)
	pgReport(t, r, "a", []metav1.Condition{pgReady}, nil)
	reconcileGroup(t, r)
	assert.True(t, meta.IsStatusConditionTrue(getGroup(t, r).Status.Conditions, snapshotv1alpha1.PodGroupConditionReady))
	drainEvents(recorder)
	record := getGroupContent(t, r)
	require.NoError(t, r.Delete(t.Context(), record))

	reconcileGroup(t, r)

	got := getGroup(t, r)
	assert.Equal(t, &snapshotv1alpha1.ObjectIdentity{Name: record.Name, UID: record.UID}, got.Status.BoundGroupContentRef)
	assert.Equal(t, snapshotv1alpha1.CheckpointPhaseCheckpointed, got.Status.Members[0].Phase)
	ready := groupCondition(t, got, snapshotv1alpha1.PodGroupConditionReady)
	require.NotNil(t, ready)
	assert.Equal(t, metav1.ConditionFalse, ready.Status)
	assert.Equal(t, snapshotv1alpha1.PodGroupReasonArtifactUnavailable, ready.Reason)
	assert.Equal(t, "the PodGroupSnapshotContent is gone", ready.Message)
	assert.True(t, apierrors.IsNotFound(r.Get(t.Context(), client.ObjectKeyFromObject(record), record)))
	require.Len(t, listMemberPodSnapshots(t, r), 1)
}

func TestPodGroupSnapshotReconciler_LeavesReplacementRecord(t *testing.T) {
	t.Run("a cached record cannot authorize member work", func(t *testing.T) {
		group := pgGroup("a")
		cached := pgBoundGroup(group)
		replacement := cached[1].(*snapshotv1alpha1.PodGroupSnapshotContent).DeepCopy()
		replacement.UID = "replacement-record-uid"
		r, _ := makeLaggingPodGroupReconciler(t, cached, []client.Object{group.DeepCopy(), replacement})

		reconcileGroup(t, r)

		assert.Empty(t, listMemberPodSnapshots(t, r))
		assert.Equal(t, group.Status.BoundGroupContentRef, getGroup(t, r).Status.BoundGroupContentRef)
	})

	t.Run("a replacement cannot supply readiness and survives deletion", func(t *testing.T) {
		group := pgGroup("a")
		group.Status.Members = []snapshotv1alpha1.PodGroupSnapshotMemberStatus{
			pgPinned("a", 0, snapshotv1alpha1.CheckpointPhaseCheckpointed),
		}
		group.Status.Conditions = []metav1.Condition{pgCondition(snapshotv1alpha1.PodGroupConditionReady, "Checkpointed")}
		objs := pgBoundGroup(group)
		replacement := objs[1].(*snapshotv1alpha1.PodGroupSnapshotContent)
		replacement.UID = "replacement-record-uid"
		content := pgContent("a", pgReady)
		replacement.Status = snapshotv1alpha1.PodGroupSnapshotContentStatus{
			Conditions: []metav1.Condition{pgCondition(snapshotv1alpha1.PodGroupConditionReady, "Checkpointed")},
			Members: []snapshotv1alpha1.PodGroupSnapshotContentMemberStatus{{
				ID: "a", Content: snapshotv1alpha1.ObjectIdentity{Name: content.Name, UID: content.UID},
			}},
		}
		r, _ := makePodGroupReconciler(t, append(objs, content)...)
		deleteAttempts := 0
		r.Client = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
			Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
				if record, ok := obj.(*snapshotv1alpha1.PodGroupSnapshotContent); ok {
					deleteAttempts++
					assert.Equal(t, group.Status.BoundGroupContentRef.Name, record.Name)
					options := (&client.DeleteOptions{}).ApplyOptions(opts)
					require.NotNil(t, options.Preconditions)
					require.NotNil(t, options.Preconditions.UID)
					assert.Equal(t, group.Status.BoundGroupContentRef.UID, *options.Preconditions.UID)
					resource := snapshotv1alpha1.GroupVersion.WithResource("podgroupsnapshotcontents").GroupResource()
					return apierrors.NewConflict(resource, record.Name, errors.New("UID precondition failed"))
				}
				return c.Delete(ctx, obj, opts...)
			},
		})

		reconcileGroup(t, r)

		stored := getGroup(t, r)
		ready := groupCondition(t, stored, snapshotv1alpha1.PodGroupConditionReady)
		require.NotNil(t, ready)
		assert.Equal(t, metav1.ConditionFalse, ready.Status)
		assert.Equal(t, snapshotv1alpha1.PodGroupReasonArtifactUnavailable, ready.Reason)
		assert.Equal(t, "the PodGroupSnapshotContent is gone", ready.Message)
		assert.Equal(t, group.Status.BoundGroupContentRef, stored.Status.BoundGroupContentRef)
		assert.Equal(t, replacement.Status, getGroupContent(t, r).Status)

		require.NoError(t, r.Delete(t.Context(), stored))
		reconcileGroup(t, r)

		assert.Equal(t, 1, deleteAttempts)
		assert.True(t, apierrors.IsNotFound(r.Get(t.Context(), client.ObjectKeyFromObject(group), group)))
		assert.Equal(t, replacement.UID, getGroupContent(t, r).UID)
	})
}

func TestPodGroupSnapshotReconciler_MemberFailure(t *testing.T) {
	failed := pgCondition(snapshotv1alpha1.PodSnapshotConditionFailed, "SourcePodGone")
	setup := func(t *testing.T) (*PodGroupSnapshotReconciler, *record.FakeRecorder) {
		r, recorder := makePodGroupReconciler(t, append(pgReadyCluster("a", "b"), pgGroup("a", "b"))...)
		reconcileGroup(t, r)
		reconcileGroup(t, r)

		// Member b fails before any member is seen to start. Member a may
		// still start, so the group is not Refused yet.
		pgReport(t, r, "b", []metav1.Condition{failed}, []metav1.Condition{failed})
		reconcileGroup(t, r)
		got := getGroup(t, r)
		require.Equal(t, snapshotv1alpha1.CheckpointPhaseFailed, got.Status.Members[1].Phase)
		assert.Equal(t, ptr.To(int32(0)), got.Status.CheckpointedMembers)
		assert.Equal(t, int32(2), got.Status.TotalMembers)
		require.Nil(t, groupCondition(t, got, snapshotv1alpha1.PodGroupConditionFailed))
		require.Empty(t, drainEvents(recorder))
		return r, recorder
	}

	t.Run("then a's Started arrives: MemberFailed", func(t *testing.T) {
		r, recorder := setup(t)
		pgReport(t, r, "a", []metav1.Condition{pgStarted}, nil)
		reconcileGroup(t, r)

		cond := groupCondition(t, getGroup(t, r), snapshotv1alpha1.PodGroupConditionFailed)
		require.NotNil(t, cond)
		assert.Equal(t, snapshotv1alpha1.PodGroupReasonMemberFailed, cond.Reason)
		assert.Equal(t, `member "b" (rank 1) failed with SourcePodGone: SourcePodGone message`, cond.Message)
		assert.Equal(t, []string{
			"Normal Committed the agents passed their admitted barrier, and the checkpoint has started",
			"Warning MemberFailed " + cond.Message,
		}, drainEvents(recorder))
	})

	t.Run("then a reports the session's Refused: Refused, naming b", func(t *testing.T) {
		r, recorder := setup(t)
		refused := pgCondition(snapshotv1alpha1.PodSnapshotConditionFailed, "Refused")
		pgReport(t, r, "a", []metav1.Condition{refused}, []metav1.Condition{refused})
		reconcileGroup(t, r)

		cond := groupCondition(t, getGroup(t, r), snapshotv1alpha1.PodGroupConditionFailed)
		require.NotNil(t, cond)
		assert.Equal(t, snapshotv1alpha1.PodGroupReasonRefused, cond.Reason)
		assert.Equal(t, `member "b" (rank 1) failed with SourcePodGone: SourcePodGone message`, cond.Message)
		assert.Equal(t, []string{"Warning Refused " + cond.Message}, drainEvents(recorder))
	})

	t.Run("a checkpointed member counts despite its peer failing", func(t *testing.T) {
		r, _ := setup(t)
		pgReport(t, r, "a", []metav1.Condition{pgStarted, pgReady}, nil)
		reconcileGroup(t, r)

		got := getGroup(t, r)
		assert.Equal(t, ptr.To(int32(1)), got.Status.CheckpointedMembers)
		assert.Equal(t, int32(2), got.Status.TotalMembers)
		failed := groupCondition(t, got, snapshotv1alpha1.PodGroupConditionFailed)
		require.NotNil(t, failed)
		assert.Equal(t, snapshotv1alpha1.PodGroupReasonMemberFailed, failed.Reason)
	})
}

func TestPodGroupSnapshotRequeue(t *testing.T) {
	failed := metav1.Condition{Type: snapshotv1alpha1.PodGroupConditionFailed, Status: metav1.ConditionTrue, Reason: "MemberFailed"}
	now := pgNow
	for _, tc := range []struct {
		name         string
		admission    podGroupAdmissionState
		untilEnd     time.Duration
		conditions   []metav1.Condition
		phases       []snapshotv1alpha1.CheckpointPhase
		want         time.Duration
		nameConflict bool
	}{
		{"admission waits", podGroupAdmissionWaiting, time.Hour, nil, []snapshotv1alpha1.CheckpointPhase{"Pending"}, podGroupAdmissionRequeue, false},
		{"admission waits near the deadline", podGroupAdmissionWaiting, 3 * time.Second, nil,
			[]snapshotv1alpha1.CheckpointPhase{"Pending"}, 3 * time.Second, false},
		{"a member runs", 0, time.Hour, nil, []snapshotv1alpha1.CheckpointPhase{"Checkpointing"}, time.Hour, false},
		{"failed while a member runs", 0, time.Hour, []metav1.Condition{failed},
			[]snapshotv1alpha1.CheckpointPhase{"Failed", "Checkpointing"}, time.Hour, false},
		{"ended", 0, time.Hour, []metav1.Condition{failed}, []snapshotv1alpha1.CheckpointPhase{"Failed", "Failed"}, 0, false},
		{"past the deadline", 0, -time.Second, nil, []snapshotv1alpha1.CheckpointPhase{"Checkpointing"}, 0, false},
		{"foreign name near the deadline", 0, 3 * time.Second, nil, []snapshotv1alpha1.CheckpointPhase{"Pending"}, 3 * time.Second, true},
		{"foreign name past the deadline", 0, -time.Second, nil, []snapshotv1alpha1.CheckpointPhase{"Pending"}, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			status := &snapshotv1alpha1.PodGroupSnapshotStatus{Conditions: tc.conditions}
			for _, phase := range tc.phases {
				status.Members = append(status.Members, snapshotv1alpha1.PodGroupSnapshotMemberStatus{Phase: phase})
			}
			observed := podGroupSnapshotObservation{admission: podGroupAdmission{state: tc.admission}, deadline: now.Add(tc.untilEnd)}
			assert.Equal(t, tc.want, podGroupSnapshotRequeue(observed, status, tc.nameConflict, now))
		})
	}
}

func TestPodGroupSnapshotReconciler_Deletion(t *testing.T) {
	ready := pgCondition(snapshotv1alpha1.PodSnapshotConditionReady, "Ready")
	setup := func(t *testing.T) *PodGroupSnapshotReconciler {
		r, _ := makePodGroupReconciler(t, append(pgReadyCluster("a", "b"), pgGroup("a", "b"))...)
		reconcileGroup(t, r)
		reconcileGroup(t, r)
		return r
	}
	deleteGroup := func(t *testing.T, r *PodGroupSnapshotReconciler) {
		require.NoError(t, r.Delete(context.Background(), getGroup(t, r)))
	}
	gone := func(t *testing.T, r *PodGroupSnapshotReconciler) bool {
		err := r.Get(context.Background(), types.NamespacedName{Namespace: pgNamespace, Name: "group"}, &snapshotv1alpha1.PodGroupSnapshot{})
		return apierrors.IsNotFound(err)
	}

	t.Run("a member with no work is cancelled at once", func(t *testing.T) {
		// No agent runs, so admission waits and no PodSnapshot exists.
		r, recorder := makePodGroupReconciler(t, pgGroup("a", "b"), pgSourcePod("a", "node-1"), pgSourcePod("b", "node-1"))
		reconcileGroup(t, r)
		require.Empty(t, listMemberPodSnapshots(t, r))
		var recorded *metav1.Condition
		r.Client = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
			SubResourcePatch: func(ctx context.Context, c client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
				group := obj.(*snapshotv1alpha1.PodGroupSnapshot)
				recorded = meta.FindStatusCondition(group.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed)
				return c.SubResource(sub).Patch(ctx, obj, patch, opts...)
			},
		})
		deleteGroup(t, r)
		drainEvents(recorder)

		reconcileGroup(t, r)

		require.NotNil(t, recorded, "Cancelled is recorded before the finalizer goes")
		assert.Equal(t, snapshotv1alpha1.PodGroupReasonCancelled, recorded.Reason)
		assert.True(t, gone(t, r))
		assert.Equal(t, []string{"Warning Cancelled " + podGroupCancelledMessage}, drainEvents(recorder))
	})

	t.Run("held until the members with work report", func(t *testing.T) {
		r := setup(t)
		deleteGroup(t, r)

		reconcileGroup(t, r)

		assert.False(t, gone(t, r))
		got := getGroup(t, r)
		for _, m := range got.Status.Members {
			assert.Equal(t, snapshotv1alpha1.CheckpointPhaseAdmitted, m.Phase, m.ID)
		}
		assert.Len(t, listMemberPodSnapshots(t, r), 2, "no PodSnapshot is removed")

		t.Run("one report is not enough", func(t *testing.T) {
			cancelled := pgCondition(snapshotv1alpha1.PodSnapshotConditionFailed, "Cancelled")
			pgReport(t, r, "a", nil, []metav1.Condition{cancelled})
			reconcileGroup(t, r)
			assert.False(t, gone(t, r))
		})
	})

	t.Run("released once every member reports", func(t *testing.T) {
		r := setup(t)
		deleteGroup(t, r)
		reconcileGroup(t, r)
		require.False(t, gone(t, r))

		cancelled := pgCondition(snapshotv1alpha1.PodSnapshotConditionFailed, "Cancelled")
		pgReport(t, r, "a", nil, []metav1.Condition{cancelled})
		pgReport(t, r, "b", nil, []metav1.Condition{cancelled})
		reconcileGroup(t, r)
		assert.True(t, gone(t, r))
	})

	for _, succeeds := range []bool{true, false} {
		t.Run(fmt.Sprintf("members start after deletion and succeed-%t", succeeds), func(t *testing.T) {
			r := setup(t)
			group := getGroup(t, r)
			group.Finalizers = append(group.Finalizers, "test.example.com/observe")
			require.NoError(t, r.Update(t.Context(), group))
			deleteGroup(t, r)
			reconcileGroup(t, r)
			assert.Nil(t, groupCondition(t, getGroup(t, r), snapshotv1alpha1.PodGroupConditionFailed))

			for _, id := range []string{"a", "b"} {
				pgReport(t, r, id, []metav1.Condition{pgStarted}, nil)
			}
			reconcileGroup(t, r)
			assert.Nil(t, groupCondition(t, getGroup(t, r), snapshotv1alpha1.PodGroupConditionFailed))

			first := []metav1.Condition{pgStarted, ready}
			var snapConditions []metav1.Condition
			if !succeeds {
				first = []metav1.Condition{pgStarted, pgFailed("CriuDumpFailed")}
				snapConditions = first
			}
			pgReport(t, r, "a", first, snapConditions)
			pgReport(t, r, "b", []metav1.Condition{pgStarted, ready}, nil)
			reconcileGroup(t, r)

			got := getGroup(t, r)
			assert.NotContains(t, got.Finalizers, snapshotv1alpha1.PodGroupInUseFinalizer)
			if succeeds {
				assert.Nil(t, groupCondition(t, got, snapshotv1alpha1.PodGroupConditionFailed))
				assert.True(t, meta.IsStatusConditionTrue(got.Status.Conditions, snapshotv1alpha1.PodGroupConditionReady))
			} else {
				failed := groupCondition(t, got, snapshotv1alpha1.PodGroupConditionFailed)
				require.NotNil(t, failed)
				assert.Equal(t, snapshotv1alpha1.PodGroupReasonMemberFailed, failed.Reason)
			}
		})
	}

	t.Run("the deadline ends the wait", func(t *testing.T) {
		r := setup(t)
		deleteGroup(t, r)
		reconcileGroup(t, r)
		require.False(t, gone(t, r))

		got := getGroup(t, r)
		got.CreationTimestamp = metav1.NewTime(got.CreationTimestamp.Add(-time.Hour))
		require.NoError(t, r.Update(context.Background(), got))
		reconcileGroup(t, r)

		assert.True(t, gone(t, r))
	})

	t.Run("held while a started member runs", func(t *testing.T) {
		r := setup(t)
		pgReport(t, r, "a", []metav1.Condition{pgStarted}, nil)
		deleteGroup(t, r)

		res := reconcileGroup(t, r)

		assert.False(t, gone(t, r))
		got := getGroup(t, r)
		assert.Nil(t, groupCondition(t, got, snapshotv1alpha1.PodGroupConditionFailed), "deletion does not fail a started attempt")
		assert.Positive(t, res.RequeueAfter, "the deadline still applies")
		assert.Len(t, listMemberPodSnapshots(t, r), 2, "nothing is created or removed")

		t.Run("released once Ready", func(t *testing.T) {
			pgReport(t, r, "a", []metav1.Condition{pgStarted, ready}, nil)
			pgReport(t, r, "b", []metav1.Condition{pgStarted, ready}, nil)
			reconcileGroup(t, r)
			assert.True(t, gone(t, r))
		})
	})

	t.Run("foreground deletion of a committed group fails it at once", func(t *testing.T) {
		r := setup(t)
		recorder := r.Recorder.(*record.FakeRecorder)
		pgReport(t, r, "a", []metav1.Condition{pgStarted}, nil)
		pgReport(t, r, "b", []metav1.Condition{pgStarted}, nil)
		reconcileGroup(t, r)
		deleteGroup(t, r)
		drainEvents(recorder)

		// Garbage collection deletes the member PodSnapshots while the
		// finalizer holds the group, a first.
		ctx := context.Background()
		deleteMember := func(id string) {
			require.NoError(t, r.Delete(ctx, &snapshotv1alpha1.PodSnapshot{
				ObjectMeta: metav1.ObjectMeta{Name: "group." + id, Namespace: pgNamespace},
			}))
		}
		deleteMember("a")
		reconcileGroup(t, r)

		require.False(t, gone(t, r), "member b is still Checkpointing")
		got := getGroup(t, r)
		cond := groupCondition(t, got, snapshotv1alpha1.PodGroupConditionFailed)
		require.NotNil(t, cond)
		assert.Equal(t, snapshotv1alpha1.PodGroupReasonMemberFailed, cond.Reason)
		assert.Equal(t, `member "a" (rank 0) failed with PodSnapshotDeleted: `+
			`PodSnapshot "group.a" was deleted before the member was checkpointed`, cond.Message)
		assert.Equal(t, snapshotv1alpha1.CheckpointPhaseCheckpointing, got.Status.Members[1].Phase)
		assert.Equal(t, []string{"Warning MemberFailed " + cond.Message}, drainEvents(recorder))

		deleteMember("b")
		reconcileGroup(t, r)
		assert.True(t, gone(t, r), "the finalizer goes once no member is Checkpointing")
	})

	t.Run("held while a member dumps after the group failed, released once it ends", func(t *testing.T) {
		r := setup(t)
		failed := pgCondition(snapshotv1alpha1.PodSnapshotConditionFailed, "CriuDumpFailed")
		pgReport(t, r, "a", []metav1.Condition{pgStarted, failed}, []metav1.Condition{failed})
		pgReport(t, r, "b", []metav1.Condition{pgStarted}, nil)
		deleteGroup(t, r)

		reconcileGroup(t, r)
		require.False(t, gone(t, r))
		cond := groupCondition(t, getGroup(t, r), snapshotv1alpha1.PodGroupConditionFailed)
		require.NotNil(t, cond)
		assert.Equal(t, snapshotv1alpha1.PodGroupReasonMemberFailed, cond.Reason)

		lost := pgCondition(snapshotv1alpha1.PodSnapshotConditionFailed, "CoordinatorLost")
		pgReport(t, r, "b", []metav1.Condition{pgStarted, lost}, []metav1.Condition{lost})
		reconcileGroup(t, r)
		assert.True(t, gone(t, r))
	})
}

func TestPodGroupSnapshotReconciler_PinsSourcesFromLiveAdmission(t *testing.T) {
	group := pgGroup("a", "b")
	for i := range group.Spec.Members {
		group.Spec.Members[i].Source.PodRef.UID = ""
	}
	replacement := pgSourcePod("a", "node-1")
	replacement.UID = "replacement-source"
	live := []client.Object{replacement, pgSourcePod("b", "node-1"), pgAgent("node-1", true, ptr.To("v1"))}
	r, _ := makeLaggingPodGroupReconciler(t,
		pgObjects([]client.Object{group}, pgReadyCluster("a", "b")),
		pgObjects([]client.Object{group}, live),
	)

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
	group := pgGroup("a")
	group.Spec.Members[0].Source.PodRef.UID = ""
	r, _ := makePodGroupReconciler(t, append(pgReadyCluster("a"), group)...)
	r.Client = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if err := c.Create(ctx, obj, opts...); err != nil {
				return err
			}
			if _, ok := obj.(*snapshotv1alpha1.PodGroupSnapshotContent); ok {
				pod := pgSourcePod("a", "node-1")
				require.NoError(t, c.Delete(ctx, pod))
				pod.UID = "replacement-source"
				require.NoError(t, c.Create(ctx, pod))
			}
			return nil
		},
	})
	r.NonCacheReadClient = r.Client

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
	failed := meta.FindStatusCondition(stored[0].Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed)
	require.NotNil(t, failed)
	assert.Equal(t, "StalePodReference", failed.Reason)
	assert.Nil(t, stored[0].Status.BoundPodSnapshotContentName)
}

func TestPodGroupSnapshotReconciler_RecordsContentBeforeCreatingMembers(t *testing.T) {
	group := pgGroup("a", "b")
	sourceA := pgSourcePod("a", "node-a")
	sourceB := pgSourcePod("b", "node-b")
	r, _ := makePodGroupReconciler(t, group, sourceA, sourceB,
		pgAgent("node-a", true, ptr.To("v1")), pgAgent("node-b", true, ptr.To("v1")))
	patches := 0
	r.Client = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object,
			patch client.Patch, opts ...client.SubResourcePatchOption,
		) error {
			if request, ok := obj.(*snapshotv1alpha1.PodGroupSnapshot); ok && subResource == "status" {
				patches++
				record := getGroupContent(t, r)
				require.Equal(t, &snapshotv1alpha1.ObjectIdentity{Name: record.Name, UID: record.UID}, request.Status.BoundGroupContentRef)
				require.Len(t, request.Status.Members, 2)
				for rank, pod := range []*corev1.Pod{sourceA, sourceB} {
					assert.Equal(t, &snapshotv1alpha1.PodGroupMemberSourcePod{
						ObjectIdentity: snapshotv1alpha1.ObjectIdentity{Name: pod.Name, UID: pod.UID},
						NodeName:       pod.Spec.NodeName,
					}, request.Status.Members[rank].SourcePod)
				}
			}
			return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
		},
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if snap, ok := obj.(*snapshotv1alpha1.PodSnapshot); ok {
				request := getGroup(t, r)
				require.NotNil(t, request.Status.BoundGroupContentRef)
				admitted := groupCondition(t, request, snapshotv1alpha1.PodGroupConditionAdmitted)
				require.NotNil(t, admitted)
				assert.Equal(t, snapshotv1alpha1.PodGroupReasonAdmitting, admitted.Reason)
				assert.Equal(t, "creating member PodSnapshots and waiting for the agents to complete admission", admitted.Message)
				assert.Equal(t, request.Status.BoundGroupContentRef.UID, snap.Spec.PodGroup.UID)
				for _, status := range request.Status.Members {
					if status.ID == snap.Spec.PodGroup.MemberID {
						require.NotNil(t, status.SourcePod)
						assert.Equal(t, status.SourcePod.UID, snap.Spec.Source.PodRef.UID)
					}
				}
			}
			return c.Create(ctx, obj, opts...)
		},
	})

	var reads int
	r.NonCacheReadClient = interceptor.NewClient(r.NonCacheReadClient.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*snapshotv1alpha1.PodGroupSnapshot); ok {
				reads++
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})

	t.Log("Confirm the group and publish the binding")
	reconcileGroup(t, r)
	require.Equal(t, 1, reads)
	require.Equal(t, 1, patches)
	require.Empty(t, listMemberPodSnapshots(t, r), "the binding pass creates no children")

	t.Log("Confirm the group again before creating its children")
	reconcileGroup(t, r)
	require.Equal(t, 2, reads, "one confirmation before each batch of creates")
	require.Equal(t, 1, patches)
	require.Len(t, listMemberPodSnapshots(t, r), 2)
}

// TestPodGroupSnapshotReconciler_ConfirmsBeforeStartingWork exercises deletion
// between publishing the binding and the first pass that could create a child.
func TestPodGroupSnapshotReconciler_ConfirmsBeforeStartingWork(t *testing.T) {
	for _, deleted := range []string{"request", "record"} {
		t.Run(deleted, func(t *testing.T) {
			const hold = "example.com/hold"
			group := pgGroup("a")
			group.Finalizers = append(group.Finalizers, hold)
			recordKey := client.ObjectKey{Name: groupContentName(group)}
			r, _ := makePodGroupReconciler(t, append(pgReadyCluster("a"), group)...)
			var injected, released bool
			r.Client = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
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
					if deleted == "request" {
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
						require.True(t, apierrors.IsNotFound(c.Get(ctx, recordKey, &snapshotv1alpha1.PodGroupSnapshotContent{})),
							"the record is deleted before the group's finalizer is released")
					}
					return c.Patch(ctx, obj, patch, opts...)
				},
			})
			r.NonCacheReadClient = r.Client

			t.Log("Publish the binding and inject deletion")
			reconcileGroup(t, r)
			require.True(t, injected)
			assert.Equal(t, recordKey.Name, getGroup(t, r).Status.BoundGroupContentRef.Name)
			assert.Empty(t, listMemberPodSnapshots(t, r), "the binding pass never creates a child")

			t.Log("Observe deletion on the next reconcile")
			reconcileGroup(t, r)
			assert.Empty(t, listMemberPodSnapshots(t, r), "deletion after binding prevents member work")
			if deleted == "request" {
				got := getGroup(t, r)
				failed := groupCondition(t, got, snapshotv1alpha1.PodGroupConditionFailed)
				require.NotNil(t, failed)
				assert.Equal(t, metav1.ConditionTrue, failed.Status)
				assert.Equal(t, snapshotv1alpha1.PodGroupReasonCancelled, failed.Reason)
				assert.Equal(t, []string{hold}, got.Finalizers)
				assert.True(t, released)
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
				group := pgGroup("a", "b")
				group.CreationTimestamp = metav1.NewTime(time.Now())
				group.Spec.DeadlineSeconds = 1
				deadline := group.CreationTimestamp.Add(time.Second)
				r, _ := makePodGroupReconciler(t, pgBoundGroup(group)...)
				r.NonCacheReadClient = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
					Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
						if _, ok := obj.(*snapshotv1alpha1.PodGroupSnapshot); ok && tt.expireDuringConfirmation {
							require.True(t, time.Now().Before(deadline))
							time.Sleep(time.Until(deadline) + time.Second)
						}
						return c.Get(ctx, key, obj, opts...)
					},
				})
				var creates []string
				r.Client = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
					Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
						if _, ok := obj.(*snapshotv1alpha1.PodSnapshot); ok {
							creates = append(creates, obj.GetName())
							if len(creates) == 1 && !tt.expireDuringConfirmation {
								require.True(t, time.Now().Before(deadline))
								time.Sleep(time.Until(deadline) + time.Second)
							}
						}
						return c.Create(ctx, obj, opts...)
					},
				})

				reconcileGroup(t, r)
				result := reconcileGroup(t, r)

				assert.True(t, time.Now().After(deadline), "the injected delay passed the deadline")
				assert.Positive(t, result.RequeueAfter, "the deadline still needs a fresh read")
				assert.Less(t, result.RequeueAfter, time.Second, "the follow-up runs promptly")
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
		group := pgGroup("a")
		group.CreationTimestamp = metav1.NewTime(time.Now())
		group.Spec.DeadlineSeconds = 1
		r, _ := makePodGroupReconciler(t, append(pgReadyCluster("a"), group)...)
		r.Client = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
			SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object,
				patch client.Patch, opts ...client.SubResourcePatchOption,
			) error {
				if _, ok := obj.(*snapshotv1alpha1.PodGroupSnapshot); ok && subResource == "status" {
					time.Sleep(2 * time.Second)
				}
				return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
			},
		})

		t.Log("Let the binding write run past the capture deadline")
		result := reconcileGroup(t, r)
		assert.Equal(t, time.Nanosecond, result.RequeueAfter)
		assert.Empty(t, listMemberPodSnapshots(t, r))
		require.NotNil(t, getGroup(t, r).Status.BoundGroupContentRef)
	})
}

func TestPodGroupSnapshotReconciler_LaggingRequestDoesNotRecreateRecord(t *testing.T) {
	cached := pgGroup("a")
	cached.ResourceVersion = "1"
	live := cached.DeepCopy()
	live.ResourceVersion = "2"
	pgBoundGroup(live)
	objs := pgReadyCluster("a")
	r, _ := makeLaggingPodGroupReconciler(t,
		pgObjects(objs, []client.Object{cached}), pgObjects(objs, []client.Object{live}),
	)

	reconcileGroup(t, r)

	record := &snapshotv1alpha1.PodGroupSnapshotContent{}
	assert.True(t, apierrors.IsNotFound(r.Get(t.Context(), client.ObjectKey{Name: groupContentName(cached)}, record)))
	assert.Empty(t, listMemberPodSnapshots(t, r), "the live request already started capture")
}

func TestPodGroupSnapshotReconciler_LaggingRequestDoesNotRecreateMember(t *testing.T) {
	cached := pgGroup("a")
	cached.ResourceVersion = "1"
	cached.Status.TotalMembers = 1
	cached.Status.CheckpointedMembers = ptr.To(int32(0))
	cached.Status.Members = []snapshotv1alpha1.PodGroupSnapshotMemberStatus{
		pgPinned("a", 0, snapshotv1alpha1.CheckpointPhasePending),
	}
	live := cached.DeepCopy()
	live.ResourceVersion = "2"
	live.Status.Members[0] = pgPinned("a", 0, snapshotv1alpha1.CheckpointPhaseAdmitted)
	r, _ := makeLaggingPodGroupReconciler(t, pgBoundGroup(cached), pgBoundGroup(live))
	reconcileGroup(t, r) // Record the cached content condition before the fence pass.
	groupReads := 0
	r.NonCacheReadClient = interceptor.NewClient(r.NonCacheReadClient.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*snapshotv1alpha1.PodGroupSnapshot); ok {
				groupReads++
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})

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
		group := pgGroup("a")
		record := pgGroupContent(group)
		record.UID = "record-from-before-restart"
		r, _ := makePodGroupReconciler(t, append(pgReadyCluster("a"), group, record)...)

		checkAdoption(t, r, record)
	})

	t.Run("binding conflict", func(t *testing.T) {
		group := pgGroup("a")
		r, _ := makePodGroupReconciler(t, append(pgReadyCluster("a"), group)...)
		conflict := true
		r.Client = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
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

		t.Log("Create the record and lose the binding update")
		_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(group)})
		require.True(t, apierrors.IsConflict(err), "%v", err)
		record := getGroupContent(t, r)
		require.Nil(t, getGroup(t, r).Status.BoundGroupContentRef)
		require.Empty(t, listMemberPodSnapshots(t, r))

		checkAdoption(t, r, record)
	})
}

func TestPodGroupSnapshotReconciler_LeavesForeignRecord(t *testing.T) {
	group := pgGroup("a", "b")
	record := pgGroupContent(group)
	record.Spec.Members[0], record.Spec.Members[1] = record.Spec.Members[1], record.Spec.Members[0]
	r, recorder := makePodGroupReconciler(t, append(pgReadyCluster("a", "b"), group, record)...)

	reconcileGroup(t, r)

	assert.Nil(t, getGroup(t, r).Status.BoundGroupContentRef)
	assert.Empty(t, listMemberPodSnapshots(t, r))
	assert.Equal(t, []string{fmt.Sprintf("Warning PodGroupSnapshotContentConflict PodGroupSnapshotContent %q already exists with different members",
		record.Name)}, drainEvents(recorder))
	require.NoError(t, r.Delete(t.Context(), getGroup(t, r)))
	reconcileGroup(t, r)
	assert.True(t, apierrors.IsNotFound(r.Get(t.Context(), client.ObjectKeyFromObject(group), group)))
	assert.Equal(t, record.UID, getGroupContent(t, r).UID)
}

func TestPodGroupSnapshotReconciler_RetriesWhenANameIsTaken(t *testing.T) {
	t.Run("group content", func(t *testing.T) {
		group := pgGroup("a")
		foreign := pgGroupContent(group)
		foreign.UID = "foreign-record"
		foreign.Spec.Members[0].ID = "another"
		r, recorder := makePodGroupReconciler(t, append(pgReadyCluster("a"), group, foreign)...)

		res := reconcileGroup(t, r)

		assert.Equal(t, podGroupAdmissionRequeue, res.RequeueAfter)
		assert.Nil(t, getGroup(t, r).Status.BoundGroupContentRef)
		assert.Empty(t, listMemberPodSnapshots(t, r))
		assert.Equal(t, []string{fmt.Sprintf("Warning PodGroupSnapshotContentConflict PodGroupSnapshotContent %q already exists with different members",
			foreign.Name)}, drainEvents(recorder))

		require.NoError(t, r.Delete(t.Context(), foreign))
		reconcileGroup(t, r)
		reconcileGroup(t, r)

		record := getGroupContent(t, r)
		assert.NotEqual(t, foreign.UID, record.UID)
		assert.Equal(t, []snapshotv1alpha1.PodGroupSnapshotContentMember{{ID: "a"}}, record.Spec.Members)
		assert.Equal(t, &snapshotv1alpha1.ObjectIdentity{Name: record.Name, UID: record.UID}, getGroup(t, r).Status.BoundGroupContentRef)
		snaps := listMemberPodSnapshots(t, r)
		require.Len(t, snaps, 1)
		assert.Equal(t, groupContentMembership(record, "a"), snaps[0].Spec.PodGroup)
	})

	t.Run("member PodSnapshot", func(t *testing.T) {
		group := pgGroup("a")
		foreign := pgMemberSnapshot(group, 0)
		foreign.UID = "foreign-snapshot"
		foreign.OwnerReferences, foreign.Spec.PodGroup = nil, nil
		r, recorder := makeLaggingPodGroupReconciler(t, pgBoundGroup(group), append(pgBoundGroup(group.DeepCopy()), foreign))
		api := r.NonCacheReadClient.(client.WithWatch)
		r.Client = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
			Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if _, ok := obj.(*snapshotv1alpha1.PodSnapshot); ok {
					return api.Create(ctx, obj, opts...)
				}
				return c.Create(ctx, obj, opts...)
			},
		})

		reconcileGroup(t, r)
		res := reconcileGroup(t, r)

		assert.Equal(t, podGroupAdmissionRequeue, res.RequeueAfter)
		assert.Nil(t, getGroup(t, r).Status.Members[0].PodSnapshot)
		assert.Equal(t, []string{fmt.Sprintf("Warning %s member %q cannot be checkpointed: PodSnapshot %q belongs to something else",
			snapshotv1alpha1.ReasonPodSnapshotNameConflict, "a", foreign.Name)}, drainEvents(recorder))

		require.NoError(t, api.Delete(t.Context(), foreign))
		reconcileGroup(t, r)

		snap := &snapshotv1alpha1.PodSnapshot{}
		require.NoError(t, api.Get(t.Context(), client.ObjectKeyFromObject(foreign), snap))
		assert.NotEqual(t, foreign.UID, snap.UID)
		assert.True(t, metav1.IsControlledBy(snap, group))
		assert.Equal(t, group.Status.Members[0].SourcePod.UID, snap.Spec.Source.PodRef.UID)
	})
}

func TestPodGroupSnapshotReconciler_BindingsRequireRecordedChild(t *testing.T) {
	group := pgGroup("a")
	objs := append(pgBoundGroup(group), pgMemberObjects(group, 0, nil, []metav1.Condition{pgReady})...)
	r, _ := makePodGroupReconciler(t, objs...)

	reconcileGroup(t, r)

	require.NotNil(t, getGroup(t, r).Status.Members[0].PodSnapshot)
	assert.Equal(t, snapshotv1alpha1.CheckpointPhaseAdmitted, getGroup(t, r).Status.Members[0].Phase)
	record := getGroupContent(t, r)
	assert.Empty(t, record.Status.Members)
	ready := meta.FindStatusCondition(record.Status.Conditions, snapshotv1alpha1.PodGroupConditionReady)
	require.NotNil(t, ready)
	assert.Equal(t, metav1.ConditionFalse, ready.Status)
	assert.Contains(t, ready.Message, `member "a" (rank 0) cannot be restored: its PodSnapshotContent is not bound`)

	r.Client = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object,
			patch client.Patch, opts ...client.SubResourcePatchOption,
		) error {
			if request, ok := obj.(*snapshotv1alpha1.PodGroupSnapshot); ok && subResource == "status" {
				assert.Equal(t, snapshotv1alpha1.CheckpointPhaseCheckpointed, request.Status.Members[0].Phase)
				bindings := podGroupContentBindings(getGroupContent(t, r).Status.Members)
				assert.Equal(t, snapshotv1alpha1.ObjectIdentity{Name: "content-a", UID: "content-uid-a"}, bindings["a"])
			}
			return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
		},
	})
	reconcileGroup(t, r)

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
			group := pgGroup("a")
			group.Status.Members = []snapshotv1alpha1.PodGroupSnapshotMemberStatus{
				pgPinned("a", 0, snapshotv1alpha1.CheckpointPhaseAdmitted),
			}
			objs := pgMemberObjects(group, 0, []metav1.Condition{pgReady}, []metav1.Condition{pgReady})
			tc.change(objs[0].(*snapshotv1alpha1.PodSnapshot), objs[1].(*snapshotv1alpha1.PodSnapshotContent))
			r, _ := makePodGroupReconciler(t, append(pgBoundGroup(group), objs...)...)

			reconcileGroup(t, r)

			record := getGroupContent(t, r)
			assert.Empty(t, record.Status.Members)
			assert.Equal(t, snapshotv1alpha1.CheckpointPhaseAdmitted, getGroup(t, r).Status.Members[0].Phase)
			ready := meta.FindStatusCondition(record.Status.Conditions, snapshotv1alpha1.PodGroupConditionReady)
			require.NotNil(t, ready)
			assert.Equal(t, snapshotv1alpha1.PodGroupReasonArtifactUnavailable, ready.Reason)
			assert.Contains(t, ready.Message, "its PodSnapshotContent is not bound")
		})
	}
}

func TestPodGroupSnapshotReconciler_RemovesRecordBeforeFinalizer(t *testing.T) {
	for _, bound := range []bool{true, false} {
		t.Run(fmt.Sprintf("recorded=%t", bound), func(t *testing.T) {
			group := pgGroup("a")
			record := pgGroupContent(group)
			if bound {
				group.Status.BoundGroupContentRef = &snapshotv1alpha1.ObjectIdentity{Name: record.Name, UID: record.UID}
			}
			r, _ := makePodGroupReconciler(t, group, record)
			r.Client = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
				Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
					if _, ok := obj.(*snapshotv1alpha1.PodGroupSnapshotContent); ok {
						assert.Contains(t, getGroup(t, r).Finalizers, snapshotv1alpha1.PodGroupInUseFinalizer)
						options := (&client.DeleteOptions{}).ApplyOptions(opts)
						require.NotNil(t, options.Preconditions)
						require.NotNil(t, options.Preconditions.UID)
						if bound {
							assert.Equal(t, group.Status.BoundGroupContentRef.UID, *options.Preconditions.UID)
						} else {
							assert.Equal(t, record.UID, *options.Preconditions.UID)
						}
					}
					return c.Delete(ctx, obj, opts...)
				},
			})
			require.NoError(t, r.Delete(t.Context(), group))

			reconcileGroup(t, r)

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
	failed.Status.Conditions = []metav1.Condition{pgCondition(snapshotv1alpha1.PodGroupConditionFailed, "MemberFailed")}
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
	group := pgGroup("a")
	group.DeletionTimestamp = ptr.To(metav1.Now())
	group.Status.Conditions = []metav1.Condition{pgCondition(snapshotv1alpha1.PodGroupConditionReady, "Checkpointed")}
	group.Status.Members = []snapshotv1alpha1.PodGroupSnapshotMemberStatus{pgPinned("a", 0, snapshotv1alpha1.CheckpointPhaseCheckpointed)}
	objects := pgBoundGroup(group)
	record := objects[1].(*snapshotv1alpha1.PodGroupSnapshotContent)
	record.Status.Members = []snapshotv1alpha1.PodGroupSnapshotContentMemberStatus{{
		ID: "a", Content: snapshotv1alpha1.ObjectIdentity{Name: "content-a", UID: "content-uid-a"},
	}}
	objects = append(objects, pgMemberObjects(group, 0, []metav1.Condition{pgReady}, []metav1.Condition{pgReady})...)

	restore := &snapshotv1alpha1.PodGroupRestore{
		ObjectMeta: metav1.ObjectMeta{Namespace: group.Namespace, Name: "restore"},
		Spec: snapshotv1alpha1.PodGroupRestoreSpec{
			SnapshotRef: snapshotv1alpha1.ObjectIdentity{Name: group.Name, UID: group.UID},
		},
		Status: snapshotv1alpha1.PodGroupRestoreStatus{
			Conditions: []metav1.Condition{pgCondition(snapshotv1alpha1.PodGroupConditionFailed, "MemberFailed")},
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
	r, _ := makePodGroupReconciler(t, pgObjects(objects, unrelated)...)
	live, _ := makePodGroupReconciler(t, pgObjects(unrelated, []client.Object{restore})...)
	store := r.Client.(client.WithWatch)
	cacheLists, liveLists := 0, 0
	r.Client = interceptor.NewClient(store, interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if _, ok := list.(*snapshotv1alpha1.PodGroupRestoreList); ok {
				cacheLists++
				options := (&client.ListOptions{}).ApplyOptions(opts)
				assert.Equal(t, group.Namespace, options.Namespace)
				require.NotNil(t, options.FieldSelector)
				assert.Equal(t, podGroupRestoreSnapshotUIDField+"="+string(group.UID), options.FieldSelector.String())
			}
			return c.List(ctx, list, opts...)
		},
	})
	r.NonCacheReadClient = interceptor.NewClient(store, interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if _, ok := list.(*snapshotv1alpha1.PodGroupRestoreList); ok {
				liveLists++
				options := (&client.ListOptions{}).ApplyOptions(opts)
				assert.Equal(t, group.Namespace, options.Namespace)
				assert.Nil(t, options.FieldSelector, "the UID index only exists in the cache")
				return live.List(ctx, list, opts...)
			}
			return c.List(ctx, list, opts...)
		},
	})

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
	assert.Equal(t, 2, cacheLists)
	assert.Equal(t, 2, liveLists)
}

func TestPodGroupSnapshotReconciler_KeepsFinalizerOnRecordDeleteConflict(t *testing.T) {
	group := pgGroup("a")
	r, _ := makePodGroupReconciler(t, pgBoundGroup(group)...)
	require.NoError(t, r.Delete(t.Context(), group))
	resource := snapshotv1alpha1.GroupVersion.WithResource("podgroupsnapshotcontents").GroupResource()
	conflict := apierrors.NewConflict(resource, group.Status.BoundGroupContentRef.Name, errors.New("delete conflict"))
	r.Client = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if _, ok := obj.(*snapshotv1alpha1.PodGroupSnapshotContent); ok {
				return conflict
			}
			return c.Delete(ctx, obj, opts...)
		},
	})

	_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(group)})

	require.ErrorIs(t, err, conflict)
	assert.Contains(t, getGroup(t, r).Finalizers, snapshotv1alpha1.PodGroupInUseFinalizer)
	assert.Equal(t, group.Status.BoundGroupContentRef.UID, getGroupContent(t, r).UID)
}

func TestPodGroupSnapshotReconciler_MapsContentToGroup(t *testing.T) {
	group := pgGroup("a")
	r, _ := makePodGroupReconciler(t, pgBoundGroup(group)...)
	record := getGroupContent(t, r)
	content := &snapshotv1alpha1.PodSnapshotContent{Spec: snapshotv1alpha1.PodSnapshotContentSpec{
		PodSnapshotRef: snapshotv1alpha1.PodSnapshotReference{Namespace: pgNamespace, Name: "deleted-member"},
		PodGroup:       groupContentMembership(record, "a"),
	}}
	want := []reconcile.Request{{NamespacedName: client.ObjectKeyFromObject(group)}}
	assert.Equal(t, want, r.podSnapshotContentToPodGroupSnapshot(t.Context(), content))
	assert.Equal(t, want, r.groupContentToPodGroupSnapshot(t.Context(), record))
	content.Spec.PodGroup = nil
	assert.Empty(t, r.podSnapshotContentToPodGroupSnapshot(t.Context(), content))
}

// makeLaggingPodGroupReconciler returns a reconciler whose cache holds cached
// while the API server holds live. Group status writes and new records are
// visible to both readers.
func makeLaggingPodGroupReconciler(t *testing.T, cached, live []client.Object) (*PodGroupSnapshotReconciler, *record.FakeRecorder) {
	t.Helper()
	r, recorder := makePodGroupReconciler(t, cached...)
	api, _ := makePodGroupReconciler(t, live...)
	r.NonCacheReadClient = api.Client
	r.Client = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if record, ok := obj.(*snapshotv1alpha1.PodGroupSnapshotContent); ok {
				if err := api.Create(ctx, record.DeepCopy(), opts...); err != nil {
					return err
				}
			}
			return c.Create(ctx, obj, opts...)
		},
		SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object,
			patch client.Patch, opts ...client.SubResourcePatchOption,
		) error {
			if subResource == "status" {
				switch obj.(type) {
				case *snapshotv1alpha1.PodGroupSnapshot, *snapshotv1alpha1.PodGroupSnapshotContent:
					if err := api.Status().Patch(ctx, obj.DeepCopyObject().(client.Object), patch, opts...); err != nil {
						return err
					}
				}
			}
			return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
		},
	})
	return r, recorder
}

// pgMemberObjects returns the PodSnapshot of the member at rank, as the
// controller builds it and pinned as pgPinned pins it, and the content bound to
// it, with the given conditions. Each call returns new objects.
func pgMemberObjects(group *snapshotv1alpha1.PodGroupSnapshot, rank int, snapConditions, contentConditions []metav1.Condition) []client.Object {
	id := group.Spec.Members[rank].ID
	snap := pgMemberSnapshot(group, rank)
	snap.UID = types.UID("snap-uid-" + id)
	snap.Status = snapshotv1alpha1.PodSnapshotStatus{
		BoundPodSnapshotContentName: ptr.To("content-" + id),
		Conditions:                  snapConditions,
	}
	content := &snapshotv1alpha1.PodSnapshotContent{
		ObjectMeta: metav1.ObjectMeta{Name: "content-" + id, UID: types.UID("content-uid-" + id)},
		Spec: snapshotv1alpha1.PodSnapshotContentSpec{
			PodSnapshotRef: snapshotv1alpha1.PodSnapshotReference{Namespace: pgNamespace, Name: snap.Name, UID: snap.UID},
			PodGroup:       snap.Spec.PodGroup.DeepCopy(),
			Source:         snapshotv1alpha1.PodSnapshotContentSource{PodRef: snap.Spec.Source.PodRef, NodeName: "node-1"},
		},
		Status: snapshotv1alpha1.PodSnapshotContentStatus{Conditions: contentConditions},
	}
	return []client.Object{snap, content}
}

// pgObjects joins groups of objects, copying each, so that two fake clients
// never share one.
func pgObjects(sets ...[]client.Object) []client.Object {
	var out []client.Object
	for _, set := range sets {
		for _, obj := range set {
			out = append(out, obj.DeepCopyObject().(client.Object))
		}
	}
	return out
}

// pgGroupPastDeadline is a committed group created an hour ago, so past its
// deadline, whose persisted status holds members, as an earlier reconcile
// recorded them.
func pgGroupPastDeadline(members ...snapshotv1alpha1.PodGroupSnapshotMemberStatus) *snapshotv1alpha1.PodGroupSnapshot {
	ids := make([]string, len(members))
	for i, m := range members {
		ids[i] = m.ID
	}
	group := pgGroup(ids...)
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
	group := pgGroupPastDeadline(
		pgPinned("a", 0, snapshotv1alpha1.CheckpointPhaseCheckpointing),
		pgPinned("b", 1, snapshotv1alpha1.CheckpointPhaseCheckpointing),
	)
	started := []metav1.Condition{pgStarted}
	r, recorder := makeLaggingPodGroupReconciler(t,
		pgObjects(pgBoundGroup(group), pgMemberObjects(group, 0, nil, started), pgMemberObjects(group, 1, nil, started)),
		pgObjects(pgBoundGroup(group),
			pgMemberObjects(group, 0, nil, []metav1.Condition{pgStarted, pgReady}),
			pgMemberObjects(group, 1, nil, started)),
	)

	reconcileGroup(t, r)

	got := getGroup(t, r)
	assert.Equal(t, snapshotv1alpha1.CheckpointPhaseCheckpointed, got.Status.Members[0].Phase, "not failed from the stale view")
	assert.Equal(t, snapshotv1alpha1.ObjectIdentity{Name: "content-a", UID: "content-uid-a"},
		podGroupContentBindings(getGroupContent(t, r).Status.Members)["a"])
	assert.Equal(t, snapshotv1alpha1.CheckpointPhaseFailed, got.Status.Members[1].Phase)
	assert.Equal(t, snapshotv1alpha1.PodGroupReasonDeadlineExceeded, got.Status.Members[1].Reason)
	failed := groupCondition(t, got, snapshotv1alpha1.PodGroupConditionFailed)
	require.NotNil(t, failed)
	assert.Equal(t, snapshotv1alpha1.PodGroupReasonDeadlineExceeded, failed.Reason)
	assert.Equal(t, []string{"Warning DeadlineExceeded " + failed.Message}, drainEvents(recorder))
}

func TestPodGroupSnapshotReconciler_ReadyContentCompletesGroupAtDeadline(t *testing.T) {
	group := pgGroupPastDeadline(pgPinned("a", 0, snapshotv1alpha1.CheckpointPhaseCheckpointing))
	objs := pgBoundGroup(group)
	objs[1].(*snapshotv1alpha1.PodGroupSnapshotContent).Status.Members = []snapshotv1alpha1.PodGroupSnapshotContentMemberStatus{{
		ID: "a", Content: snapshotv1alpha1.ObjectIdentity{Name: "content-a", UID: "content-uid-a"},
	}}
	objs = append(objs, pgMemberObjects(group, 0, nil, []metav1.Condition{pgStarted, pgReady})...)
	r, _ := makePodGroupReconciler(t, objs...)

	reconcileGroup(t, r)

	got := getGroup(t, r)
	require.Len(t, got.Status.Members, 1)
	assert.Equal(t, snapshotv1alpha1.CheckpointPhaseCheckpointed, got.Status.Members[0].Phase)
	assert.Nil(t, groupCondition(t, got, snapshotv1alpha1.PodGroupConditionFailed))
	record := getGroupContent(t, r)
	ready := meta.FindStatusCondition(record.Status.Conditions, snapshotv1alpha1.PodGroupConditionReady)
	require.NotNil(t, ready)
	assert.Equal(t, metav1.ConditionTrue, ready.Status)
	gotReady := groupCondition(t, got, snapshotv1alpha1.PodGroupConditionReady)
	require.NotNil(t, gotReady)
	assert.Equal(t, ready.Status, gotReady.Status)
	assert.Equal(t, ready.Reason, gotReady.Reason)
	assert.Equal(t, ready.Message, gotReady.Message)
}

// TestPodGroupSnapshotReconciler_ConfirmsAMemberOfAFailedGroup: the group
// already failed on member a. At the deadline, the cache still shows member b
// checkpointing, while the API server has it Checkpointed. The group's Failed
// condition does not change, yet b's final phase is still confirmed.
func TestPodGroupSnapshotReconciler_ConfirmsAMemberOfAFailedGroup(t *testing.T) {
	memberA := pgPinned("a", 0, snapshotv1alpha1.CheckpointPhaseFailed)
	memberA.StartedAt = pgStartedAt.DeepCopy()
	memberA.Reason, memberA.Message = "CriuDumpFailed", "CriuDumpFailed message"
	group := pgGroupPastDeadline(memberA, pgPinned("b", 1, snapshotv1alpha1.CheckpointPhaseCheckpointing))
	firstCause := metav1.Condition{
		Type: snapshotv1alpha1.PodGroupConditionFailed, Status: metav1.ConditionTrue,
		Reason: snapshotv1alpha1.PodGroupReasonMemberFailed, Message: "the first cause",
		LastTransitionTime: metav1.NewTime(time.Now().Add(-time.Minute).Truncate(time.Second)),
	}
	group.Status.Conditions = append(group.Status.Conditions, firstCause)
	failedA := pgMemberObjects(group, 0, []metav1.Condition{pgFailed("CriuDumpFailed")},
		[]metav1.Condition{pgStarted, pgFailed("CriuDumpFailed")})
	r, recorder := makeLaggingPodGroupReconciler(t,
		pgObjects(pgBoundGroup(group), failedA, pgMemberObjects(group, 1, nil, []metav1.Condition{pgStarted})),
		pgObjects(pgBoundGroup(group), failedA,
			pgMemberObjects(group, 1, nil, []metav1.Condition{pgStarted, pgReady})),
	)

	reconcileGroup(t, r)

	got := getGroup(t, r)
	assert.Equal(t, snapshotv1alpha1.CheckpointPhaseCheckpointed, got.Status.Members[1].Phase, "not failed from the stale view")
	failed := groupCondition(t, got, snapshotv1alpha1.PodGroupConditionFailed)
	require.NotNil(t, failed)
	assert.Equal(t, firstCause.Reason, failed.Reason)
	assert.Equal(t, firstCause.Message, failed.Message)
	assert.Empty(t, drainEvents(recorder))
}

func TestPodGroupSnapshotReconciler_ConfirmsADeletion(t *testing.T) {
	deleting := func() *snapshotv1alpha1.PodGroupSnapshot {
		group := pgGroup("a", "b")
		group.DeletionTimestamp = ptr.To(metav1.Now())
		group.Status.Members = []snapshotv1alpha1.PodGroupSnapshotMemberStatus{
			pgPinned("a", 0, snapshotv1alpha1.CheckpointPhaseAdmitted),
			pgPinned("b", 1, snapshotv1alpha1.CheckpointPhaseAdmitted),
		}
		return group
	}

	t.Run("a member with work keeps the group before its start is cached", func(t *testing.T) {
		group := deleting()
		objs := pgBoundGroup(group)
		record := objs[1].(*snapshotv1alpha1.PodGroupSnapshotContent)
		for _, id := range []string{"a", "b"} {
			content := pgContent(id)
			record.Status.Members = append(record.Status.Members, snapshotv1alpha1.PodGroupSnapshotContentMemberStatus{
				ID: id, Content: snapshotv1alpha1.ObjectIdentity{Name: content.Name, UID: content.UID},
			})
		}
		r, recorder := makeLaggingPodGroupReconciler(t,
			pgObjects(objs, pgMemberObjects(group, 0, nil, nil), pgMemberObjects(group, 1, nil, nil)),
			pgObjects(objs,
				pgMemberObjects(group, 0, nil, []metav1.Condition{pgStarted}), pgMemberObjects(group, 1, nil, nil)),
		)

		res := reconcileGroup(t, r)

		got := getGroup(t, r)
		assert.Contains(t, got.Finalizers, snapshotv1alpha1.PodGroupInUseFinalizer, "the finalizer is kept")
		assert.Nil(t, groupCondition(t, got, snapshotv1alpha1.PodGroupConditionFailed), "no Cancelled")
		assert.Equal(t, snapshotv1alpha1.CheckpointPhaseAdmitted, got.Status.Members[0].Phase)
		assert.Nil(t, got.Status.Members[0].StartedAt)
		assert.Positive(t, res.RequeueAfter, "the deadline still applies")
		assert.Empty(t, drainEvents(recorder), "waiting on work makes no final decision that needs live confirmation")
	})

	t.Run("a group whose members have no work is cancelled and released", func(t *testing.T) {
		group := deleting()
		group.Status.Members = nil
		r, recorder := makeLaggingPodGroupReconciler(t, []client.Object{group}, pgObjects([]client.Object{group}))

		reconcileGroup(t, r)

		err := r.Get(context.Background(), types.NamespacedName{Namespace: pgNamespace, Name: "group"}, &snapshotv1alpha1.PodGroupSnapshot{})
		assert.True(t, apierrors.IsNotFound(err), "released: %v", err)
		assert.Equal(t, []string{"Warning Cancelled " + podGroupCancelledMessage}, drainEvents(recorder))
	})
}

// TestPodGroupSnapshotReconciler_ActsOnTheConfirmedPass: the cache has not seen
// member b's source Pod, which alone would refuse the group; the API server
// has it. The confirmed pass admits the group and the next pass creates the
// member work from the recorded binding.
func TestPodGroupSnapshotReconciler_ActsOnTheConfirmedPass(t *testing.T) {
	group := pgGroup("a", "b")
	agent := pgAgent("node-1", true, ptr.To("v1"))
	r, recorder := makeLaggingPodGroupReconciler(t,
		pgObjects([]client.Object{group, pgSourcePod("a", "node-1"), agent}),
		pgObjects([]client.Object{group, pgSourcePod("a", "node-1"), pgSourcePod("b", "node-1"), agent}),
	)

	reconcileGroup(t, r)
	reconcileGroup(t, r)

	got := getGroup(t, r)
	assert.Nil(t, groupCondition(t, got, snapshotv1alpha1.PodGroupConditionFailed), "not refused from the stale view")
	admitted := groupCondition(t, got, snapshotv1alpha1.PodGroupConditionAdmitted)
	require.NotNil(t, admitted)
	assert.Equal(t, snapshotv1alpha1.PodGroupReasonAdmitting, admitted.Reason)
	assert.Len(t, listMemberPodSnapshots(t, r), 2, "the member work is created")
	assert.Empty(t, drainEvents(recorder))
}

func TestPodGroupSnapshotReconciler_ConfirmsNewBindings(t *testing.T) {
	group := pgGroup("a")
	group.Status.Members = []snapshotv1alpha1.PodGroupSnapshotMemberStatus{
		pgPinned("a", 0, snapshotv1alpha1.CheckpointPhaseAdmitted),
	}
	record := pgBoundGroup(group)
	member := pgMemberObjects(group, 0, nil, nil)
	r, _ := makeLaggingPodGroupReconciler(t, pgObjects(record, member), pgObjects(record, member[:1]))

	reconcileGroup(t, r)

	got := getGroupContent(t, r)
	assert.Empty(t, got.Status.Members, "the API server no longer has the cached member content")
	ready := meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodGroupConditionReady)
	require.NotNil(t, ready)
	assert.Contains(t, ready.Message, "its PodSnapshotContent is not bound")
	assert.Equal(t, snapshotv1alpha1.CheckpointPhaseAdmitted, getGroup(t, r).Status.Members[0].Phase)
}

func TestPodGroupSnapshotReconciler_ConfirmsRecordReadiness(t *testing.T) {
	group := pgGroup("a")
	group.Status.Members = []snapshotv1alpha1.PodGroupSnapshotMemberStatus{
		pgPinned("a", 0, snapshotv1alpha1.CheckpointPhaseAdmitted),
	}
	record := pgBoundGroup(group)
	record[1].(*snapshotv1alpha1.PodGroupSnapshotContent).Status.Members = []snapshotv1alpha1.PodGroupSnapshotContentMemberStatus{{
		ID: "a", Content: snapshotv1alpha1.ObjectIdentity{Name: "content-a", UID: "content-uid-a"},
	}}
	member := pgMemberObjects(group, 0, nil, []metav1.Condition{pgReady})
	r, _ := makeLaggingPodGroupReconciler(t, pgObjects(record, member), pgObjects(record, member[:1]))

	reconcileGroup(t, r)

	got := getGroupContent(t, r)
	ready := meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodGroupConditionReady)
	require.NotNil(t, ready)
	assert.Equal(t, metav1.ConditionFalse, ready.Status)
	assert.Equal(t, snapshotv1alpha1.PodGroupReasonArtifactUnavailable, ready.Reason)
	assert.Contains(t, ready.Message, "its PodSnapshotContent is gone")
	assert.Equal(t, snapshotv1alpha1.CheckpointPhaseAdmitted, getGroup(t, r).Status.Members[0].Phase)
}

// TestPodGroupSnapshotReconciler_RecordsNothingWhenTheConfirmationFails: a
// live read fails while confirming the deadline, so nothing is recorded.
func TestPodGroupSnapshotReconciler_RecordsNothingWhenTheConfirmationFails(t *testing.T) {
	group := pgGroupPastDeadline(
		pgPinned("a", 0, snapshotv1alpha1.CheckpointPhaseCheckpointing),
		pgPinned("b", 1, snapshotv1alpha1.CheckpointPhaseCheckpointing),
	)
	started := []metav1.Condition{pgStarted}
	objs := func() []client.Object {
		return pgObjects(pgBoundGroup(group), pgMemberObjects(group, 0, nil, started), pgMemberObjects(group, 1, nil, started))
	}
	r, recorder := makeLaggingPodGroupReconciler(t, objs(), objs())
	r.NonCacheReadClient = interceptor.NewClient(r.NonCacheReadClient.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*snapshotv1alpha1.PodSnapshot); ok {
				return apierrors.NewInternalError(errors.New("unavailable"))
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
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
	for _, field := range []string{"name", "uid", "memberID", "absent", "source UID"} {
		t.Run(field, func(t *testing.T) {
			group := pgGroup("a")
			existing := pgMemberSnapshot(group, 0)
			switch field {
			case "name":
				existing.Spec.PodGroup.Name = "another"
			case "uid":
				existing.Spec.PodGroup.UID = "another"
			case "memberID":
				existing.Spec.PodGroup.MemberID = "another"
			case "absent":
				existing.Spec.PodGroup = nil
			case "source UID":
				group.Spec.Members[0].Source.PodRef.UID = ""
				existing.Spec.Source.PodRef.UID = "wrong-source-uid"
			}
			existing.UID = "existing-snapshot"
			r, recorder := makePodGroupReconciler(t, append(pgBoundGroup(group), existing)...)
			reconcileGroup(t, r)
			reconcileGroup(t, r)
			stored := getGroup(t, r)
			assert.Nil(t, groupCondition(t, stored, snapshotv1alpha1.PodGroupConditionFailed))
			assert.Nil(t, stored.Status.Members[0].PodSnapshot)
			snaps := listMemberPodSnapshots(t, r)
			require.Len(t, snaps, 1)
			assert.Equal(t, existing.UID, snaps[0].UID)
			assert.Equal(t, []string{fmt.Sprintf("Warning %s member %q cannot be checkpointed: PodSnapshot %q belongs to something else",
				snapshotv1alpha1.ReasonPodSnapshotNameConflict, "a", existing.Name)}, drainEvents(recorder))
		})
	}
}

// TestPodGroupSnapshotReconciler_ConfirmsGroupBeforeCreatingMembers keeps a
// stale active group from creating member work after deletion or replacement.
func TestPodGroupSnapshotReconciler_ConfirmsGroupBeforeCreatingMembers(t *testing.T) {
	deleting := pgGroup("a", "b")
	deleting.DeletionTimestamp = ptr.To(metav1.Now())
	replaced := pgGroup("a", "b")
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
		{name: "group read fails", liveGroup: pgGroup("a", "b"), readErr: readErr, wantReads: 1},
		{name: "all members exist", liveGroup: pgGroup("a", "b"), membersExist: true, wantMembers: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			group := pgGroup("a", "b")
			cached := append(pgReadyCluster("a", "b"), group)
			live := pgReadyCluster("a", "b")
			if tc.liveGroup != nil {
				live = append(live, tc.liveGroup)
			}
			if tc.membersExist {
				cached = append(cached, pgBoundGroup(group)[1])
				live = append(live, pgBoundGroup(tc.liveGroup)[1])
				for rank := range group.Spec.Members {
					cached = append(cached, pgMemberObjects(group, rank, nil, nil)...)
					live = append(live, pgMemberObjects(group, rank, nil, nil)...)
				}
			}
			r, _ := makeLaggingPodGroupReconciler(t, cached, live)
			reads := 0
			r.NonCacheReadClient = interceptor.NewClient(r.NonCacheReadClient.(client.WithWatch), interceptor.Funcs{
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
