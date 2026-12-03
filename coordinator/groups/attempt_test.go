// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package groups

import (
	"testing"
	"time"

	"github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/ai-dynamo/snapshot/coordinator/session"
	"github.com/stretchr/testify/assert"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// created is when the test's group resources were created.
var created = time.Date(2026, 11, 6, 12, 0, 0, 0, time.UTC)

// newSnapshot returns a PodGroupSnapshot of the members ids, in rank order,
// with a deadline 10 minutes after its creation and no status.
func newSnapshot(uid types.UID, ids ...string) *v1alpha1.PodGroupSnapshot {
	g := &v1alpha1.PodGroupSnapshot{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "group", UID: uid,
			CreationTimestamp: metav1.NewTime(created)},
		Spec: v1alpha1.PodGroupSnapshotSpec{DeadlineSeconds: 600},
	}
	for _, id := range ids {
		g.Spec.Members = append(g.Spec.Members, v1alpha1.PodGroupSnapshotMember{ID: id})
	}
	return g
}

// newGroupContent returns a group content with its members in rank order.
func newGroupContent(uid types.UID, ids ...string) *v1alpha1.PodGroupSnapshotContent {
	content := &v1alpha1.PodGroupSnapshotContent{
		ObjectMeta: metav1.ObjectMeta{Name: "group-content", UID: uid},
	}
	for _, id := range ids {
		content.Spec.Members = append(content.Spec.Members, v1alpha1.PodGroupSnapshotContentMember{ID: id})
	}
	return content
}

// restoreMember returns a formed member before its runtime pins are written.
func restoreMember(id string) v1alpha1.PodGroupRestoreMemberStatus {
	return v1alpha1.PodGroupRestoreMemberStatus{
		ID:                id,
		Pod:               v1alpha1.ObjectIdentity{Name: "restore-pod-" + id, UID: types.UID("restore-pod-uid-" + id)},
		ContainerMappings: []v1alpha1.PodGroupRestoreContainerMapping{{Source: "main", Destination: "main"}},
		Phase:             v1alpha1.RestorePhasePending,
	}
}

// newRestore returns a formed restore of ids, in status order, with its
// deadline five minutes after formation and without runtime pins.
func newRestore(content *v1alpha1.PodGroupSnapshotContent, ids ...string) *v1alpha1.PodGroupRestore {
	formed := metav1.NewTime(created.Add(time.Minute))
	r := &v1alpha1.PodGroupRestore{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "restore", UID: "restore-uid",
			CreationTimestamp: metav1.NewTime(created)},
		Spec: v1alpha1.PodGroupRestoreSpec{
			SnapshotRef:     v1alpha1.ObjectIdentity{Name: "group", UID: "snapshot-uid"},
			DeadlineSeconds: 300,
		},
		Status: v1alpha1.PodGroupRestoreStatus{
			FormedTime:      &formed,
			GroupContentRef: &v1alpha1.ObjectIdentity{Name: content.Name, UID: content.UID},
		},
	}
	for _, id := range ids {
		r.Status.Members = append(r.Status.Members, restoreMember(id))
	}
	return r
}

// newSourcePod returns a member's source pin once its node has been recorded.
func newSourcePod(id, node string) *v1alpha1.PodGroupMemberSourcePod {
	if node == "" {
		return nil
	}
	return &v1alpha1.PodGroupMemberSourcePod{
		ObjectIdentity: v1alpha1.ObjectIdentity{Name: "pod-" + id, UID: types.UID("pod-uid-" + id)},
		NodeName:       node,
	}
}

// failed is a Failed condition that is True.
var failed = []metav1.Condition{{Type: v1alpha1.PodGroupConditionFailed, Status: metav1.ConditionTrue,
	Reason: v1alpha1.PodGroupReasonMemberFailed}}

func TestCaptureAttempt(t *testing.T) {
	now := metav1.NewTime(created.Add(time.Minute))

	t.Run("ranks, nodes and deadline", func(t *testing.T) {
		g := newSnapshot("snapshot-uid", "b", "a", "c")
		g.Status.Members = []v1alpha1.PodGroupSnapshotMemberStatus{
			{ID: "a", Rank: 1, SourcePod: newSourcePod("a", "node-a")},
			{ID: "b", Rank: 0, SourcePod: newSourcePod("b", "node-b")},
			{ID: "c", Rank: 2},
		}
		a := captureAttempt(g)
		assert.Equal(t, types.UID("snapshot-uid"), a.spec.UID)
		assert.Equal(t, []session.Member{{ID: "b", Rank: 0}, {ID: "a", Rank: 1}, {ID: "c", Rank: 2}}, a.spec.Members,
			"a capture's ranks are its spec order")
		assert.Equal(t, created.Add(10*time.Minute), a.spec.Deadline)
		assert.Equal(t, map[string]string{"a": "node-a", "b": "node-b", "c": ""}, a.nodes,
			"a member with no source pin yet has no node")
		assert.Equal(t, "node-b", a.sessionNode)
		assert.True(t, a.ensurable)
		assert.False(t, a.memberWork)
		assert.False(t, a.final)
		assert.False(t, a.deleting)
	})

	t.Run("the rank-0 member's node is not known yet", func(t *testing.T) {
		g := newSnapshot("snapshot-uid", "a", "b")
		g.Status.Members = []v1alpha1.PodGroupSnapshotMemberStatus{{ID: "b", Rank: 1, SourcePod: newSourcePod("b", "node-b")}}
		assert.Empty(t, captureAttempt(g).sessionNode)
	})

	t.Run("member work exists once a member PodSnapshot is pinned", func(t *testing.T) {
		g := newSnapshot("snapshot-uid", "a", "b")
		g.Status.Members = []v1alpha1.PodGroupSnapshotMemberStatus{
			{ID: "a", SourcePod: newSourcePod("a", "node-a")},
			{ID: "b", Rank: 1, SourcePod: newSourcePod("b", "node-b"),
				PodSnapshot: &v1alpha1.ObjectIdentity{Name: "group-b", UID: "ps"}},
		}
		assert.True(t, captureAttempt(g).memberWork)
	})

	for _, tt := range []struct {
		name       string
		phases     []v1alpha1.CheckpointPhase
		conditions []metav1.Condition
		final      bool
	}{
		{"no member final", []v1alpha1.CheckpointPhase{v1alpha1.CheckpointPhaseCheckpointing,
			v1alpha1.CheckpointPhaseAdmitted}, nil, false},
		{"one member final", []v1alpha1.CheckpointPhase{v1alpha1.CheckpointPhaseCheckpointed,
			v1alpha1.CheckpointPhaseCheckpointing}, nil, false},
		{"every member final", []v1alpha1.CheckpointPhase{v1alpha1.CheckpointPhaseCheckpointed,
			v1alpha1.CheckpointPhaseFailed}, nil, true},
		{"a member with no status", []v1alpha1.CheckpointPhase{v1alpha1.CheckpointPhaseCheckpointed}, nil, false},
		{"Failed", []v1alpha1.CheckpointPhase{v1alpha1.CheckpointPhaseCheckpointing,
			v1alpha1.CheckpointPhaseAdmitted}, failed, true},
	} {
		t.Run("final: "+tt.name, func(t *testing.T) {
			g := newSnapshot("snapshot-uid", "a", "b")
			for i, phase := range tt.phases {
				g.Status.Members = append(g.Status.Members, v1alpha1.PodGroupSnapshotMemberStatus{
					ID: g.Spec.Members[i].ID, Rank: int32(i), Phase: phase})
			}
			g.Status.Conditions = tt.conditions
			assert.Equal(t, tt.final, captureAttempt(g).final)
		})
	}

	t.Run("deleting", func(t *testing.T) {
		g := newSnapshot("snapshot-uid", "a")
		g.DeletionTimestamp = &now
		assert.True(t, captureAttempt(g).deleting)
	})

	for _, tt := range []struct {
		name     string
		statuses []v1alpha1.PodGroupSnapshotMemberStatus
		failed   bool
	}{
		{"no member failed", []v1alpha1.PodGroupSnapshotMemberStatus{
			{ID: "a", Phase: v1alpha1.CheckpointPhaseCheckpointing},
			{ID: "b", Phase: v1alpha1.CheckpointPhaseCheckpointed},
		}, false},
		{"a member failed", []v1alpha1.PodGroupSnapshotMemberStatus{
			{ID: "a", Phase: v1alpha1.CheckpointPhaseCheckpointing},
			{ID: "b", Phase: v1alpha1.CheckpointPhaseFailed, Reason: "PodSnapshotDeleted"},
		}, true},
		{"a failed member that records no reason", []v1alpha1.PodGroupSnapshotMemberStatus{
			{ID: "c", Phase: v1alpha1.CheckpointPhaseFailed},
		}, true},
	} {
		t.Run("failed: "+tt.name, func(t *testing.T) {
			g := newSnapshot("snapshot-uid", "a", "b", "c")
			g.Status.Members = tt.statuses
			assert.Equal(t, tt.failed, captureAttempt(g).failureReason != "")
		})
	}
}

func TestRestoreAttempt(t *testing.T) {
	content := newGroupContent("content-uid", "b", "a", "c")

	t.Run("ranks come from the content and the deadline runs from formation", func(t *testing.T) {
		r := newRestore(content, "a", "c", "b")
		r.Status.Members[0].NodeName = "node-a"
		r.Status.Members[2].NodeName = "node-b"

		a := restoreAttempt(r)
		assert.Equal(t, types.UID("restore-uid"), a.spec.UID)
		assert.Equal(t, created.Add(6*time.Minute), a.spec.Deadline)
		assert.Equal(t, map[string]string{"a": "node-a", "b": "node-b", "c": ""}, a.nodes,
			"a member without runtime pins has no node")
		assert.True(t, a.memberWork)
		assert.False(t, a.ensurable)
		assert.Empty(t, a.spec.Members)
		assert.Empty(t, a.sessionNode)
		assert.False(t, a.final)
		assert.False(t, a.deleting)

		a.rankRestore(content)
		assert.True(t, a.ensurable)
		assert.Equal(t, "node-b", a.sessionNode)
		assert.Equal(t, []session.Member{{ID: "b", Rank: 0}, {ID: "a", Rank: 1}, {ID: "c", Rank: 2}},
			a.spec.Members)
	})

	t.Run("formation alone creates no member work", func(t *testing.T) {
		a := restoreAttempt(newRestore(content, "a", "b", "c"))
		a.rankRestore(content)
		assert.True(t, a.ensurable)
		assert.False(t, a.memberWork)
		assert.Empty(t, a.sessionNode)
	})

	t.Run("outcomes and deletion need no group content", func(t *testing.T) {
		r := newRestore(content, "a", "b", "c")
		now := metav1.NewTime(created.Add(2 * time.Minute))
		r.DeletionTimestamp = &now
		r.Status.Members[0].Phase = v1alpha1.RestorePhaseFailed
		r.Status.Members[0].Reason = v1alpha1.PodGroupReasonTargetPodDeleted
		r.Status.Members[1].Phase = v1alpha1.RestorePhaseReleased
		r.Status.Members[2].Phase = v1alpha1.RestorePhaseReleased

		a := restoreAttempt(r)
		assert.True(t, a.final)
		assert.True(t, a.deleting)
		assert.Equal(t, session.ReasonRefused, a.failureReason)
		assert.False(t, a.ensurable)
	})

	for _, tt := range []struct {
		name       string
		phases     []v1alpha1.RestorePhase
		conditions []metav1.Condition
		final      bool
	}{
		{"no member final", []v1alpha1.RestorePhase{v1alpha1.RestorePhaseRestoring, v1alpha1.RestorePhaseAdmitted},
			nil, false},
		{"one member final", []v1alpha1.RestorePhase{v1alpha1.RestorePhaseReleased, v1alpha1.RestorePhaseRestoring},
			nil, false},
		{"every member final", []v1alpha1.RestorePhase{v1alpha1.RestorePhaseReleased, v1alpha1.RestorePhaseFailed},
			nil, true},
		{"a member is pending", []v1alpha1.RestorePhase{v1alpha1.RestorePhaseReleased}, nil, false},
		{"Failed", []v1alpha1.RestorePhase{v1alpha1.RestorePhaseRestoring, v1alpha1.RestorePhaseAdmitted},
			failed, true},
	} {
		t.Run("final: "+tt.name, func(t *testing.T) {
			r := newRestore(content, "a", "b")
			for i, phase := range tt.phases {
				r.Status.Members[i].Phase = phase
			}
			r.Status.Conditions = tt.conditions
			assert.Equal(t, tt.final, restoreAttempt(r).final)
		})
	}
}

func TestAttemptFailureReasons(t *testing.T) {
	for _, tt := range []struct {
		name    string
		reasons []string
		want    string
	}{
		{"no failure", nil, ""},
		{"no reason", []string{""}, session.ReasonRefused},
		{"a member reason", []string{"PodIPChanged"}, session.ReasonRefused},
		{"deadline", []string{session.ReasonDeadlineExceeded}, session.ReasonDeadlineExceeded},
		{"coordinator lost", []string{session.ReasonCoordinatorLost}, session.ReasonCoordinatorLost},
		{"cancelled", []string{session.ReasonCancelled}, session.ReasonCancelled},
		{"a group reason after a member reason", []string{"PodIPChanged", session.ReasonDeadlineExceeded},
			session.ReasonDeadlineExceeded},
		{"a member reason after a group reason", []string{session.ReasonDeadlineExceeded, "PodIPChanged"},
			session.ReasonDeadlineExceeded},
		{"the first group reason", []string{session.ReasonCancelled, session.ReasonCoordinatorLost},
			session.ReasonCancelled},
	} {
		t.Run(tt.name, func(t *testing.T) {
			g := newSnapshot("snapshot-uid", "a", "b")
			r := newRestore(newGroupContent("content-uid", "a", "b"), "a", "b")
			for i, reason := range tt.reasons {
				id := g.Spec.Members[i].ID
				g.Status.Members = append(g.Status.Members, v1alpha1.PodGroupSnapshotMemberStatus{
					ID: id, Rank: int32(i), Phase: v1alpha1.CheckpointPhaseFailed, Reason: reason,
				})
				r.Status.Members[i].Phase = v1alpha1.RestorePhaseFailed
				r.Status.Members[i].Reason = reason
			}
			assert.Equal(t, tt.want, captureAttempt(g).failureReason)
			assert.Equal(t, tt.want, restoreAttempt(r).failureReason)
		})
	}
}
