// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package groups

import (
	"testing"
	"time"

	"github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/ai-dynamo/snapshot/coordinator/session"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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

// newRestore returns a PodGroupRestore of snapshot's members, with the targets
// ids, in that order, a deadline 5 minutes after its creation, and no status.
func newRestore(snapshot *v1alpha1.PodGroupSnapshot, ids ...string) *v1alpha1.PodGroupRestore {
	r := &v1alpha1.PodGroupRestore{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "restore", UID: "restore-uid",
			CreationTimestamp: metav1.NewTime(created)},
		Spec: v1alpha1.PodGroupRestoreSpec{
			SnapshotRef:     v1alpha1.ObjectIdentity{Name: snapshot.Name, UID: snapshot.UID},
			DeadlineSeconds: 300,
		},
	}
	for _, id := range ids {
		r.Spec.Targets = append(r.Spec.Targets, v1alpha1.PodGroupRestoreTarget{ID: id,
			PodRef: v1alpha1.TargetPodReference{Name: id}})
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
	now := metav1.NewTime(created.Add(time.Minute))
	snapshot := newSnapshot("snapshot-uid", "b", "a", "c")

	t.Run("ranks come from the PodGroupSnapshot", func(t *testing.T) {
		r := newRestore(snapshot, "a", "c", "b")
		r.Status.Members = []v1alpha1.PodGroupRestoreMemberStatus{
			{ID: "a", NodeName: "node-a"},
			{ID: "b", NodeName: "node-b"},
		}
		a, ok := restoreAttempt(r, snapshot)
		require.True(t, ok)
		assert.Equal(t, types.UID("restore-uid"), a.spec.UID)
		assert.Equal(t, []session.Member{{ID: "b", Rank: 0}, {ID: "a", Rank: 1}, {ID: "c", Rank: 2}},
			a.spec.Members)
		assert.Equal(t, created.Add(5*time.Minute), a.spec.Deadline)
		assert.Equal(t, map[string]string{"a": "node-a", "b": "node-b", "c": ""}, a.nodes,
			"a member not pinned yet has no node")
		assert.Equal(t, "node-b", a.sessionNode)
		assert.True(t, a.ensurable)
		assert.False(t, a.memberWork)
		assert.False(t, a.final)
		assert.False(t, a.deleting)
	})

	t.Run("no attempt", func(t *testing.T) {
		for name, r := range map[string]*v1alpha1.PodGroupRestore{
			"a member has no target": newRestore(snapshot, "a", "b"),
			"a target is no member":  newRestore(snapshot, "a", "b", "d"),
			"a target too many":      newRestore(snapshot, "a", "b", "c", "d"),
		} {
			t.Run(name, func(t *testing.T) {
				_, ok := restoreAttempt(r, snapshot)
				assert.False(t, ok)
			})
		}
	})

	recreated := newSnapshot("recreated-uid", "b", "a", "c")
	for name, gone := range map[string]*v1alpha1.PodGroupSnapshot{
		"the PodGroupSnapshot is missing":    nil,
		"the PodGroupSnapshot was recreated": recreated,
	} {
		t.Run(name+": the attempt is read from the restore alone", func(t *testing.T) {
			r := newRestore(snapshot, "c", "a", "b")
			r.DeletionTimestamp = &now
			r.Status.Members = []v1alpha1.PodGroupRestoreMemberStatus{
				{ID: "a", NodeName: "node-a", Phase: v1alpha1.RestorePhaseFailed, Reason: "TargetPodDeleted",
					Pod: &v1alpha1.ObjectIdentity{Name: "a", UID: "pod-a"}},
				{ID: "b", NodeName: "node-b", Phase: v1alpha1.RestorePhaseReleased},
				{ID: "c", NodeName: "node-c", Phase: v1alpha1.RestorePhaseFailed, Reason: "PodIPChanged"},
			}
			a, ok := restoreAttempt(r, gone)
			require.True(t, ok)
			assert.False(t, a.ensurable)
			assert.Equal(t, types.UID("restore-uid"), a.spec.UID)
			assert.Empty(t, a.spec.Members, "the ranks are not known")
			assert.Equal(t, created.Add(5*time.Minute), a.spec.Deadline)
			assert.Equal(t, map[string]string{"a": "node-a", "b": "node-b", "c": "node-c"}, a.nodes)
			assert.Empty(t, a.sessionNode)
			assert.True(t, a.memberWork)
			assert.True(t, a.final)
			assert.True(t, a.deleting)
			assert.NotEmpty(t, a.failureReason)
		})
	}

	t.Run("member work exists once the members are pinned", func(t *testing.T) {
		r := newRestore(snapshot, "a", "b", "c")
		for _, id := range []string{"a", "b", "c"} {
			r.Status.Members = append(r.Status.Members, v1alpha1.PodGroupRestoreMemberStatus{ID: id,
				NodeName: "node-" + id, Pod: &v1alpha1.ObjectIdentity{Name: id, UID: types.UID("pod-" + id)}})
		}
		a, ok := restoreAttempt(r, snapshot)
		require.True(t, ok)
		assert.True(t, a.memberWork)
	})

	for _, tt := range []struct {
		name       string
		phases     []v1alpha1.RestorePhase
		conditions []metav1.Condition
		final      bool
	}{
		{"no member final", []v1alpha1.RestorePhase{v1alpha1.RestorePhaseRestoring, v1alpha1.RestorePhaseRestoring,
			v1alpha1.RestorePhaseAdmitted}, nil, false},
		{"one member final", []v1alpha1.RestorePhase{v1alpha1.RestorePhaseReleased, v1alpha1.RestorePhaseRestoring,
			v1alpha1.RestorePhaseRestoring}, nil, false},
		{"every member final", []v1alpha1.RestorePhase{v1alpha1.RestorePhaseReleased, v1alpha1.RestorePhaseFailed,
			v1alpha1.RestorePhaseReleased}, nil, true},
		{"a member with no status", []v1alpha1.RestorePhase{v1alpha1.RestorePhaseReleased,
			v1alpha1.RestorePhaseReleased}, nil, false},
		{"Failed", []v1alpha1.RestorePhase{v1alpha1.RestorePhaseRestoring, v1alpha1.RestorePhaseRestoring,
			v1alpha1.RestorePhaseRestoring}, failed, true},
	} {
		t.Run("final: "+tt.name, func(t *testing.T) {
			r := newRestore(snapshot, "a", "b", "c")
			for i, phase := range tt.phases {
				r.Status.Members = append(r.Status.Members, v1alpha1.PodGroupRestoreMemberStatus{
					ID: r.Spec.Targets[i].ID, Phase: phase})
			}
			r.Status.Conditions = tt.conditions
			a, ok := restoreAttempt(r, snapshot)
			require.True(t, ok)
			assert.Equal(t, tt.final, a.final)
		})
	}

	t.Run("deleting", func(t *testing.T) {
		r := newRestore(snapshot, "a", "b", "c")
		r.DeletionTimestamp = &now
		a, ok := restoreAttempt(r, snapshot)
		require.True(t, ok)
		assert.True(t, a.deleting)
	})

	for _, tt := range []struct {
		name     string
		statuses []v1alpha1.PodGroupRestoreMemberStatus
		failed   bool
	}{
		{"no member failed", []v1alpha1.PodGroupRestoreMemberStatus{
			{ID: "a", Phase: v1alpha1.RestorePhaseRestoring},
			{ID: "b", Phase: v1alpha1.RestorePhaseReleased},
		}, false},
		{"a member failed", []v1alpha1.PodGroupRestoreMemberStatus{
			{ID: "b", Phase: v1alpha1.RestorePhaseRestoring},
			{ID: "c", Phase: v1alpha1.RestorePhaseFailed, Reason: "PodIPChanged"},
		}, true},
		{"a failed member that records no reason", []v1alpha1.PodGroupRestoreMemberStatus{
			{ID: "a", Phase: v1alpha1.RestorePhaseFailed},
		}, true},
	} {
		t.Run("failed: "+tt.name, func(t *testing.T) {
			r := newRestore(snapshot, "a", "b", "c")
			r.Status.Members = tt.statuses
			a, ok := restoreAttempt(r, snapshot)
			require.True(t, ok)
			assert.Equal(t, tt.failed, a.failureReason != "")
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
			r := newRestore(g, "a", "b")
			for i, reason := range tt.reasons {
				id := g.Spec.Members[i].ID
				g.Status.Members = append(g.Status.Members, v1alpha1.PodGroupSnapshotMemberStatus{
					ID: id, Rank: int32(i), Phase: v1alpha1.CheckpointPhaseFailed, Reason: reason,
				})
				r.Status.Members = append(r.Status.Members, v1alpha1.PodGroupRestoreMemberStatus{
					ID: id, Phase: v1alpha1.RestorePhaseFailed, Reason: reason,
				})
			}
			assert.Equal(t, tt.want, captureAttempt(g).failureReason)
			a, ok := restoreAttempt(r, g)
			require.True(t, ok)
			assert.Equal(t, tt.want, a.failureReason)
		})
	}
}
