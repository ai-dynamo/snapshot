// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

func checkpointTestTime() time.Time {
	return time.Date(2026, 11, 3, 12, 0, 0, 0, time.UTC)
}

func testMemberStartTime() metav1.Time {
	return metav1.NewTime(checkpointTestTime().Add(-time.Minute))
}

func checkpointSpec(ids ...string) *snapshotv1alpha1.PodGroupSnapshotSpec {
	spec := &snapshotv1alpha1.PodGroupSnapshotSpec{DeadlineSeconds: 600}
	for _, id := range ids {
		spec.Members = append(spec.Members, snapshotv1alpha1.PodGroupSnapshotMember{
			ID: id,
			Source: snapshotv1alpha1.PodSnapshotSource{PodRef: &snapshotv1alpha1.PodReference{
				Name: "pod-" + id, UID: types.UID("pod-uid-" + id), Containers: []string{"main"},
			}},
		})
	}
	return spec
}

func groupTestCondition(condType, reason string) metav1.Condition {
	return metav1.Condition{Type: condType, Status: metav1.ConditionTrue, Reason: reason, Message: reason + " message"}
}

func checkpointReadyReport() metav1.Condition {
	return groupTestCondition(snapshotv1alpha1.PodSnapshotConditionReady, "Ready")
}

func checkpointStartedReport() metav1.Condition {
	return metav1.Condition{Type: snapshotv1alpha1.PodSnapshotConditionStarted, Status: metav1.ConditionTrue,
		Reason: "Started", LastTransitionTime: testMemberStartTime()}
}

func checkpointFailedReport(reason string) metav1.Condition {
	return groupTestCondition(snapshotv1alpha1.PodSnapshotConditionFailed, reason)
}

// memberSnapshotReport is the PodSnapshot of member id, bound to content-<id>.
func memberSnapshotReport(id string, conditions ...metav1.Condition) *snapshotv1alpha1.PodSnapshot {
	return &snapshotv1alpha1.PodSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "group." + id, Namespace: "ns", UID: types.UID("snap-uid-" + id)},
		Status: snapshotv1alpha1.PodSnapshotStatus{
			BoundPodSnapshotContentName: ptr.To("content-" + id),
			Conditions:                  conditions,
		},
	}
}

func memberContentReport(id string, conditions ...metav1.Condition) *snapshotv1alpha1.PodSnapshotContent {
	return &snapshotv1alpha1.PodSnapshotContent{
		ObjectMeta: metav1.ObjectMeta{Name: "content-" + id, UID: types.UID("content-uid-" + id)},
		Status:     snapshotv1alpha1.PodSnapshotContentStatus{Conditions: conditions},
	}
}

// checkpointedMember observes a member whose snapshot is complete and restorable.
func checkpointedMember(id string) podGroupMemberObservation {
	return podGroupMemberObservation{
		podSnapshot: memberSnapshotReport(id),
		content:     memberContentReport(id, checkpointStartedReport(), checkpointReadyReport()),
	}
}

// checkpointObservation builds an observation of the given members with a deadline an hour away.
func checkpointObservation(members ...podGroupMemberObservation) podGroupSnapshotObservation {
	return podGroupSnapshotObservation{members: members, deadline: checkpointTestTime().Add(time.Hour)}
}

// deriveCheckpointForTest uses recorded bindings for the test's observed member contents.
func deriveCheckpointForTest(spec *snapshotv1alpha1.PodGroupSnapshotSpec, observed podGroupSnapshotObservation,
	previous snapshotv1alpha1.PodGroupSnapshotStatus,
) snapshotv1alpha1.PodGroupSnapshotStatus {
	return deriveCheckpointAtForTest(spec, observed, previous, checkpointTestTime(), podGroupAdmission{})
}

func deriveCheckpointAtForTest(spec *snapshotv1alpha1.PodGroupSnapshotSpec, observed podGroupSnapshotObservation,
	previous snapshotv1alpha1.PodGroupSnapshotStatus, now time.Time, admission podGroupAdmission,
) snapshotv1alpha1.PodGroupSnapshotStatus {
	// These status tests supply live artifact facts, including absence.
	members := make([]podGroupMemberObservation, len(spec.Members))
	copy(members, observed.members)
	observed.members = members
	group := &snapshotv1alpha1.PodGroupSnapshot{Spec: *spec}
	record := checkpointRecord(group)
	for rank, member := range spec.Members {
		observed.members[rank].contentConfirmed = true
		if observed.members[rank].content != nil || rank < len(previous.Members) &&
			previous.Members[rank].Phase == snapshotv1alpha1.CheckpointPhaseCheckpointed {
			content := memberContentReport(member.ID)
			record.Status.Members = append(record.Status.Members, snapshotv1alpha1.PodGroupSnapshotContentMemberStatus{
				ID: member.ID, Content: snapshotv1alpha1.ObjectIdentity{Name: content.Name, UID: content.UID},
			})
		}
	}
	observed.groupContent = record
	bound := previous
	bound.BoundGroupContentRef = &snapshotv1alpha1.ObjectIdentity{Name: record.Name, UID: record.UID}
	contentStatus, ready := derivePodGroupSnapshotContentStatus(observed, bound, now)
	return derivePodGroupSnapshotStatus(spec, observed, contentStatus, ready, previous, admission, now)
}

// checkpointMemberStatus is a member status entry as an earlier reconcile wrote it.
func checkpointMemberStatus(id string, rank int32, phase snapshotv1alpha1.CheckpointPhase) snapshotv1alpha1.PodGroupSnapshotMemberStatus {
	m := snapshotv1alpha1.PodGroupSnapshotMemberStatus{ID: id, Rank: rank, Phase: phase}
	if phase != snapshotv1alpha1.CheckpointPhasePending {
		m.PodSnapshot = &snapshotv1alpha1.ObjectIdentity{Name: "group." + id, UID: types.UID("snap-uid-" + id)}
	}
	if phase == snapshotv1alpha1.CheckpointPhaseCheckpointing || phase == snapshotv1alpha1.CheckpointPhaseCheckpointed {
		m.StartedAt = ptr.To(testMemberStartTime())
	}
	return m
}

// deletedCheckpointMember is m failed because the API server confirmed its PodSnapshot is gone.
func deletedCheckpointMember(m snapshotv1alpha1.PodGroupSnapshotMemberStatus) snapshotv1alpha1.PodGroupSnapshotMemberStatus {
	m.Phase = snapshotv1alpha1.CheckpointPhaseFailed
	m.Reason = snapshotv1alpha1.ReasonPodSnapshotDeleted
	m.Message = `PodSnapshot "` + m.PodSnapshot.Name + `" was deleted before the member was checkpointed`
	return m
}

func TestBindPodGroupSnapshotContent(t *testing.T) {
	group := checkpointRequest("a", "b")
	record := checkpointRecord(group)
	sources := []*snapshotv1alpha1.PodGroupMemberSourcePod{
		{ObjectIdentity: snapshotv1alpha1.ObjectIdentity{Name: "pod-a", UID: "uid-a"}, NodeName: "node-a"},
		{ObjectIdentity: snapshotv1alpha1.ObjectIdentity{Name: "pod-b", UID: "uid-b"}, NodeName: "node-b"},
	}
	observed := checkpointObservation(podGroupMemberObservation{}, podGroupMemberObservation{})
	observed.groupContent = record
	pending := derivePodGroupSnapshotStatus(&group.Spec, observed, nil, nil, group.Status, podGroupAdmission{}, checkpointTestTime())

	bound := bindPodGroupSnapshotContent(pending, record, sources)

	assert.Nil(t, pending.BoundGroupContentRef)
	for _, member := range pending.Members {
		assert.Nil(t, member.SourcePod, member.ID)
		assert.Equal(t, snapshotv1alpha1.CheckpointPhasePending, member.Phase)
	}
	assert.Equal(t, &snapshotv1alpha1.ObjectIdentity{Name: record.Name, UID: record.UID}, bound.BoundGroupContentRef)
	require.Len(t, bound.Members, 2)
	for rank, member := range bound.Members {
		assert.Equal(t, sources[rank], member.SourcePod, member.ID)
		assert.Equal(t, snapshotv1alpha1.CheckpointPhasePending, member.Phase)
	}
	sources[0].UID = "changed"
	assert.Equal(t, types.UID("uid-a"), bound.Members[0].SourcePod.UID)
	again := derivePodGroupSnapshotStatus(&group.Spec, observed, nil, nil, bound, podGroupAdmission{}, checkpointTestTime())
	assert.Equal(t, bound.Members, again.Members)
}

func TestDerivePodGroupSnapshotMemberTable(t *testing.T) {
	refused := podGroupAdmission{podGroupAdmissionRefused, snapshotv1alpha1.PodGroupReasonRefused, "source Pod is gone"}
	otherStart := metav1.NewTime(checkpointTestTime().Add(-time.Second))
	replacement := memberContentReport("a", checkpointReadyReport())
	replacement.UID = "replacement-content-uid"

	for _, tc := range []struct {
		name         string
		previous     *snapshotv1alpha1.PodGroupSnapshotMemberStatus
		member       podGroupMemberObservation
		admission    podGroupAdmission
		deleting     bool
		pastDeadline bool
		want         snapshotv1alpha1.PodGroupSnapshotMemberStatus
	}{
		{
			name: "nothing observed is Pending",
			want: snapshotv1alpha1.PodGroupSnapshotMemberStatus{Phase: snapshotv1alpha1.CheckpointPhasePending},
		},
		{
			name:   "a PodSnapshot is Admitted and pins it",
			member: podGroupMemberObservation{podSnapshot: memberSnapshotReport("a")},
			want:   checkpointMemberStatus("a", 0, snapshotv1alpha1.CheckpointPhaseAdmitted),
		},
		{
			name:   "Started on the content is Checkpointing and copies startedAt",
			member: podGroupMemberObservation{podSnapshot: memberSnapshotReport("a"), content: memberContentReport("a", checkpointStartedReport())},
			want:   checkpointMemberStatus("a", 0, snapshotv1alpha1.CheckpointPhaseCheckpointing),
		},
		{
			name:   "a Ready bound content makes its member Checkpointed",
			member: checkpointedMember("a"),
			want:   checkpointMemberStatus("a", 0, snapshotv1alpha1.CheckpointPhaseCheckpointed),
		},
		{
			name: "a Ready PodSnapshot whose content is not seen yet stays where it was",
			member: podGroupMemberObservation{
				podSnapshot: memberSnapshotReport("a", checkpointReadyReport()),
			},
			want: checkpointMemberStatus("a", 0, snapshotv1alpha1.CheckpointPhaseAdmitted),
		},
		{
			name:   "a Ready replacement content cannot complete the member",
			member: podGroupMemberObservation{podSnapshot: memberSnapshotReport("a", checkpointReadyReport()), content: replacement},
			want:   checkpointMemberStatus("a", 0, snapshotv1alpha1.CheckpointPhaseAdmitted),
		},
		{
			name:   "a Failed PodSnapshot overrides a Ready bound content",
			member: podGroupMemberObservation{podSnapshot: memberSnapshotReport("a", checkpointFailedReport("SourcePodGone")), content: memberContentReport("a", checkpointReadyReport())},
			want: func() snapshotv1alpha1.PodGroupSnapshotMemberStatus {
				m := checkpointMemberStatus("a", 0, snapshotv1alpha1.CheckpointPhaseFailed)
				m.Reason, m.Message = "SourcePodGone", "SourcePodGone message"
				return m
			}(),
		},
		{
			name: "a member that fails straight from Admitted keeps its startedAt",
			member: podGroupMemberObservation{
				podSnapshot: memberSnapshotReport("a", checkpointFailedReport("CudaCheckpointFailed")),
				content:     memberContentReport("a", checkpointStartedReport(), checkpointFailedReport("CudaCheckpointFailed")),
			},
			previous: ptr.To(checkpointMemberStatus("a", 0, snapshotv1alpha1.CheckpointPhaseAdmitted)),
			want: func() snapshotv1alpha1.PodGroupSnapshotMemberStatus {
				m := checkpointMemberStatus("a", 0, snapshotv1alpha1.CheckpointPhaseFailed)
				m.StartedAt = ptr.To(testMemberStartTime())
				m.Reason, m.Message = "CudaCheckpointFailed", "CudaCheckpointFailed message"
				return m
			}(),
		},
		{
			name:         "the deadline fails an unfinished member",
			member:       podGroupMemberObservation{podSnapshot: memberSnapshotReport("a")},
			pastDeadline: true,
			want: func() snapshotv1alpha1.PodGroupSnapshotMemberStatus {
				m := checkpointMemberStatus("a", 0, snapshotv1alpha1.CheckpointPhaseFailed)
				m.Reason = snapshotv1alpha1.PodGroupReasonDeadlineExceeded
				m.Message = podGroupDeadlineMemberMessage
				return m
			}(),
		},
		{
			name:         "the deadline leaves a member with a Ready bound content Checkpointed",
			member:       checkpointedMember("a"),
			pastDeadline: true,
			want:         checkpointMemberStatus("a", 0, snapshotv1alpha1.CheckpointPhaseCheckpointed),
		},
		{
			name:         "a Failed PodSnapshot outranks the deadline",
			member:       podGroupMemberObservation{podSnapshot: memberSnapshotReport("a", checkpointFailedReport("CoordinatorLost"))},
			pastDeadline: true,
			want: func() snapshotv1alpha1.PodGroupSnapshotMemberStatus {
				m := checkpointMemberStatus("a", 0, snapshotv1alpha1.CheckpointPhaseFailed)
				m.Reason, m.Message = "CoordinatorLost", "CoordinatorLost message"
				return m
			}(),
		},
		{
			name:     "deletion before any member started cancels a member with no work",
			member:   podGroupMemberObservation{},
			deleting: true,
			want: snapshotv1alpha1.PodGroupSnapshotMemberStatus{
				Phase:  snapshotv1alpha1.CheckpointPhaseFailed,
				Reason: snapshotv1alpha1.PodGroupReasonCancelled, Message: podGroupCancelledMemberMessage,
			},
		},
		{
			name:     "deletion before any member started leaves a member with work",
			member:   podGroupMemberObservation{podSnapshot: memberSnapshotReport("a")},
			deleting: true,
			want:     checkpointMemberStatus("a", 0, snapshotv1alpha1.CheckpointPhaseAdmitted),
		},
		{
			name:     "deletion after the member started leaves it Checkpointing",
			member:   podGroupMemberObservation{podSnapshot: memberSnapshotReport("a"), content: memberContentReport("a", checkpointStartedReport())},
			deleting: true,
			want:     checkpointMemberStatus("a", 0, snapshotv1alpha1.CheckpointPhaseCheckpointing),
		},
		{
			name:      "a refused group fails the member with the refusal's reason",
			member:    podGroupMemberObservation{},
			admission: refused,
			want: snapshotv1alpha1.PodGroupSnapshotMemberStatus{
				Phase:  snapshotv1alpha1.CheckpointPhaseFailed,
				Reason: snapshotv1alpha1.PodGroupReasonRefused, Message: podGroupRefusedMemberMessage,
			},
		},
		{
			name:     "Failed is final",
			previous: ptr.To(checkpointMemberStatus("a", 0, snapshotv1alpha1.CheckpointPhaseFailed)),
			member:   checkpointedMember("a"),
			want: func() snapshotv1alpha1.PodGroupSnapshotMemberStatus {
				m := checkpointMemberStatus("a", 0, snapshotv1alpha1.CheckpointPhaseFailed)
				m.StartedAt = ptr.To(testMemberStartTime()) // write-once fields still fill in
				return m
			}(),
		},
		{
			name:     "Checkpointed is final",
			previous: ptr.To(checkpointMemberStatus("a", 0, snapshotv1alpha1.CheckpointPhaseCheckpointed)),
			member: podGroupMemberObservation{
				podSnapshot: memberSnapshotReport("a", checkpointFailedReport("Late")), content: memberContentReport("a", checkpointFailedReport("Late")),
			},
			pastDeadline: true,
			want:         checkpointMemberStatus("a", 0, snapshotv1alpha1.CheckpointPhaseCheckpointed),
		},
		{
			name:     "a PodSnapshot that replaced the pinned one is ignored",
			previous: ptr.To(checkpointMemberStatus("a", 0, snapshotv1alpha1.CheckpointPhaseAdmitted)),
			member: func() podGroupMemberObservation {
				snap := memberSnapshotReport("a", checkpointFailedReport("Replaced"))
				snap.UID = "another-uid"
				return podGroupMemberObservation{podSnapshot: snap, content: memberContentReport("a", checkpointStartedReport())}
			}(),
			want: checkpointMemberStatus("a", 0, snapshotv1alpha1.CheckpointPhaseAdmitted),
		},
		{
			name:     "startedAt is written once",
			previous: ptr.To(checkpointMemberStatus("a", 0, snapshotv1alpha1.CheckpointPhaseCheckpointing)),
			member: podGroupMemberObservation{
				podSnapshot: memberSnapshotReport("a"),
				content: memberContentReport("a", metav1.Condition{Type: snapshotv1alpha1.PodSnapshotConditionStarted,
					Status: metav1.ConditionTrue, Reason: "Started", LastTransitionTime: otherStart}),
			},
			want: checkpointMemberStatus("a", 0, snapshotv1alpha1.CheckpointPhaseCheckpointing),
		},
		{
			name:     "a phase never moves back when its PodSnapshot and content are gone",
			previous: ptr.To(checkpointMemberStatus("a", 0, snapshotv1alpha1.CheckpointPhaseCheckpointing)),
			want:     checkpointMemberStatus("a", 0, snapshotv1alpha1.CheckpointPhaseCheckpointing),
		},
		{
			name:     "a pinned PodSnapshot confirmed gone fails the member with PodSnapshotDeleted",
			previous: ptr.To(checkpointMemberStatus("a", 0, snapshotv1alpha1.CheckpointPhaseCheckpointing)),
			member:   podGroupMemberObservation{podSnapshotDeleted: true},
			want:     deletedCheckpointMember(checkpointMemberStatus("a", 0, snapshotv1alpha1.CheckpointPhaseCheckpointing)),
		},
		{
			name:         "PodSnapshotDeleted outranks the deadline",
			previous:     ptr.To(checkpointMemberStatus("a", 0, snapshotv1alpha1.CheckpointPhaseAdmitted)),
			member:       podGroupMemberObservation{podSnapshotDeleted: true},
			pastDeadline: true,
			want:         deletedCheckpointMember(checkpointMemberStatus("a", 0, snapshotv1alpha1.CheckpointPhaseAdmitted)),
		},
		{
			name:     "a Checkpointed member whose PodSnapshot is deleted stays Checkpointed",
			previous: ptr.To(checkpointMemberStatus("a", 0, snapshotv1alpha1.CheckpointPhaseCheckpointed)),
			member:   podGroupMemberObservation{podSnapshotDeleted: true},
			want:     checkpointMemberStatus("a", 0, snapshotv1alpha1.CheckpointPhaseCheckpointed),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			observed := checkpointObservation(tc.member)
			observed.deleting = tc.deleting
			if tc.pastDeadline {
				observed.deadline = checkpointTestTime()
			}
			var previous snapshotv1alpha1.PodGroupSnapshotStatus
			if tc.previous != nil {
				previous.Members = []snapshotv1alpha1.PodGroupSnapshotMemberStatus{*tc.previous}
			}
			want := tc.want
			want.ID = "a"

			got := deriveCheckpointAtForTest(checkpointSpec("a"), observed, previous, checkpointTestTime(), tc.admission)

			require.Len(t, got.Members, 1)
			assert.Equal(t, want, got.Members[0])
		})
	}
}

func TestDerivePodGroupSnapshotRankAndOrder(t *testing.T) {
	previous := snapshotv1alpha1.PodGroupSnapshotStatus{Members: []snapshotv1alpha1.PodGroupSnapshotMemberStatus{
		checkpointMemberStatus("b", 1, snapshotv1alpha1.CheckpointPhaseAdmitted),
	}}
	got := deriveCheckpointForTest(checkpointSpec("a", "b", "c"), checkpointObservation(), previous)

	require.Len(t, got.Members, 3)
	for rank, id := range []string{"a", "b", "c"} {
		assert.Equal(t, id, got.Members[rank].ID)
		assert.Equal(t, int32(rank), got.Members[rank].Rank)
	}
	assert.Equal(t, snapshotv1alpha1.CheckpointPhaseAdmitted, got.Members[1].Phase, "entries are kept by ID")
}

func TestDerivePodGroupSnapshotAdmitted(t *testing.T) {
	waiting := podGroupAdmission{podGroupAdmissionWaiting, snapshotv1alpha1.PodGroupReasonAgentNotReady,
		`node "node-a": no node agent Pod runs on it`}
	for _, tc := range []struct {
		name       string
		observed   podGroupSnapshotObservation
		admission  podGroupAdmission
		wantStatus metav1.ConditionStatus
		wantReason string
		wantMsg    string
	}{
		{
			name:       "waiting on an agent",
			observed:   checkpointObservation(),
			admission:  waiting,
			wantStatus: metav1.ConditionFalse,
			wantReason: snapshotv1alpha1.PodGroupReasonAgentNotReady,
			wantMsg:    waiting.message,
		},
		{
			name:       "admission passed, before the PodSnapshots exist",
			observed:   checkpointObservation(),
			admission:  podGroupAdmission{state: podGroupAdmissionPassed},
			wantStatus: metav1.ConditionFalse,
			wantReason: snapshotv1alpha1.PodGroupReasonAdmitting,
			wantMsg:    podGroupSnapshotKind.admittingMessage,
		},
		{
			name:       "member work exists",
			observed:   checkpointObservation(podGroupMemberObservation{podSnapshot: memberSnapshotReport("a")}),
			wantStatus: metav1.ConditionFalse,
			wantReason: snapshotv1alpha1.PodGroupReasonAdmitting,
			wantMsg:    podGroupSnapshotKind.admittingMessage,
		},
		{
			name: "the first startedAt commits",
			observed: checkpointObservation(
				podGroupMemberObservation{podSnapshot: memberSnapshotReport("a")},
				podGroupMemberObservation{podSnapshot: memberSnapshotReport("b"), content: memberContentReport("b", checkpointStartedReport())},
			),
			wantStatus: metav1.ConditionTrue,
			wantReason: snapshotv1alpha1.PodGroupReasonCommitted,
			wantMsg:    podGroupSnapshotKind.committedMessage,
		},
		{
			name:       "a refusal",
			observed:   checkpointObservation(),
			admission:  podGroupRefusal("duplicate source"),
			wantStatus: metav1.ConditionFalse,
			wantReason: snapshotv1alpha1.PodGroupReasonRefused,
			wantMsg:    "duplicate source",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := deriveCheckpointAtForTest(checkpointSpec("a", "b"), tc.observed, snapshotv1alpha1.PodGroupSnapshotStatus{}, checkpointTestTime(), tc.admission)

			admitted := requirePodGroupCondition(t, got.Conditions, snapshotv1alpha1.PodGroupConditionAdmitted)
			assert.Equal(t, tc.wantStatus, admitted.Status)
			assert.Equal(t, tc.wantReason, admitted.Reason)
			assert.Equal(t, tc.wantMsg, admitted.Message)
		})
	}
}

func TestDerivePodGroupSnapshotCommittedIsPermanent(t *testing.T) {
	spec := checkpointSpec("a", "b")
	first := deriveCheckpointForTest(spec, checkpointObservation(
		podGroupMemberObservation{podSnapshot: memberSnapshotReport("a"), content: memberContentReport("a", checkpointStartedReport())},
		podGroupMemberObservation{podSnapshot: memberSnapshotReport("b")},
	), snapshotv1alpha1.PodGroupSnapshotStatus{})
	require.True(t, meta.IsStatusConditionTrue(first.Conditions, snapshotv1alpha1.PodGroupConditionAdmitted))

	// The member's content is gone from the cache, and member b fails: still committed.
	second := deriveCheckpointForTest(spec, checkpointObservation(
		podGroupMemberObservation{},
		podGroupMemberObservation{podSnapshot: memberSnapshotReport("b", checkpointFailedReport("CoordinatorLost"))},
	), first)
	admitted := requirePodGroupCondition(t, second.Conditions, snapshotv1alpha1.PodGroupConditionAdmitted)
	assert.Equal(t, metav1.ConditionTrue, admitted.Status)
	assert.Equal(t, snapshotv1alpha1.PodGroupReasonCommitted, admitted.Reason)
}

// startedCheckpointMember observes a member whose agent recorded Started, and that
// failed with reason when one is given.
func startedCheckpointMember(id string, failed ...string) podGroupMemberObservation {
	conditions := []metav1.Condition{checkpointStartedReport()}
	snapConditions := []metav1.Condition{}
	for _, reason := range failed {
		conditions = append(conditions, checkpointFailedReport(reason))
		snapConditions = append(snapConditions, checkpointFailedReport(reason))
	}
	return podGroupMemberObservation{podSnapshot: memberSnapshotReport(id, snapConditions...), content: memberContentReport(id, conditions...)}
}

// failedCheckpointMember observes a member whose PodSnapshot failed before it started.
func failedCheckpointMember(id, reason string) podGroupMemberObservation {
	return podGroupMemberObservation{podSnapshot: memberSnapshotReport(id, checkpointFailedReport(reason))}
}

// admittedCheckpointMember observes a member whose PodSnapshot exists, with no result.
func admittedCheckpointMember(id string) podGroupMemberObservation {
	return podGroupMemberObservation{podSnapshot: memberSnapshotReport(id)}
}

func TestDerivePodGroupSnapshotFailureReasons(t *testing.T) {
	started, failedOnly, admitted := startedCheckpointMember, failedCheckpointMember, admittedCheckpointMember

	for _, tc := range []struct {
		name         string
		members      []podGroupMemberObservation
		admission    podGroupAdmission
		deleting     bool
		pastDeadline bool
		previous     snapshotv1alpha1.PodGroupSnapshotStatus
		wantReason   string
		wantMessage  string
	}{
		{
			name:        "admission refused",
			admission:   podGroupAdmission{podGroupAdmissionRefused, snapshotv1alpha1.PodGroupReasonRefused, "duplicate source"},
			wantReason:  snapshotv1alpha1.PodGroupReasonRefused,
			wantMessage: "duplicate source",
		},
		{
			name:        "deleted while no member has work",
			deleting:    true,
			wantReason:  snapshotv1alpha1.PodGroupReasonCancelled,
			wantMessage: podGroupCancelledMessage,
		},
		{
			name:        "deleted, and every member reported Cancelled",
			members:     []podGroupMemberObservation{failedOnly("a", "Cancelled"), failedOnly("b", "Cancelled")},
			deleting:    true,
			wantReason:  snapshotv1alpha1.PodGroupReasonCancelled,
			wantMessage: `member "a" (rank 0) failed with Cancelled: Cancelled message`,
		},
		{
			name:         "past the deadline, and every member reported DeadlineExceeded",
			members:      []podGroupMemberObservation{failedOnly("a", "DeadlineExceeded"), failedOnly("b", "DeadlineExceeded")},
			pastDeadline: true,
			wantReason:   snapshotv1alpha1.PodGroupReasonDeadlineExceeded,
			wantMessage:  `member "a" (rank 0) failed with DeadlineExceeded: DeadlineExceeded message`,
		},
		{
			name:        "every member reported, one CoordinatorLost, before the commit",
			members:     []podGroupMemberObservation{failedOnly("a", "CoordinatorLost"), failedOnly("b", "Refused")},
			wantReason:  snapshotv1alpha1.PodGroupReasonCoordinatorLost,
			wantMessage: `member "a" (rank 0) failed with CoordinatorLost: CoordinatorLost message`,
		},
		{
			name:         "deadline passed while admission waited",
			pastDeadline: true,
			previous: snapshotv1alpha1.PodGroupSnapshotStatus{Conditions: []metav1.Condition{{
				Type: snapshotv1alpha1.PodGroupConditionAdmitted, Status: metav1.ConditionFalse,
				Reason: snapshotv1alpha1.PodGroupReasonAgentNotReady, Message: `node "node-a": agent Pod "agent-1" is not Ready`,
			}}},
			wantReason: snapshotv1alpha1.PodGroupReasonDeadlineExceeded,
			wantMessage: `the deadline of 600 seconds passed before admission completed; last admission check: ` +
				`node "node-a": agent Pod "agent-1" is not Ready`,
		},
		{
			name:         "deadline passed while waiting for a member name",
			pastDeadline: true,
			previous: snapshotv1alpha1.PodGroupSnapshotStatus{Conditions: []metav1.Condition{{
				Type: snapshotv1alpha1.PodGroupConditionAdmitted, Status: metav1.ConditionFalse,
				Reason: snapshotv1alpha1.ReasonPodSnapshotNameConflict, Message: `member "a": PodSnapshot "group.a" holds its name`,
			}}},
			wantReason: snapshotv1alpha1.PodGroupReasonDeadlineExceeded,
			wantMessage: `the deadline of 600 seconds passed before admission completed; last admission check: ` +
				`member "a": PodSnapshot "group.a" holds its name`,
		},
		{
			name:        "not committed, and every member reported",
			members:     []podGroupMemberObservation{failedOnly("a", "Refused"), failedOnly("b", "SourcePodNotFound"), failedOnly("c", "Refused")},
			wantReason:  snapshotv1alpha1.PodGroupReasonRefused,
			wantMessage: `member "b" (rank 1) failed with SourcePodNotFound: SourcePodNotFound message`,
		},
		{
			name:        "b's own cause is named over a's shared reason, before the commit",
			members:     []podGroupMemberObservation{failedOnly("a", "Refused"), failedOnly("b", "CriuDumpFailed")},
			wantReason:  snapshotv1alpha1.PodGroupReasonRefused,
			wantMessage: `member "b" (rank 1) failed with CriuDumpFailed: CriuDumpFailed message`,
		},
		{
			name:        "b's own cause is named over a's shared reason, after the commit",
			members:     []podGroupMemberObservation{started("a", "CoordinatorLost"), started("b", "CriuDumpFailed")},
			wantReason:  snapshotv1alpha1.PodGroupReasonMemberFailed,
			wantMessage: `member "b" (rank 1) failed with CriuDumpFailed: CriuDumpFailed message`,
		},
		{
			name:        "a started member failed",
			members:     []podGroupMemberObservation{started("a"), started("b", "CriuDumpFailed"), admitted("c")},
			wantReason:  snapshotv1alpha1.PodGroupReasonMemberFailed,
			wantMessage: `member "b" (rank 1) failed with CriuDumpFailed: CriuDumpFailed message`,
		},
		{
			name:        "a member that never started failed after another started",
			members:     []podGroupMemberObservation{started("a"), failedOnly("b", "AgentRestarted")},
			wantReason:  snapshotv1alpha1.PodGroupReasonMemberFailed,
			wantMessage: `member "b" (rank 1) failed with AgentRestarted: AgentRestarted message`,
		},
		{
			name:        "a member lost the coordinator after the commit",
			members:     []podGroupMemberObservation{started("a", "CoordinatorLost"), started("b")},
			wantReason:  snapshotv1alpha1.PodGroupReasonCoordinatorLost,
			wantMessage: `member "a" (rank 0) failed with CoordinatorLost: CoordinatorLost message`,
		},
		{
			name:        "a member reported the deadline after the commit",
			members:     []podGroupMemberObservation{started("a", "DeadlineExceeded"), started("b")},
			wantReason:  snapshotv1alpha1.PodGroupReasonDeadlineExceeded,
			wantMessage: `member "a" (rank 0) failed with DeadlineExceeded: DeadlineExceeded message`,
		},
		{
			name:        "a member reported a cancellation after the commit",
			members:     []podGroupMemberObservation{started("a"), started("b", "Cancelled")},
			wantReason:  snapshotv1alpha1.PodGroupReasonCancelled,
			wantMessage: `member "b" (rank 1) failed with Cancelled: Cancelled message`,
		},
		{
			name:        "the first failed member in rank order is named",
			members:     []podGroupMemberObservation{started("a"), started("b", "First"), started("c", "Second")},
			wantReason:  snapshotv1alpha1.PodGroupReasonMemberFailed,
			wantMessage: `member "b" (rank 1) failed with First: First message`,
		},
		{
			name:         "an own failure seen with the deadline, while another member never reported",
			members:      []podGroupMemberObservation{admitted("a"), failedOnly("b", "SourcePodGone")},
			pastDeadline: true,
			wantReason:   snapshotv1alpha1.PodGroupReasonDeadlineExceeded,
			wantMessage: `the deadline of 600 seconds passed with 2 of 2 members not checkpointed; ` +
				`member "b" (rank 1) failed with SourcePodGone: SourcePodGone message`,
		},
		{
			name:         "an own failure seen with the deadline, when every member had reported",
			members:      []podGroupMemberObservation{failedOnly("a", "Refused"), failedOnly("b", "SourcePodGone")},
			pastDeadline: true,
			wantReason:   snapshotv1alpha1.PodGroupReasonRefused,
			wantMessage:  `member "b" (rank 1) failed with SourcePodGone: SourcePodGone message`,
		},
		{
			name:    "a deleted PodSnapshot in a committed group, at once",
			members: []podGroupMemberObservation{{podSnapshotDeleted: true}, started("b")},
			previous: snapshotv1alpha1.PodGroupSnapshotStatus{Members: []snapshotv1alpha1.PodGroupSnapshotMemberStatus{
				checkpointMemberStatus("a", 0, snapshotv1alpha1.CheckpointPhaseCheckpointing),
			}},
			wantReason: snapshotv1alpha1.PodGroupReasonMemberFailed,
			wantMessage: `member "a" (rank 0) failed with PodSnapshotDeleted: ` +
				`PodSnapshot "group.a" was deleted before the member was checkpointed`,
		},
		{
			name:    "a deleted PodSnapshot and own failures, none started, at once",
			members: []podGroupMemberObservation{{podSnapshotDeleted: true}, failedOnly("b", "Refused")},
			previous: snapshotv1alpha1.PodGroupSnapshotStatus{Members: []snapshotv1alpha1.PodGroupSnapshotMemberStatus{
				checkpointMemberStatus("a", 0, snapshotv1alpha1.CheckpointPhaseAdmitted),
			}},
			wantReason: snapshotv1alpha1.PodGroupReasonMemberFailed,
			wantMessage: `member "a" (rank 0) failed with PodSnapshotDeleted: ` +
				`PodSnapshot "group.a" was deleted before the member was checkpointed`,
		},
		{
			name:         "the first cause is never rewritten",
			members:      []podGroupMemberObservation{started("a", "CoordinatorLost"), started("b")},
			pastDeadline: true,
			deleting:     true,
			previous: snapshotv1alpha1.PodGroupSnapshotStatus{Conditions: []metav1.Condition{{
				Type: snapshotv1alpha1.PodGroupConditionFailed, Status: metav1.ConditionTrue,
				Reason: snapshotv1alpha1.PodGroupReasonMemberFailed, Message: "the first cause",
				LastTransitionTime: metav1.NewTime(checkpointTestTime().Add(-time.Hour)),
			}}},
			wantReason:  snapshotv1alpha1.PodGroupReasonMemberFailed,
			wantMessage: "the first cause",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			members := tc.members
			if len(members) == 0 {
				members = make([]podGroupMemberObservation, 3)
			}
			observed := checkpointObservation(members...)
			observed.deleting = tc.deleting
			if tc.pastDeadline {
				observed.deadline = checkpointTestTime()
			}
			ids := []string{"a", "b", "c"}[:len(members)]

			got := deriveCheckpointAtForTest(checkpointSpec(ids...), observed, tc.previous, checkpointTestTime(), tc.admission)

			failed := requirePodGroupCondition(t, got.Conditions, snapshotv1alpha1.PodGroupConditionFailed)
			assert.Equal(t, metav1.ConditionTrue, failed.Status)
			assert.Equal(t, tc.wantReason, failed.Reason)
			assert.Equal(t, tc.wantMessage, failed.Message)
			if previous := meta.FindStatusCondition(tc.previous.Conditions, snapshotv1alpha1.PodGroupConditionFailed); previous != nil {
				assert.Equal(t, previous.LastTransitionTime, failed.LastTransitionTime)
			}
			assert.Nil(t, meta.FindStatusCondition(got.Conditions, snapshotv1alpha1.PodGroupConditionReady))
		})
	}
}

func TestDerivePodGroupSnapshotDeadlineEndsOnlyUnfinishedMembers(t *testing.T) {
	spec := checkpointSpec("a", "b", "c")
	observed := checkpointObservation(checkpointedMember("a"), startedCheckpointMember("b"), admittedCheckpointMember("c"))
	observed.deadline = checkpointTestTime()
	got := deriveCheckpointForTest(spec, observed, snapshotv1alpha1.PodGroupSnapshotStatus{})
	failed := requirePodGroupCondition(t, got.Conditions, snapshotv1alpha1.PodGroupConditionFailed)
	assert.Equal(t, metav1.ConditionTrue, failed.Status)
	assert.Equal(t, snapshotv1alpha1.PodGroupReasonDeadlineExceeded, failed.Reason)
	assert.Equal(t, "the deadline of 600 seconds passed with 2 of 3 members not checkpointed", failed.Message)
	assert.Nil(t, meta.FindStatusCondition(got.Conditions, snapshotv1alpha1.PodGroupConditionReady))
	assert.Equal(t, checkpointMemberStatus("a", 0, snapshotv1alpha1.CheckpointPhaseCheckpointed), got.Members[0])
	for _, m := range got.Members[1:] {
		assert.Equal(t, snapshotv1alpha1.CheckpointPhaseFailed, m.Phase, m.ID)
		assert.Equal(t, snapshotv1alpha1.PodGroupReasonDeadlineExceeded, m.Reason, m.ID)
	}
	assert.NotNil(t, got.Members[1].StartedAt, "startedAt survives the deadline")
	observed.members[1].podSnapshot = memberSnapshotReport("b", checkpointFailedReport("CriuDumpFailed"))
	assert.Equal(t, got, deriveCheckpointForTest(spec, observed, got), "a late failure changes neither the members nor the group")
}

func TestDerivePodGroupSnapshotDeadlineKeepsFirstCause(t *testing.T) {
	spec := checkpointSpec("a", "b")
	observed := checkpointObservation(startedCheckpointMember("a", "CriuDumpFailed"), startedCheckpointMember("b"))
	before := deriveCheckpointForTest(spec, observed, snapshotv1alpha1.PodGroupSnapshotStatus{})
	require.Equal(t, snapshotv1alpha1.CheckpointPhaseCheckpointing, before.Members[1].Phase,
		"a peer's failure does not fail a running member")
	observed.deadline = checkpointTestTime()
	want := requirePodGroupCondition(t, before.Conditions, snapshotv1alpha1.PodGroupConditionFailed)
	assert.Equal(t, metav1.ConditionTrue, want.Status)
	assert.Equal(t, snapshotv1alpha1.PodGroupReasonMemberFailed, want.Reason)
	assert.Equal(t, `member "a" (rank 0) failed with CriuDumpFailed: CriuDumpFailed message`, want.Message)
	firstReadAtDeadline := deriveCheckpointForTest(spec, observed, snapshotv1alpha1.PodGroupSnapshotStatus{})
	assert.Equal(t, want, requirePodGroupCondition(t, firstReadAtDeadline.Conditions, snapshotv1alpha1.PodGroupConditionFailed))
	assert.Nil(t, meta.FindStatusCondition(firstReadAtDeadline.Conditions, snapshotv1alpha1.PodGroupConditionReady))
	after := deriveCheckpointForTest(spec, observed, before)
	assert.Equal(t, snapshotv1alpha1.CheckpointPhaseFailed, after.Members[1].Phase)
	assert.Equal(t, snapshotv1alpha1.PodGroupReasonDeadlineExceeded, after.Members[1].Reason)
	assert.Equal(t, want, requirePodGroupCondition(t, after.Conditions, snapshotv1alpha1.PodGroupConditionFailed))
}

func TestDerivePodGroupSnapshotNoFailure(t *testing.T) {
	for _, tc := range []struct {
		name           string
		members        []podGroupMemberObservation
		deleting       bool
		phases         [2]snapshotv1alpha1.CheckpointPhase
		admittedReason string
	}{
		{
			name:           "members still running",
			members:        []podGroupMemberObservation{admittedCheckpointMember("a"), {}},
			phases:         [2]snapshotv1alpha1.CheckpointPhase{snapshotv1alpha1.CheckpointPhaseAdmitted, snapshotv1alpha1.CheckpointPhasePending},
			admittedReason: snapshotv1alpha1.PodGroupReasonAdmitting,
		},
		{
			name:           "deleted with member work, before any starts",
			members:        []podGroupMemberObservation{admittedCheckpointMember("a"), admittedCheckpointMember("b")},
			deleting:       true,
			phases:         [2]snapshotv1alpha1.CheckpointPhase{snapshotv1alpha1.CheckpointPhaseAdmitted, snapshotv1alpha1.CheckpointPhaseAdmitted},
			admittedReason: snapshotv1alpha1.PodGroupReasonAdmitting,
		},
		{
			name:           "deleted after a member failed, while another never reported",
			members:        []podGroupMemberObservation{failedCheckpointMember("a", "SourcePodGone"), admittedCheckpointMember("b")},
			deleting:       true,
			phases:         [2]snapshotv1alpha1.CheckpointPhase{snapshotv1alpha1.CheckpointPhaseFailed, snapshotv1alpha1.CheckpointPhaseAdmitted},
			admittedReason: snapshotv1alpha1.PodGroupReasonAdmitting,
		},
		{
			name:           "deleted after a member started",
			members:        []podGroupMemberObservation{startedCheckpointMember("a"), admittedCheckpointMember("b")},
			deleting:       true,
			phases:         [2]snapshotv1alpha1.CheckpointPhase{snapshotv1alpha1.CheckpointPhaseCheckpointing, snapshotv1alpha1.CheckpointPhaseAdmitted},
			admittedReason: snapshotv1alpha1.PodGroupReasonCommitted,
		},
		{
			name:           "a member failed on its own before another started",
			members:        []podGroupMemberObservation{failedCheckpointMember("a", "SourcePodGone"), admittedCheckpointMember("b")},
			phases:         [2]snapshotv1alpha1.CheckpointPhase{snapshotv1alpha1.CheckpointPhaseFailed, snapshotv1alpha1.CheckpointPhaseAdmitted},
			admittedReason: snapshotv1alpha1.PodGroupReasonAdmitting,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			observed := checkpointObservation(tc.members...)
			observed.deleting = tc.deleting
			got := deriveCheckpointForTest(checkpointSpec("a", "b"), observed, snapshotv1alpha1.PodGroupSnapshotStatus{})
			require.Len(t, got.Members, len(tc.phases))
			for i, want := range tc.phases {
				assert.Equal(t, want, got.Members[i].Phase)
			}
			admitted := requirePodGroupCondition(t, got.Conditions, snapshotv1alpha1.PodGroupConditionAdmitted)
			assert.Equal(t, tc.admittedReason, admitted.Reason)
			assert.Nil(t, meta.FindStatusCondition(got.Conditions, snapshotv1alpha1.PodGroupConditionFailed))
			assert.Nil(t, meta.FindStatusCondition(got.Conditions, snapshotv1alpha1.PodGroupConditionReady))
		})
	}
}

// TestDerivePodGroupSnapshotRefusedIsCertain covers the race where a member
// fails before any member is seen to start: the group waits for every member
// to be final before it records Refused, so a peer's late Started makes it
// MemberFailed instead.
func TestDerivePodGroupSnapshotRefusedIsCertain(t *testing.T) {
	spec := checkpointSpec("a", "b")
	first := deriveCheckpointForTest(spec, checkpointObservation(admittedCheckpointMember("a"), failedCheckpointMember("b", "SourcePodGone")),
		snapshotv1alpha1.PodGroupSnapshotStatus{})
	require.Equal(t, snapshotv1alpha1.CheckpointPhaseFailed, first.Members[1].Phase)
	require.Nil(t, meta.FindStatusCondition(first.Conditions, snapshotv1alpha1.PodGroupConditionFailed),
		"not Refused while member a may still start")
	admitted := requirePodGroupCondition(t, first.Conditions, snapshotv1alpha1.PodGroupConditionAdmitted)
	assert.Equal(t, snapshotv1alpha1.PodGroupReasonAdmitting, admitted.Reason)

	t.Run("a peer's Started arrives: MemberFailed", func(t *testing.T) {
		got := deriveCheckpointForTest(spec, checkpointObservation(startedCheckpointMember("a"), failedCheckpointMember("b", "SourcePodGone")), first)
		failed := requirePodGroupCondition(t, got.Conditions, snapshotv1alpha1.PodGroupConditionFailed)
		assert.Equal(t, snapshotv1alpha1.PodGroupReasonMemberFailed, failed.Reason)
		assert.Equal(t, `member "b" (rank 1) failed with SourcePodGone: SourcePodGone message`, failed.Message)
		assert.True(t, meta.IsStatusConditionTrue(got.Conditions, snapshotv1alpha1.PodGroupConditionAdmitted))
	})

	t.Run("the peer then reports the session's Refused: Refused, naming b", func(t *testing.T) {
		got := deriveCheckpointForTest(spec, checkpointObservation(failedCheckpointMember("a", "Refused"), failedCheckpointMember("b", "SourcePodGone")), first)
		failed := requirePodGroupCondition(t, got.Conditions, snapshotv1alpha1.PodGroupConditionFailed)
		assert.Equal(t, snapshotv1alpha1.PodGroupReasonRefused, failed.Reason)
		assert.Equal(t, `member "b" (rank 1) failed with SourcePodGone: SourcePodGone message`, failed.Message)
	})
}

func TestDerivePodGroupSnapshotReady(t *testing.T) {
	spec := checkpointSpec("a", "b")
	ready := deriveCheckpointForTest(spec, checkpointObservation(checkpointedMember("a"), checkpointedMember("b")), snapshotv1alpha1.PodGroupSnapshotStatus{})
	cond := requirePodGroupCondition(t, ready.Conditions, snapshotv1alpha1.PodGroupConditionReady)
	assert.Equal(t, metav1.ConditionTrue, cond.Status)
	assert.Equal(t, "Checkpointed", cond.Reason)
	assert.Equal(t, "all 2 members are checkpointed", cond.Message)
	assert.Nil(t, meta.FindStatusCondition(ready.Conditions, snapshotv1alpha1.PodGroupConditionFailed))

	t.Run("not failed by a deadline that passes after it", func(t *testing.T) {
		observed := checkpointObservation(checkpointedMember("a"), checkpointedMember("b"))
		observed.deadline = checkpointTestTime()
		got := deriveCheckpointForTest(spec, observed, ready)
		assert.Equal(t, ready, got)
	})

	t.Run("readiness follows bound content after the PodSnapshot is gone", func(t *testing.T) {
		observed := checkpointObservation(checkpointedMember("a"), podGroupMemberObservation{content: memberContentReport("b", checkpointReadyReport())})
		assert.Equal(t, ready, deriveCheckpointForTest(spec, observed, ready))
	})

	for _, tc := range []struct {
		name    string
		member  podGroupMemberObservation
		message string
	}{
		{
			"the content is gone",
			podGroupMemberObservation{podSnapshot: memberSnapshotReport("b", checkpointReadyReport())},
			`member "b" (rank 1) cannot be restored: its PodSnapshotContent is gone`,
		},
		{
			"the content is not Ready",
			podGroupMemberObservation{podSnapshot: memberSnapshotReport("b", checkpointReadyReport()), content: memberContentReport("b", checkpointStartedReport())},
			`member "b" (rank 1) cannot be restored: PodSnapshotContent "content-b" is not Ready`,
		},
	} {
		t.Run("withdrawn when "+tc.name, func(t *testing.T) {
			got := deriveCheckpointForTest(spec, checkpointObservation(checkpointedMember("a"), tc.member), ready)

			cond := requirePodGroupCondition(t, got.Conditions, snapshotv1alpha1.PodGroupConditionReady)
			assert.Equal(t, metav1.ConditionFalse, cond.Status)
			assert.Equal(t, snapshotv1alpha1.PodGroupReasonArtifactUnavailable, cond.Reason)
			assert.Equal(t, tc.message, cond.Message)
			assert.Equal(t, snapshotv1alpha1.CheckpointPhaseCheckpointed, got.Members[1].Phase, "never recaptured")
			assert.Nil(t, meta.FindStatusCondition(got.Conditions, snapshotv1alpha1.PodGroupConditionFailed))
		})
	}
}

func TestDerivePodGroupSnapshotIsStable(t *testing.T) {
	spec := checkpointSpec("a", "b")
	observed := checkpointObservation(checkpointedMember("a"), podGroupMemberObservation{podSnapshot: memberSnapshotReport("b"), content: memberContentReport("b", checkpointStartedReport())})
	first := deriveCheckpointForTest(spec, observed, snapshotv1alpha1.PodGroupSnapshotStatus{})
	second := deriveCheckpointAtForTest(spec, observed, first, checkpointTestTime().Add(time.Minute), podGroupAdmission{})
	assert.Equal(t, first, second, "deriving again from the same objects changes nothing, timestamps included")
}

func TestDerivePodGroupSnapshotCapsMessages(t *testing.T) {
	// One byte, then two-byte characters, so every cut splits a character.
	long := "x" + strings.Repeat("é", maxConditionMessageLength)

	t.Run("a member's own failure", func(t *testing.T) {
		snap := memberSnapshotReport("a", metav1.Condition{
			Type: snapshotv1alpha1.PodSnapshotConditionFailed, Status: metav1.ConditionTrue, Reason: "Long", Message: long,
		})
		observed := checkpointObservation(podGroupMemberObservation{podSnapshot: snap})
		got := deriveCheckpointForTest(checkpointSpec("a"), observed, snapshotv1alpha1.PodGroupSnapshotStatus{})

		assert.Equal(t, long[:maxMemberMessageLength-1], got.Members[0].Message)
		failed := requirePodGroupCondition(t, got.Conditions, snapshotv1alpha1.PodGroupConditionFailed)
		assert.Equal(t, `member "a" (rank 0) failed with Long: `+got.Members[0].Message, failed.Message)
	})

	t.Run("a group-wide cause", func(t *testing.T) {
		observed := checkpointObservation(podGroupMemberObservation{}, podGroupMemberObservation{})
		got := deriveCheckpointAtForTest(checkpointSpec("a", "b"), observed, snapshotv1alpha1.PodGroupSnapshotStatus{}, checkpointTestTime(), podGroupRefusal(long))

		requirePodGroupCondition(t, got.Conditions, snapshotv1alpha1.PodGroupConditionFailed)
		for _, cond := range got.Conditions {
			assert.Equal(t, long[:maxConditionMessageLength-1], cond.Message, cond.Type)
		}
		for _, m := range got.Members {
			assert.Equal(t, podGroupRefusedMemberMessage, m.Message, m.ID)
		}
	})
}

func TestPodGroupSnapshotReleasable(t *testing.T) {
	failed := metav1.Condition{Type: snapshotv1alpha1.PodGroupConditionFailed, Status: metav1.ConditionTrue, Reason: "MemberFailed"}
	ready := metav1.Condition{Type: snapshotv1alpha1.PodGroupConditionReady, Status: metav1.ConditionTrue, Reason: "Checkpointed"}
	withdrawn := metav1.Condition{Type: snapshotv1alpha1.PodGroupConditionReady, Status: metav1.ConditionFalse,
		Reason: snapshotv1alpha1.PodGroupReasonArtifactUnavailable}
	for _, tc := range []struct {
		name       string
		conditions []metav1.Condition
		phases     []snapshotv1alpha1.CheckpointPhase
		want       bool
	}{
		{"empty member list", []metav1.Condition{failed}, nil, false},
		{"final members without conditions", nil, []snapshotv1alpha1.CheckpointPhase{"Checkpointed", "Checkpointed"}, true},
		{"running", nil, []snapshotv1alpha1.CheckpointPhase{"Checkpointing", "Admitted"}, false},
		{"cancelled", []metav1.Condition{failed}, []snapshotv1alpha1.CheckpointPhase{"Failed", "Failed"}, true},
		{"failed while a member still dumps", []metav1.Condition{failed}, []snapshotv1alpha1.CheckpointPhase{"Failed", "Checkpointing"}, false},
		{"failed while a member has not reported", []metav1.Condition{failed}, []snapshotv1alpha1.CheckpointPhase{"Failed", "Admitted"}, false},
		{"ready", []metav1.Condition{ready}, []snapshotv1alpha1.CheckpointPhase{"Checkpointed", "Checkpointed"}, true},
		{"ready withdrawn", []metav1.Condition{withdrawn}, []snapshotv1alpha1.CheckpointPhase{"Checkpointed", "Checkpointed"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			status := &snapshotv1alpha1.PodGroupSnapshotStatus{Conditions: tc.conditions}
			for _, phase := range tc.phases {
				status.Members = append(status.Members, snapshotv1alpha1.PodGroupSnapshotMemberStatus{Phase: phase})
			}
			assert.Equal(t, tc.want, podGroupSnapshotReleasable(podGroupSnapshotObservation{}, status))
		})
	}
}

// TestPodGroupSnapshotReleasableWaitsForRestores checks that every restore
// must finish, including one whose group failed before all its members ended.
func TestPodGroupSnapshotReleasableWaitsForRestores(t *testing.T) {
	ready := snapshotv1alpha1.PodGroupSnapshotStatus{
		Conditions: []metav1.Condition{groupTestCondition(snapshotv1alpha1.PodGroupConditionReady, "Checkpointed")},
		Members:    []snapshotv1alpha1.PodGroupSnapshotMemberStatus{{Phase: snapshotv1alpha1.CheckpointPhaseCheckpointed}},
	}
	restore := func(conditionType string, phases ...snapshotv1alpha1.RestorePhase) snapshotv1alpha1.PodGroupRestore {
		r := snapshotv1alpha1.PodGroupRestore{}
		if conditionType != "" {
			r.Status.Conditions = []metav1.Condition{groupTestCondition(conditionType, "Outcome")}
		}
		for _, phase := range phases {
			r.Status.Members = append(r.Status.Members, snapshotv1alpha1.PodGroupRestoreMemberStatus{Phase: phase})
		}
		return r
	}

	const (
		pending   = snapshotv1alpha1.RestorePhasePending
		admitted  = snapshotv1alpha1.RestorePhaseAdmitted
		restoring = snapshotv1alpha1.RestorePhaseRestoring
		released  = snapshotv1alpha1.RestorePhaseReleased
		failed    = snapshotv1alpha1.RestorePhaseFailed
	)
	finished := restore(snapshotv1alpha1.PodGroupConditionReady, released)
	for _, tc := range []struct {
		name     string
		restores []snapshotv1alpha1.PodGroupRestore
		want     bool
	}{
		{"no restores", nil, true},
		{"finished restores", []snapshotv1alpha1.PodGroupRestore{finished, restore(snapshotv1alpha1.PodGroupConditionFailed, failed)}, true},
		{"failed before formation", []snapshotv1alpha1.PodGroupRestore{restore(snapshotv1alpha1.PodGroupConditionFailed)}, true},
		{"forming", []snapshotv1alpha1.PodGroupRestore{finished, restore("")}, false},
		{"formed", []snapshotv1alpha1.PodGroupRestore{restore("", pending)}, false},
		{"pinned", []snapshotv1alpha1.PodGroupRestore{restore("", admitted)}, false},
		{"restoring", []snapshotv1alpha1.PodGroupRestore{restore("", restoring)}, false},
		{"failed with work", []snapshotv1alpha1.PodGroupRestore{restore(snapshotv1alpha1.PodGroupConditionFailed, failed, restoring)}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, podGroupSnapshotReleasable(podGroupSnapshotObservation{restores: tc.restores}, &ready))
		})
	}
}

func TestPodGroupSnapshotTransitions(t *testing.T) {
	cond := func(condType string, status metav1.ConditionStatus, reason string) metav1.Condition {
		return metav1.Condition{Type: condType, Status: status, Reason: reason, Message: reason + " message"}
	}
	admitting := cond(snapshotv1alpha1.PodGroupConditionAdmitted, metav1.ConditionFalse, "Admitting")
	committed := cond(snapshotv1alpha1.PodGroupConditionAdmitted, metav1.ConditionTrue, "Committed")
	ready := cond(snapshotv1alpha1.PodGroupConditionReady, metav1.ConditionTrue, "Checkpointed")
	withdrawn := cond(snapshotv1alpha1.PodGroupConditionReady, metav1.ConditionFalse, "ArtifactUnavailable")
	failed := cond(snapshotv1alpha1.PodGroupConditionFailed, metav1.ConditionTrue, "MemberFailed")

	for _, tc := range []struct {
		name           string
		previous, next []metav1.Condition
		want           []podGroupEvent
	}{
		{"nothing changes", []metav1.Condition{committed}, []metav1.Condition{committed}, nil},
		{"waiting changes nothing", nil, []metav1.Condition{admitting}, nil},
		{"admitted", []metav1.Condition{admitting}, []metav1.Condition{committed},
			[]podGroupEvent{{corev1.EventTypeNormal, "Committed", "Committed message"}}},
		{"ready", []metav1.Condition{committed}, []metav1.Condition{committed, ready},
			[]podGroupEvent{{corev1.EventTypeNormal, "Checkpointed", "Checkpointed message"}}},
		{"failed", []metav1.Condition{committed}, []metav1.Condition{committed, failed},
			[]podGroupEvent{{corev1.EventTypeWarning, "MemberFailed", "MemberFailed message"}}},
		{"ready withdrawn", []metav1.Condition{committed, ready}, []metav1.Condition{committed, withdrawn},
			[]podGroupEvent{{corev1.EventTypeWarning, "ArtifactUnavailable", "ArtifactUnavailable message"}}},
		{"never ready is not withdrawn", []metav1.Condition{committed}, []metav1.Condition{committed, withdrawn}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, podGroupTransitions(tc.previous, tc.next))
		})
	}
}

func TestCheckpointReadyWithdrawalCapsMessage(t *testing.T) {
	ids := make([]string, 256)
	for i := range ids {
		ids[i] = fmt.Sprintf("%s%03d", strings.Repeat("a", 60), i)
	}
	fixture := newCheckpointFixture(checkpointRequest(ids...), withCheckpointBinding)
	fixture.group.Status.Conditions = []metav1.Condition{groupTestCondition(snapshotv1alpha1.PodGroupConditionReady, "Checkpointed")}
	fixture.content.Status.Conditions = slices.Clone(fixture.group.Status.Conditions)
	observed := checkpointObservation(make([]podGroupMemberObservation, len(ids))...)
	observed.groupContent = fixture.content
	for rank, id := range ids {
		observed.members[rank].contentConfirmed = true
		fixture.group.Status.Members[rank].Phase = snapshotv1alpha1.CheckpointPhaseCheckpointed
		fixture.content.Status.Members = append(fixture.content.Status.Members, snapshotv1alpha1.PodGroupSnapshotContentMemberStatus{
			ID: id, Content: snapshotv1alpha1.ObjectIdentity{Name: "content-" + id, UID: types.UID(id)},
		})
	}

	t.Log("Withdraw Ready with a diagnostic that fits both status schemas")
	contentStatus, ready := derivePodGroupSnapshotContentStatus(observed, fixture.group.Status, checkpointTestTime())
	require.NotNil(t, contentStatus)
	status := derivePodGroupSnapshotStatus(&fixture.group.Spec, observed, contentStatus, ready, fixture.group.Status, podGroupAdmission{}, checkpointTestTime())
	contentReady := requirePodGroupCondition(t, contentStatus.Conditions, snapshotv1alpha1.PodGroupConditionReady)
	groupReady := requirePodGroupCondition(t, status.Conditions, snapshotv1alpha1.PodGroupConditionReady)
	for _, ready := range []*metav1.Condition{contentReady, groupReady} {
		assert.Equal(t, metav1.ConditionFalse, ready.Status)
		assert.Equal(t, snapshotv1alpha1.PodGroupReasonArtifactUnavailable, ready.Reason)
		assert.Len(t, ready.Message, maxConditionMessageLength)
		assert.Contains(t, ready.Message, ids[0])
	}
}
