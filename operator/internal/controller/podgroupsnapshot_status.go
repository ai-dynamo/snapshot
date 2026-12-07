// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"fmt"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// podGroupMemberObservation is what one reconcile saw of one member.
type podGroupMemberObservation struct {
	// occupied is the object at the derived name, even when it belongs elsewhere.
	occupied *snapshotv1alpha1.PodSnapshot
	// podSnapshot is the member's PodSnapshot: the one at the member's name
	// that this group controls and whose source is the member's. Nil when
	// there is none.
	podSnapshot *snapshotv1alpha1.PodSnapshot
	// content is the member's content. An existing binding selects it by
	// name and UID. Before binding, it must point back to the PodSnapshot.
	content *snapshotv1alpha1.PodSnapshotContent
	// contentConfirmed records a successful live lookup, including absence.
	contentConfirmed bool
	// podSnapshotDeleted is true when the observation found the member's
	// pinned PodSnapshot gone, or replaced by another object, while the member
	// was unfinished. It fails the member for good, so Reconcile records it
	// only from an observation through the API server.
	podSnapshotDeleted bool
	// unconfirmed leaves the member's status as recorded when its read fails.
	unconfirmed bool
}

// podGroupSnapshotObservation is everything derivePodGroupSnapshotStatus reads
// besides the spec and the previous status.
type podGroupSnapshotObservation struct {
	// members holds one entry per spec member, in rank order.
	members      []podGroupMemberObservation
	groupContent *snapshotv1alpha1.PodGroupSnapshotContent
	// recordConfirmed distinguishes a live lookup, including absence, from the cache.
	recordConfirmed bool
	// incomplete defers group outcomes and readiness publication on read errors.
	incomplete bool
	// deleting is true once the group has a deletion timestamp.
	deleting bool
	// restores holds the attempts that reference a deleting snapshot by name and UID.
	restores []snapshotv1alpha1.PodGroupRestore
	// deadline is the group's creation time plus spec.deadlineSeconds.
	deadline time.Time
}

// podGroupReasonCheckpointed is the Ready reason for a restorable group.
const podGroupReasonCheckpointed = "Checkpointed"

// The messages of a member failed by a cause of the whole group, and the
// group's message when it is deleted before any member started.
const (
	podGroupRefusedMemberMessage   = "the PodGroupSnapshot was refused; see its Failed condition"
	podGroupDeadlineMemberMessage  = "the PodGroupSnapshot's deadline passed; see its Failed condition"
	podGroupCancelledMemberMessage = "the PodGroupSnapshot was deleted before any member started; see its Failed condition"
	podGroupCancelledMessage       = "the PodGroupSnapshot was deleted before any member started"
)

// podGroupSnapshotKind is what the shared rules say for a PodGroupSnapshot.
var podGroupSnapshotKind = podGroupKind{
	hiddenStartReason:      snapshotv1alpha1.ReasonPodSnapshotDeleted,
	done:                   "checkpointed",
	refusedMemberMessage:   podGroupRefusedMemberMessage,
	deadlineMemberMessage:  podGroupDeadlineMemberMessage,
	cancelledMemberMessage: podGroupCancelledMemberMessage,
	cancelledMessage:       podGroupCancelledMessage,
	committedMessage:       "the agents passed their admitted barrier, and the checkpoint has started",
	admittingMessage:       "creating member PodSnapshots and waiting for the agents to complete admission",
}

// derivePodGroupSnapshotStatus computes a PodGroupSnapshot's status from its
// spec, one reconcile's observations and the previous status, at time now. It
// is pure: it makes no client calls, so a restarted operator derives the same
// status from the same objects.
//
// Each member's phase comes from the first matching row:
//
//	Failed         its PodSnapshot is Failed: that condition's reason, and its
//	               message cut to maxMemberMessageLength bytes
//	Failed         its pinned PodSnapshot is gone, as the API server confirmed:
//	               PodSnapshotDeleted
//	Failed         the group was refused or passed its deadline, or was deleted
//	               before any member started and the member has no PodSnapshot,
//	               and the member is not Checkpointed: that cause's reason, with
//	               a fixed message pointing to the group's Failed condition
//	Checkpointed   its content is bound in the record and is Ready
//	Checkpointing  it has startedAt
//	Admitted       it has a PodSnapshot: pins podSnapshot
//	Pending        otherwise
//
// Checkpointed and Failed are final, and podSnapshot and startedAt
// are write-once. sourcePod is recorded with the group content binding and
// carried forward. startedAt is the lastTransitionTime of the content's
// Started condition, copied whenever it is seen, even on a member that is
// already Failed, since a member can fail before the operator ever sees it
// Checkpointing. Phases never move back, because Checkpointing and Admitted
// rest on write-once fields.
//
// The group's Failed and Admitted conditions follow the rules both kinds share
// (see podGroupAttempt.updateConditions), and Ready is the PodGroupSnapshot's
// own: once every member is Checkpointed, it follows the record's Ready
// condition. A live confirmation that the bound record is gone withdraws
// Ready. A nil ready means the member contents supplied no new readiness
// decision. The group is never recaptured.
func derivePodGroupSnapshotStatus(
	spec *snapshotv1alpha1.PodGroupSnapshotSpec,
	observed podGroupSnapshotObservation,
	contentStatus *snapshotv1alpha1.PodGroupSnapshotContentStatus,
	ready *metav1.Condition,
	previous snapshotv1alpha1.PodGroupSnapshotStatus,
	admission podGroupAdmission,
	now time.Time,
) snapshotv1alpha1.PodGroupSnapshotStatus {
	next := previous.DeepCopy()
	previousMembers := make(map[string]snapshotv1alpha1.PodGroupSnapshotMemberStatus, len(next.Members))
	for _, m := range next.Members {
		previousMembers[m.ID] = m
	}

	next.Members = make([]snapshotv1alpha1.PodGroupSnapshotMemberStatus, len(spec.Members))
	var bindings map[string]snapshotv1alpha1.ObjectIdentity
	if contentStatus != nil {
		bindings = podGroupContentBindings(contentStatus.Members)
	}
	for rank, member := range spec.Members {
		status := previousMembers[member.ID]
		status.ID = member.ID
		status.Rank = int32(rank)
		if status.Phase == "" {
			status.Phase = snapshotv1alpha1.CheckpointPhasePending
		}
		facts := observed.members[rank]
		if !facts.unconfirmed {
			deriveMemberStatus(&status, facts, bindings[member.ID])
		}
		next.Members[rank] = status
	}

	attempt := newPodGroupAttempt(&podGroupSnapshotKind, spec.DeadlineSeconds, admission,
		observed.deleting, !now.Before(observed.deadline), podGroupSnapshotMemberViews(next.Members))
	next.TotalMembers = int32(attempt.outcomes.members)
	next.CheckpointedMembers = ptr.To(int32(attempt.outcomes.members - attempt.outcomes.notDone))
	// Only a complete observation decides a group outcome or imposes its
	// cause on unfinished members. Verified reports were copied above.
	if !observed.incomplete {
		for i := range next.Members {
			if m := &next.Members[i]; !isCheckpointPhaseFinal(m.Phase) {
				if cause := attempt.memberCause(m.PodSnapshot != nil); cause != nil {
					m.Phase, m.Reason, m.Message = snapshotv1alpha1.CheckpointPhaseFailed, cause.reason, cause.message
				}
			}
		}
		attempt.updateConditions(&next.Conditions, now)
	}

	if attempt.outcomes.allDone && ready != nil {
		setPodGroupCondition(&next.Conditions, snapshotv1alpha1.PodGroupConditionReady, ready.Status,
			podGroupCause{ready.Reason, ready.Message}, now)
	}
	return *next
}

// bindPodGroupSnapshotContent records the capture's content and every source
// Pod checked by admission in one status.
func bindPodGroupSnapshotContent(
	status snapshotv1alpha1.PodGroupSnapshotStatus, record *snapshotv1alpha1.PodGroupSnapshotContent,
	sources []*snapshotv1alpha1.PodGroupMemberSourcePod,
) snapshotv1alpha1.PodGroupSnapshotStatus {
	bound := status.DeepCopy()
	bound.BoundGroupContentRef = &snapshotv1alpha1.ObjectIdentity{Name: record.Name, UID: record.UID}
	for rank := range bound.Members {
		bound.Members[rank].SourcePod = sources[rank].DeepCopy()
	}
	return *bound
}

// podGroupSnapshotMemberViews returns the shared rules' view of each member.
func podGroupSnapshotMemberViews(members []snapshotv1alpha1.PodGroupSnapshotMemberStatus) []podGroupMemberView {
	views := make([]podGroupMemberView, len(members))
	for i, m := range members {
		views[i] = podGroupMemberView{
			id:      m.ID,
			rank:    m.Rank,
			started: m.StartedAt != nil,
			hasWork: m.PodSnapshot != nil,
			done:    m.Phase == snapshotv1alpha1.CheckpointPhaseCheckpointed,
			failed:  m.Phase == snapshotv1alpha1.CheckpointPhaseFailed,
			reason:  m.Reason,
			message: m.Message,
		}
	}
	return views
}

// deriveMemberStatus fills in a member's write-once fields from what was
// observed and moves its phase by the member table. Observations that
// contradict a pinned identity are ignored.
func deriveMemberStatus(
	m *snapshotv1alpha1.PodGroupSnapshotMemberStatus,
	observed podGroupMemberObservation,
	binding snapshotv1alpha1.ObjectIdentity,
) {
	snap, content := observed.podSnapshot, observed.content
	if snap != nil && m.PodSnapshot != nil && snap.UID != m.PodSnapshot.UID {
		snap, content = nil, nil
	}

	if snap != nil && m.PodSnapshot == nil {
		m.PodSnapshot = &snapshotv1alpha1.ObjectIdentity{Name: snap.Name, UID: snap.UID}
	}
	if content != nil && m.StartedAt == nil {
		if started := meta.FindStatusCondition(content.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionStarted); started != nil &&
			started.Status == metav1.ConditionTrue {
			m.StartedAt = started.LastTransitionTime.DeepCopy()
		}
	}

	if isCheckpointPhaseFinal(m.Phase) {
		return
	}
	m.Reason, m.Message = "", ""
	switch {
	case snap != nil && snapshotv1alpha1.IsPodSnapshotFailed(snap):
		cond := meta.FindStatusCondition(snap.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed)
		m.Phase, m.Reason = snapshotv1alpha1.CheckpointPhaseFailed, cond.Reason
		m.Message = capMessage(cond.Message, maxMemberMessageLength)
	case observed.podSnapshotDeleted && m.PodSnapshot != nil:
		m.Phase, m.Reason = snapshotv1alpha1.CheckpointPhaseFailed, snapshotv1alpha1.ReasonPodSnapshotDeleted
		m.Message = fmt.Sprintf("PodSnapshot %q was deleted before the member was checkpointed", m.PodSnapshot.Name)
	case observed.contentConfirmed && content != nil && binding.UID != "" && content.UID == binding.UID &&
		content.Name == binding.Name && snapshotv1alpha1.IsPodSnapshotContentSucceeded(content):
		m.Phase = snapshotv1alpha1.CheckpointPhaseCheckpointed
	case m.StartedAt != nil:
		m.Phase = snapshotv1alpha1.CheckpointPhaseCheckpointing
	case m.PodSnapshot != nil:
		m.Phase = snapshotv1alpha1.CheckpointPhaseAdmitted
	default:
		m.Phase = snapshotv1alpha1.CheckpointPhasePending
	}
}

// podGroupContentBindings gives observation the recorded name and UID for
// each bound member.
func podGroupContentBindings(
	members []snapshotv1alpha1.PodGroupSnapshotContentMemberStatus,
) map[string]snapshotv1alpha1.ObjectIdentity {
	bindings := make(map[string]snapshotv1alpha1.ObjectIdentity, len(members))
	for _, member := range members {
		bindings[member.ID] = member.Content
	}
	return bindings
}

// derivePodGroupSnapshotContentStatus records confirmed bindings and decides
// readiness for both resources. Ready needs a complete, live artifact view.
// A confirmed loss can withdraw Ready even if another read failed.
func derivePodGroupSnapshotContentStatus(
	observed podGroupSnapshotObservation, previous snapshotv1alpha1.PodGroupSnapshotStatus, now time.Time,
) (*snapshotv1alpha1.PodGroupSnapshotContentStatus, *metav1.Condition) {
	record := observed.groupContent
	ref := previous.BoundGroupContentRef
	if ref == nil {
		return nil, nil
	}
	groupReady := meta.IsStatusConditionTrue(previous.Conditions, snapshotv1alpha1.PodGroupConditionReady)
	if record == nil || record.Name != ref.Name || record.UID != ref.UID || len(record.Spec.Members) != len(observed.members) {
		if observed.recordConfirmed || (!observed.incomplete && !groupReady) {
			return nil, &metav1.Condition{Status: metav1.ConditionFalse,
				Reason: snapshotv1alpha1.PodGroupReasonArtifactUnavailable, Message: "the PodGroupSnapshotContent is gone"}
		}
		return nil, nil
	}
	bindings, members := checkpointMemberReferences(&previous, record)
	next := record.Status.DeepCopy()
	published := checkpointRecordReady(record) || groupReady
	confirmedReady := !observed.incomplete
	var unavailable []string
	for rank, member := range record.Spec.Members {
		observation := observed.members[rank]
		if observation.unconfirmed {
			confirmedReady = false
			continue
		}
		binding := bindings[member.ID]
		bound := binding.UID != ""
		effective := observation.contentBinding(record, member.ID, members[member.ID], binding)
		if effective != binding && observation.contentConfirmed {
			binding = effective
			next.Members = append(next.Members, snapshotv1alpha1.PodGroupSnapshotContentMemberStatus{
				ID: member.ID, Content: binding,
			})
		}
		problem := checkpointArtifactProblem(binding, observation.content)
		confirmedReady = confirmedReady && observation.contentConfirmed && problem == ""
		if problem == "" || (published || observed.incomplete) && (!bound || !observation.contentConfirmed) {
			continue
		}
		unavailable = append(unavailable, fmt.Sprintf("member %q (rank %d) cannot be restored: %s", member.ID, rank, problem))
	}
	if len(unavailable) == 0 && !confirmedReady {
		return next, nil
	}
	if len(unavailable) > 0 {
		setPodGroupCondition(&next.Conditions, snapshotv1alpha1.PodGroupConditionReady, metav1.ConditionFalse,
			podGroupCause{snapshotv1alpha1.PodGroupReasonArtifactUnavailable, strings.Join(unavailable, "; ")}, now)
	} else {
		setPodGroupCondition(&next.Conditions, snapshotv1alpha1.PodGroupConditionReady, metav1.ConditionTrue,
			podGroupCause{podGroupReasonCheckpointed,
				fmt.Sprintf("all %d members are checkpointed", len(record.Spec.Members))}, now)
	}
	return next, meta.FindStatusCondition(next.Conditions, snapshotv1alpha1.PodGroupConditionReady)
}

// contentBinding returns the recorded binding or a candidate linked to the
// recorded child. A candidate still needs a live confirmation before writing.
func (o podGroupMemberObservation) contentBinding(record *snapshotv1alpha1.PodGroupSnapshotContent, id string,
	previous *snapshotv1alpha1.PodGroupSnapshotMemberStatus, binding snapshotv1alpha1.ObjectIdentity,
) snapshotv1alpha1.ObjectIdentity {
	if binding.UID == "" && o.content != nil && previous != nil &&
		matchesPodSnapshotPin(previous.PodSnapshot, o.podSnapshot) &&
		ptr.Equal(o.podSnapshot.Spec.PodGroup, groupContentMembership(record, id)) {
		return snapshotv1alpha1.ObjectIdentity{Name: o.content.Name, UID: o.content.UID}
	}
	return binding
}

func checkpointArtifactProblem(binding snapshotv1alpha1.ObjectIdentity, content *snapshotv1alpha1.PodSnapshotContent) string {
	switch {
	case binding.UID == "":
		return "its PodSnapshotContent is not bound"
	case content == nil || content.UID != binding.UID || content.Name != binding.Name:
		return "its PodSnapshotContent is gone"
	case !snapshotv1alpha1.IsPodSnapshotContentSucceeded(content):
		return fmt.Sprintf("PodSnapshotContent %q is not Ready", content.Name)
	default:
		return ""
	}
}

// isCheckpointPhaseFinal reports whether a member's phase can no longer change.
func isCheckpointPhaseFinal(phase snapshotv1alpha1.CheckpointPhase) bool {
	return phase == snapshotv1alpha1.CheckpointPhaseCheckpointed || phase == snapshotv1alpha1.CheckpointPhaseFailed
}

// podGroupSnapshotReleasable reports whether a deleting PodGroupSnapshot can
// drop its finalizer. Its checkpoint members must all be final and every
// restore must be finished before the group content and member PodSnapshots
// can be removed.
func podGroupSnapshotReleasable(observed podGroupSnapshotObservation, status *snapshotv1alpha1.PodGroupSnapshotStatus) bool {
	if len(status.Members) == 0 {
		return false
	}
	for _, m := range status.Members {
		if !isCheckpointPhaseFinal(m.Phase) {
			return false
		}
	}
	for i := range observed.restores {
		if !podGroupRestoreFinished(&observed.restores[i].Status) {
			return false
		}
	}
	return true
}
