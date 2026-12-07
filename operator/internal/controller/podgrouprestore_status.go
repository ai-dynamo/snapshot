// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"fmt"
	"regexp"
	"time"

	corev1 "k8s.io/api/core/v1"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// countFormingRestoreMembers counts distinct claimed IDs from the snapshot
// spec, which is available before the snapshot has a bound group content.
// If the snapshot disappears, keep the last observed counts.
func countFormingRestoreMembers(status *snapshotv1alpha1.PodGroupRestoreStatus, observed restorePodsObservation) {
	snapshot := observed.source.snapshot
	if snapshot == nil {
		return
	}
	claimed := make(map[string]struct{})
	for _, pod := range observed.pods {
		if pod.candidate && pod.entry.Claimed {
			claimed[pod.entry.MemberID] = struct{}{}
		}
	}
	status.TotalMembers = int32(len(snapshot.Spec.Members))
	var joined int32
	for _, member := range snapshot.Spec.Members {
		if _, ok := claimed[member.ID]; ok {
			joined++
		}
	}
	status.JoinedMembers = ptr.To(joined)
}

// maxMemberReasonLength is the CRD's limit on a member's reason.
const maxMemberReasonLength = 1024

// memberReasonPattern is the CRD's pattern for a member's reason. The CRD
// refuses a status that breaks it, so the operator copies no reason that does.
var memberReasonPattern = regexp.MustCompile(`^[A-Za-z]([A-Za-z0-9_,:]*[A-Za-z0-9_])?$`)

// isMemberReason reports whether the CRD accepts reason as a member's reason.
func isMemberReason(reason string) bool {
	return len(reason) <= maxMemberReasonLength && memberReasonPattern.MatchString(reason)
}

// podGroupRestoreReport is a member's report on its restore Pod: the
// conditions its agent writes. Each is nil when the report lacks it.
type podGroupRestoreReport struct {
	started, restored, groupFailed *corev1.PodCondition
}

// outcome classifies the agent's Restored condition.
func (report podGroupRestoreReport) outcome() podcontract.RestoreOutcome {
	if report.restored == nil {
		return podcontract.RestoreOutcomePending
	}
	return podcontract.ClassifyRestoreOutcome([]corev1.PodCondition{*report.restored})
}

// podGroupRestoreReportOf reads the three conditions written by the agent
// on the claimed Pod.
func podGroupRestoreReportOf(pod *corev1.Pod) podGroupRestoreReport {
	return podGroupRestoreReport{
		started:     findPodCondition(pod, podcontract.RestoreStartedCondition),
		restored:    findPodCondition(pod, podcontract.RestoredCondition),
		groupFailed: findPodCondition(pod, podcontract.GroupRestoreFailedCondition),
	}
}

// The messages of a member failed by a cause of the whole restore, and the
// restore's message when it is deleted before any member started.
const (
	podGroupRestoreRefusedMemberMessage   = "the PodGroupRestore was refused; see its Failed condition"
	podGroupRestoreDeadlineMemberMessage  = "the PodGroupRestore's deadline passed; see its Failed condition"
	podGroupRestoreCancelledMemberMessage = "the PodGroupRestore was deleted before any member started; see its Failed condition"
	podGroupRestoreCancelledMessage       = "the PodGroupRestore was deleted before any member started"
)

// podGroupRestoreKind is what the shared rules say for a PodGroupRestore.
var podGroupRestoreKind = podGroupKind{
	hiddenStartReason:      snapshotv1alpha1.PodGroupReasonTargetPodDeleted,
	done:                   "released",
	refusedMemberMessage:   podGroupRestoreRefusedMemberMessage,
	deadlineMemberMessage:  podGroupRestoreDeadlineMemberMessage,
	cancelledMemberMessage: podGroupRestoreCancelledMemberMessage,
	cancelledMessage:       podGroupRestoreCancelledMessage,
	committedMessage:       "the agents passed their admitted barrier, and the restore has started",
	admittingMessage:       "every member is pinned to its restore Pod; waiting for the agents to pass their admitted barrier",
}

// derivePodGroupRestoreStatus applies the shared attempt rules to the fixed
// members. Admission writes their runtime pins together in one status update.
func derivePodGroupRestoreStatus(
	restore *snapshotv1alpha1.PodGroupRestore, records []snapshotv1alpha1.PodGroupRestorePod,
	observed podGroupRestoreObservation, now time.Time,
) snapshotv1alpha1.PodGroupRestoreStatus {
	next := restore.Status.DeepCopy()
	next.Pods = records
	pastDeadline := !now.Before(observed.deadline)
	admission := observed.refusal
	if len(observed.pins) != 0 && !pastDeadline {
		admission = podGroupAdmission{state: podGroupAdmissionPassed}
		for i, pin := range observed.pins {
			member := &next.Members[i]
			member.NodeName = pin.nodeName
			member.Containers = []snapshotv1alpha1.PodGroupRestoreContainerStatus{pin.container}
			member.TargetPodIP = pin.podIP
		}
	}
	for i := range next.Members {
		derivePodGroupRestoreMemberStatus(&next.Members[i], observed.members[i])
	}

	attempt := newPodGroupAttempt(&podGroupRestoreKind, restore.Spec.DeadlineSeconds, admission,
		!restore.DeletionTimestamp.IsZero(), pastDeadline, podGroupRestoreMemberViews(next.Members))
	next.TotalMembers = int32(attempt.outcomes.members)
	next.JoinedMembers = ptr.To(next.TotalMembers)
	next.ReleasedMembers = ptr.To(int32(attempt.outcomes.members - attempt.outcomes.notDone))
	for i := range next.Members {
		member := &next.Members[i]
		if isRestorePhaseFinal(member.Phase) {
			continue
		}
		if cause := attempt.memberCause(restoreMemberPinned(member)); cause != nil {
			member.Phase, member.Reason, member.Message = snapshotv1alpha1.RestorePhaseFailed, cause.reason, cause.message
		}
	}
	attempt.updateConditions(&next.Conditions, now)
	if attempt.outcomes.allDone && !meta.IsStatusConditionTrue(next.Conditions, snapshotv1alpha1.PodGroupConditionFailed) {
		setPodGroupCondition(&next.Conditions, snapshotv1alpha1.PodGroupConditionReady, metav1.ConditionTrue,
			podGroupCause{string(snapshotv1alpha1.RestorePhaseReleased),
				fmt.Sprintf("all %d members are released", len(next.Members))}, now)
	}
	return *next
}

// derivePodGroupRestoreMemberStatus fills in a member's startedAt from its
// report and moves its phase by the member table.
func derivePodGroupRestoreMemberStatus(m *snapshotv1alpha1.PodGroupRestoreMemberStatus, observed podGroupRestoreMemberObservation) {
	report := observed.report
	if started := report.started; started != nil && started.Status == corev1.ConditionTrue && m.StartedAt == nil {
		m.StartedAt = started.LastTransitionTime.DeepCopy()
	}

	if isRestorePhaseFinal(m.Phase) {
		return
	}
	m.Reason, m.Message = "", ""
	restored := report.restored
	outcome := report.outcome()

	switch {
	case outcome == podcontract.RestoreOutcomeFailed || outcome == podcontract.RestoreOutcomePartiallySucceeded:
		cause := restored
		if group := report.groupFailed; outcome == podcontract.RestoreOutcomeFailed && group != nil && group.Status == corev1.ConditionTrue {
			cause = group
		}
		m.Phase, m.Reason, m.Message = snapshotv1alpha1.RestorePhaseFailed, cause.Reason, cause.Message
		if !isMemberReason(cause.Reason) {
			m.Reason = restored.Reason
			if cause.Reason != "" {
				m.Message = fmt.Sprintf("agent reason %q: %s", cause.Reason, cause.Message)
			}
		}
		m.Message = capMessage(m.Message, maxMemberMessageLength)
	case observed.podDeleted:
		m.Phase, m.Reason = snapshotv1alpha1.RestorePhaseFailed, snapshotv1alpha1.PodGroupReasonTargetPodDeleted
		m.Message = fmt.Sprintf("Pod %q was lost before the member was released", m.Pod.Name)
	case outcome == podcontract.RestoreOutcomeSucceeded:
		m.Phase = snapshotv1alpha1.RestorePhaseReleased
	case m.StartedAt != nil:
		m.Phase = snapshotv1alpha1.RestorePhaseRestoring
	case restoreMemberPinned(m):
		m.Phase = snapshotv1alpha1.RestorePhaseAdmitted
	default:
		m.Phase = snapshotv1alpha1.RestorePhasePending
	}

	// A newer agent can publish a reason this operator does not yet understand.
	if outcome == podcontract.RestoreOutcomeUnknown && !observed.podDeleted {
		m.Message = capMessage(fmt.Sprintf("unrecognized restore report (%s) %s: %s", restored.Status, restored.Reason, restored.Message),
			maxMemberMessageLength)
	}
}

// findPodCondition returns the Pod's condition of type condType, or nil.
func findPodCondition(pod *corev1.Pod, condType string) *corev1.PodCondition {
	for i := range pod.Status.Conditions {
		if pod.Status.Conditions[i].Type == corev1.PodConditionType(condType) {
			return &pod.Status.Conditions[i]
		}
	}
	return nil
}

// restoreMemberPinned reports whether the member has runtime work. Formation
// writes the binding and pinning fills in the node, container ID and IP.
func restoreMemberPinned(member *snapshotv1alpha1.PodGroupRestoreMemberStatus) bool {
	return member.NodeName != "" && len(member.Containers) != 0 && member.TargetPodIP != ""
}

// restoreHasPins reports whether the attempt has passed the pinning boundary.
func restoreHasPins(status *snapshotv1alpha1.PodGroupRestoreStatus) bool {
	for i := range status.Members {
		if restoreMemberPinned(&status.Members[i]) {
			return true
		}
	}
	return false
}

// podGroupRestoreChangeIsIrreversible requires a live observation before
// pinning, recording a final phase or outcome, or releasing the finalizer.
func podGroupRestoreChangeIsIrreversible(restore *snapshotv1alpha1.PodGroupRestore, desired *snapshotv1alpha1.PodGroupRestoreStatus) bool {
	if !restoreHasPins(&restore.Status) && restoreHasPins(desired) {
		return true
	}
	return isIrreversiblePodGroupChange(
		podGroupRestoreMemberViews(restore.Status.Members), podGroupRestoreMemberViews(desired.Members),
		restore.Status.Conditions, desired.Conditions,
		!restore.DeletionTimestamp.IsZero() && podGroupRestoreFinished(desired),
	)
}

// podGroupRestoreMemberViews presents the members in the rank order saved
// at formation. Their runtime pins mark the start of member work.
func podGroupRestoreMemberViews(members []snapshotv1alpha1.PodGroupRestoreMemberStatus) []podGroupMemberView {
	views := make([]podGroupMemberView, len(members))
	for i := range members {
		member := &members[i]
		views[i] = podGroupMemberView{
			id:      member.ID,
			rank:    int32(i),
			started: member.StartedAt != nil,
			hasWork: restoreMemberPinned(member),
			done:    member.Phase == snapshotv1alpha1.RestorePhaseReleased,
			failed:  member.Phase == snapshotv1alpha1.RestorePhaseFailed,
			reason:  member.Reason,
			message: member.Message,
		}
	}
	return views
}

// isRestorePhaseFinal reports whether a member's phase can no longer change.
func isRestorePhaseFinal(phase snapshotv1alpha1.RestorePhase) bool {
	return phase == snapshotv1alpha1.RestorePhaseReleased || phase == snapshotv1alpha1.RestorePhaseFailed
}

// podGroupRestoreFinished reports a terminal outcome with every member's
// work ended. A failure can be recorded while peers still hold the finalizer.
func podGroupRestoreFinished(status *snapshotv1alpha1.PodGroupRestoreStatus) bool {
	if !meta.IsStatusConditionTrue(status.Conditions, snapshotv1alpha1.PodGroupConditionReady) &&
		!meta.IsStatusConditionTrue(status.Conditions, snapshotv1alpha1.PodGroupConditionFailed) {
		return false
	}
	for _, member := range status.Members {
		if !isRestorePhaseFinal(member.Phase) {
			return false
		}
	}
	return true
}
