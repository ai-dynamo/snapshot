// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// restoreFormationObservation adds the first formation blocker or the complete
// set of members in the group content's order to the Pod observations.
type restoreFormationObservation struct {
	restorePodsObservation
	blocker *podGroupCause
	members []restorePodObservation
}

// observeFormation checks the formation prerequisites in order. Only a group
// with a complete, scheduled membership needs a node-agent lookup.
func (r *PodGroupRestoreReconciler) observeFormation(
	ctx context.Context, restore *snapshotv1alpha1.PodGroupRestore, confirm bool, incompleteErr error,
) (restoreFormationObservation, error) {
	pods, err := r.observePods(ctx, restore, confirm)
	if incompleteErr != nil {
		pods.incompleteErr = errors.Join(incompleteErr, pods.incompleteErr)
	}
	out := restoreFormationObservation{restorePodsObservation: pods}
	if err != nil || pods.incompleteErr != nil || restore.Status.FormedTime != nil {
		return out, err
	}
	members, blocker := resolveFormationMembers(pods)
	out.blocker = blocker
	if blocker != nil || formationExpired(restore, time.Now()) {
		return out, nil
	}

	nodes := make(map[string]struct{}, len(members))
	for _, member := range members {
		node := member.pod.Spec.NodeName
		if node == "" {
			out.blocker = &podGroupCause{snapshotv1alpha1.PodGroupReasonPodNotScheduled,
				fmt.Sprintf("Pod %q for member %q is not scheduled", member.entry.Name, member.entry.MemberID)}
			return out, nil
		}
		nodes[node] = struct{}{}
	}

	var reader client.Reader = r.Client
	if confirm {
		reader = r.NonCacheReadClient
	}
	wait, err := waitForPodGroupAgents(ctx, reader, r.AgentNamespace, r.AgentSelector, nodes)
	if err != nil {
		out.incompleteErr = err
		return out, nil
	}
	if wait != nil {
		out.blocker = &podGroupCause{snapshotv1alpha1.PodGroupReasonNodeNotGroupCapable, wait.message}
		return out, nil
	}
	for _, member := range members {
		if _, blocker := restoreDestination(member); blocker != nil {
			out.blocker = blocker
			return out, nil
		}
	}
	out.members = members
	return out, nil
}

// resolveFormationMembers returns claimed, validated Pods in the content's
// member order, or the first prerequisite that keeps the group from forming.
func resolveFormationMembers(observed restorePodsObservation) ([]restorePodObservation, *podGroupCause) {
	members, blocker := claimedFormationMembers(observed)
	if !observed.limitReached {
		return members, blocker
	}
	limit := fmt.Sprintf("the attempt can record at most %d Pods", maxRestorePods)
	if blocker == nil {
		return nil, &podGroupCause{snapshotv1alpha1.PodGroupReasonMembersMissing, limit}
	}
	return nil, &podGroupCause{blocker.reason, limit + ". " + blocker.message}
}

// claimedFormationMembers checks the source, membership and Pod contract.
func claimedFormationMembers(observed restorePodsObservation) ([]restorePodObservation, *podGroupCause) {
	source := observed.source
	if source.snapshot == nil || source.content == nil ||
		!meta.IsStatusConditionTrue(source.snapshot.Status.Conditions, snapshotv1alpha1.PodGroupConditionReady) {
		return nil, &podGroupCause{snapshotv1alpha1.PodGroupReasonSnapshotNotReady, "waiting for the PodGroupSnapshot and its bound content"}
	}
	var unavailable, unknown, duplicate, invalid *podGroupCause
	firstPodByID := make(map[string]string)
	joined := make(map[string]restorePodObservation)
	for _, pod := range observed.pods {
		if !pod.candidate {
			continue
		}
		member := pod.entry.MemberID
		if !source.hasMember(member) && unknown == nil {
			unknown = &podGroupCause{snapshotv1alpha1.PodGroupReasonMemberNotCaptured,
				fmt.Sprintf("Pod %q names member %q, which was not checkpointed", pod.entry.Name, member)}
		}
		if first, exists := firstPodByID[member]; exists && duplicate == nil {
			duplicate = &podGroupCause{snapshotv1alpha1.PodGroupReasonDuplicateMember,
				fmt.Sprintf("Pods %q and %q both name member %q", first, pod.entry.Name, member)}
		}
		firstPodByID[member] = pod.entry.Name
		if pod.blocker != nil {
			switch {
			case pod.blocker.reason == snapshotv1alpha1.PodGroupReasonSnapshotNotReady:
				if unavailable == nil {
					unavailable = pod.blocker
				}
			case invalid == nil:
				invalid = pod.blocker
			}
		}
		if pod.pod != nil && pod.entry.Claimed && len(pod.entry.ContainerMappings) == 1 {
			joined[member] = pod
		}
	}
	for _, blocker := range []*podGroupCause{unavailable, unknown, duplicate, invalid} {
		if blocker != nil {
			return nil, blocker
		}
	}

	var missing []string
	members := make([]restorePodObservation, 0, len(source.content.Spec.Members))
	for _, member := range source.content.Spec.Members {
		pod, ok := joined[member.ID]
		if !ok {
			missing = append(missing, member.ID)
			continue
		}
		members = append(members, pod)
	}
	if len(missing) > 0 {
		return nil, &podGroupCause{snapshotv1alpha1.PodGroupReasonMembersMissing, "waiting for members to join: " + strings.Join(missing, ", ")}
	}
	return members, nil
}

// restoreDestination checks the primary Pod IP and returns the running
// destination. Its startup probe can still be waiting for the restore.
func restoreDestination(member restorePodObservation) (*corev1.ContainerStatus, *podGroupCause) {
	if addr, err := netip.ParseAddr(member.pod.Status.PodIP); err != nil || !addr.Is4() {
		return nil, &podGroupCause{snapshotv1alpha1.PodGroupReasonDestinationNotRunning,
			fmt.Sprintf("Pod %q for member %q needs an IPv4 primary Pod IP", member.entry.Name, member.entry.MemberID)}
	}
	destination := member.entry.ContainerMappings[0].Destination
	container := podContainerStatus(member.pod, destination)
	if container == nil || container.State.Running == nil {
		return nil, &podGroupCause{snapshotv1alpha1.PodGroupReasonDestinationNotRunning,
			fmt.Sprintf("destination container %q in Pod %q for member %q is not running", destination, member.entry.Name, member.entry.MemberID)}
	}
	return container, nil
}

// podContainerStatus returns the observed status of the named container.
func podContainerStatus(pod *corev1.Pod, name string) *corev1.ContainerStatus {
	for i := range pod.Status.ContainerStatuses {
		if pod.Status.ContainerStatuses[i].Name == name {
			return &pod.Status.ContainerStatuses[i]
		}
	}
	return nil
}

// deriveRestoreFormationStatus records the observed Pods and advances the
// formation clock or outcome. Formation writes all the fixed fields together.
func deriveRestoreFormationStatus(
	restore *snapshotv1alpha1.PodGroupRestore, observed restoreFormationObservation, now time.Time,
) snapshotv1alpha1.PodGroupRestoreStatus {
	next := restore.Status.DeepCopy()
	next.Pods = observed.podRecords(restore.Status.Pods)
	if next.FormedTime != nil {
		return *next
	}
	if observed.incompleteErr == nil {
		countFormingRestoreMembers(next, observed.restorePodsObservation)
	}

	if next.FormationStartTime == nil && slices.ContainsFunc(observed.pods, func(pod restorePodObservation) bool {
		return pod.pod != nil && pod.pod.Spec.NodeName != ""
	}) {
		start := metav1.NewTime(now.Truncate(time.Second))
		next.FormationStartTime = &start
	}
	if observed.blocker != nil {
		setPodGroupCondition(&next.Conditions, snapshotv1alpha1.PodGroupConditionFormed, metav1.ConditionFalse, *observed.blocker, now)
	}
	switch {
	case observed.source.snapshot == nil:
		setPodGroupCondition(&next.Conditions, snapshotv1alpha1.PodGroupConditionFailed, metav1.ConditionTrue,
			podGroupCause{snapshotv1alpha1.PodGroupReasonCancelled,
				fmt.Sprintf("PodGroupSnapshot %q is gone, replaced, or being deleted", restore.Spec.SnapshotRef.Name)}, now)
	case next.FormationStartTime != nil && !now.Before(formationDeadline(next.FormationStartTime, restore.Spec.FormationTimeoutSeconds)):
		setPodGroupCondition(&next.Conditions, snapshotv1alpha1.PodGroupConditionFailed, metav1.ConditionTrue,
			podGroupCause{snapshotv1alpha1.PodGroupReasonFormationTimeout,
				fmt.Sprintf("the group did not form within %d seconds", restore.Spec.FormationTimeoutSeconds)}, now)
	case len(observed.members) != 0:
		formed := metav1.NewTime(now.Truncate(time.Second))
		next.FormedTime = &formed
		content := observed.source.content
		next.GroupContentRef = &snapshotv1alpha1.ObjectIdentity{Name: content.Name, UID: content.UID}
		next.Members = make([]snapshotv1alpha1.PodGroupRestoreMemberStatus, 0, len(observed.members))
		for _, pod := range observed.members {
			next.Members = append(next.Members, snapshotv1alpha1.PodGroupRestoreMemberStatus{
				ID:                pod.entry.MemberID,
				Pod:               snapshotv1alpha1.ObjectIdentity{Name: pod.entry.Name, UID: pod.entry.UID},
				ContainerMappings: slices.Clone(pod.entry.ContainerMappings),
				Phase:             snapshotv1alpha1.RestorePhasePending,
			})
		}
		next.JoinedMembers = ptr.To(int32(len(next.Members)))
		next.ReleasedMembers = ptr.To(int32(0))
		setPodGroupCondition(&next.Conditions, snapshotv1alpha1.PodGroupConditionFormed, metav1.ConditionTrue,
			podGroupCause{snapshotv1alpha1.PodGroupReasonGroupFormed, fmt.Sprintf("all %d members have joined", len(next.Members))}, now)
	}
	return *next
}

// formationNeedsConfirmation identifies formation decisions that cannot be
// based on a stale cache.
func formationNeedsConfirmation(previous, next snapshotv1alpha1.PodGroupRestoreStatus) bool {
	return (previous.FormationStartTime == nil && next.FormationStartTime != nil) ||
		(previous.FormedTime == nil && next.FormedTime != nil) ||
		(!meta.IsStatusConditionTrue(previous.Conditions, snapshotv1alpha1.PodGroupConditionFailed) &&
			meta.IsStatusConditionTrue(next.Conditions, snapshotv1alpha1.PodGroupConditionFailed))
}

// formationDeadline is measured from the first observed scheduled Pod.
func formationDeadline(start *metav1.Time, seconds int64) time.Time {
	return start.Add(time.Duration(seconds) * time.Second)
}

// formationExpired reports whether a forming attempt has used its budget.
func formationExpired(restore *snapshotv1alpha1.PodGroupRestore, now time.Time) bool {
	start := restore.Status.FormationStartTime
	return start != nil && !now.Before(formationDeadline(start, restore.Spec.FormationTimeoutSeconds))
}

// restoreFormationRequeue wakes an unfinished forming attempt at its timeout.
// Agent readiness needs polling because agent Pods do not map to attempts.
func restoreFormationRequeue(restore *snapshotv1alpha1.PodGroupRestore, now time.Time) time.Duration {
	if !restoreAcceptsPods(restore) || restore.Status.FormedTime != nil || restore.Status.FormationStartTime == nil {
		return 0
	}
	remaining := max(time.Nanosecond, formationDeadline(restore.Status.FormationStartTime, restore.Spec.FormationTimeoutSeconds).Sub(now))
	formed := meta.FindStatusCondition(restore.Status.Conditions, snapshotv1alpha1.PodGroupConditionFormed)
	if formed != nil && formed.Reason == snapshotv1alpha1.PodGroupReasonNodeNotGroupCapable {
		return min(remaining, podGroupAdmissionRequeue)
	}
	return remaining
}
