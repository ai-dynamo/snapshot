// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"fmt"
	"net/netip"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// resolveRestoreFormation checks the selected candidates, their nodes and the
// destinations in the declared blocker order.
func (r *PodGroupRestoreReconciler) resolveRestoreFormation(
	ctx context.Context, agents client.Reader, pods restorePodsObservation,
) ([]restorePodObservation, *podGroupCause, error) {
	members, blocker := resolveFormationMembers(pods)
	if blocker != nil {
		return nil, blocker, nil
	}

	nodes := make(map[string]struct{}, len(members))
	for _, member := range members {
		node := member.pod.Spec.NodeName
		if node == "" {
			return nil, &podGroupCause{snapshotv1alpha1.PodGroupReasonPodNotScheduled,
				fmt.Sprintf("Pod %q for member %q is not scheduled", member.entry.Name, member.entry.MemberID)}, nil
		}
		nodes[node] = struct{}{}
	}
	wait, err := waitForPodGroupAgents(ctx, agents, r.AgentNamespace, r.AgentSelector, nodes)
	if err != nil {
		return nil, nil, err
	}
	if wait != nil {
		return nil, &podGroupCause{snapshotv1alpha1.PodGroupReasonNodeNotGroupCapable, wait.message}, nil
	}
	for _, member := range members {
		if _, blocker := restoreDestination(member); blocker != nil {
			return nil, blocker, nil
		}
	}
	return members, nil, nil
}

// confirmRestoreFormation confirms the fixed membership from a single live
// List. A new duplicate must block formation even when it has no saved entry.
func (r *PodGroupRestoreReconciler) confirmRestoreFormation(ctx context.Context, restore *snapshotv1alpha1.PodGroupRestore,
	snapshot *snapshotv1alpha1.PodGroupSnapshot, registered restorePodsObservation,
) (members, discovered []restorePodObservation, blocker *podGroupCause, err error) {
	ref := snapshot.Status.BoundGroupContentRef
	content := registered.source.content
	if ref == nil || content == nil || ref.Name != content.Name || ref.UID != content.UID ||
		!meta.IsStatusConditionTrue(snapshot.Status.Conditions, snapshotv1alpha1.PodGroupConditionReady) {
		return nil, nil, &podGroupCause{snapshotv1alpha1.PodGroupReasonSnapshotNotReady, "waiting for the PodGroupSnapshot and its bound content"}, nil
	}
	listed, err := listRestoreCandidates(ctx, r.NonCacheReadClient, restore)
	if err != nil {
		return nil, nil, nil, err
	}
	byUID := make(map[types.UID]snapshotv1alpha1.PodGroupRestorePod, len(registered.pods))
	for _, pod := range registered.pods {
		byUID[pod.entry.UID] = pod.entry
	}
	source := registered.source
	source.snapshot = snapshot
	live := restorePodsObservation{source: source}
	for i := range listed {
		pod := &listed[i]
		declaration, ok := restorePodDeclaration(pod, restore, source)
		if !ok {
			continue
		}
		entry, saved := byUID[pod.UID]
		if saved && entry.MemberID != declaration.MemberID {
			continue
		}
		if len(live.pods) == maxRestorePods {
			live.limitReached = true
			break
		}
		if !saved {
			entry = snapshotv1alpha1.PodGroupRestorePod{Name: pod.Name, UID: pod.UID, MemberID: declaration.MemberID}
		}
		uid, _, _ := podcontract.RestoreGroupClaimOf(pod.Annotations)
		entry.Claimed = uid == restore.UID
		item := restorePodObservation{pod: pod, entry: entry, candidate: true}
		live.pods = append(live.pods, item)
		if !saved && len(registered.pods)+len(discovered) < maxRestorePods {
			discovered = append(discovered, item)
		}
	}
	// Placement depends on the agents on the confirmed member nodes.
	members, blocker, err = r.resolveRestoreFormation(ctx, r.NonCacheReadClient, live)
	return members, discovered, blocker, err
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
		if pod.artifactMissing && unavailable == nil {
			unavailable = artifactBlocker(member)
		}
		if pod.contractErr != nil && invalid == nil {
			invalid = contractBlocker(pod.pod, pod.contractErr)
		}
		if pod.entry.Claimed && len(pod.entry.ContainerMappings) == 1 {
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
	restore *snapshotv1alpha1.PodGroupRestore, recorded []snapshotv1alpha1.PodGroupRestorePod,
	observed restorePodsObservation, members []restorePodObservation, blocker, failure *podGroupCause, now time.Time,
) snapshotv1alpha1.PodGroupRestoreStatus {
	next := restore.Status.DeepCopy()
	next.Pods = recorded
	if next.FormedTime != nil {
		return *next
	}
	if next.FormationStartTime == nil && recordedRestorePodIsScheduled(recorded, observed.pods) {
		start := metav1.NewTime(now.Truncate(time.Second))
		next.FormationStartTime = &start
	}
	if blocker != nil {
		setPodGroupCondition(&next.Conditions, snapshotv1alpha1.PodGroupConditionFormed, metav1.ConditionFalse, *blocker, now)
	}
	content := observed.source.content
	switch {
	case failure != nil:
		setPodGroupCondition(&next.Conditions, snapshotv1alpha1.PodGroupConditionFailed, metav1.ConditionTrue, *failure, now)
	case len(members) != 0 && content != nil:
		formed := metav1.NewTime(now.Truncate(time.Second))
		next.FormedTime = &formed
		next.GroupContentRef = &snapshotv1alpha1.ObjectIdentity{Name: content.Name, UID: content.UID}
		next.Members = make([]snapshotv1alpha1.PodGroupRestoreMemberStatus, 0, len(members))
		for _, pod := range members {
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
	if next.FormedTime == nil && (failure == nil || failure.reason != snapshotv1alpha1.PodGroupReasonCancelled) {
		countFormingRestoreMembers(next, observed)
	}
	return *next
}

// recordedRestorePodIsScheduled starts the clock only for a Pod that the
// operator can retain in the registry, including a pass with read errors.
func recordedRestorePodIsScheduled(records []snapshotv1alpha1.PodGroupRestorePod, observed []restorePodObservation) bool {
	uids := make(map[types.UID]struct{}, len(records))
	for _, record := range records {
		uids[record.UID] = struct{}{}
	}
	return slices.ContainsFunc(observed, func(facts restorePodObservation) bool {
		if facts.pod == nil {
			return false
		}
		_, recorded := uids[facts.pod.UID]
		return recorded && facts.pod.Spec.NodeName != ""
	})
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
func restoreFormationRequeue(restore *snapshotv1alpha1.PodGroupRestore) time.Duration {
	if !restoreAcceptsPods(restore) || restore.Status.FormedTime != nil || restore.Status.FormationStartTime == nil {
		return 0
	}
	return requeueAtPodGroupDeadline(formationDeadline(restore.Status.FormationStartTime, restore.Spec.FormationTimeoutSeconds))
}
