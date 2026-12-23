// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// admitCheckpoint uses the member names already read. A source
// refusal or a first binding requires the current source identities.
func (r *PodGroupSnapshotReconciler) admitCheckpoint(
	ctx context.Context, group *snapshotv1alpha1.PodGroupSnapshot, observed podGroupSnapshotObservation,
	recordAtName *snapshotv1alpha1.PodGroupSnapshotContent, now time.Time,
) (podGroupAdmission, []*snapshotv1alpha1.PodGroupMemberSourcePod, error) {
	if observed.deleting || !now.Before(observed.deadline) ||
		meta.IsStatusConditionTrue(group.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed) {
		return podGroupAdmission{}, nil, nil
	}
	if group.Status.BoundGroupContentRef != nil {
		for rank, member := range observed.members {
			if member.occupied != nil && member.podSnapshot == nil && !member.podSnapshotDeleted {
				return podGroupAdmission{podGroupAdmissionWaiting, snapshotv1alpha1.ReasonPodSnapshotNameConflict,
					fmt.Sprintf("member %q: PodSnapshot %q holds its name", group.Spec.Members[rank].ID, member.occupied.Name)}, nil, nil
			}
		}
		// A bound group is waiting for its members' progress reports.
		return podGroupAdmission{}, nil, nil
	}

	// Existing member work makes this a progress reconcile, including when the
	// binding or the owned member's full identity is still reaching the cache.
	if slices.ContainsFunc(group.Status.Members, func(member snapshotv1alpha1.PodGroupSnapshotMemberStatus) bool {
		return member.PodSnapshot != nil
	}) || slices.ContainsFunc(observed.members, func(member podGroupMemberObservation) bool {
		return member.occupied != nil && metav1.IsControlledBy(member.occupied, group)
	}) {
		return podGroupAdmission{}, nil, nil
	}
	if refusal := podGroupSnapshotSpecRefusal(group); refusal != nil {
		return *refusal, nil, nil
	}
	if recordAtName != nil && observed.groupContent == nil {
		refusal, err := confirmCheckpointRecordConflict(ctx, r.NonCacheReadClient, group)
		return refusal, nil, err
	}

	var leftovers []string
	for rank, member := range observed.members {
		snap := member.occupied
		if snap == nil {
			continue
		}
		member := &group.Spec.Members[rank]
		if conflict := checkpointMemberNameConflict(group, member.ID, snap); conflict.state == podGroupAdmissionWaiting {
			leftovers = append(leftovers, conflict.message)
			continue
		}
		current, err := readCheckpointMemberSnapshot(ctx, r.NonCacheReadClient, group, member)
		return checkpointMemberNameConflict(group, member.ID, current), nil, err
	}

	// Resolve refusal before ordinary scheduling and agent waits.
	admission, sources, err := resolveCheckpointSources(ctx, r.Client, group)
	var liveSources []*snapshotv1alpha1.PodGroupMemberSourcePod
	if err == nil && admission.state == podGroupAdmissionRefused {
		admission, liveSources, err = confirmCheckpointSources(ctx, r.NonCacheReadClient, group)
	}
	if err != nil || admission.state == podGroupAdmissionRefused {
		return admission, nil, err
	}
	if len(leftovers) > 0 {
		return podGroupAdmission{podGroupAdmissionWaiting, snapshotv1alpha1.PodGroupReasonPreviousGroupCleanup, strings.Join(leftovers, "; ")}, nil, nil
	}
	if admission.state == podGroupAdmissionWaiting {
		return admission, nil, nil
	}
	if liveSources == nil {
		if wait, err := r.resolveCheckpointAgents(ctx, r.Client, sources); err != nil || wait.state == podGroupAdmissionWaiting {
			return wait, nil, err
		}
		admission, liveSources, err = confirmCheckpointSources(ctx, r.NonCacheReadClient, group)
		if err != nil || admission.state != podGroupAdmissionPassed {
			return admission, nil, err
		}
	}
	if names, err := confirmCheckpointMemberNames(ctx, r.NonCacheReadClient, group); err != nil || names.state != podGroupAdmissionPassed {
		return names, nil, err
	}
	if wait, err := r.resolveCheckpointAgents(ctx, r.NonCacheReadClient, liveSources); err != nil || wait.state == podGroupAdmissionWaiting {
		return wait, nil, err
	}
	if overlap, err := r.checkCheckpointSourceOwnership(ctx, group, liveSources); err != nil || overlap.state != podGroupAdmissionPassed {
		return overlap, nil, err
	}
	return admission, liveSources, nil
}

// checkCheckpointSourceOwnership reads current bindings before admission.
// A single worker keeps this check and the binding write serialized. The live
// list can see a previous binding before that write reaches the cache.
func (r *PodGroupSnapshotReconciler) checkCheckpointSourceOwnership(
	ctx context.Context, group *snapshotv1alpha1.PodGroupSnapshot, sources []*snapshotv1alpha1.PodGroupMemberSourcePod,
) (podGroupAdmission, error) {
	var candidates snapshotv1alpha1.PodGroupSnapshotList
	if err := r.NonCacheReadClient.List(ctx, &candidates, client.InNamespace(group.Namespace)); err != nil {
		return podGroupAdmission{}, fmt.Errorf("list PodGroupSnapshots that can hold a source Pod: %w", err)
	}

	byUID := make(map[types.UID]int, len(sources))
	for i, source := range sources {
		byUID[source.UID] = i
	}
	for i := range candidates.Items {
		other := &candidates.Items[i]
		if other.UID == group.UID || other.Status.BoundGroupContentRef == nil ||
			meta.IsStatusConditionTrue(other.Status.Conditions, snapshotv1alpha1.PodGroupConditionReady) ||
			meta.IsStatusConditionTrue(other.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed) {
			continue
		}
		for _, member := range other.Status.Members {
			if member.SourcePod == nil {
				continue
			}
			if i, found := byUID[member.SourcePod.UID]; found {
				return podGroupRefusal(fmt.Sprintf("member %q: source Pod %q is held by unfinished PodGroupSnapshot %q",
					group.Spec.Members[i].ID, sources[i].Name, other.Name)), nil
			}
		}
	}
	return podGroupAdmission{state: podGroupAdmissionPassed}, nil
}

// confirmCheckpointRecordConflict confirms a cached foreign occupant before refusal.
func confirmCheckpointRecordConflict(ctx context.Context, reader client.Reader, group *snapshotv1alpha1.PodGroupSnapshot) (podGroupAdmission, error) {
	record, err := resolveGroupContentName(ctx, reader, group)
	if err != nil || record == nil || groupContentIsOurs(group, record) {
		return podGroupAdmission{}, err
	}
	return podGroupRefusal(fmt.Sprintf("PodGroupSnapshotContent %q already exists with different members", record.Name)), nil
}

// confirmCheckpointMemberNames checks every expected child before the first binding.
func confirmCheckpointMemberNames(ctx context.Context, reader client.Reader, group *snapshotv1alpha1.PodGroupSnapshot) (podGroupAdmission, error) {
	var leftovers []string
	for i := range group.Spec.Members {
		member := &group.Spec.Members[i]
		snap, err := readCheckpointMemberSnapshot(ctx, reader, group, member)
		if err != nil || (snap != nil && metav1.IsControlledBy(snap, group)) {
			return podGroupAdmission{}, err
		}
		conflict := checkpointMemberNameConflict(group, member.ID, snap)
		switch conflict.state {
		case podGroupAdmissionRefused:
			return conflict, nil
		case podGroupAdmissionWaiting:
			leftovers = append(leftovers, conflict.message)
		}
	}
	if len(leftovers) != 0 {
		return podGroupAdmission{podGroupAdmissionWaiting, snapshotv1alpha1.PodGroupReasonPreviousGroupCleanup, strings.Join(leftovers, "; ")}, nil
	}
	return podGroupAdmission{state: podGroupAdmissionPassed}, nil
}

func checkpointMemberNameConflict(group *snapshotv1alpha1.PodGroupSnapshot, id string, snap *snapshotv1alpha1.PodSnapshot) podGroupAdmission {
	if snap == nil || metav1.IsControlledBy(snap, group) {
		return podGroupAdmission{}
	}
	if isPreviousIncarnationPodSnapshot(group, snap) {
		owner := metav1.GetControllerOf(snap)
		return podGroupAdmission{podGroupAdmissionWaiting, snapshotv1alpha1.PodGroupReasonPreviousGroupCleanup,
			fmt.Sprintf("member %q: PodSnapshot %q of an earlier PodGroupSnapshot %q (uid %q) is being deleted", id, snap.Name, owner.Name, owner.UID)}
	}
	return podGroupRefusal(fmt.Sprintf("member %q: PodSnapshot %q already exists and does not belong to this PodGroupSnapshot", id, snap.Name))
}

// confirmCheckpointSources reads the Pods before recording a refusal or source pins.
func confirmCheckpointSources(ctx context.Context, reader client.Reader, group *snapshotv1alpha1.PodGroupSnapshot) (podGroupAdmission, []*snapshotv1alpha1.PodGroupMemberSourcePod, error) {
	return resolveCheckpointSources(ctx, reader, group)
}

// resolveCheckpointSources reads the source identity and scheduling state.
func resolveCheckpointSources(ctx context.Context, reader client.Reader, group *snapshotv1alpha1.PodGroupSnapshot) (podGroupAdmission, []*snapshotv1alpha1.PodGroupMemberSourcePod, error) {
	sources := make([]*snapshotv1alpha1.PodGroupMemberSourcePod, len(group.Spec.Members))
	var unscheduled []string
	for i, member := range group.Spec.Members {
		ref := *member.Source.PodRef
		var pod corev1.Pod
		if err := reader.Get(ctx, client.ObjectKey{Namespace: group.Namespace, Name: ref.Name}, &pod); err != nil {
			if apierrors.IsNotFound(err) {
				return podGroupRefusal(fmt.Sprintf("member %q: source Pod %q not found", member.ID, ref.Name)), nil, nil
			}
			return podGroupAdmission{}, nil, fmt.Errorf("get source Pod %q of member %q: %w", ref.Name, member.ID, err)
		}
		err := validateSourcePod(ref, &pod)
		ended := sourcePodEnded(&pod)
		switch {
		case errors.Is(err, errPodSnapshotStalePodRef):
			return podGroupRefusal(fmt.Sprintf("member %q: %v", member.ID, err)), nil, nil
		case ended != nil:
			return podGroupRefusal(fmt.Sprintf("member %q: %v", member.ID, ended)), nil, nil
		case errors.Is(err, errPodSnapshotPodUnscheduled):
			unscheduled = append(unscheduled, fmt.Sprintf("member %q: source Pod %q is not scheduled to a node yet", member.ID, ref.Name))
		case err != nil:
			return podGroupAdmission{}, nil, fmt.Errorf("validate source Pod of member %q: %w", member.ID, err)
		default:
			sources[i] = &snapshotv1alpha1.PodGroupMemberSourcePod{
				ObjectIdentity: snapshotv1alpha1.ObjectIdentity{Name: pod.Name, UID: pod.UID}, NodeName: pod.Spec.NodeName,
			}
		}
	}
	if len(unscheduled) != 0 {
		return podGroupAdmission{podGroupAdmissionWaiting, snapshotv1alpha1.PodGroupReasonSourcePodUnscheduled, strings.Join(unscheduled, "; ")}, nil, nil
	}
	return podGroupAdmission{state: podGroupAdmissionPassed}, sources, nil
}

func (r *PodGroupSnapshotReconciler) resolveCheckpointAgents(ctx context.Context, reader client.Reader, sources []*snapshotv1alpha1.PodGroupMemberSourcePod) (podGroupAdmission, error) {
	nodes := make(map[string]struct{}, len(sources))
	for _, source := range sources {
		nodes[source.NodeName] = struct{}{}
	}
	wait, err := waitForPodGroupAgents(ctx, reader, r.AgentNamespace, r.AgentSelector, nodes)
	if wait == nil {
		return podGroupAdmission{}, err
	}
	return *wait, err
}

// sourcePodEnded returns why pod can never be checkpointed: it has finished,
// Succeeded or Failed, or it is being deleted. It returns nil for a Pod that
// may still run. Admission alone makes this check, before any member work
// exists. The PodSnapshot controller does not: a content it created before its
// source Pod ended may still hold the checkpoint.
func sourcePodEnded(pod *corev1.Pod) error {
	switch {
	case pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed:
		return fmt.Errorf("source Pod %q is %s", pod.Name, pod.Status.Phase)
	case pod.DeletionTimestamp != nil:
		return fmt.Errorf("source Pod %q is being deleted", pod.Name)
	}
	return nil
}

// podGroupSnapshotSpecRefusal makes the spec checks that the CRD cannot, and
// returns the first refusal, or nil:
//
//   - members name distinct source Pods: a CEL rule comparing 256 Pod names
//     exceeds the API server's cost budget;
//   - the group's labels and annotations are valid on each member's PodSnapshot.
func podGroupSnapshotSpecRefusal(group *snapshotv1alpha1.PodGroupSnapshot) *podGroupAdmission {
	members := group.Spec.Members
	sources := make(map[string]string, len(members))
	for _, member := range members {
		name := member.Source.PodRef.Name
		if first, found := sources[name]; found {
			return ptr.To(podGroupRefusal(fmt.Sprintf("members %q and %q name the same source Pod %q", first, member.ID, name)))
		}
		sources[name] = member.ID
	}
	path := field.NewPath("spec", "podSnapshotMetadata")
	if err := validateTemplateMetadata(group.Spec.PodSnapshotMetadata, path); err != nil {
		return &podGroupAdmission{
			state: podGroupAdmissionRefused, reason: snapshotv1alpha1.ReasonInvalidSpec, message: err.Error(),
		}
	}
	return nil
}

// isPreviousIncarnationPodSnapshot reports whether snap is controlled by an
// earlier PodGroupSnapshot with the group's name: one that was deleted, since
// its name is now this group's, and whose PodSnapshots garbage collection is
// removing.
func isPreviousIncarnationPodSnapshot(group *snapshotv1alpha1.PodGroupSnapshot, snap *snapshotv1alpha1.PodSnapshot) bool {
	owner := metav1.GetControllerOf(snap)
	return owner != nil && isPodGroupSnapshotOwner(owner) && owner.Name == group.Name && owner.UID != group.UID
}
