// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// admit decides whether the operator may create the group's member work,
// reading through reader. Every refusal is checked before any wait, so a
// group that can never pass is refused at once rather than after its agents
// are ready:
//
//  1. the spec checks the CRD cannot make (podGroupSnapshotSpecRefusal);
//  2. no PodSnapshot holds a member's name, except this group's own, or one an
//     earlier PodGroupSnapshot of the same name left, which admission waits
//     for garbage collection to remove;
//  3. every source Pod exists, matches any named UID, and has neither finished
//     nor begun to be deleted (sourcePodEnded);
//  4. every source Pod is scheduled, or admission waits;
//  5. the agent on every member's node is ready for groups, or admission waits.
//
// A PodSnapshot this group controls at a member's name is member work that the
// cache may not show yet. Step 2 runs before the source Pods are read, and when
// it finds one, admission stops without refusing the group. Once the binding
// is visible, observation checks its source against the recorded Pod. A group
// whose immutable spec fails the first checks was refused before creating
// member work.
func (r *PodGroupSnapshotReconciler) admit(
	ctx context.Context, reader client.Reader, group *snapshotv1alpha1.PodGroupSnapshot,
	observed *podGroupSnapshotObservation,
) (podGroupAdmission, error) {
	if refusal := podGroupSnapshotSpecRefusal(group); refusal != nil {
		return *refusal, nil
	}

	var leftovers []string
	var collision *podGroupAdmission
	for rank := range group.Spec.Members {
		member := &group.Spec.Members[rank]
		snap := &snapshotv1alpha1.PodSnapshot{}
		name := podGroupMemberPodSnapshotName(group, member)
		switch err := reader.Get(ctx, client.ObjectKey{Namespace: group.Namespace, Name: name}, snap); {
		case apierrors.IsNotFound(err):
		case err != nil:
			return podGroupAdmission{}, fmt.Errorf("get PodSnapshot %q of member %q: %w", name, member.ID, err)
		case metav1.IsControlledBy(snap, group):
			return podGroupAdmission{}, nil
		case isPreviousIncarnationPodSnapshot(group, snap):
			owner := metav1.GetControllerOf(snap)
			leftovers = append(leftovers, fmt.Sprintf("member %q: PodSnapshot %q of an earlier PodGroupSnapshot %q (uid %q) is being deleted",
				member.ID, name, owner.Name, owner.UID))
		case collision == nil:
			collision = ptr.To(podGroupRefusal(fmt.Sprintf("member %q: PodSnapshot %q already exists and does not belong to this PodGroupSnapshot",
				member.ID, name)))
		}
	}
	if collision != nil {
		return *collision, nil
	}

	var unscheduled []string
	nodes := make(map[string]struct{}, len(group.Spec.Members))
	for i := range group.Spec.Members {
		member := &group.Spec.Members[i]
		ref := member.Source.PodRef
		pod := &corev1.Pod{}
		if err := reader.Get(ctx, client.ObjectKey{Namespace: group.Namespace, Name: ref.Name}, pod); err != nil {
			if apierrors.IsNotFound(err) {
				return podGroupRefusal(fmt.Sprintf("member %q: source Pod %q not found", member.ID, ref.Name)), nil
			}
			return podGroupAdmission{}, fmt.Errorf("get source Pod %q of member %q: %w", ref.Name, member.ID, err)
		}
		err := validateSourcePod(ref, pod)
		ended := sourcePodEnded(pod)
		switch {
		case errors.Is(err, errPodSnapshotStalePodRef):
			return podGroupRefusal(fmt.Sprintf("member %q: %v", member.ID, err)), nil
		case ended != nil:
			return podGroupRefusal(fmt.Sprintf("member %q: %v", member.ID, ended)), nil
		case errors.Is(err, errPodSnapshotPodUnscheduled):
			unscheduled = append(unscheduled, fmt.Sprintf("member %q: source Pod %q is not scheduled to a node yet", member.ID, ref.Name))
		case err != nil:
			return podGroupAdmission{}, fmt.Errorf("validate source Pod of member %q: %w", member.ID, err)
		default:
			observed.members[i].sourcePod = &snapshotv1alpha1.PodGroupMemberSourcePod{
				ObjectIdentity: snapshotv1alpha1.ObjectIdentity{Name: pod.Name, UID: pod.UID},
				NodeName:       pod.Spec.NodeName,
			}
			nodes[pod.Spec.NodeName] = struct{}{}
		}
	}

	if len(leftovers) > 0 {
		return podGroupAdmission{podGroupAdmissionWaiting, snapshotv1alpha1.PodGroupReasonPreviousGroupCleanup, strings.Join(leftovers, "; ")}, nil
	}
	if len(unscheduled) > 0 {
		return podGroupAdmission{podGroupAdmissionWaiting, snapshotv1alpha1.PodGroupReasonSourcePodUnscheduled, strings.Join(unscheduled, "; ")}, nil
	}
	wait, err := waitForPodGroupAgents(ctx, reader, r.AgentNamespace, r.AgentSelector, nodes)
	if err != nil {
		return podGroupAdmission{}, err
	}
	if wait != nil {
		return *wait, nil
	}
	return podGroupAdmission{state: podGroupAdmissionPassed}, nil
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
