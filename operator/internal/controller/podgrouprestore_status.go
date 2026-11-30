// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"fmt"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// deriveRestorePodStatus records the observed Pods and the first registration
// blocker. Formation records the fixed membership in a separate update.
func deriveRestorePodStatus(
	previous snapshotv1alpha1.PodGroupRestoreStatus, observed restorePodsObservation, now time.Time,
) snapshotv1alpha1.PodGroupRestoreStatus {
	next := previous.DeepCopy()
	next.Pods = nil
	for _, pod := range observed.pods {
		next.Pods = append(next.Pods, pod.entry)
	}
	if next.FormedTime == nil {
		cause := registrationBlocker(observed)
		if observed.limitReached {
			limit := fmt.Sprintf("the attempt can record at most %d Pods", maxRestorePods)
			if cause == nil {
				cause = &podGroupCause{snapshotv1alpha1.PodGroupReasonMembersMissing, limit}
			} else {
				cause = &podGroupCause{cause.reason, limit + ". " + cause.message}
			}
		}
		if cause != nil {
			setPodGroupCondition(&next.Conditions, snapshotv1alpha1.PodGroupConditionFormed, metav1.ConditionFalse, *cause, now)
		} else {
			meta.RemoveStatusCondition(&next.Conditions, snapshotv1alpha1.PodGroupConditionFormed)
		}
	}
	return *next
}

// registrationBlocker checks snapshot readiness, membership, the Pod
// contract, and missing claims in formation order.
func registrationBlocker(observed restorePodsObservation) *podGroupCause {
	source := observed.source
	if source.snapshot == nil || source.content == nil ||
		!meta.IsStatusConditionTrue(source.snapshot.Status.Conditions, snapshotv1alpha1.PodGroupConditionReady) {
		return &podGroupCause{snapshotv1alpha1.PodGroupReasonSnapshotNotReady, "waiting for the PodGroupSnapshot and its bound content"}
	}
	var unavailable, unknown, duplicate, invalid *podGroupCause
	firstPodByID := make(map[string]string)
	joined := make(map[string]bool)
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
		if pod.entry.Claimed && len(pod.entry.ContainerMappings) != 0 {
			joined[member] = true
		}
	}
	for _, blocker := range []*podGroupCause{unavailable, unknown, duplicate, invalid} {
		if blocker != nil {
			return blocker
		}
	}

	var missing []string
	for _, member := range source.content.Spec.Members {
		if !joined[member.ID] {
			missing = append(missing, member.ID)
		}
	}
	if len(missing) > 0 {
		return &podGroupCause{snapshotv1alpha1.PodGroupReasonMembersMissing, "waiting for members to join: " + strings.Join(missing, ", ")}
	}
	return nil
}
