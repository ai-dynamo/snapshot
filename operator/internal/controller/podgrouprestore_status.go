// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"fmt"
	"strings"

	"k8s.io/apimachinery/pkg/api/meta"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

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
