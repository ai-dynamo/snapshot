// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ktypes "k8s.io/apimachinery/pkg/types"

	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

func groupDestinationEndReason(restore *snapshotv1alpha1.PodGroupRestore, member *restoreMember, claim ktypes.UID) (reason, message string, ended bool) {
	if restore == nil {
		return snapshotv1alpha1.PodGroupReasonCancelled, fmt.Sprintf("PodGroupRestore %s no longer exists", claim), true
	}
	if failed := meta.FindStatusCondition(restore.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed); failed != nil && failed.Status == metav1.ConditionTrue {
		return failed.Reason, fmt.Sprintf("PodGroupRestore %s failed: %s", restore.Name, failed.Message), true
	}
	if restore.DeletionTimestamp != nil {
		return snapshotv1alpha1.PodGroupReasonCancelled, fmt.Sprintf("PodGroupRestore %s is being deleted", restore.Name), true
	}
	if restore.Status.FormedTime != nil && member == nil {
		return snapshotv1alpha1.PodGroupReasonDuplicateMember, fmt.Sprintf("PodGroupRestore %s formed without this Pod", restore.Name), true
	}
	return "", "", false
}

// groupDestinationToEnd uses the mapping saved before claim. An orphaned
// attempt has no mapping to read, so it needs one uniquely shaped container.
func groupDestinationToEnd(pod *corev1.Pod, restore *snapshotv1alpha1.PodGroupRestore) (string, bool) {
	if restore != nil {
		for _, recorded := range restore.Status.Pods {
			if recorded.UID == pod.UID && recorded.Name == pod.Name && len(recorded.ContainerMappings) == 1 {
				return recorded.ContainerMappings[0].Destination, true
			}
		}
		return "", false
	}
	var destination string
	for _, container := range pod.Spec.Containers {
		mapping := podcontract.ContainerMapping{Source: container.Name, Destination: container.Name}
		if podcontract.ValidateGroupTarget(pod, mapping) == nil {
			if destination != "" {
				return "", false
			}
			destination = container.Name
		}
	}
	return destination, destination != ""
}

// groupDestinationTerminated accepts a terminal Pod or a destination that
// kubelet will not restart. An old terminated status can lag a restart.
func groupDestinationTerminated(pod *corev1.Pod, destination string) bool {
	if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
		return true
	}
	if pod.Spec.RestartPolicy != corev1.RestartPolicyNever {
		return false
	}
	for _, container := range pod.Spec.Containers {
		if container.Name == destination && (len(container.RestartPolicyRules) != 0 ||
			(container.RestartPolicy != nil && *container.RestartPolicy != corev1.ContainerRestartPolicyNever)) {
			return false
		}
	}
	status := containerStatus(pod, destination)
	return status != nil && status.State.Terminated != nil
}

// groupDestinationExited recognizes a reported exit. Before pinning, a
// proxy that reports the restore is spent has already stopped waiting.
func groupDestinationExited(pod *corev1.Pod, destination, pinned string) bool {
	if groupDestinationTerminated(pod, destination) {
		return true
	}
	status := containerStatus(pod, destination)
	if status == nil {
		return false
	}
	if pinned == "" {
		last := status.LastTerminationState.Terminated
		return last != nil && last.ExitCode == podcontract.RestoreNotRepeatableExitCode
	}
	return status.State.Terminated != nil && snapshotruntime.StripCRIScheme(status.ContainerID) == pinned
}
