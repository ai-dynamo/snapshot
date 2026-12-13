// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"fmt"

	"github.com/go-logr/logr"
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

// endRestartedDestination ends a destination container that started after the
// Pod's group restore ended. Nothing restores it again, and the group startup
// gate does not expire, so its restore proxy would wait forever. With
// restore-failed in its RestoreSentinelDirPath, the proxy exits with code 112.
// The restored container is left alone: restore-complete is written there
// before the Pod's restore ends.
func (f destinationFactory) endRestartedDestination(ctx context.Context, pod *corev1.Pod) error {
	if pod.DeletionTimestamp != nil || !isRestorePodActive(pod) {
		return nil
	}
	name, found := groupDestinationToEnd(pod, nil)
	if !found {
		return nil
	}
	status := containerStatus(pod, name)
	if status == nil || status.State.Running == nil || status.ContainerID == "" {
		return nil
	}
	id := snapshotruntime.StripCRIScheme(status.ContainerID)
	hostPID, _, err := f.runtime.ResolveContainer(ctx, id)
	if err != nil {
		if f.containerGone(ctx, id) {
			return nil
		}
		return fmt.Errorf("resolve restore container %q: %w", id, err)
	}
	for _, result := range []string{podcontract.RestoreCompleteFile, podcontract.RestoreFailedFile} {
		exists, err := f.restoreSentinelExists(hostPID, result)
		if err != nil {
			return fmt.Errorf("check %s in restore container %q: %w", result, id, err)
		}
		if exists {
			return nil
		}
	}
	logr.FromContextOrDiscard(ctx).Info("Ending a destination container that started after its group restore ended", "container", name)
	if err := f.writeRestoreSentinel(hostPID, podcontract.RestoreFailedFile, restoreFailedSentinelContents); err != nil {
		return fmt.Errorf("write %s in restore container %q: %w", podcontract.RestoreFailedFile, id, err)
	}
	return nil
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
