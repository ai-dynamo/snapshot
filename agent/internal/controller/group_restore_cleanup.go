// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ktypes "k8s.io/apimachinery/pkg/types"

	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

func groupDestinationEndReason(restore *snapshotv1alpha1.PodGroupRestore, member *restoreMember, claim ktypes.UID) (reason, message string) {
	if restore == nil {
		return snapshotv1alpha1.PodGroupReasonCancelled, fmt.Sprintf("PodGroupRestore %s no longer exists", claim)
	}
	if failed := meta.FindStatusCondition(restore.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed); failed != nil && failed.Status == metav1.ConditionTrue {
		return failed.Reason, fmt.Sprintf("PodGroupRestore %s failed: %s", restore.Name, failed.Message)
	}
	if restore.Status.FormedTime != nil && member == nil {
		return snapshotv1alpha1.PodGroupReasonDuplicateMember, fmt.Sprintf("PodGroupRestore %s formed without this Pod", restore.Name)
	}
	return "", ""
}

// endGroupDestination serves failed attempts, formed attempts' extra Pods and
// orphaned claims. It reports whether a released destination can continue
// post-restore work and whether cleanup needs retrying.
func (w *NodeController) endGroupDestination(ctx context.Context, log logr.Logger, pod *corev1.Pod, restore *snapshotv1alpha1.PodGroupRestore, claim ktypes.UID, reason, message string) (released, retry bool) {
	live, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(ctx, pod.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return false, false
	}
	if err != nil {
		log.Error(err, "Cannot confirm the Pod's restore claim; checking again")
		return false, true
	}
	// The claim and UID authorize cleanup. The declaration may have changed
	// since claim time, so even a now-invalid declaration is irrelevant here.
	if live.UID != pod.UID || live.Spec.NodeName != w.config.NodeName ||
		live.Annotations[podcontract.RestoreGroupUIDAnnotation] != string(claim) {
		return false, false
	}

	outcome := failedOutcome(nil, live, reason, errors.New(message))
	outcome.endedAttempt = claim
	destination := groupDestinationToEnd(live, restore)
	if destination == "" {
		outcome.message += "; cannot identify a single restore destination"
		return false, w.finishGroupRestore(ctx, log, live, outcome) != nil
	}
	containerID := restoreContainerIDFromStatus(live, destination)
	if containerID == "" {
		if started, ok := w.startedRestoreContainers.Load(restoreContainerKey(live.UID, destination)); ok {
			containerID = started.(string)
		}
	}
	terminated := containerID == "" && groupDestinationTerminated(live, destination)
	op := &restoreOperation{controller: w, pod: live, destination: destination, containerID: containerID, log: log}
	var pid int
	if terminated {
		// The container ID can still locate the host Pod's control volume
		// even after its process has exited.
		for _, status := range live.Status.ContainerStatuses {
			if status.Name == destination {
				op.containerID = status.ContainerID
				break
			}
		}
	} else {
		pid, err = op.resolveRestorePID(ctx)
		if err != nil {
			log.Error(err, "Cannot resolve the restore destination; checking again")
		}
	}
	if pid == 0 {
		podUID := op.hostPodUID(ctx)
		data, readErr := w.readPodControlSentinelFn(podUID, destination, podcontract.RestoreCompleteFile)
		released, readErr = releasedByAttempt(data, readErr, claim)
		if readErr != nil {
			log.Error(readErr, "Cannot check the destination's release through the host control volume")
			return false, true
		}
		if released {
			if terminated {
				return false, w.removeRestoreFinalizerWithEvent(ctx, live)
			}
			return true, false
		}
		if terminated {
			return false, w.finishGroupRestore(ctx, log, live, outcome) != nil
		}
		// A proxy can see the failure marker, but without a PID the agent
		// cannot confirm that the destination ended.
		op.markRestoreFailedOnHost(podUID)
		return false, true
	}
	released, err = w.groupDestinationReleased(pid, claim)
	if err != nil {
		log.Error(err, "Cannot tell whether the restore destination was released; checking again")
		return false, true
	}
	if released {
		return true, false
	}
	if err := op.endRestoreDestination(pid); err != nil {
		log.Error(err, "Cannot end the restore destination; checking again")
		return false, true
	}
	return false, w.finishGroupRestore(ctx, log, live, outcome) != nil
}

// groupDestinationToEnd uses the mapping saved before claim. An orphaned
// attempt has no mapping to read, so it needs one uniquely shaped container.
func groupDestinationToEnd(pod *corev1.Pod, restore *snapshotv1alpha1.PodGroupRestore) string {
	if restore != nil {
		for _, recorded := range restore.Status.Pods {
			if recorded.UID == pod.UID && recorded.Name == pod.Name && len(recorded.ContainerMappings) == 1 {
				return recorded.ContainerMappings[0].Destination
			}
		}
		return ""
	}
	var destination string
	for _, container := range pod.Spec.Containers {
		mapping := podcontract.ContainerMapping{Source: container.Name, Destination: container.Name}
		if podcontract.ValidateGroupTarget(pod, mapping) == nil {
			if destination != "" {
				return ""
			}
			destination = container.Name
		}
	}
	return destination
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
	for _, container := range pod.Status.ContainerStatuses {
		if container.Name == destination {
			return container.State.Terminated != nil
		}
	}
	return false
}

func (w *NodeController) groupDestinationReleased(pid int, claim ktypes.UID) (bool, error) {
	data, err := w.readControlSentinelFn(pid, podcontract.RestoreCompleteFile)
	return releasedByAttempt(data, err, claim)
}

func releasedByAttempt(data []byte, err error, claim ktypes.UID) (bool, error) {
	if err != nil || data == nil {
		return false, err
	}
	marker, err := podcontract.ParseRestoreComplete(data)
	if err != nil {
		return false, err
	}
	return marker.Attempt == claim, nil
}
