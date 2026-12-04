// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"io/fs"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ktypes "k8s.io/apimachinery/pkg/types"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"

	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/agent/internal/targetstatus"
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
// orphaned claims. It returns the live Pod for a released destination and
// reports whether cleanup needs retrying.
func (w *NodeController) endGroupDestination(ctx context.Context, log logr.Logger, pod *corev1.Pod, restore *snapshotv1alpha1.PodGroupRestore,
	member *restoreMember, claim ktypes.UID, reason, message string,
) (*corev1.Pod, bool) {
	live, err := w.readClaimedGroupPod(ctx, pod, claim)
	if err != nil {
		log.Error(err, "Cannot confirm the Pod's restore claim; checking again")
		return nil, true
	}
	if live == nil {
		return nil, false
	}
	if isRestoreSucceeded(live) {
		return live, false
	}

	outcome := failedOutcome(nil, live, reason, errors.New(message))
	if held := w.pendingRestoreOutcome(live); held != nil && held.panicPod != nil {
		saved := *held
		saved.groupReason = reason
		outcome = &saved
	}
	outcome.skipDestinationCleanup = true
	destination := groupDestinationToEnd(live, restore)
	if destination == "" {
		outcome.message += "; cannot identify a single restore destination"
		return nil, w.finishGroupRestore(ctx, log, live, outcome) != nil
	}
	replaced := func(live *corev1.Pod, err error) (*corev1.Pod, bool) {
		if outcome.panicPod != nil {
			return nil, w.finishGroupRestore(ctx, log, live, outcome) != nil
		}
		if isRestoreTerminal(live) {
			return nil, w.handleTerminalRestorePod(ctx, live)
		}
		return nil, w.finishGroupRestore(ctx, log, live, replacedContainerOutcome(member, live, err)) != nil
	}
	pin := pinnedContainer(member)
	pinned := pinnedContainerID(member)
	containerID := w.groupDestinationContainerID(live, destination)
	if err := w.checkGroupDestination(live, pin, containerID); err != nil {
		return replaced(live, err)
	}
	terminated := groupDestinationExited(live, destination, pinned)
	op := &restoreOperation{controller: w, pod: live, destination: destination, containerID: containerID, log: log}
	var pid int
	if terminated {
		// The container ID can still locate the host Pod's control volume
		// even after its process has exited.
		for _, status := range live.Status.ContainerStatuses {
			if status.Name == destination {
				op.containerID = snapshotruntime.StripCRIScheme(status.ContainerID)
				break
			}
		}
	} else {
		pid, err = op.resolveRestorePID(ctx)
		if err != nil {
			log.Error(err, "Cannot resolve the restore destination; checking again")
		}
	}
	var podUID string
	var released bool
	if pid != 0 {
		released, err = w.groupDestinationReleased(pid, claim)
		if errors.Is(err, fs.ErrNotExist) && w.pinnedContainerExited(ctx, pinned) {
			terminated = true
			pid = 0
		}
	}
	if pid == 0 {
		podUID = op.hostPodUID(ctx)
		released, err = w.groupDestinationReleasedOnHost(podUID, destination, claim)
		if errors.Is(err, fs.ErrNotExist) && !terminated {
			terminated = w.pinnedContainerExited(ctx, pinned)
		}
	}
	if err := w.checkGroupDestination(live, pin, containerID); err != nil {
		return replaced(live, err)
	}
	if pid == 0 && terminated && errors.Is(err, fs.ErrNotExist) {
		outcome.message += "; " + groupControlVolumeMissing
		return nil, w.finishGroupRestore(ctx, log, live, outcome) != nil
	}
	if err != nil {
		log.Error(err, "Cannot tell whether the restore destination was released; checking again")
		return nil, true
	}
	if released {
		return live, false
	}

	// Runtime and control-volume reads can take time. Confirm the claim
	// again before changing the destination or its status.
	live, err = w.readClaimedGroupPod(ctx, live, claim)
	if err != nil {
		log.Error(err, "Cannot confirm the Pod's restore claim; checking again")
		return nil, true
	}
	if live == nil {
		return nil, false
	}
	if isRestoreSucceeded(live) {
		return live, false
	}
	currentID := w.groupDestinationContainerID(live, destination)
	if err := w.checkGroupDestination(live, pin, currentID); err != nil {
		return replaced(live, err)
	}
	if currentID != containerID {
		return nil, true
	}
	if !terminated && !groupDestinationExited(live, destination, pinned) {
		if pid == 0 {
			// A proxy can see the marker, but cleanup waits for exit.
			op.markRestoreFailedOnHost(podUID)
			return nil, true
		}
		if err := op.endRestoreDestination(pid); err != nil {
			log.Error(err, "Cannot end the restore destination; checking again")
			return nil, true
		}
	}
	return nil, w.finishGroupRestore(ctx, log, live, outcome) != nil
}

// checkGroupDestination rejects a replacement reported by kubelet or NRI,
// or selected by the caller. The caller has already verified the Pod and its
// claim with readClaimedGroupPod.
func (w *NodeController) checkGroupDestination(pod *corev1.Pod, pin *snapshotv1alpha1.PodGroupRestoreContainerStatus, containerID string) error {
	if pin == nil {
		return nil
	}
	if err := targetstatus.CheckContainer(pod, pin); err != nil {
		return err
	}
	pinned := snapshotruntime.StripCRIScheme(pin.ContainerID)
	if _, err := w.nriContainerForPin(pod, pin.Name, pinned); err != nil {
		return err
	}
	if containerID != "" && containerID != pinned {
		return fmt.Errorf("destination %q has ID %s, expected %s: %w", pin.Name, containerID, pin.ContainerID, targetstatus.ErrContainerChanged)
	}
	return nil
}

// readClaimedGroupPod verifies that the same Pod on this node still
// carries the claim that authorizes cleanup.
func (w *NodeController) readClaimedGroupPod(ctx context.Context, pod *corev1.Pod, claim ktypes.UID) (*corev1.Pod, error) {
	live, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(ctx, pod.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if live.UID != pod.UID || live.Spec.NodeName != w.config.NodeName ||
		live.Annotations[podcontract.RestoreGroupUIDAnnotation] != string(claim) {
		return nil, nil
	}
	return live, nil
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

// groupDestinationContainerID uses the kubelet's running container ID, or
// the NRI start notification while kubelet has yet to publish it.
func (w *NodeController) groupDestinationContainerID(pod *corev1.Pod, destination string) string {
	if id := restoreContainerIDFromStatus(pod, destination); id != "" {
		return id
	}
	if started, ok := w.startedRestoreContainers.Load(restoreContainerKey(pod.UID, destination)); ok {
		return started.(string)
	}
	return ""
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

const groupControlVolumeMissing = "cannot determine whether the restore destination was released because its control volume is gone"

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

func (w *NodeController) pinnedContainerExited(ctx context.Context, id string) bool {
	if id == "" {
		return false
	}
	state, err := w.runtime.ContainerState(ctx, id)
	return err == nil && state == runtimeapi.ContainerState_CONTAINER_EXITED
}

func (w *NodeController) groupDestinationReleased(pid int, claim ktypes.UID) (bool, error) {
	data, err := w.readControlSentinelFn(pid, podcontract.RestoreCompleteFile)
	return releasedByAttempt(data, err, claim)
}

func (w *NodeController) groupDestinationReleasedOnHost(podUID, destination string, claim ktypes.UID) (bool, error) {
	data, err := w.readPodControlSentinelFn(podUID, destination, podcontract.RestoreCompleteFile)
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
