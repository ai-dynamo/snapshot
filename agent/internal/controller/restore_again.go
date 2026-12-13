// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/ai-dynamo/snapshot/agent/internal/lifecyclehooks"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
	"github.com/ai-dynamo/snapshot/api/podcontract"
)

// restartedDestinations lists the destinations of the Pod's ended restore that
// run a container other than the one the restore ran in. The Pod cache can lag
// the agent's own writes, so the record comes from memory, and from the Pod's
// RestoreContainerIDsAnnotation only after an agent restart. A Pod without
// the annotation was restored by an older agent and is left alone.
func (w *NodeController) restartedDestinations(pod *corev1.Pod) []string {
	record, ok := w.restoreRecord(pod)
	if !ok {
		if record, ok = podcontract.RestoreContainerIDsFromAnnotations(pod.Annotations); !ok {
			return nil
		}
		w.keepRestoreRecord(pod, record)
	}
	var restarted []string
	for destination, restoredIn := range record {
		if running := restoreContainerIDFromStatus(pod, destination); running != "" && running != restoredIn {
			restarted = append(restarted, destination)
		}
	}
	sort.Strings(restarted)
	return restarted
}

// A Pod that finished its restore has a terminal Restored condition, and its
// RestoreContainerIDsAnnotation maps each destination container name to the ID
// of the container that was restored. So if the restore is terminal and a
// destination now runs a container with a different ID, that container
// restarted after the restore, and the agent restores it again.
//
// The agent's record in memory also marks a finished restore, before the Pod
// cache shows the terminal condition. A restore in progress is never checked:
// the Pod still has the previous restore's record, and restartedDestinations
// would keep it in memory.
func (w *NodeController) containerRestarted(pod *corev1.Pod) bool {
	if !w.restoreHandled(pod) && !isRestoreTerminal(pod) {
		return false
	}
	return len(w.restartedDestinations(pod)) > 0
}

// setRestoreInProgress sets the Pod's ended restore back in progress, so the
// next run restores the restarted destinations. A restarted destination whose
// postRestore file is on a volume is ended instead, and when no other
// destination restarted, Restored says why. Until the cached Pod
// shows the restore in progress, it still shows the ended restore and its
// record, so the Pod is read from the API server and checked again there.
func (w *NodeController) setRestoreInProgress(ctx context.Context, cached *corev1.Pod) error {
	pod, err := w.clientset.CoreV1().Pods(cached.Namespace).Get(ctx, cached.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read the restore Pod: %w", err)
	}
	if pod.UID != cached.UID || pod.DeletionTimestamp != nil || !isRestorePodActive(pod) {
		return nil
	}
	if !isRestoreTerminal(pod) {
		// An earlier run set it back in progress.
		w.handledRestores.Delete(string(pod.UID))
		return nil
	}
	restarted := w.restartedDestinations(pod)
	if len(restarted) == 0 {
		return nil
	}
	record, _ := w.restoreRecord(pod)
	restarted, onVolume := w.splitNotRestoredAgain(ctx, pod, record, restarted)
	var endErr error
	for _, destination := range onVolume {
		if err := w.endContainerNotRestoredAgain(ctx, pod, destination.name, record[destination.name], destination.running, destination.reason); err != nil {
			endErr = errors.Join(endErr, err)
		}
	}
	if len(restarted) == 0 {
		return errors.Join(endErr, w.failNotRestoredAgain(ctx, pod, onVolume))
	}
	message := fmt.Sprintf("Restoring again: container(s) %s started after the restore ended", strings.Join(restarted, ", "))
	_, err = w.applyFencedRestoredCondition(ctx, pod, corev1.ConditionFalse, podcontract.RestoreReasonInProgress, message)
	switch {
	case apierrors.IsNotFound(err):
		return nil
	case isLostRestoreFence(err):
		return err
	case err != nil:
		emitPodEvent(ctx, w.clientset, w.log, pod, snapshotEventComponent, corev1.EventTypeWarning, restoreStatusUpdateFailedReason, err.Error())
		return err
	}
	w.handledRestores.Delete(string(pod.UID))
	for _, container := range restarted {
		w.finishedRestoreDestinations.Delete(restoreContainerKey(pod.UID, container))
		w.log.Info("Restoring again", "pod", fmt.Sprintf("%s/%s", pod.Namespace, pod.Name), "container", container,
			"recorded_container_id", record[container], "running_container_id", restoreContainerIDFromStatus(pod, container))
	}
	emitPodEvent(ctx, w.clientset, w.log, pod, snapshotEventComponent, corev1.EventTypeNormal, restoreRepeatedReason, message)
	return endErr
}

// destinationNotRestoredAgain is a restarted destination whose postRestore
// file is on a volume.
type destinationNotRestoredAgain struct {
	name, running, reason string
}

// notRestoredAgain reports a destination that runs a container other than
// recorded, the one its restore ran in, and whose postRestore file is on a
// volume. The volume still holds the file from that restore, and the agent
// counts an existing file as the notification, so a process restored there
// would resume while the agent still restores its GPU state. Such a
// destination is not restored again.
func notRestoredAgain(pod *corev1.Pod, file, destination, recorded, containerID string) (string, bool) {
	if file == "" || recorded == "" || recorded == snapshotruntime.StripCRIScheme(containerID) {
		return "", false
	}
	mountPath, onVolume := lifecyclehooks.VolumeMountPath(pod, destination, file)
	if !onVolume {
		return "", false
	}
	return fmt.Sprintf("not restored again: its postRestore file %s is on the volume mounted at %s, which still holds the file from the earlier restore", file, mountPath), true
}

// splitNotRestoredAgain takes the destinations that are not restored again
// out of restarted. When the snapshot cannot be read, it takes none, and the
// restore pass checks each destination again once its preflight read it.
func (w *NodeController) splitNotRestoredAgain(ctx context.Context, pod *corev1.Pod, record map[string]string, restarted []string) ([]string, []destinationNotRestoredAgain) {
	file, err := w.postRestoreFile(ctx, pod)
	if err != nil || file == "" {
		return restarted, nil
	}
	var again []string
	var onVolume []destinationNotRestoredAgain
	for _, destination := range restarted {
		running := restoreContainerIDFromStatus(pod, destination)
		if reason, skip := notRestoredAgain(pod, file, destination, record[destination], running); skip {
			onVolume = append(onVolume, destinationNotRestoredAgain{name: destination, running: running, reason: reason})
		} else {
			again = append(again, destination)
		}
	}
	return again, onVolume
}

// postRestoreFile returns the path of the snapshot's file postRestore action,
// or "" without one.
func (w *NodeController) postRestoreFile(ctx context.Context, pod *corev1.Pod) (string, error) {
	snapshot, err := w.getPodSnapshotFromPod(ctx, pod)
	if err != nil {
		return "", err
	}
	content, err := w.getPodSnapshotContentFromSnapshot(ctx, pod, snapshot)
	if err != nil {
		return "", err
	}
	source, err := singleTargetContainer(content.Spec.Source.PodRef.Containers)
	if err != nil {
		return "", err
	}
	return postRestoreFilePath(postRestoreAction(content, source)), nil
}

// forgetEarlierAttempts drops the destination's attempts when they ran in a
// container other than containerID, as those of its ended restore did. A
// restore that allows retries counts its attempts against one deadline, which
// that restore used up. The Pod's stored attempts are read in first, or the
// restore would read them back.
func (w *NodeController) forgetEarlierAttempts(pod *corev1.Pod, destination, containerID string) {
	if err := w.seedAttempts(pod); err != nil {
		return
	}
	key := restoreContainerKey(pod.UID, destination)
	value, found := w.restoreAttemptRecords.Load(key)
	if !found || value.(types.ContainerRetryStatus).ContainerID == containerID {
		return
	}
	w.restoreAttemptRecords.Delete(key)
	w.queueRetryStatus(pod)
}

// endDestinationNotRestoredAgain ends the destination's container in a
// restore pass. The result keeps the container the destination's restore ran
// in, so each later container of the destination is ended too.
func (w *NodeController) endDestinationNotRestoredAgain(ctx context.Context, pod *corev1.Pod, destination, recorded, containerID, reason string) restoreResult {
	if err := w.endContainerNotRestoredAgain(ctx, pod, destination, recorded, containerID, reason); err != nil {
		w.log.Error(err, "Failed to end a container that is not restored again",
			"pod", fmt.Sprintf("%s/%s", pod.Namespace, pod.Name), "container", destination)
	}
	return restoreResult{destination: destination, state: restoreResultFailed, reason: reason, containerID: recorded}
}

// endContainerNotRestoredAgain writes restore-failed in the container's
// RestoreSentinelDirPath, so its restore proxy exits with code 112.
func (w *NodeController) endContainerNotRestoredAgain(ctx context.Context, pod *corev1.Pod, destination, recorded, containerID, reason string) error {
	containerID = snapshotruntime.StripCRIScheme(containerID)
	hostPID, _, err := w.runtime.ResolveContainer(ctx, containerID)
	if err != nil {
		return fmt.Errorf("resolve container %q: %w", containerID, err)
	}
	ended, err := w.restoreSentinelExistsFn(hostPID, podcontract.RestoreFailedFile)
	if err != nil {
		return fmt.Errorf("check %s in container %q: %w", podcontract.RestoreFailedFile, containerID, err)
	}
	if ended {
		return nil
	}
	w.log.Info("Not restoring a container again", "pod", fmt.Sprintf("%s/%s", pod.Namespace, pod.Name), "container", destination,
		"recorded_container_id", recorded, "running_container_id", containerID, "reason", reason)
	if err := w.writeRestoreSentinelFn(hostPID, podcontract.RestoreFailedFile, restoreFailedSentinelContents); err != nil {
		return fmt.Errorf("write %s in container %q: %w", podcontract.RestoreFailedFile, containerID, err)
	}
	return nil
}

// failNotRestoredAgain sets Restored to RestoreFailed for the destinations
// that are not restored again, unless it already gives each one's reason.
func (w *NodeController) failNotRestoredAgain(ctx context.Context, pod *corev1.Pod, onVolume []destinationNotRestoredAgain) error {
	condition := findRestoredCondition(pod)
	reasons := make([]string, 0, len(onVolume))
	stated := condition != nil && condition.Status == corev1.ConditionFalse
	for _, destination := range onVolume {
		reason := fmt.Sprintf("%s: %s", destination.name, destination.reason)
		reasons = append(reasons, reason)
		stated = stated && strings.Contains(condition.Message, reason)
	}
	if stated {
		return nil
	}
	message := fmt.Sprintf("Container(s) started again after the restore from PodSnapshot %s ended; %s",
		pod.Annotations[podcontract.RestoreFromAnnotation], strings.Join(reasons, "; "))
	_, err := w.applyFencedRestoredCondition(ctx, pod, corev1.ConditionFalse, podcontract.RestoreReasonFailed, message)
	switch {
	case apierrors.IsNotFound(err):
		return nil
	case isLostRestoreFence(err):
		return err
	case err != nil:
		emitPodEvent(ctx, w.clientset, w.log, pod, snapshotEventComponent, corev1.EventTypeWarning, restoreStatusUpdateFailedReason, err.Error())
		return err
	}
	emitPodEvent(ctx, w.clientset, w.log, pod, snapshotEventComponent, corev1.EventTypeWarning, podcontract.RestoreReasonFailed, message)
	return nil
}

// containerReplaced reports whether the cached Pod status shows the
// destination running a container other than the one this restore ran in.
func (op *restoreOperation) containerReplaced() bool {
	pod, err := op.controller.restorePodLister.Pods(op.pod.Namespace).Get(op.pod.Name)
	if err != nil || pod.UID != op.pod.UID {
		return false
	}
	running := restoreContainerIDFromStatus(pod, op.destination)
	return running != "" && running != snapshotruntime.StripCRIScheme(op.containerID)
}
