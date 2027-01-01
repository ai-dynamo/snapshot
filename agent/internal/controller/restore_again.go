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
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// restartedDestinations lists the destinations of the Pod's ended restore that
// run a container other than the one the restore ran in, or cold started. The
// Pod cache can lag the agent's own writes, so the record comes from memory,
// and from the Pod's RestoreContainerIDsAnnotation only after an agent
// restart. A Pod without the annotation was restored by an older agent and is
// left alone.
func (w *NodeController) restartedDestinations(pod *corev1.Pod) []string {
	record, ok := w.restoreRecord(pod)
	if !ok {
		if record, ok = podcontract.RestoreContainerIDsFromAnnotations(pod.Annotations); !ok {
			return nil
		}
		w.keepRestoreRecord(pod, record)
	}
	return startedAfter(pod, record)
}

// coldStartedDestinationRestarted reports whether a destination of a Pod that
// cold started runs a container other than the one in the Pod's record. It
// also checks a restore in progress, because the pass that restores such a
// destination again runs while the Pod still has that record. It keeps
// nothing in memory, so finishColdStartedPod still sees a Pod that this
// process did not finish.
func (w *NodeController) coldStartedDestinationRestarted(pod *corev1.Pod) bool {
	record, ok := w.restoreRecord(pod)
	if !ok {
		record, ok = podcontract.RestoreContainerIDsFromAnnotations(pod.Annotations)
	}
	return ok && len(startedAfter(pod, record)) > 0
}

// startedAfter lists the destinations that run a container other than the one
// record names for them.
func startedAfter(pod *corev1.Pod, record map[string]string) []string {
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
// new container already has the postRestore file or an earlier restore result
// is ended instead, and when no other destination restarted, Restored says
// why. Until the cached Pod shows the restore in progress, it still shows the
// ended restore and its record, so the Pod is read from the API server and
// checked again there.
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
	restarted, notAgain, err := w.splitNotRestoredAgain(ctx, pod, record, restarted)
	if err != nil {
		return err
	}
	var endErr error
	for _, destination := range notAgain {
		if err := w.endContainerNotRestoredAgain(ctx, pod, destination.name, record[destination.name], destination.running, destination.reason); err != nil {
			endErr = errors.Join(endErr, err)
		}
	}
	if len(restarted) == 0 {
		return errors.Join(endErr, w.failNotRestoredAgain(ctx, pod, notAgain))
	}
	// Without restore-failed, the siblings' restore pass takes an earlier
	// restore-complete in that container as its own result.
	if endErr != nil {
		return endErr
	}
	// Siblings repeat their postRestore action, and a write whose response is
	// lost still sets the restore in progress.
	forgetPodContainers(&w.finishedRestoreDestinations, pod.UID)
	message := fmt.Sprintf("Restoring again: container(s) %s started after the restore ended", strings.Join(restarted, ", "))
	_, err = w.applyFencedRestoredCondition(ctx, pod, corev1.ConditionFalse, podcontract.RestoreReasonInProgress, message)
	switch {
	case apierrors.IsNotFound(err):
		return nil
	case isLostRestoreFence(err):
		return err
	case err != nil:
		w.events.emit(ctx, w.log, pod, corev1.EventTypeWarning, restoreStatusUpdateFailedReason, err.Error())
		return err
	}
	w.handledRestores.Delete(string(pod.UID))
	for _, container := range restarted {
		w.log.Info("Restoring again", "pod", fmt.Sprintf("%s/%s", pod.Namespace, pod.Name), "container", container,
			"recorded_container_id", record[container], "running_container_id", restoreContainerIDFromStatus(pod, container))
	}
	w.events.emit(ctx, w.log, pod, corev1.EventTypeNormal, restoreRepeatedReason, message)
	return nil
}

// destinationNotRestoredAgain is a restarted destination whose new container
// already has the postRestore file or an earlier restore result.
type destinationNotRestoredAgain struct {
	name, running, reason string
}

// notRestoredAgain reports a destination that runs a container other than
// recorded, the one its restore ran in, when that container already has the
// file of action, as one on a volume does after a successful restore. The
// agent counts an existing file as the notification, so a process restored
// there would resume while the agent still restores its GPU state. Such a
// destination is not restored again. The check runs as the container's user,
// as the action does.
func (w *NodeController) notRestoredAgain(ctx context.Context, action *snapshotv1alpha1.PostRestoreAction, recorded, containerID string) (string, bool, error) {
	containerID = snapshotruntime.StripCRIScheme(containerID)
	file := postRestoreFilePath(action)
	if file == "" || recorded == "" || recorded == containerID {
		return "", false, nil
	}
	exists, err := lifecyclehooks.FileExists(ctx, w.hookExec, containerID, file, postRestoreTimeout(action))
	if err != nil {
		return "", false, fmt.Errorf("cannot check for its postRestore file %s: %w", file, err)
	}
	if !exists {
		return "", false, nil
	}
	return fmt.Sprintf("not restored again: its new container already has the postRestore file %s", file), true, nil
}

// earlierRestoreResult reports a destination that runs a container other than
// recorded, the one its restore ran in, when that container already has one of
// results in StatusDirPath, as one on a volume keeps from the
// container the restore ran in. Such a destination is not restored again.
func (w *NodeController) earlierRestoreResult(ctx context.Context, recorded, containerID string, results ...string) (string, bool, error) {
	containerID = snapshotruntime.StripCRIScheme(containerID)
	if recorded == "" || recorded == containerID {
		return "", false, nil
	}
	hostPID, _, err := w.runtime.ResolveContainer(ctx, containerID)
	if err != nil {
		return "", false, fmt.Errorf("cannot check for an earlier restore result: resolve container %q: %w", containerID, err)
	}
	for _, name := range results {
		exists, err := w.restoreSentinelExistsFn(hostPID, name)
		if err != nil {
			return "", false, fmt.Errorf("cannot check for an earlier restore result: %w", err)
		}
		if exists {
			return fmt.Sprintf("not restored again: its new container already has an earlier restore result in %s", podcontract.StatusDirPath), true, nil
		}
	}
	return "", false, nil
}

// splitNotRestoredAgain takes the destinations that are not restored again
// out of restarted. When the snapshot cannot be read, it does not check the
// postRestore file, and the restore pass checks it once its preflight read
// the snapshot. A destination whose file cannot be checked stays too, for the
// same reason. When a destination's earlier restore result cannot be checked,
// it returns an error, so the restore is not set back in progress.
func (w *NodeController) splitNotRestoredAgain(ctx context.Context, pod *corev1.Pod, record map[string]string, restarted []string) ([]string, []destinationNotRestoredAgain, error) {
	action, err := w.postRestoreActionOf(ctx, pod)
	if err != nil {
		action = nil
	}
	var again []string
	var notAgain []destinationNotRestoredAgain
	for _, destination := range restarted {
		running := restoreContainerIDFromStatus(pod, destination)
		reason, skip, err := w.notRestoredAgain(ctx, action, record[destination], running)
		if err != nil {
			w.log.Error(err, "Cannot tell whether to restore a container again; the restore pass checks it again",
				"pod", fmt.Sprintf("%s/%s", pod.Namespace, pod.Name), "container", destination)
		}
		if !skip {
			reason, skip, err = w.earlierRestoreResult(ctx, record[destination], running, podcontract.RestoreCompleteFile, podcontract.RestoreFailedFile)
			if err != nil {
				return nil, nil, fmt.Errorf("container %s: %w", destination, err)
			}
		}
		if skip {
			notAgain = append(notAgain, destinationNotRestoredAgain{name: destination, running: running, reason: reason})
		} else {
			again = append(again, destination)
		}
	}
	return again, notAgain, nil
}

// postRestoreActionOf returns the snapshot's lifecycle.postRestore action, or
// nil without one.
func (w *NodeController) postRestoreActionOf(ctx context.Context, pod *corev1.Pod) (*snapshotv1alpha1.PostRestoreAction, error) {
	snapshot, err := w.getPodSnapshotFromPod(ctx, pod)
	if err != nil {
		return nil, err
	}
	content, err := w.getPodSnapshotContentFromSnapshot(ctx, pod, snapshot)
	if err != nil {
		return nil, err
	}
	source, err := singleTargetContainer(content.Spec.Source.PodRef.Containers)
	if err != nil {
		return nil, err
	}
	return postRestoreAction(content, source), nil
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
// in, so each later container of the destination is checked again.
func (w *NodeController) endDestinationNotRestoredAgain(ctx context.Context, pod *corev1.Pod, destination, recorded, containerID, reason string) restoreResult {
	if err := w.endContainerNotRestoredAgain(ctx, pod, destination, recorded, containerID, reason); err != nil {
		w.log.Error(err, "Failed to end a container that is not restored again",
			"pod", fmt.Sprintf("%s/%s", pod.Namespace, pod.Name), "container", destination)
	}
	return restoreResult{destination: destination, state: restoreResultFailed, reason: reason, containerID: recorded}
}

// endContainerNotRestoredAgain writes restore-failed in the container's
// StatusDirPath, so its restore proxy exits with code 112.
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
func (w *NodeController) failNotRestoredAgain(ctx context.Context, pod *corev1.Pod, notAgain []destinationNotRestoredAgain) error {
	condition := findRestoredCondition(pod)
	reasons := make([]string, 0, len(notAgain))
	stated := condition != nil && condition.Status == corev1.ConditionFalse
	for _, destination := range notAgain {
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
		w.events.emit(ctx, w.log, pod, corev1.EventTypeWarning, restoreStatusUpdateFailedReason, err.Error())
		return err
	}
	w.events.emit(ctx, w.log, pod, corev1.EventTypeWarning, podcontract.RestoreReasonFailed, message)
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
