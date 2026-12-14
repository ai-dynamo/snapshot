// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Temporary until v0.5.0: this file fails a restore Pod that an agent before
// v0.4.0 restored, when the Pod cannot continue on this agent. In v0.5.0,
// delete this file and legacy_restored_pod_test.go, the failLegacyRestoredPod
// calls in processRestoreQueueItem (controller.go), and the control volume
// read in recoverCompletedRestore.

package controller

import (
	"context"
	"fmt"
	"path"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/ai-dynamo/snapshot/api/podcontract"
)

const legacyRestoredPodMessage = "A node agent older than this one restored this Pod, " +
	"and its destination containers cannot continue on this agent; delete the Pod to restore it again"

// failLegacyRestoredPod fails a Pod whose restore an older agent ended, which
// left its results on the control volume and no RestoreContainerIDsAnnotation.
// Such a Pod is not restored again. It cannot continue when a destination's
// startup gate reads RestoreSentinelDirPath, where the older agent wrote
// nothing, or when a destination container started after the restore ended.
// That container gets restore-failed in its own RestoreSentinelDirPath, so
// its restore proxy exits with code 112 as it did before the upgrade. It
// returns whether the Pod needs another run.
func (w *NodeController) failLegacyRestoredPod(ctx context.Context, pod *corev1.Pod) bool {
	condition := findRestoredCondition(pod)
	if _, recorded := pod.Annotations[podcontract.RestoreContainerIDsAnnotation]; recorded ||
		condition == nil || !isRestoreTerminal(pod) || pod.DeletionTimestamp != nil || !isRestorePodActive(pod) {
		return false
	}
	gated, started := restoreGatedContainers(pod), containersStartedAfter(pod, condition.LastTransitionTime)
	if len(gated) == 0 && len(started) == 0 {
		return false
	}
	podKey := fmt.Sprintf("%s/%s", pod.Namespace, pod.Name)
	destinations, err := w.RestoreDestinations(ctx, pod)
	if err != nil {
		w.log.Error(err, "Cannot find the destinations of a Pod an older agent restored", "pod", podKey)
		return false
	}
	gated = slices.DeleteFunc(gated, func(name string) bool { return !slices.Contains(destinations, name) })
	started = slices.DeleteFunc(started, func(name string) bool { return !slices.Contains(destinations, name) })
	if len(gated) == 0 && len(started) == 0 {
		return false
	}

	requeue := false
	for _, name := range started {
		w.log.Info("Ending a container that started again in a Pod an older agent restored", "pod", podKey, "container", name)
		if err := w.failLegacyRestoredContainer(ctx, restoreContainerIDFromStatus(pod, name)); err != nil {
			w.log.Error(err, "Failed to end a container that started again", "pod", podKey, "container", name)
			requeue = true
		}
	}
	// A condition write moves the time the next run finds started containers by.
	if requeue {
		return true
	}
	if condition.Status == corev1.ConditionFalse && condition.Reason == podcontract.RestoreReasonFailed && condition.Message == legacyRestoredPodMessage {
		return false
	}
	_, err = w.applyFencedRestoredCondition(ctx, pod, corev1.ConditionFalse, podcontract.RestoreReasonFailed, legacyRestoredPodMessage)
	switch {
	case apierrors.IsNotFound(err):
		return false
	case isLostRestoreFence(err):
		return true
	case err != nil:
		emitPodEvent(ctx, w.clientset, w.log, pod, snapshotEventComponent, corev1.EventTypeWarning, restoreStatusUpdateFailedReason, err.Error())
		return true
	}
	names := slices.Concat(gated, started)
	slices.Sort(names)
	emitPodEvent(ctx, w.clientset, w.log, pod, snapshotEventComponent, corev1.EventTypeWarning, podcontract.RestoreReasonFailed,
		fmt.Sprintf("%s (container(s) %s)", legacyRestoredPodMessage, strings.Join(slices.Compact(names), ", ")))
	return requeue
}

func (w *NodeController) failLegacyRestoredContainer(ctx context.Context, containerID string) error {
	hostPID, _, err := w.runtime.ResolveContainer(ctx, containerID)
	if err != nil {
		return fmt.Errorf("resolve the container: %w", err)
	}
	return w.writeRestoreSentinelFn(hostPID, podcontract.RestoreFailedFile, restoreFailedSentinelContents)
}

// restoreGatedContainers lists the containers whose startup probe reads
// restore-complete in RestoreSentinelDirPath.
func restoreGatedContainers(pod *corev1.Pod) []string {
	gate := path.Join(podcontract.RestoreSentinelDirPath, podcontract.RestoreCompleteFile)
	var gated []string
	for _, container := range pod.Spec.Containers {
		if probe := container.StartupProbe; probe != nil && probe.Exec != nil &&
			slices.ContainsFunc(probe.Exec.Command, func(arg string) bool { return strings.Contains(arg, gate) }) {
			gated = append(gated, container.Name)
		}
	}
	return gated
}

// containersStartedAfter lists the running containers that started after t.
func containersStartedAfter(pod *corev1.Pod, t metav1.Time) []string {
	var started []string
	for _, status := range pod.Status.ContainerStatuses {
		if running := status.State.Running; running != nil && running.StartedAt.After(t.Time) {
			started = append(started, status.Name)
		}
	}
	return started
}
