// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/ai-dynamo/snapshot/api/podcontract"
)

// startedAgain returns the destination containers of the Pod's ended restore
// that run and hold no restore result: each started after the restore ended.
// A destination that does not run, or that cannot be checked, is left out: a
// later run checks it again.
func (w *NodeController) startedAgain(ctx context.Context, pod *corev1.Pod) []runningDestination {
	if pod.DeletionTimestamp != nil || !isRestorePodActive(pod) {
		return nil
	}
	podKey := fmt.Sprintf("%s/%s", pod.Namespace, pod.Name)
	destinations, err := w.runningDestinations(ctx, pod)
	if err != nil {
		w.log.V(1).Info("Cannot find the destination containers to check for a restore result", "pod", podKey, "error", err.Error())
		return nil
	}
	var started []runningDestination
	for _, destination := range destinations {
		hasResult, err := w.hasRestoreResult(destination.hostPID, podcontract.RestoreSentinelDirPath)
		if err == nil && !hasResult {
			// A container restored by an agent before v0.4.0 has its result on
			// the control volume. TODO: remove in v0.5.0, a release after the
			// results moved.
			hasResult, err = w.hasRestoreResult(destination.hostPID, podcontract.SnapshotControlMountPath)
		}
		if err != nil {
			w.log.V(1).Info("Cannot check the destination container for a restore result", "pod", podKey,
				"container", destination.name, "container_id", destination.containerID, "error", err.Error())
			continue
		}
		if !hasResult {
			started = append(started, destination)
		}
	}
	return started
}

// setRestoreInProgress sets the Pod's ended restore back in progress, so the
// next run restores the destinations that started again. The cached Pod can
// lag the agent's own writes, so the Pod is read from the API server and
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
	started := w.startedAgain(ctx, pod)
	if len(started) == 0 {
		return nil
	}
	names := make([]string, 0, len(started))
	for _, destination := range started {
		names = append(names, destination.name)
	}
	message := fmt.Sprintf("Restoring again: container(s) %s started after the restore ended", strings.Join(names, ", "))
	if err := w.applyRestoredCondition(ctx, pod, corev1.ConditionFalse, podcontract.RestoreReasonInProgress, message); err != nil {
		emitPodEvent(ctx, w.clientset, w.log, pod, snapshotEventComponent, corev1.EventTypeWarning, restoreStatusUpdateFailedReason, err.Error())
		return err
	}
	w.handledRestores.Delete(string(pod.UID))
	podKey := fmt.Sprintf("%s/%s", pod.Namespace, pod.Name)
	for _, destination := range started {
		w.log.Info("Restoring again", "pod", podKey, "container", destination.name, "container_id", destination.containerID)
	}
	emitPodEvent(ctx, w.clientset, w.log, pod, snapshotEventComponent, corev1.EventTypeNormal, restoreRepeatedReason, message)
	return nil
}
