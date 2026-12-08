// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"fmt"
	"sort"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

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

// containerRestarted reports whether a destination container restarted after
// the Pod's restore ended, which is when the agent restores it again. The
// restore has ended when the agent kept its record or the Pod shows it
// terminal. A restore in progress is never asked, since the Pod still has the
// previous restore's record and restartedDestinations would keep it in memory.
func (w *NodeController) containerRestarted(pod *corev1.Pod) bool {
	if !w.restoreHandled(pod) && !isRestoreTerminal(pod) {
		return false
	}
	return len(w.restartedDestinations(pod)) > 0
}

// setRestoreInProgress sets the Pod's ended restore back in progress, so the
// next run restores the restarted destinations. Until the cached Pod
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
	message := fmt.Sprintf("Restoring again: container(s) %s started after the restore ended", strings.Join(restarted, ", "))
	if err := w.applyRestoredCondition(ctx, pod, corev1.ConditionFalse, podcontract.RestoreReasonInProgress, message); err != nil {
		emitPodEvent(ctx, w.clientset, w.log, pod, snapshotEventComponent, corev1.EventTypeWarning, restoreStatusUpdateFailedReason, err.Error())
		return err
	}
	w.handledRestores.Delete(string(pod.UID))
	for _, container := range restarted {
		w.log.Info("Restoring again", "pod", fmt.Sprintf("%s/%s", pod.Namespace, pod.Name), "container", container,
			"recorded_container_id", record[container], "running_container_id", restoreContainerIDFromStatus(pod, container))
	}
	emitPodEvent(ctx, w.clientset, w.log, pod, snapshotEventComponent, corev1.EventTypeNormal, restoreRepeatedReason, message)
	return nil
}
