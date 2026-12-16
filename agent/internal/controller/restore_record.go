// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"encoding/json"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ktypes "k8s.io/apimachinery/pkg/types"

	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/api/podcontract"
)

// restoreRecordOf maps each destination the restore reached to the container
// it ran in.
func restoreRecordOf(results []restoreResult) map[string]string {
	record := make(map[string]string, len(results))
	for _, result := range results {
		if result.containerID != "" {
			record[result.destination] = snapshotruntime.StripCRIScheme(result.containerID)
		}
	}
	return record
}

// restoreRecord returns the record this agent keeps for the Pod's ended
// restore.
func (w *NodeController) restoreRecord(pod *corev1.Pod) (map[string]string, bool) {
	record, ok := w.handledRestores.Load(string(pod.UID))
	if !ok {
		return nil, false
	}
	return record.(map[string]string), true
}

// keepRestoreRecord marks the Pod's restore as ended and handled. A nil
// record is kept as an empty one.
func (w *NodeController) keepRestoreRecord(pod *corev1.Pod, record map[string]string) {
	if record == nil {
		record = map[string]string{}
	}
	w.handledRestores.Store(string(pod.UID), record)
}

// hasRestoreRecord reports whether the Pod already carries record.
func hasRestoreRecord(pod *corev1.Pod, record map[string]string) bool {
	value, ok := pod.Annotations[podcontract.RestoreContainerIDsAnnotation]
	return ok && value == podcontract.FormatRestoreContainerIDs(record)
}

// writeRestoreRecord writes record to the Pod's RestoreContainerIDsAnnotation,
// fenced on the Pod's UID and, when it has one, on its resource version. It
// returns the written Pod.
func (w *NodeController) writeRestoreRecord(ctx context.Context, pod *corev1.Pod, record map[string]string) (*corev1.Pod, error) {
	value := podcontract.FormatRestoreContainerIDs(record)
	metadata := map[string]any{
		"uid":         pod.UID,
		"annotations": map[string]string{podcontract.RestoreContainerIDsAnnotation: value},
	}
	if pod.ResourceVersion != "" {
		metadata["resourceVersion"] = pod.ResourceVersion
	}
	patch, err := json.Marshal(map[string]any{"metadata": metadata})
	if err != nil {
		return nil, err
	}
	written, err := w.clientset.CoreV1().Pods(pod.Namespace).Patch(ctx, pod.Name, ktypes.MergePatchType, patch, metav1.PatchOptions{})
	if err != nil {
		return nil, fmt.Errorf("record the restored containers: %w", err)
	}
	if pod.Annotations == nil {
		pod.Annotations = map[string]string{}
	}
	pod.Annotations[podcontract.RestoreContainerIDsAnnotation] = value
	return written, nil
}
