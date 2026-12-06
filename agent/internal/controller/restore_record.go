// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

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

// formatRestoreContainerIDs renders a record as the value of
// RestoreContainerIDsAnnotation.
func formatRestoreContainerIDs(record map[string]string) string {
	pairs := make([]string, 0, len(record))
	for destination, containerID := range record {
		pairs = append(pairs, destination+"="+containerID)
	}
	sort.Strings(pairs)
	return strings.Join(pairs, ",")
}

// parseRestoreContainerIDs reads the value of RestoreContainerIDsAnnotation.
// Anyone who can update the Pod can rewrite it, so an entry that does not
// parse is skipped rather than failing the Pod.
func parseRestoreContainerIDs(raw string) map[string]string {
	record := map[string]string{}
	for _, pair := range strings.Split(raw, ",") {
		destination, containerID, ok := strings.Cut(strings.TrimSpace(pair), "=")
		if !ok || destination == "" || containerID == "" {
			continue
		}
		record[destination] = containerID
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

// writeRestoreRecord writes record to the Pod's RestoreContainerIDsAnnotation.
func (w *NodeController) writeRestoreRecord(ctx context.Context, pod *corev1.Pod, record map[string]string) error {
	value := formatRestoreContainerIDs(record)
	patch, err := json.Marshal(map[string]any{"metadata": map[string]any{
		"annotations": map[string]string{podcontract.RestoreContainerIDsAnnotation: value},
	}})
	if err != nil {
		return err
	}
	if _, err := w.clientset.CoreV1().Pods(pod.Namespace).Patch(ctx, pod.Name, ktypes.MergePatchType, patch, metav1.PatchOptions{}); err != nil {
		return fmt.Errorf("record the restored containers: %w", err)
	}
	if pod.Annotations == nil {
		pod.Annotations = map[string]string{}
	}
	pod.Annotations[podcontract.RestoreContainerIDsAnnotation] = value
	return nil
}
