//go:build integration

// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package crdinstaller_test

import (
	"testing"

	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	snapshotv1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// The container a checkpoint started on is the only one an agent that
// restarted may stop, so once recorded it can neither change nor go away.
func TestStartedContainerIDAdmission(t *testing.T) {
	cl := startPodGroupEnv(t)

	// An empty ID would be write-once too, and would keep the real one out.
	empty := newStorageContent("started-container-id-empty", false, "")
	require.NoError(t, cl.Create(t.Context(), empty))
	requireAdmission(t, cl.Status().Patch(t.Context(), empty,
		client.RawPatch(types.MergePatchType, []byte(`{"status":{"startedContainerID":""}}`))),
		"should be at least 1 chars long")

	content := newStorageContent("started-container-id", false, "")
	require.NoError(t, cl.Create(t.Context(), content))
	content.Status.StartedContainerID = "containerd://original"
	content.Status.Conditions = []metav1.Condition{{
		Type: snapshotv1.PodSnapshotConditionStarted, Status: metav1.ConditionTrue,
		Reason: "CheckpointStarted", Message: "The checkpoint is about to change the source container", LastTransitionTime: metav1.Now(),
	}}
	require.NoError(t, cl.Status().Update(t.Context(), content), "the first write of the ID is admitted")

	for _, tc := range []struct {
		name    string
		patch   string
		refusal string
	}{
		{"changed ID", `{"status":{"startedContainerID":"containerd://replacement"}}`, "status.startedContainerID is write-once"},
		{"removed ID", `{"status":{"startedContainerID":null}}`, "status.startedContainerID is write-once"},
		{"cleared status", `{"status":null}`, "status.startedContainerID is write-once"},
		{"the same ID again", `{"status":{"startedContainerID":"containerd://original"}}`, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			patch := client.RawPatch(types.MergePatchType, []byte(tc.patch))
			requireAdmission(t, cl.Status().Patch(t.Context(), content.DeepCopy(), patch), tc.refusal)
		})
	}

	ready := content.DeepCopy()
	require.NoError(t, cl.Get(t.Context(), client.ObjectKeyFromObject(content), ready))
	ready.Status.Conditions = append(ready.Status.Conditions, metav1.Condition{
		Type: snapshotv1.PodSnapshotConditionReady, Status: metav1.ConditionTrue,
		Reason: "Captured", Message: "capture complete", LastTransitionTime: metav1.Now(),
	})
	require.NoError(t, cl.Status().Update(t.Context(), ready), "a later status write that keeps the ID is admitted")
}
