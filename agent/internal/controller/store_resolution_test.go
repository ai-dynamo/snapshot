// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/ai-dynamo/snapshot/agent/internal/pagebroker"
	"github.com/ai-dynamo/snapshot/agent/internal/snapshotstore"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

func storeUnavailable(*snapshotv1alpha1.CheckpointStorageBinding) (*snapshotv1alpha1.SnapshotStore, error) {
	return nil, &snapshotstore.UnavailableError{Message: `SnapshotStore "gold" does not exist`}
}

func TestBoundRestoreFailsWhenItsStoreIsUnavailable(t *testing.T) {
	content := boundWorkOrder("content", "node-a", "x")
	content.Status.Storage = &snapshotv1alpha1.CheckpointStorageStatus{
		Artifacts: []snapshotv1alpha1.PublishedContainerArtifact{{ContainerName: "main", ArtifactHandle: "handle"}},
	}
	w := &NodeController{resolveStoreFn: storeUnavailable}

	_, err := w.resolveBoundRestoreArtifact(&restoreTarget{SourceContainerName: "main"}, content)

	var unavailable *snapshotstore.UnavailableError
	require.ErrorAs(t, err, &unavailable)
}

func TestBoundRestoreResolvesTheStoreOfTheBinding(t *testing.T) {
	content := boundWorkOrder("content", "node-a", "x")
	content.Spec.Storage.SnapshotStoreName = "gold"
	content.Status.Storage = &snapshotv1alpha1.CheckpointStorageStatus{
		Artifacts: []snapshotv1alpha1.PublishedContainerArtifact{{ContainerName: "main", ArtifactHandle: "handle"}},
	}
	var resolved *snapshotv1alpha1.CheckpointStorageBinding
	w := &NodeController{resolveStoreFn: func(binding *snapshotv1alpha1.CheckpointStorageBinding) (*snapshotv1alpha1.SnapshotStore, error) {
		resolved = binding
		return &snapshotv1alpha1.SnapshotStore{}, nil
	}}

	_, err := w.resolveBoundRestoreArtifact(&restoreTarget{SourceContainerName: "main"}, content)

	require.NoError(t, err)
	require.NotNil(t, resolved)
	assert.Equal(t, "gold", resolved.SnapshotStoreName)
	assert.Equal(t, testStoreID, resolved.StoreID)
}

func TestBoundCheckpointStopsBeforeTheDumpWhenItsStoreIsUnavailable(t *testing.T) {
	dumped := false
	w := &NodeController{
		config:         &types.AgentConfig{},
		resolveStoreFn: storeUnavailable,
		checkpointFn: func(context.Context, CheckpointParams) (*pagebroker.PublishedArtifact, error) {
			dumped = true
			return nil, nil
		},
	}

	_, err := w.attemptCheckpoint(context.Background(), boundWorkOrder("content", "node-a", "x"), &corev1.Pod{},
		"main", "cid", 1, false, "uid", "/artifacts/uid", 0, nil, nil)

	var unavailable *snapshotstore.UnavailableError
	require.ErrorAs(t, err, &unavailable)
	assert.False(t, dumped)
}

func TestUnboundCheckpointResolvesNoStore(t *testing.T) {
	w := &NodeController{
		config:         &types.AgentConfig{},
		resolveStoreFn: storeUnavailable,
		checkpointFn: func(context.Context, CheckpointParams) (*pagebroker.PublishedArtifact, error) {
			return nil, nil
		},
	}

	_, err := w.attemptCheckpoint(context.Background(), &snapshotv1alpha1.PodSnapshotContent{}, &corev1.Pod{},
		"main", "cid", 1, false, "uid", "/artifacts/uid", 0, nil, nil)

	require.NoError(t, err)
}

func TestClassifyCaptureFailureNamesAnUnavailableStore(t *testing.T) {
	err := fmt.Errorf("checkpoint: %w", &snapshotstore.UnavailableError{Message: "no SnapshotStore has store ID x"})

	got := classifyCaptureFailure(err)

	assert.Equal(t, snapshotstore.ReasonStoreUnavailable, got.reason)
	assert.False(t, got.retryable)
}

func TestStoreUnavailableDoesNotEndRestoreInProgress(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
		Type: corev1.PodConditionType(podcontract.RestoredCondition), Status: corev1.ConditionFalse, Reason: podcontract.RestoreReasonInProgress,
	})
	w := makeTestController(t, pod)

	requeue := w.handleRestorePreflightError(context.Background(), pod,
		&snapshotstore.UnavailableError{Message: "the SnapshotStore objects are not read from the cluster"})

	assert.True(t, requeue)
	assert.False(t, hasPodStatusApply(w))
	assert.Equal(t, podcontract.RestoreReasonInProgress, restoredPodCondition(pod).Reason)
	assert.True(t, sawEventReason(w.clientset.(*fake.Clientset), snapshotstore.ReasonStoreUnavailable))
}

func TestStoreUnavailableFailsARestoreThatHasNotStarted(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	w := makeTestController(t, pod)

	requeue := w.handleRestorePreflightError(context.Background(), pod,
		&snapshotstore.UnavailableError{Message: "the SnapshotStore objects are not read from the cluster"})

	assert.False(t, requeue)
	condition := restoredPodCondition(pod)
	require.NotNil(t, condition)
	assert.Equal(t, corev1.ConditionFalse, condition.Status)
	assert.Equal(t, podcontract.RestoreReasonStoreUnavailable, condition.Reason)
	assert.Contains(t, string(lastPodStatusApply(t, w).GetPatch()), `"reason":"StoreUnavailable"`)
	assert.True(t, isRestoreTerminal(pod))
}
