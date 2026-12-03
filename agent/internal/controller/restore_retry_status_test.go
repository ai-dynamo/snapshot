// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ktypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	clientgotesting "k8s.io/client-go/testing"

	"github.com/ai-dynamo/snapshot/agent/internal/retrystatus"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
	"github.com/ai-dynamo/snapshot/api/podcontract"
)

// writeQueuedRetryStatus makes the retry status writes queued so far, as the
// agent's worker does outside the restore.
func writeQueuedRetryStatus(w *NodeController) {
	for w.retryStatusQueue.Len() > 0 {
		w.processRetryStatusQueueItem(context.Background())
	}
}

// retryStatusApplies returns the server-side applies to the Pod itself, not
// its status.
func retryStatusApplies(w *NodeController) []clientgotesting.PatchAction {
	var applies []clientgotesting.PatchAction
	for _, action := range w.clientset.(*fake.Clientset).Actions() {
		patch, ok := action.(clientgotesting.PatchAction)
		if ok && patch.GetSubresource() == "" && patch.GetPatchType() == ktypes.ApplyPatchType {
			applies = append(applies, patch)
		}
	}
	return applies
}

// publishedRetryStatus returns the retry status on the Pod in the API, and
// false when it has none.
func publishedRetryStatus(t *testing.T, w *NodeController, pod *corev1.Pod) (types.RestoreRetryStatus, bool) {
	t.Helper()
	live, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(context.Background(), pod.Name, metav1.GetOptions{})
	require.NoError(t, err)
	assert.Equal(t, "snapshot-a", live.Annotations[podcontract.RestoreFromAnnotation], "the apply dropped another annotation")
	value, found := live.Annotations[retrystatus.Annotation]
	if !found {
		return nil, false
	}
	var status types.RestoreRetryStatus
	require.NoError(t, json.Unmarshal([]byte(value), &status))
	return status, true
}

func retryStatusPlan() *restorePlan {
	return &restorePlan{artifact: &restoreArtifact{SnapshotName: "snapshot-a", ContentUID: "content-uid", SourceContainerName: "main"}}
}

func newRetryStatusController(t *testing.T) (*NodeController, *corev1.Pod) {
	t.Helper()
	pod := multiRestorePod()
	pod.Annotations[podcontract.RestoreRetryLimitAnnotation] = "2"
	return makeTestController(t, pod), pod
}

type retryStatusSave struct {
	pod    retrystatus.PodRef
	status types.RestoreRetryStatus
}

// memoryRetryStatusStore holds no status for any Pod and keeps each save and
// forget the agent makes. saveErr, when set, gives the error of each save.
type memoryRetryStatusStore struct {
	saves   []retryStatusSave
	forgot  []ktypes.UID
	saveErr func() error
}

func (s *memoryRetryStatusStore) Load(*corev1.Pod) (types.RestoreRetryStatus, error) {
	return nil, nil
}

func (s *memoryRetryStatusStore) Save(_ context.Context, pod retrystatus.PodRef, status types.RestoreRetryStatus) error {
	s.saves = append(s.saves, retryStatusSave{pod: pod, status: status})
	if s.saveErr != nil {
		return s.saveErr()
	}
	return nil
}

func (s *memoryRetryStatusStore) Forget(uid ktypes.UID) {
	s.forgot = append(s.forgot, uid)
}

func newMemoryRetryStatusController(t *testing.T) (*NodeController, *corev1.Pod, *memoryRetryStatusStore) {
	t.Helper()
	w, pod := newRetryStatusController(t)
	store := &memoryRetryStatusStore{}
	w.retryStatusStore = store
	return w, pod, store
}

// The destinations of a Pod restore in parallel. Every update queued before a
// write goes out in that one write, with every destination's entry.
func TestWriteRetryStatusWritesEveryDestinationOnce(t *testing.T) {
	w, pod, store := newMemoryRetryStatusController(t)
	putAttempts(w, pod.UID, "engine-0", types.ContainerRetryStatus{Attempt: 2, RetryLimit: 2, ContainerID: "engine-0-id", PodUID: pod.UID})
	w.queueRetryStatus(pod)
	putAttempts(w, pod.UID, "engine-1", types.ContainerRetryStatus{Attempt: 1, RetryLimit: 2, ContainerID: "engine-1-id", PodUID: pod.UID})
	w.queueRetryStatus(pod)
	putAttempts(w, "another-pod-uid", "engine-0", types.ContainerRetryStatus{Attempt: 1, RetryLimit: 2, ContainerID: "other-id", PodUID: "another-pod-uid"})

	writeQueuedRetryStatus(w)

	assert.Equal(t, []retryStatusSave{{
		pod: retrystatus.PodRef{Namespace: pod.Namespace, Name: pod.Name, UID: pod.UID},
		status: types.RestoreRetryStatus{
			"engine-0": {Attempt: 2, RetryLimit: 2, ContainerID: "engine-0-id", PodUID: pod.UID},
			"engine-1": {Attempt: 1, RetryLimit: 2, ContainerID: "engine-1-id", PodUID: pod.UID},
		},
	}}, store.saves)
}

func TestWriteRetryStatusPublishesTheRecordsOnThePod(t *testing.T) {
	w, pod := newRetryStatusController(t)
	putAttempts(w, pod.UID, "engine-0", types.ContainerRetryStatus{Attempt: 1, RetryLimit: 2, ContainerID: "engine-0-id", PodUID: pod.UID})
	w.queueRetryStatus(pod)

	writeQueuedRetryStatus(w)

	assert.Len(t, retryStatusApplies(w), 1)
	status, found := publishedRetryStatus(t, w, pod)
	require.True(t, found)
	assert.Equal(t, types.RestoreRetryStatus{
		"engine-0": {Attempt: 1, RetryLimit: 2, ContainerID: "engine-0-id", PodUID: pod.UID},
	}, status)
}

func TestWriteRetryStatusSavesNoEntriesWithNoRecordsLeft(t *testing.T) {
	w, pod, store := newMemoryRetryStatusController(t)
	putAttempts(w, pod.UID, "engine-0", types.ContainerRetryStatus{Attempt: 1, RetryLimit: 2, ContainerID: "engine-0-id", PodUID: pod.UID})
	w.queueRetryStatus(pod)
	writeQueuedRetryStatus(w)

	w.restoreAttemptRecords.Delete(restoreContainerKey(pod.UID, "engine-0"))
	w.queueRetryStatus(pod)
	writeQueuedRetryStatus(w)

	require.Len(t, store.saves, 2)
	assert.Empty(t, store.saves[1].status)
}

func TestWriteRetryStatusRetriesAFailedWriteThenReportsIt(t *testing.T) {
	w, pod, store := newMemoryRetryStatusController(t)
	putAttempts(w, pod.UID, "engine-0", types.ContainerRetryStatus{Attempt: 1, RetryLimit: 2, ContainerID: "engine-0-id", PodUID: pod.UID})
	store.saveErr = func() error { return errors.New("apiserver unavailable") }

	w.queueRetryStatus(pod)
	for range retryStatusWriteAttempts {
		w.processRetryStatusQueueItem(context.Background())
	}

	assert.Len(t, store.saves, retryStatusWriteAttempts)
	assert.Zero(t, w.retryStatusQueue.Len())
	assert.Zero(t, w.retryStatusQueue.NumRequeues(retrystatus.PodRef{Namespace: pod.Namespace, Name: pod.Name, UID: pod.UID}))
	events := eventsForReason(w.clientset.(*fake.Clientset), restoreStatusUpdateFailedReason)
	require.Len(t, events, 1)
	assert.Equal(t, "Failed to record the restore retry status: apiserver unavailable", events[0].Message)
	assert.Equal(t, pod.UID, events[0].InvolvedObject.UID)
}

func TestWriteRetryStatusGivesUpOnShutdown(t *testing.T) {
	w, pod, store := newMemoryRetryStatusController(t)
	putAttempts(w, pod.UID, "engine-0", types.ContainerRetryStatus{Attempt: 1, RetryLimit: 2, ContainerID: "engine-0-id", PodUID: pod.UID})
	ctx, cancel := context.WithCancel(context.Background())
	store.saveErr = func() error {
		cancel()
		return context.Canceled
	}

	w.queueRetryStatus(pod)
	w.processRetryStatusQueueItem(ctx)

	assert.Zero(t, w.retryStatusQueue.Len())
	assert.Empty(t, eventsForReason(w.clientset.(*fake.Clientset), restoreStatusUpdateFailedReason))
}

func TestRunRetryStatusQueueStopsWhenTheQueueShutsDown(t *testing.T) {
	w, _ := newRetryStatusController(t)
	done := make(chan struct{})
	go func() {
		w.runRetryStatusQueue(context.Background())
		close(done)
	}()

	w.retryStatusQueue.ShutDown()

	<-done
}

// A deleted Pod takes its records with it, so a new Pod of the same name
// starts a new restore.
func TestForgetRestorePodForgetsItsAttempts(t *testing.T) {
	w, pod, store := newMemoryRetryStatusController(t)
	putAttempts(w, pod.UID, "engine-0", types.ContainerRetryStatus{Attempt: 1, RetryLimit: 2, ContainerID: "engine-0-id", PodUID: pod.UID})
	putAttempts(w, "another-pod-uid", "engine-0", types.ContainerRetryStatus{Attempt: 1, RetryLimit: 2, ContainerID: "other-id", PodUID: "another-pod-uid"})
	op := w.newRestoreOperation(pod, retryStatusPlan(), "engine-0", "engine-0-id", w.nowFn())
	_, _, err := op.loadAttempts()
	require.NoError(t, err)

	w.forgetRestorePod(pod)

	assert.Nil(t, savedAttempts(w, pod.UID, "engine-0"))
	assert.NotNil(t, savedAttempts(w, "another-pod-uid", "engine-0"))
	_, seeded := w.attemptSeeds.Load(pod.UID)
	assert.False(t, seeded)
	assert.Equal(t, []ktypes.UID{pod.UID}, store.forgot)
}
