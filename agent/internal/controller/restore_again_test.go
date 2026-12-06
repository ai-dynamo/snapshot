// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	clientgotesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"

	"github.com/ai-dynamo/snapshot/agent/internal/executor"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/api/podcontract"
)

func TestStartedAgain(t *testing.T) {
	tests := []struct {
		name        string
		inMemory    map[string]string
		annotations map[string]string
		running     map[string]string
		want        []string
		wantRecord  map[string]string
	}{
		{
			name:       "runs the recorded container",
			inMemory:   map[string]string{"engine-0": "first"},
			running:    map[string]string{"engine-0": "first"},
			wantRecord: map[string]string{"engine-0": "first"},
		},
		{
			name:       "runs another container",
			inMemory:   map[string]string{"engine-0": "first"},
			running:    map[string]string{"engine-0": "second"},
			want:       []string{"engine-0"},
			wantRecord: map[string]string{"engine-0": "first"},
		},
		{
			name:       "runs no container",
			inMemory:   map[string]string{"engine-0": "first"},
			wantRecord: map[string]string{"engine-0": "first"},
		},
		{
			name:       "lists only the destinations that started again, sorted",
			inMemory:   map[string]string{"engine-0": "first", "engine-1": "first", "engine-2": "first"},
			running:    map[string]string{"engine-0": "second", "engine-1": "first", "engine-2": "second"},
			want:       []string{"engine-0", "engine-2"},
			wantRecord: map[string]string{"engine-0": "first", "engine-1": "first", "engine-2": "first"},
		},
		{
			name:        "memory wins over a cached annotation",
			inMemory:    map[string]string{"engine-0": "second"},
			annotations: map[string]string{podcontract.RestoreContainerIDsAnnotation: "engine-0=first"},
			running:     map[string]string{"engine-0": "second"},
			wantRecord:  map[string]string{"engine-0": "second"},
		},
		{
			name:        "reads the annotation after an agent restart",
			annotations: map[string]string{podcontract.RestoreContainerIDsAnnotation: "engine-0=first"},
			running:     map[string]string{"engine-0": "second"},
			want:        []string{"engine-0"},
			wantRecord:  map[string]string{"engine-0": "first"},
		},
		{
			name:        "an early end records no destination",
			annotations: map[string]string{podcontract.RestoreContainerIDsAnnotation: ""},
			running:     map[string]string{"engine-0": "second"},
			wantRecord:  map[string]string{},
		},
		{
			name:    "restored by an older agent",
			running: map[string]string{"engine-0": "second"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
			for key, value := range test.annotations {
				pod.Annotations[key] = value
			}
			pod.Status.ContainerStatuses = nil
			for name, containerID := range test.running {
				pod.Status.ContainerStatuses = append(pod.Status.ContainerStatuses, runningContainerStatus(name, containerID))
			}
			w := makeTestController(t, pod)
			if test.inMemory != nil {
				w.keepRestoreRecord(pod, test.inMemory)
			}

			assert.Equal(t, test.want, w.startedAgain(pod))
			record, kept := w.restoreRecord(pod)
			assert.Equal(t, test.wantRecord != nil, kept)
			assert.Equal(t, test.wantRecord, record)
		})
	}
}

func TestSetRestoreInProgress(t *testing.T) {
	tests := []struct {
		name string
		// live changes the API server's copy of a Pod whose restore ended in
		// container "first" and whose container "second" runs now.
		live          func(*corev1.Pod)
		wantRepeated  bool
		wantRecordSet bool
	}{
		{
			name:         "a container started again",
			wantRepeated: true,
		},
		{
			name: "an earlier run set it back in progress",
			live: func(pod *corev1.Pod) {
				setRestoredCondition(pod, corev1.ConditionFalse, podcontract.RestoreReasonInProgress)
			},
		},
		{
			name: "the cache showed a container the API server does not",
			live: func(pod *corev1.Pod) {
				pod.Status.ContainerStatuses = []corev1.ContainerStatus{runningContainerStatus("main", "first")}
			},
			wantRecordSet: true,
		},
		{
			name: "the Pod is deleting",
			live: func(pod *corev1.Pod) {
				pod.DeletionTimestamp = &metav1.Time{}
				pod.Finalizers = []string{"test/keep"}
			},
			wantRecordSet: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cached := endedRestorePod("main=first", "second")
			live := cached.DeepCopy()
			if test.live != nil {
				test.live(live)
			}
			w := makeTestController(t, live)
			w.keepRestoreRecord(cached, map[string]string{"main": "first"})

			require.NoError(t, w.setRestoreInProgress(context.Background(), cached))

			assert.Equal(t, test.wantRepeated, hasPodStatusApply(w))
			assert.Equal(t, test.wantRepeated, sawEventReason(w.clientset.(*fake.Clientset), restoreRepeatedReason))
			assert.Equal(t, test.wantRecordSet, w.restoreHandled(cached))
		})
	}
}

func TestSetRestoreInProgressNamesTheContainersThatStartedAgain(t *testing.T) {
	cached := endedRestorePod("main=first", "second")
	w := makeTestController(t, cached)

	require.NoError(t, w.setRestoreInProgress(context.Background(), cached))

	payload := string(lastPodStatusApply(t, w).GetPatch())
	assert.Contains(t, payload, `"reason":"`+podcontract.RestoreReasonInProgress+`"`)
	assert.Contains(t, payload, "container(s) main started after the restore ended")
	event := eventForReason(w.clientset.(*fake.Clientset), restoreRepeatedReason)
	require.NotNil(t, event)
	assert.Equal(t, corev1.EventTypeNormal, event.Type)
	assert.Contains(t, event.Message, "main")
}

func TestSetRestoreInProgressLogsTheRecordedAndRunningContainers(t *testing.T) {
	cached := endedRestorePod("main=first", "second")
	w := makeTestController(t, cached)
	var lines []string
	w.log = funcr.New(func(_, args string) {
		if strings.Contains(args, `"msg"="Restoring again"`) {
			lines = append(lines, args)
		}
	}, funcr.Options{})

	require.NoError(t, w.setRestoreInProgress(context.Background(), cached))

	require.Len(t, lines, 1)
	assert.Contains(t, lines[0], `"container"="main"`)
	assert.Contains(t, lines[0], `"recorded_container_id"="first"`)
	assert.Contains(t, lines[0], `"running_container_id"="second"`)
}

func TestSetRestoreInProgressKeepsTheRecordWhenTheWriteFails(t *testing.T) {
	cached := endedRestorePod("main=first", "second")
	w := makeTestController(t, cached)
	w.keepRestoreRecord(cached, map[string]string{"main": "first"})
	w.clientset.(*fake.Clientset).PrependReactor("patch", "pods", func(action clientgotesting.Action) (bool, runtime.Object, error) {
		if action.(clientgotesting.PatchAction).GetSubresource() == "status" {
			return true, nil, errors.New("status update failed")
		}
		return false, nil, nil
	})

	require.Error(t, w.setRestoreInProgress(context.Background(), cached))

	assert.True(t, w.restoreHandled(cached))
	assert.False(t, sawEventReason(w.clientset.(*fake.Clientset), restoreRepeatedReason))
	assert.True(t, sawEventReason(w.clientset.(*fake.Clientset), restoreStatusUpdateFailedReason))
}

func TestRestoreAgainWhenTheContainerStartsAgain(t *testing.T) {
	w, pod := succeedingRestore(t)
	w.runtime = &fakeRuntime{resolveContainerPID: 4242}
	restoreCalls := 0
	w.restoreFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
		restoreCalls++
		return executor.RestoreResult{PlaceholderHostPID: 4242, RestoredPID: 1}, nil
	}
	processQueuedRestorePod(t, w, pod)
	require.Equal(t, 1, restoreCalls)

	live := startContainerAgain(t, w, pod, "second")
	processQueuedRestorePod(t, w, live)
	assert.Equal(t, 1, restoreCalls, "setting the restore back in progress must not restore")
	assert.True(t, sawEventReason(w.clientset.(*fake.Clientset), restoreRepeatedReason))
	assert.False(t, w.restoreHandled(live))

	live = livePod(t, w, pod)
	require.Equal(t, podcontract.RestoreReasonInProgress, restoredPodCondition(live).Reason)
	processQueuedRestorePod(t, w, live)
	assert.Equal(t, 2, restoreCalls)
	live = livePod(t, w, pod)
	assert.Equal(t, podcontract.RestoreReasonSucceeded, restoredPodCondition(live).Reason)
	assert.Equal(t, "main=second", live.Annotations[podcontract.RestoreContainerIDsAnnotation])
	record, _ := w.restoreRecord(live)
	assert.Equal(t, map[string]string{"main": "second"}, record)
}

func TestEndedRestoreAfterAnAgentRestart(t *testing.T) {
	tests := []struct {
		name         string
		recorded     *string
		wantRepeated bool
	}{
		{name: "recorded container started again", recorded: ptr.To("main=first"), wantRepeated: true},
		{name: "early end", recorded: ptr.To("")},
		{name: "restored by an older agent"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			pod := endedRestorePod("", "second")
			delete(pod.Annotations, podcontract.RestoreContainerIDsAnnotation)
			if test.recorded != nil {
				pod.Annotations[podcontract.RestoreContainerIDsAnnotation] = *test.recorded
			}
			w := makeTestController(t, pod)

			processQueuedRestorePod(t, w, pod)

			clientset := w.clientset.(*fake.Clientset)
			assert.Equal(t, test.wantRepeated, sawEventReason(clientset, restoreRepeatedReason))
			assert.Equal(t, !test.wantRepeated, sawEventReason(clientset, restoreAlreadyCompletedReason))
		})
	}
}

// endedRestorePod returns a Pod whose restore succeeded with recorded as its
// RestoreContainerIDsAnnotation and whose main container runs running.
func endedRestorePod(recorded, running string) *corev1.Pod {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	pod.Annotations[podcontract.RestoreContainerIDsAnnotation] = recorded
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{runningContainerStatus("main", running)}
	setRestoredCondition(pod, corev1.ConditionTrue, podcontract.RestoreReasonSucceeded)
	return pod
}

func setRestoredCondition(pod *corev1.Pod, status corev1.ConditionStatus, reason string) {
	setPodCondition(&pod.Status, corev1.PodCondition{
		Type:   corev1.PodConditionType(podcontract.RestoredCondition),
		Status: status,
		Reason: reason,
	})
}

func runningContainerStatus(name, containerID string) corev1.ContainerStatus {
	return corev1.ContainerStatus{
		Name:        name,
		ContainerID: "containerd://" + containerID,
		State:       corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
	}
}

// startContainerAgain makes the API server show pod's main container
// running as containerID, as kubelet does when the container starts again.
func startContainerAgain(t *testing.T, w *NodeController, pod *corev1.Pod, containerID string) *corev1.Pod {
	t.Helper()
	live := livePod(t, w, pod)
	live.Status.ContainerStatuses = []corev1.ContainerStatus{runningContainerStatus("main", containerID)}
	live, err := w.clientset.CoreV1().Pods(live.Namespace).UpdateStatus(context.Background(), live, metav1.UpdateOptions{})
	require.NoError(t, err)
	return live
}

func livePod(t *testing.T, w *NodeController, pod *corev1.Pod) *corev1.Pod {
	t.Helper()
	live, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(context.Background(), pod.Name, metav1.GetOptions{})
	require.NoError(t, err)
	return live
}
