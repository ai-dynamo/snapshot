// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr/funcr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	corev1listers "k8s.io/client-go/listers/core/v1"
	clientgotesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"

	"github.com/ai-dynamo/snapshot/api/podcontract"
)

func TestRestartedDestinations(t *testing.T) {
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
			name:       "lists only the restarted destinations, sorted",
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

			assert.Equal(t, test.want, w.restartedDestinations(pod))
			record, kept := w.restoreRecord(pod)
			assert.Equal(t, test.wantRecord != nil, kept)
			assert.Equal(t, test.wantRecord, record)
		})
	}
}

func TestContainerRestarted(t *testing.T) {
	inProgress := func(pod *corev1.Pod) *corev1.Pod {
		setRestoredCondition(pod, corev1.ConditionFalse, podcontract.RestoreReasonInProgress)
		return pod
	}
	tests := []struct {
		name        string
		pod         *corev1.Pod
		inMemory    map[string]string
		want        bool
		wantHandled bool
	}{
		{
			name:        "an ended restore whose container restarted",
			pod:         endedRestorePod("main=first", "second"),
			want:        true,
			wantHandled: true,
		},
		{
			name:        "a handled restore that the cache still shows in progress",
			pod:         inProgress(endedRestorePod("main=first", "second")),
			inMemory:    map[string]string{"main": "first"},
			want:        true,
			wantHandled: true,
		},
		{
			name:        "an ended restore whose container still runs",
			pod:         endedRestorePod("main=first", "first"),
			wantHandled: true,
		},
		{
			name: "a restore in progress with the previous record on the Pod",
			pod:  inProgress(endedRestorePod("main=first", "second")),
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			w := makeTestController(t, test.pod)
			if test.inMemory != nil {
				w.keepRestoreRecord(test.pod, test.inMemory)
			}

			assert.Equal(t, test.want, w.containerRestarted(test.pod))
			assert.Equal(t, test.wantHandled, w.restoreHandled(test.pod))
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
			name:         "a destination restarted",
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

func TestSetRestoreInProgressNamesTheRestartedDestinations(t *testing.T) {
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

func TestSetRestoreInProgressIsFencedOnThePodItRead(t *testing.T) {
	cached := endedRestorePod("main=first", "second")
	cached.ResourceVersion = "10"
	w := makeTestController(t, cached)
	w.keepRestoreRecord(cached, map[string]string{"main": "first"})
	var sent corev1.Pod
	w.clientset.(*fake.Clientset).PrependReactor("patch", "pods", func(action clientgotesting.Action) (bool, runtime.Object, error) {
		patch := action.(clientgotesting.PatchAction)
		if patch.GetSubresource() != "status" {
			return false, nil, nil
		}
		if err := json.Unmarshal(patch.GetPatch(), &sent); err != nil {
			return true, nil, err
		}
		return true, nil, apierrors.NewConflict(patch.GetResource().GroupResource(), cached.Name, errors.New("Pod changed"))
	})

	require.Error(t, w.setRestoreInProgress(context.Background(), cached))

	assert.Equal(t, cached.UID, sent.UID)
	assert.Equal(t, "10", sent.ResourceVersion)
	assert.True(t, w.restoreHandled(cached))
	assert.False(t, sawEventReason(w.clientset.(*fake.Clientset), restoreRepeatedReason))
	assert.False(t, sawEventReason(w.clientset.(*fake.Clientset), restoreStatusUpdateFailedReason))
}

func TestContainerReplaced(t *testing.T) {
	tests := []struct {
		name   string
		cached func(*corev1.Pod) *corev1.Pod
		want   bool
	}{
		{
			name:   "runs the restored container",
			cached: func(pod *corev1.Pod) *corev1.Pod { return pod },
		},
		{
			name: "runs another container",
			cached: func(pod *corev1.Pod) *corev1.Pod {
				pod.Status.ContainerStatuses[0].ContainerID = "containerd://ctr-new"
				return pod
			},
			want: true,
		},
		{
			name: "runs no container",
			cached: func(pod *corev1.Pod) *corev1.Pod {
				pod.Status.ContainerStatuses[0].ContainerID = "containerd://ctr-new"
				pod.Status.ContainerStatuses[0].State = corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{}}
				return pod
			},
		},
		{
			name: "another Pod has the name",
			cached: func(pod *corev1.Pod) *corev1.Pod {
				pod.UID = "other-uid"
				pod.Status.ContainerStatuses[0].ContainerID = "containerd://ctr-new"
				return pod
			},
		},
		{
			name:   "gone from the cache",
			cached: func(*corev1.Pod) *corev1.Pod { return nil },
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
			w := makeTestController(t, nil)
			indexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
			if cached := test.cached(pod.DeepCopy()); cached != nil {
				require.NoError(t, indexer.Add(cached))
			}
			w.restorePodLister = corev1listers.NewPodLister(indexer)
			op := w.newRestoreOperation(pod, &restorePlan{artifact: &restoreArtifact{}}, "main", testContainerID, time.Now())

			assert.Equal(t, test.want, op.containerReplaced())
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
