// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	clientgotesting "k8s.io/client-go/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ai-dynamo/snapshot/agent/internal/executor"
	"github.com/ai-dynamo/snapshot/agent/internal/nsmount"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/api/compat"
	"github.com/ai-dynamo/snapshot/api/podcontract"
)

func TestRestoreRecordOfKeepsEachReachedDestination(t *testing.T) {
	record := restoreRecordOf([]restoreResult{
		{destination: "engine-0", state: restoreResultSucceeded, containerID: "containerd://abc"},
		{destination: "engine-1", state: restoreResultFailed, containerID: "def"},
		{destination: "engine-2", state: restoreResultFailed, reason: "agent panicked restoring this container"},
	})

	assert.Equal(t, map[string]string{"engine-0": "abc", "engine-1": "def"}, record)
}

func TestRestoreRecordIsKeptPerPod(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	other := pod.DeepCopy()
	other.UID = "other-pod-uid"
	w := makeTestController(t, pod)
	_, handled := w.restoreRecord(pod)
	require.False(t, handled, "a restore that has not ended has no record")

	w.keepRestoreRecord(pod, map[string]string{"main": "abc"})

	record, handled := w.restoreRecord(pod)
	assert.True(t, handled)
	assert.Equal(t, map[string]string{"main": "abc"}, record)
	_, handled = w.restoreRecord(other)
	assert.False(t, handled)
}

func TestKeepRestoreRecordKeepsANilRecordAsEmpty(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	w := makeTestController(t, pod)

	w.keepRestoreRecord(pod, nil)

	record, handled := w.restoreRecord(pod)
	assert.True(t, handled)
	assert.NotNil(t, record)
	assert.Empty(t, record)
}

func TestWriteRestoreRecordAnnotatesTheLiveAndTheLocalPod(t *testing.T) {
	tests := []struct {
		name   string
		record map[string]string
		want   string
	}{
		{name: "restored container", record: map[string]string{"main": "abc"}, want: "main=abc"},
		{name: "no container", want: ""},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
			w := makeTestController(t, pod)
			pod.Annotations = nil

			require.NoError(t, w.writeRestoreRecord(context.Background(), pod, test.record))

			live, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(context.Background(), pod.Name, metav1.GetOptions{})
			require.NoError(t, err)
			recorded, ok := live.Annotations[podcontract.RestoreContainerIDsAnnotation]
			assert.True(t, ok)
			assert.Equal(t, test.want, recorded)
			assert.Equal(t, "snapshot-a", live.Annotations[podcontract.RestoreFromAnnotation])
			assert.Equal(t, map[string]string{podcontract.RestoreContainerIDsAnnotation: test.want}, pod.Annotations)
		})
	}
}

func TestWriteRestoreRecordLeavesTheLocalPodWhenThePatchFails(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	w := makeTestController(t, pod)
	w.clientset.(*fake.Clientset).PrependReactor("patch", "pods", func(clientgotesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("annotation update failed")
	})

	err := w.writeRestoreRecord(context.Background(), pod, map[string]string{"main": "abc"})

	assert.EqualError(t, err, "record the restored containers: annotation update failed")
	assert.NotContains(t, pod.Annotations, podcontract.RestoreContainerIDsAnnotation)
}

func TestRestoreRecordsTheContainerBeforeTheCondition(t *testing.T) {
	w, pod := succeedingRestore(t)

	processQueuedRestorePod(t, w, pod)

	recordAt, conditionAt := -1, -1
	for i, action := range w.clientset.(*fake.Clientset).Actions() {
		patch, ok := action.(clientgotesting.PatchAction)
		switch {
		case !ok:
		case strings.Contains(string(patch.GetPatch()), podcontract.RestoreContainerIDsAnnotation):
			recordAt = i
		case strings.Contains(string(patch.GetPatch()), `"reason":"RestoreSucceeded"`):
			conditionAt = i
		}
	}
	require.NotEqual(t, -1, recordAt, "the restored container must be recorded")
	require.NotEqual(t, -1, conditionAt, "the restore must end")
	assert.Less(t, recordAt, conditionAt)

	live, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(context.Background(), pod.Name, metav1.GetOptions{})
	require.NoError(t, err)
	assert.Equal(t, "main="+testContainerID, live.Annotations[podcontract.RestoreContainerIDsAnnotation])
	record, handled := w.restoreRecord(pod)
	assert.True(t, handled)
	assert.Equal(t, map[string]string{"main": testContainerID}, record)
}

func TestRestoreDoesNotEndWhenTheRecordFails(t *testing.T) {
	w, pod := succeedingRestore(t)
	w.clientset.(*fake.Clientset).PrependReactor("patch", "pods", func(action clientgotesting.Action) (bool, runtime.Object, error) {
		patch := action.(clientgotesting.PatchAction)
		if strings.Contains(string(patch.GetPatch()), podcontract.RestoreContainerIDsAnnotation) {
			return true, nil, errors.New("annotation update failed")
		}
		return false, nil, nil
	})

	processQueuedRestorePod(t, w, pod)

	assert.False(t, w.restoreHandled(pod))
	assert.True(t, sawEventReason(w.clientset.(*fake.Clientset), restoreStatusUpdateFailedReason))
	live, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(context.Background(), pod.Name, metav1.GetOptions{})
	require.NoError(t, err)
	condition := restoredPodCondition(live)
	require.NotNil(t, condition)
	assert.Equal(t, podcontract.RestoreReasonInProgress, condition.Reason)
}

func TestEarlyRestoreEndRecordsNoContainer(t *testing.T) {
	tests := []struct {
		name string
		end  func(*NodeController, *corev1.Pod)
	}{
		{
			name: "failed preflight",
			end: func(w *NodeController, pod *corev1.Pod) {
				w.failRestorePod(context.Background(), pod, errors.New("PodSnapshot snapshot-a not found"))
			},
		},
		{
			name: "refusal",
			end: func(w *NodeController, pod *corev1.Pod) {
				w.refuseRestore(context.Background(), pod, &compat.IncompatibleError{
					Mismatches: []compat.Mismatch{{Check: "cpu-arch", Source: "amd64", Target: "arm64"}},
				})
			},
		},
		{
			name: "panic",
			end: func(w *NodeController, pod *corev1.Pod) {
				w.failRestoreAfterPanic(context.Background(), client.ObjectKeyFromObject(pod), pod, errors.New("panic: boom"))
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
			w := makeTestController(t, pod)

			test.end(w, pod)

			live, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(context.Background(), pod.Name, metav1.GetOptions{})
			require.NoError(t, err)
			recorded, ok := live.Annotations[podcontract.RestoreContainerIDsAnnotation]
			assert.True(t, ok, "an early end must still be recorded")
			assert.Empty(t, recorded)
			record, handled := w.restoreRecord(pod)
			assert.True(t, handled)
			assert.Empty(t, record)
		})
	}
}

func TestTerminalRestorePodKeepsItsRecordAfterAnAgentRestart(t *testing.T) {
	tests := []struct {
		name        string
		annotations map[string]string
		want        map[string]string
	}{
		{
			name:        "recorded by this agent",
			annotations: map[string]string{podcontract.RestoreContainerIDsAnnotation: "main=" + testContainerID},
			want:        map[string]string{"main": testContainerID},
		},
		{
			name: "restored by an older agent",
			want: map[string]string{},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
			for key, value := range test.annotations {
				pod.Annotations[key] = value
			}
			pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
				Type:   corev1.PodConditionType(podcontract.RestoredCondition),
				Status: corev1.ConditionTrue,
				Reason: podcontract.RestoreReasonSucceeded,
			})
			w := makeTestController(t, pod)

			processQueuedRestorePod(t, w, pod)

			record, handled := w.restoreRecord(pod)
			assert.True(t, handled)
			assert.Equal(t, test.want, record)
		})
	}
}

// succeedingRestore returns a controller whose restore of the returned Pod's
// main container succeeds.
func succeedingRestore(t *testing.T) (*NodeController, *corev1.Pod) {
	t.Helper()
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	snapshot, content := readySnapshotObjects()
	w := makeTestController(t, pod, snapshot, content)
	path, err := nsmount.ResolveArtifactPath(w.config.Storage.BasePath, string(content.UID), "main")
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(path, 0o700))
	w.restoreFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
		return executor.RestoreResult{PlaceholderHostPID: 4242, RestoredPID: 1}, nil
	}
	return w, pod
}
