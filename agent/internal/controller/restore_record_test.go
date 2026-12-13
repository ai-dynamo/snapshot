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
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	clientgotesting "k8s.io/client-go/testing"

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

			written, err := w.writeRestoreRecord(context.Background(), pod, test.record)
			require.NoError(t, err)

			live, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(context.Background(), pod.Name, metav1.GetOptions{})
			require.NoError(t, err)
			assert.Equal(t, live, written)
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

	_, err := w.writeRestoreRecord(context.Background(), pod, map[string]string{"main": "abc"})

	assert.EqualError(t, err, "record the restored containers: annotation update failed")
	assert.NotContains(t, pod.Annotations, podcontract.RestoreContainerIDsAnnotation)
}

func TestWriteRestoreRecordIsFencedOnThePodItRead(t *testing.T) {
	for _, test := range []struct {
		name, resourceVersion string
	}{
		{name: "observed version", resourceVersion: "7"},
		{name: "no version"},
	} {
		t.Run(test.name, func(t *testing.T) {
			pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
			w := makeTestController(t, pod)
			pod.ResourceVersion = test.resourceVersion
			var sent corev1.Pod
			w.clientset.(*fake.Clientset).PrependReactor("patch", "pods", func(action clientgotesting.Action) (bool, runtime.Object, error) {
				return false, nil, json.Unmarshal(action.(clientgotesting.PatchAction).GetPatch(), &sent)
			})

			_, err := w.writeRestoreRecord(context.Background(), pod, map[string]string{"main": "abc"})

			require.NoError(t, err)
			assert.Equal(t, pod.UID, sent.UID)
			assert.Equal(t, test.resourceVersion, sent.ResourceVersion)
		})
	}
}
