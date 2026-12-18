// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

func nonTargetTerminationFixture() (*snapshotv1alpha1.PodSnapshotContent, *corev1.Pod, *corev1.Node) {
	content := makeWorkOrder("podsnapshotcontent-x", "node-a", "x")
	content.Spec.Source.NodeUID = "node-uid"
	content.Status.Conditions = []metav1.Condition{{
		Type: snapshotv1alpha1.PodSnapshotConditionFailed, Status: metav1.ConditionTrue,
	}}
	pod := makeSourcePod()
	pod.Annotations = map[string]string{podcontract.NonTargetArtifactContainersAnnotation: "saver"}
	pod.Spec.RestartPolicy = corev1.RestartPolicyNever
	pod.Spec.Containers = append(pod.Spec.Containers, corev1.Container{Name: "saver"})
	pod.Status.Phase = corev1.PodFailed
	pod.Status.ContainerStatuses = append(pod.Status.ContainerStatuses, corev1.ContainerStatus{
		Name: "saver", ContainerID: "containerd://saver-id",
		State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{}},
	})
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a", UID: "node-uid"}}
	return content, pod, node
}

func TestNodeAgentRecordsNonTargetArtifactTermination(t *testing.T) {
	content, pod, node := nonTargetTerminationFixture()
	w := makeNodeController(t, &fakeCheckpointer{}, content, pod, node)
	w.nowFn = func() time.Time { return time.Unix(100, 0).UTC() }
	w.runtime = &fakeRuntime{containerStateFn: func(_ context.Context, id string) (runtimeapi.ContainerState, error) {
		assert.Equal(t, "saver-id", id)
		return runtimeapi.ContainerState_CONTAINER_EXITED, nil
	}}

	require.NoError(t, w.reconcileCapture(context.Background(), content.Name))
	got := &snapshotv1alpha1.PodSnapshotContent{}
	require.NoError(t, w.client.Get(context.Background(), client.ObjectKeyFromObject(content), got))
	proof := got.Status.NonTargetArtifactsStopped
	require.NotNil(t, proof)
	assert.Equal(t, pod.UID, proof.SourcePodUID)
	assert.Equal(t, node.UID, proof.SourceNodeUID)
	assert.True(t, proof.ObservedAt.Time.Equal(time.Unix(100, 0).UTC()))
	assert.Equal(t, []snapshotv1alpha1.NonTargetArtifactContainerTermination{{
		Name: "saver", ContainerID: "containerd://saver-id",
	}}, proof.Containers)
}

func TestNodeAgentFailsClosedWithoutNonTargetArtifactTerminationProof(t *testing.T) {
	for _, tc := range []struct {
		name     string
		mutate   func(*snapshotv1alpha1.PodSnapshotContent, *corev1.Pod, *corev1.Node)
		state    runtimeapi.ContainerState
		stateErr error
		wantErr  bool
	}{
		{name: "writer still running", state: runtimeapi.ContainerState_CONTAINER_RUNNING},
		{name: "runtime state unknown", state: runtimeapi.ContainerState_CONTAINER_UNKNOWN},
		{name: "runtime read fails", stateErr: errors.New("runtime unavailable"), wantErr: true},
		{name: "same-named replacement node", state: runtimeapi.ContainerState_CONTAINER_EXITED,
			mutate: func(_ *snapshotv1alpha1.PodSnapshotContent, _ *corev1.Pod, node *corev1.Node) {
				node.UID = "replacement-node"
			}},
		{name: "source Pod is not terminal", state: runtimeapi.ContainerState_CONTAINER_EXITED,
			mutate: func(_ *snapshotv1alpha1.PodSnapshotContent, pod *corev1.Pod, _ *corev1.Node) {
				pod.Status.Phase = corev1.PodRunning
			}},
		{name: "writer identity is missing", state: runtimeapi.ContainerState_CONTAINER_EXITED,
			mutate: func(_ *snapshotv1alpha1.PodSnapshotContent, pod *corev1.Pod, _ *corev1.Node) {
				pod.Status.ContainerStatuses[1].ContainerID = ""
			}},
		{name: "content has no pinned node UID", state: runtimeapi.ContainerState_CONTAINER_EXITED,
			mutate: func(content *snapshotv1alpha1.PodSnapshotContent, _ *corev1.Pod, _ *corev1.Node) {
				content.Spec.Source.NodeUID = ""
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			content, pod, node := nonTargetTerminationFixture()
			if tc.mutate != nil {
				tc.mutate(content, pod, node)
			}
			w := makeNodeController(t, &fakeCheckpointer{}, content, pod, node)
			w.runtime = &fakeRuntime{containerStateFn: func(context.Context, string) (runtimeapi.ContainerState, error) {
				return tc.state, tc.stateErr
			}}
			err := w.reconcileCapture(context.Background(), content.Name)
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			got := &snapshotv1alpha1.PodSnapshotContent{}
			require.NoError(t, w.client.Get(context.Background(), client.ObjectKeyFromObject(content), got))
			assert.Nil(t, got.Status.NonTargetArtifactsStopped)
		})
	}
}

func TestNodeAgentDoesNotInferTerminationFromMissingObjects(t *testing.T) {
	for _, tc := range []struct {
		name    string
		objects func(*snapshotv1alpha1.PodSnapshotContent, *corev1.Pod, *corev1.Node) []client.Object
	}{
		{name: "source Pod missing", objects: func(content *snapshotv1alpha1.PodSnapshotContent, _ *corev1.Pod, node *corev1.Node) []client.Object {
			return []client.Object{content, node}
		}},
		{name: "source Node missing", objects: func(content *snapshotv1alpha1.PodSnapshotContent, pod *corev1.Pod, _ *corev1.Node) []client.Object {
			return []client.Object{content, pod}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			content, pod, node := nonTargetTerminationFixture()
			objects := tc.objects(content, pod, node)
			w := makeNodeController(t, &fakeCheckpointer{}, objects...)
			w.runtime = &fakeRuntime{containerStateFn: func(context.Context, string) (runtimeapi.ContainerState, error) {
				return runtimeapi.ContainerState_CONTAINER_EXITED, nil
			}}

			require.NoError(t, w.reconcileCapture(context.Background(), content.Name))
			got := &snapshotv1alpha1.PodSnapshotContent{}
			require.NoError(t, w.client.Get(context.Background(), client.ObjectKeyFromObject(content), got))
			assert.Nil(t, got.Status.NonTargetArtifactsStopped)
		})
	}
}
