//go:build integration

// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// TestRestoreClaimConflictsWithKubeletStatus checks the conditional Pod patch
// on the API server, including retrying from a fresh Pod.
func TestRestoreClaimConflictsWithKubeletStatus(t *testing.T) {
	cl := startPodGroupEnvtest(t)
	ctx := t.Context()
	restore, _ := restoreRegistrationFixtures(t, "a")
	restore.Namespace = "default"
	restore.UID = ""
	require.NoError(t, cl.Create(ctx, restore))
	pod := restoreRegistrationPod(t, "a")
	pod.Namespace = restore.Namespace
	pod.UID = ""
	require.NoError(t, cl.Create(ctx, pod))
	require.NoError(t, cl.Get(ctx, client.ObjectKeyFromObject(pod), pod))

	entry := snapshotv1alpha1.PodGroupRestorePod{
		Name: pod.Name, UID: pod.UID, MemberID: "a",
		ContainerMappings: []snapshotv1alpha1.ContainerMapping{{Source: "main", Destination: "main"}},
	}
	recorder := record.NewFakeRecorder(10)
	r := &PodGroupRestoreReconciler{Client: cl, NonCacheReadClient: cl, Recorder: recorder}
	require.NoError(t, r.recordStatus(ctx, restore, snapshotv1alpha1.PodGroupRestoreStatus{Pods: []snapshotv1alpha1.PodGroupRestorePod{entry}}))
	observed := restorePodObservation{pod: pod, entry: entry}
	r.prepareClaim(restore, &observed, podcontract.ContainerMapping(entry.ContainerMappings[0]))
	require.NotNil(t, observed.claim)

	kubelet := pod.DeepCopy()
	kubelet.Status.Phase = corev1.PodRunning
	require.NoError(t, cl.Status().Update(ctx, kubelet))
	err := r.claimPods(ctx, restore, []restorePodObservation{observed})
	require.True(t, apierrors.IsConflict(err), "%v", err)
	require.NoError(t, cl.Get(ctx, client.ObjectKeyFromObject(pod), kubelet))
	assert.NotContains(t, kubelet.Annotations, podcontract.RestoreGroupUIDAnnotation)
	assert.Equal(t, corev1.PodRunning, kubelet.Status.Phase)
	assert.Empty(t, drainEvents(recorder), "a claim conflict only requeues")

	observed = restorePodObservation{pod: kubelet, entry: entry}
	r.prepareClaim(restore, &observed, podcontract.ContainerMapping(entry.ContainerMappings[0]))
	require.NotNil(t, observed.claim)
	require.NoError(t, r.claimPods(ctx, restore, []restorePodObservation{observed}))
	got := &corev1.Pod{}
	require.NoError(t, cl.Get(ctx, client.ObjectKeyFromObject(pod), got))
	want := pod.DeepCopy()
	want.Annotations[podcontract.RestoreGroupUIDAnnotation] = string(restore.UID)
	assert.Equal(t, want.Annotations, got.Annotations)
	assert.Equal(t, pod.Spec, got.Spec)
	assert.Equal(t, corev1.PodRunning, got.Status.Phase)
}
