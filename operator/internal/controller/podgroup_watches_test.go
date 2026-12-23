// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// TestSnapshotDependencyWatches checks source, record, member-name and agent events.
func TestSnapshotDependencyWatches(t *testing.T) {
	group := checkpointRequest("a")
	group.Name = "group.with.dots"
	group.Status.Conditions = []metav1.Condition{{
		Type: snapshotv1alpha1.PodGroupConditionAdmitted, Status: metav1.ConditionFalse,
		Reason: snapshotv1alpha1.PodGroupReasonAgentNotReady,
	}}
	other := checkpointRequest("b")
	other.UID = "other-uid"
	r, _ := checkpointReconciler(sharedCheckpointClients(group, other))
	want := []reconcile.Request{{NamespacedName: client.ObjectKeyFromObject(group)}}

	t.Log("Map each snapshot dependency to the waiting request")
	assert.Equal(t, want, r.groupContentToPodGroupSnapshot(t.Context(), checkpointRecord(group)))
	assert.Equal(t, want, r.sourcePodToPodGroupSnapshots(t.Context(), checkpointSourcePod("a", "")))
	assert.Equal(t, want, memberToPodGroupSnapshot(t.Context(), checkpointChild(group, 0)))
	assert.Equal(t, want, listRequests(t.Context(), r.Client, &snapshotv1alpha1.PodGroupSnapshotList{}, client.MatchingFields{podGroupAgentWaitField: "true"}))

	t.Log("Ignore agent churn that does not change admission")
	events := podGroupAgentEvents(r.AgentNamespace, r.AgentSelector)
	agent := testNodeAgent("node-a", false, ptr.To(podGroupProtocolVersion))
	ready := testNodeAgent("node-a", true, ptr.To(podGroupProtocolVersion))
	assert.False(t, events.Update(event.UpdateEvent{ObjectOld: agent, ObjectNew: agent.DeepCopy()}))
	assert.True(t, events.Update(event.UpdateEvent{ObjectOld: agent, ObjectNew: ready}))
	assert.False(t, events.Create(event.CreateEvent{Object: &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: agent.Namespace}}}))
}

// TestRestoreDependencyWatches verifies that late member content wakes
// a forming attempt even when the snapshot's Ready status stays unchanged.
func TestRestoreDependencyWatches(t *testing.T) {
	fixture := newRestoreFixture(t, []string{"a"})
	attempt := fixture.attempt
	attempt.Status.Conditions = []metav1.Condition{{
		Type: snapshotv1alpha1.PodGroupConditionFormed, Status: metav1.ConditionFalse,
		Reason: snapshotv1alpha1.PodGroupReasonNodeNotGroupCapable,
	}}
	member := fixture.memberContents[0]
	fixture.memberContents = nil
	record := fixture.content
	other := attempt.DeepCopy()
	other.Name, other.UID, other.Spec.SnapshotRef.UID = "other-restore", "other-uid", "another-snapshot"
	other.Status.Conditions = nil
	pod := restoreTargetPod(t, "a")
	r, _ := restoreReconciler(append(fixture.objects(), attempt, other, pod)...)
	want := []reconcile.Request{{NamespacedName: client.ObjectKeyFromObject(attempt)}}

	t.Log("Select only the attempt waiting for this snapshot and the agents")
	assert.Equal(t, want, listRequests(t.Context(), r.Client, &snapshotv1alpha1.PodGroupRestoreList{}, client.MatchingFields{podGroupAgentWaitField: "true"}))
	assert.Equal(t, want, r.contentToGroupRestores(t.Context(), record))

	t.Log("Wait for the member content, then resolve its mapping on arrival")
	waiting := reconcileRegistration(t, r, attempt)
	requireFormationReason(t, waiting, snapshotv1alpha1.PodGroupReasonSnapshotNotReady, "")
	require.NoError(t, r.Create(t.Context(), member))
	assert.Equal(t, want, r.contentToGroupRestores(t.Context(), member))
	got := reconcileRegistration(t, r, attempt)
	require.Len(t, got.Status.Pods, 1)
	assert.Len(t, got.Status.Pods[0].ContainerMappings, 1)
}
