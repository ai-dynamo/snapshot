// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// restoreFixture starts with a ready source and a fresh attempt.
type restoreFixture struct {
	snapshot       *snapshotv1alpha1.PodGroupSnapshot
	content        *snapshotv1alpha1.PodGroupSnapshotContent
	memberContents []*snapshotv1alpha1.PodSnapshotContent
	attempt        *snapshotv1alpha1.PodGroupRestore
	pods, agents   []*corev1.Pod
	includeAttempt bool
}

type restoreFixtureOption func(*testing.T, *restoreFixture, []string)

func newRestoreFixture(t *testing.T, ids []string, options ...restoreFixtureOption) restoreFixture {
	t.Helper()
	snapshot := checkpointRequest(ids...)
	record := checkpointRecord(snapshot)
	snapshot.Status.BoundGroupContentRef = &snapshotv1alpha1.ObjectIdentity{Name: record.Name, UID: record.UID}
	snapshot.Status.Conditions = []metav1.Condition{groupTestCondition(snapshotv1alpha1.PodGroupConditionReady, "Checkpointed")}
	var memberContents []*snapshotv1alpha1.PodSnapshotContent
	for _, id := range ids {
		content := &snapshotv1alpha1.PodSnapshotContent{
			ObjectMeta: metav1.ObjectMeta{Name: "content-" + id, UID: types.UID("content-uid-" + id)},
			Spec: snapshotv1alpha1.PodSnapshotContentSpec{
				PodGroup: groupContentMembership(record, id),
				Source: &snapshotv1alpha1.PodSnapshotContentSource{
					PodRef: snapshotv1alpha1.PodReference{Containers: []string{"main"}},
				},
			},
		}
		record.Status.Members = append(record.Status.Members, snapshotv1alpha1.PodGroupSnapshotContentMemberStatus{
			ID: id, Content: snapshotv1alpha1.ObjectIdentity{Name: content.Name, UID: content.UID},
		})
		memberContents = append(memberContents, content)
	}
	pod := declaredRestorePod("a")
	declaration, err := podcontract.ParseGroupRestoreDeclaration(pod.Annotations, pod.Labels)
	require.NoError(t, err)
	creator := PodGroupRestoreCreator{RestoreDeadline: time.Hour, FormationTimeout: 30 * time.Minute}
	attempt := creator.newRestore(snapshot, declaration)
	attempt.UID = "attempt-uid"

	fixture := restoreFixture{snapshot: snapshot, content: record, memberContents: memberContents, attempt: attempt}
	for _, option := range options {
		option(t, &fixture, ids)
	}
	return fixture
}

func withRunningRestorePods(t *testing.T, f *restoreFixture, ids []string) {
	t.Helper()
	f.includeAttempt = true
	for i, id := range ids {
		pod := restoreTargetPod(t, id)
		pod.Spec.NodeName = "node-" + id
		pod.Status.PodIP = fmt.Sprintf("10.0.0.%d", i+1)
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name: "main", ContainerID: "containerd://" + id,
			State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
		}}
		pod.Annotations[podcontract.RestoreGroupUIDAnnotation] = string(f.attempt.UID)
		f.attempt.Status.Pods = append(f.attempt.Status.Pods, snapshotv1alpha1.PodGroupRestorePod{
			Name: pod.Name, UID: pod.UID, MemberID: id, Claimed: true,
			ContainerMappings: []snapshotv1alpha1.PodGroupRestoreContainerMapping{{Source: "main", Destination: "main"}},
		})
		agent := testNodeAgent(pod.Spec.NodeName, true, ptr.To(podGroupProtocolVersion))
		f.pods = append(f.pods, pod)
		f.agents = append(f.agents, agent)
	}

}

func withFormedRestore(t *testing.T, f *restoreFixture, ids []string) {
	t.Helper()
	withRunningRestorePods(t, f, ids)
	now := metav1.Now()
	f.attempt.Status.FormedTime = now.DeepCopy()
	f.attempt.Status.FormationStartTime = now.DeepCopy()
	content := f.content
	f.attempt.Status.GroupContentRef = &snapshotv1alpha1.ObjectIdentity{Name: content.Name, UID: content.UID}
	f.attempt.Status.Conditions = []metav1.Condition{groupTestCondition(snapshotv1alpha1.PodGroupConditionFormed,
		snapshotv1alpha1.PodGroupReasonGroupFormed)}
	for _, entry := range f.attempt.Status.Pods {
		f.attempt.Status.Members = append(f.attempt.Status.Members, snapshotv1alpha1.PodGroupRestoreMemberStatus{
			ID: entry.MemberID, Pod: snapshotv1alpha1.ObjectIdentity{Name: entry.Name, UID: entry.UID},
			ContainerMappings: entry.ContainerMappings, Phase: snapshotv1alpha1.RestorePhasePending,
		})
	}

}

// objects seeds a store. Tests change the named fields before creating it.
func (f restoreFixture) objects() []client.Object {
	var objects []client.Object
	if f.snapshot != nil {
		objects = append(objects, f.snapshot)
	}
	if f.content != nil {
		objects = append(objects, f.content)
	}
	for _, content := range f.memberContents {
		objects = append(objects, content)
	}
	if f.includeAttempt {
		objects = append(objects, f.attempt)
	}
	for i, pod := range f.pods {
		objects = append(objects, pod, f.agents[i])
	}
	return objects
}

// restoreReconcilerWithAPIServer lets a test seed different cache and API server observations.
func restoreReconcilerWithAPIServer(cached, live []client.Object) (*PodGroupRestoreReconciler, *record.FakeRecorder) {
	return restoreReconcilerWithClients(restoreClients(cached, live))
}

func restoreClients(cached, live []client.Object) (client.WithWatch, client.WithWatch) {
	return restoreStore(cached...), restoreStore(live...)
}

func restoreStartedReport() corev1.PodCondition {
	return corev1.PodCondition{
		Type: podcontract.RestoreStartedCondition, Status: corev1.ConditionTrue, LastTransitionTime: testMemberStartTime(),
	}
}

func restoreReleasedReport() corev1.PodCondition {
	return corev1.PodCondition{
		Type: podcontract.RestoredCondition, Status: corev1.ConditionTrue, Reason: podcontract.RestoreReasonSucceeded,
	}
}

func restoreFailedReport() corev1.PodCondition {
	return corev1.PodCondition{
		Type: podcontract.RestoredCondition, Status: corev1.ConditionFalse, Reason: podcontract.RestoreReasonFailed,
		Message: "agent restore failed",
	}
}
