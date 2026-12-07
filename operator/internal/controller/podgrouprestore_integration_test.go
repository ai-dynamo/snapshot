//go:build integration

// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// TestRestoreClaimConflictsWithKubeletStatus checks the conditional Pod patch
// on the API server, including retrying from a fresh Pod.
func TestRestoreClaimConflictsWithKubeletStatus(t *testing.T) {
	t.Log("Restore Claim Conflicts With Kubelet Status")
	cl := startPodGroupEnvtest(t)
	ctx := t.Context()
	fixture := newRestoreFixture(t, []string{"a"})
	restore := fixture.attempt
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
		ContainerMappings: []snapshotv1alpha1.PodGroupRestoreContainerMapping{{Source: "main", Destination: "main"}},
	}
	recorder := record.NewFakeRecorder(10)
	r := &PodGroupRestoreReconciler{Client: cl, NonCacheReadClient: cl, Recorder: recorder}
	wrote, err := r.recordStatus(ctx, restore, snapshotv1alpha1.PodGroupRestoreStatus{Pods: []snapshotv1alpha1.PodGroupRestorePod{entry}})
	require.NoError(t, err)
	require.True(t, wrote)
	observed := restorePodObservation{pod: pod, entry: entry}
	renderClaim(restore, &observed, podcontract.ContainerMapping(entry.ContainerMappings[0]))
	require.NotNil(t, observed.claim)

	kubelet := pod.DeepCopy()
	kubelet.Status.Phase = corev1.PodRunning
	require.NoError(t, cl.Status().Update(ctx, kubelet))
	require.NoError(t, r.claimPods(ctx, restore, []restorePodObservation{observed}))
	require.NoError(t, cl.Get(ctx, client.ObjectKeyFromObject(pod), kubelet))
	assert.NotContains(t, kubelet.Annotations, podcontract.RestoreGroupUIDAnnotation)
	assert.Equal(t, corev1.PodRunning, kubelet.Status.Phase)
	assert.Empty(t, drainEvents(recorder), "a claim conflict only requeues")

	observed = restorePodObservation{pod: kubelet, entry: entry}
	renderClaim(restore, &observed, podcontract.ContainerMapping(entry.ContainerMappings[0]))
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

// TestRestoreRegistrationCapMatchesCRD ties the registration budget to the installed schema.
func TestRestoreRegistrationCapMatchesCRD(t *testing.T) {
	t.Log("Read the installed PodGroupRestore CRD and its registered Pod limit")
	cl := startPodGroupEnvtest(t)
	crd := &unstructured.Unstructured{}
	crd.SetAPIVersion("apiextensions.k8s.io/v1")
	crd.SetKind("CustomResourceDefinition")
	require.NoError(t, cl.Get(t.Context(), client.ObjectKey{Name: "podgrouprestores.nvidia.com"}, crd))
	versions, ok, err := unstructured.NestedSlice(crd.Object, "spec", "versions")
	require.NoError(t, err)
	require.True(t, ok)
	require.NotEmpty(t, versions)
	for _, version := range versions {
		maxItems, found, err := unstructured.NestedInt64(version.(map[string]any),
			"schema", "openAPIV3Schema", "properties", "status", "properties", "pods", "maxItems")
		require.NoError(t, err)
		require.True(t, found)
		assert.Equal(t, int64(maxRestorePods), maxItems)
	}
}

// TestRestoreFormationStatusWritesTogether checks that the formation status
// patch meets the API server's write-once rules.
func TestRestoreFormationStatusWritesTogether(t *testing.T) {
	t.Log("Restore Formation Status Writes Together")
	cl := startPodGroupEnvtest(t)
	ctx := t.Context()
	fixture := newRestoreFixture(t, []string{"b", "a"}, withRunningRestorePods)
	restore := fixture.attempt
	objects := fixture.objects()
	cached, _ := registrationReconciler(objects...)
	snapshot, err := resolveRestoreSnapshot(ctx, cached.Client, restore)
	require.NoError(t, err)
	candidates, err := cached.restoreCandidates(ctx, restore)
	require.NoError(t, err)
	observed, err := cached.resolveRestoreRegistrations(ctx, restore, snapshot, candidates)
	require.NoError(t, err)
	members, blocker, err := cached.evaluateFormation(ctx, cached.Client, observed)
	require.NoError(t, err)
	require.Nil(t, blocker)
	require.Len(t, members, 2)

	restore.Namespace = "default"
	restore.UID, restore.ResourceVersion = "", ""
	restore.Status = snapshotv1alpha1.PodGroupRestoreStatus{}
	require.NoError(t, cl.Create(ctx, restore))
	r := &PodGroupRestoreReconciler{Client: cl, Recorder: record.NewFakeRecorder(10)}
	// Report progress before any Pod has joined.
	waiting := deriveRestoreFormationStatus(restore, nil, nil, nil, nil, nil, nil, time.Now())
	countFormingRestoreMembers(&waiting, restorePodsObservation{source: observed.source})
	wrote, err := r.recordStatus(ctx, restore, waiting)
	require.NoError(t, err)
	require.True(t, wrote)
	require.NoError(t, cl.Get(ctx, client.ObjectKeyFromObject(restore), restore))
	assert.Equal(t, int32(2), restore.Status.TotalMembers)
	require.NotNil(t, restore.Status.JoinedMembers)
	assert.Zero(t, *restore.Status.JoinedMembers)

	formed := deriveRestoreFormationStatus(restore, observed.podRecords(), observed.pods, members, nil, nil, observed.source.content, time.Now())
	wrote, err = r.recordStatus(ctx, restore, formed)
	require.NoError(t, err)
	require.True(t, wrote)
	require.NoError(t, cl.Get(ctx, client.ObjectKeyFromObject(restore), restore))

	assert.True(t, meta.IsStatusConditionTrue(restore.Status.Conditions, snapshotv1alpha1.PodGroupConditionFormed))
	assert.Nil(t, meta.FindStatusCondition(restore.Status.Conditions, snapshotv1alpha1.PodGroupConditionAdmitted))
	assert.NotNil(t, restore.Status.FormationStartTime)
	require.NotNil(t, restore.Status.FormedTime)
	assert.NotNil(t, restore.Status.GroupContentRef)
	require.Len(t, restore.Status.Members, 2)
	assert.Equal(t, "b", restore.Status.Members[0].ID)
	assert.Equal(t, "a", restore.Status.Members[1].ID)
	assert.Equal(t, int32(2), restore.Status.TotalMembers)
	assert.Equal(t, ptr.To(int32(2)), restore.Status.JoinedMembers)
	require.NotNil(t, restore.Status.ReleasedMembers)
	assert.Zero(t, *restore.Status.ReleasedMembers)

	pins := podGroupRestoreObservation{deadline: restore.Status.FormedTime.Add(time.Hour)}
	for _, member := range members {
		pod := member.pod.DeepCopy()
		pod.Annotations[podcontract.RestoreGroupUIDAnnotation] = string(restore.UID)
		pins.members = append(pins.members, podGroupRestoreMemberObservation{pod: pod})
	}
	var refusal podGroupAdmission
	pins.pins, refusal = observeRestorePins(restore, pins.members)
	require.Len(t, pins.pins, len(restore.Status.Members))
	require.Equal(t, podGroupAdmission{}, refusal)
	wrote, err = r.recordStatus(ctx, restore, derivePodGroupRestoreStatus(restore, restore.Status.Pods, pins, refusal, time.Now()))
	require.NoError(t, err)
	require.True(t, wrote)
	require.NoError(t, cl.Get(ctx, client.ObjectKeyFromObject(restore), restore))
	require.Len(t, restore.Status.Members, 2)
	for i, member := range restore.Status.Members {
		assert.True(t, restoreMemberPinned(&member))
		assert.Equal(t, snapshotv1alpha1.RestorePhaseAdmitted, member.Phase)
		assert.Equal(t, members[i].entry.UID, member.Pod.UID)
	}

	later := metav1.NewTime(restore.Status.FormedTime.Add(time.Second))
	restore.Status.FormedTime = &later
	err = cl.Status().Update(ctx, restore)
	require.True(t, apierrors.IsInvalid(err), "%v", err)
	require.ErrorContains(t, err, "formedTime is write-once")
}

// TestRestoreCleanupConflictsWithNewRecord checks that the API server refuses
// cleanup based on a version that predates a Pod registration.
func TestRestoreCleanupConflictsWithNewRecord(t *testing.T) {
	t.Log("Restore Cleanup Conflicts With New Record")
	cl := startPodGroupEnvtest(t)
	ctx := t.Context()
	fixture := newRestoreFixture(t, []string{"a"})
	restore := fixture.attempt
	restore.Namespace = "default"
	restore.UID = ""
	require.NoError(t, cl.Create(ctx, restore))
	stale := restore.DeepCopy()

	pod := restoreRegistrationPod(t, "a")
	pod.Namespace = restore.Namespace
	pod.UID = ""
	require.NoError(t, cl.Create(ctx, pod))
	next := snapshotv1alpha1.PodGroupRestoreStatus{Pods: []snapshotv1alpha1.PodGroupRestorePod{{
		Name: pod.Name, UID: pod.UID, MemberID: "a",
	}}}
	r := &PodGroupRestoreReconciler{Client: cl, Recorder: record.NewFakeRecorder(10)}
	wrote, err := r.recordStatus(ctx, restore, next)
	require.NoError(t, err)
	require.True(t, wrote)
	err = r.cleanupRestore(ctx, stale)
	require.True(t, apierrors.IsConflict(err), "%v", err)

	got := &snapshotv1alpha1.PodGroupRestore{}
	require.NoError(t, cl.Get(ctx, client.ObjectKeyFromObject(restore), got))
	assert.True(t, got.DeletionTimestamp.IsZero())
	assert.Equal(t, next.Pods, got.Status.Pods)
}

// TestPodGroupWritesRejectStaleVersions checks every status writer and the finalizer
// against an intervening update on the API server.
func TestPodGroupWritesRejectStaleVersions(t *testing.T) {
	cl := startPodGroupEnvtest(t)
	group := pgGroup("a")
	fixture := newRestoreFixture(t, []string{"a"})
	restore := fixture.attempt
	finalizing := group.DeepCopy()
	finalizing.Name = "finalizing"
	finalizing.Finalizers = nil
	removingFinalizer := group.DeepCopy()
	removingFinalizer.Name = "removing-finalizer"
	removingFinalizer.Finalizers = []string{snapshotv1alpha1.PodGroupInUseFinalizer}
	snapshots := &PodGroupSnapshotReconciler{Client: cl, Recorder: record.NewFakeRecorder(10)}
	restores := &PodGroupRestoreReconciler{Client: cl, Recorder: record.NewFakeRecorder(10)}
	for _, test := range []struct {
		name string
		obj  client.Object
		edit func(*testing.T, client.Object) error
	}{
		{name: "snapshot status", obj: group, edit: func(t *testing.T, obj client.Object) error {
			return snapshots.recordStatus(t.Context(), obj.(*snapshotv1alpha1.PodGroupSnapshot),
				snapshotv1alpha1.PodGroupSnapshotStatus{TotalMembers: 1})
		}},
		{name: "content status", obj: pgGroupContent(group), edit: func(t *testing.T, obj client.Object) error {
			return snapshots.recordContentStatus(t.Context(), obj.(*snapshotv1alpha1.PodGroupSnapshotContent),
				snapshotv1alpha1.PodGroupSnapshotContentStatus{Conditions: []metav1.Condition{
					pgCondition(snapshotv1alpha1.PodGroupConditionReady, "Checkpointed"),
				}})
		}},
		{name: "restore status", obj: restore, edit: func(t *testing.T, obj client.Object) error {
			_, err := restores.recordStatus(t.Context(), obj.(*snapshotv1alpha1.PodGroupRestore),
				snapshotv1alpha1.PodGroupRestoreStatus{TotalMembers: 1})
			return err
		}},
		{name: "finalizer", obj: finalizing, edit: func(t *testing.T, obj client.Object) error {
			_, err := addPodGroupFinalizer(t.Context(), cl, obj)
			return err
		}},
		{name: "remove finalizer", obj: removingFinalizer, edit: func(t *testing.T, obj client.Object) error {
			return removePodGroupFinalizer(t.Context(), cl, obj)
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Log("Save a stale version, then persist a newer update")
			if test.obj.GetNamespace() != "" {
				test.obj.SetNamespace(metav1.NamespaceDefault)
			}
			test.obj.SetUID("")
			require.NoError(t, cl.Create(t.Context(), test.obj))
			stale := test.obj.DeepCopyObject().(client.Object)
			test.obj.SetAnnotations(map[string]string{"example.com/version": "newer"})
			require.NoError(t, cl.Update(t.Context(), test.obj))

			t.Log("Reject the stale write and preserve the stored object")
			require.True(t, apierrors.IsConflict(test.edit(t, stale)))
			got := test.obj.DeepCopyObject().(client.Object)
			require.NoError(t, cl.Get(t.Context(), client.ObjectKeyFromObject(test.obj), got))
			assert.Equal(t, test.obj, got)
		})
	}
}
