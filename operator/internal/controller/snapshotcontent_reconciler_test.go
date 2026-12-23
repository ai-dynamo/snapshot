// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"testing"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/ai-dynamo/snapshot/operator/internal/maintenance"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func snapshotContentTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, snapshotv1alpha1.AddToScheme(scheme))
	return scheme
}

type deleteContentCall struct {
	name string
	uid  types.UID
}

type fakeEnqueuer struct {
	calls   []deleteContentCall
	origins []deleteContentCall
}

func (f *fakeEnqueuer) EnqueueEnsureOrigin(name string, uid types.UID) {
	f.origins = append(f.origins, deleteContentCall{name: name, uid: uid})
}

func (f *fakeEnqueuer) EnqueueDeleteContent(name string, uid types.UID) {
	f.calls = append(f.calls, deleteContentCall{name: name, uid: uid})
}

// checkpointSource is the source of test content that took a checkpoint.
// Content with no source is imported content.
func checkpointSource() *snapshotv1alpha1.PodSnapshotContentSource {
	return &snapshotv1alpha1.PodSnapshotContentSource{
		PodRef:   snapshotv1alpha1.PodReference{Name: "source", Containers: []string{"main"}},
		NodeName: "node-a",
	}
}

func TestSnapshotContentReconcilerAddsFinalizer(t *testing.T) {
	content := &snapshotv1alpha1.PodSnapshotContent{
		ObjectMeta: metav1.ObjectMeta{
			Name: "content", UID: types.UID("uid-1"), ResourceVersion: "1", Finalizers: []string{"example.com/other"},
		},
		Spec: snapshotv1alpha1.PodSnapshotContentSpec{Source: checkpointSource()},
	}
	kubeClient := ctrlfake.NewClientBuilder().WithScheme(snapshotContentTestScheme(t)).WithObjects(content).Build()
	enqueuer := &fakeEnqueuer{}
	_, err := reconcileSnapshotContent(context.Background(), kubeClient, enqueuer, ctrl.Request{NamespacedName: client.ObjectKey{Name: content.Name}})
	require.NoError(t, err)

	current := &snapshotv1alpha1.PodSnapshotContent{}
	require.NoError(t, kubeClient.Get(context.Background(), client.ObjectKey{Name: content.Name}, current))
	assert.ElementsMatch(t, []string{"example.com/other", maintenance.PodSnapshotContentArtifactCleanupFinalizer}, current.Finalizers)
	assert.Empty(t, enqueuer.calls)
	assert.Equal(t, []deleteContentCall{{name: "content", uid: types.UID("uid-1")}}, enqueuer.origins,
		"the origin is written for a new content")
}

// Imported content created no directory in the store, so the operator prepares
// no cleanup for it.
func TestSnapshotContentReconcilerLeavesImportedContentAlone(t *testing.T) {
	content := &snapshotv1alpha1.PodSnapshotContent{ObjectMeta: metav1.ObjectMeta{
		Name: "imported", UID: types.UID("uid-imported"), ResourceVersion: "1", Finalizers: []string{"example.com/other"},
	}}
	require.True(t, content.IsImported())
	kubeClient := ctrlfake.NewClientBuilder().WithScheme(snapshotContentTestScheme(t)).WithObjects(content).Build()
	enqueuer := &fakeEnqueuer{}

	_, err := reconcileSnapshotContent(context.Background(), kubeClient, enqueuer, ctrl.Request{NamespacedName: client.ObjectKey{Name: content.Name}})
	require.NoError(t, err)

	current := &snapshotv1alpha1.PodSnapshotContent{}
	require.NoError(t, kubeClient.Get(context.Background(), client.ObjectKey{Name: content.Name}, current))
	assert.Equal(t, []string{"example.com/other"}, current.Finalizers, "imported content gets no cleanup finalizer")
	assert.Equal(t, "1", current.ResourceVersion, "imported content is not written")
	assert.Empty(t, enqueuer.origins, "imported content gets no origin")
	assert.Empty(t, enqueuer.calls)
}

// Imported content with the cleanup finalizer goes to the cleanup work, which
// releases it. The finalizer does not hold its deletion forever.
func TestSnapshotContentReconcilerEnqueuesDeleteOfImportedContentWithFinalizer(t *testing.T) {
	now := metav1.Now()
	content := &snapshotv1alpha1.PodSnapshotContent{ObjectMeta: metav1.ObjectMeta{
		Name: "imported", UID: types.UID("uid-imported"), ResourceVersion: "1", DeletionTimestamp: &now,
		Finalizers: []string{maintenance.PodSnapshotContentArtifactCleanupFinalizer},
	}}
	require.True(t, content.IsImported())
	kubeClient := ctrlfake.NewClientBuilder().WithScheme(snapshotContentTestScheme(t)).WithObjects(content).Build()
	enqueuer := &fakeEnqueuer{}

	_, err := reconcileSnapshotContent(context.Background(), kubeClient, enqueuer, ctrl.Request{NamespacedName: client.ObjectKey{Name: content.Name}})
	require.NoError(t, err)

	assert.Equal(t, []deleteContentCall{{name: "imported", uid: types.UID("uid-imported")}}, enqueuer.calls)
	assert.Empty(t, enqueuer.origins)
}

func TestSnapshotContentReconcilerNoopWhenFinalizerAlreadyPresent(t *testing.T) {
	content := &snapshotv1alpha1.PodSnapshotContent{
		ObjectMeta: metav1.ObjectMeta{
			Name: "content", UID: types.UID("uid-2"), ResourceVersion: "1",
			Finalizers: []string{maintenance.PodSnapshotContentArtifactCleanupFinalizer},
		},
		Spec: snapshotv1alpha1.PodSnapshotContentSpec{Source: checkpointSource()},
	}
	kubeClient := ctrlfake.NewClientBuilder().WithScheme(snapshotContentTestScheme(t)).WithObjects(content).Build()
	enqueuer := &fakeEnqueuer{}
	_, err := reconcileSnapshotContent(context.Background(), kubeClient, enqueuer, ctrl.Request{NamespacedName: client.ObjectKey{Name: content.Name}})
	require.NoError(t, err)
	assert.Empty(t, enqueuer.calls)
	assert.Len(t, enqueuer.origins, 1, "content bound before this release gets its origin")
}

func TestSnapshotContentReconcilerEnqueuesDeleteContentWhenFinalizerPresent(t *testing.T) {
	now := metav1.Now()
	content := &snapshotv1alpha1.PodSnapshotContent{ObjectMeta: metav1.ObjectMeta{
		Name: "content", UID: types.UID("uid-3"), ResourceVersion: "1", DeletionTimestamp: &now,
		Finalizers: []string{"example.com/other", maintenance.PodSnapshotContentArtifactCleanupFinalizer},
	}}
	kubeClient := ctrlfake.NewClientBuilder().WithScheme(snapshotContentTestScheme(t)).WithObjects(content).Build()
	enqueuer := &fakeEnqueuer{}
	_, err := reconcileSnapshotContent(context.Background(), kubeClient, enqueuer, ctrl.Request{NamespacedName: client.ObjectKey{Name: content.Name}})
	require.NoError(t, err)

	require.Len(t, enqueuer.calls, 1)
	assert.Equal(t, deleteContentCall{name: "content", uid: types.UID("uid-3")}, enqueuer.calls[0])
	assert.Empty(t, enqueuer.origins, "a content that is being deleted gets no origin")

	current := &snapshotv1alpha1.PodSnapshotContent{}
	require.NoError(t, kubeClient.Get(context.Background(), client.ObjectKey{Name: content.Name}, current))
	assert.Contains(t, current.Finalizers, maintenance.PodSnapshotContentArtifactCleanupFinalizer)
}

func TestSnapshotContentReconcilerNoopWhenDeletingWithoutFinalizer(t *testing.T) {
	now := metav1.Now()
	content := &snapshotv1alpha1.PodSnapshotContent{ObjectMeta: metav1.ObjectMeta{
		Name: "content", UID: types.UID("uid-4"), ResourceVersion: "1", DeletionTimestamp: &now,
		Finalizers: []string{"example.com/other"},
	}}
	kubeClient := ctrlfake.NewClientBuilder().WithScheme(snapshotContentTestScheme(t)).WithObjects(content).Build()
	enqueuer := &fakeEnqueuer{}
	_, err := reconcileSnapshotContent(context.Background(), kubeClient, enqueuer, ctrl.Request{NamespacedName: client.ObjectKey{Name: content.Name}})
	require.NoError(t, err)
	assert.Empty(t, enqueuer.calls)
}

func TestSnapshotContentReconcilerIgnoresMissingContent(t *testing.T) {
	kubeClient := ctrlfake.NewClientBuilder().WithScheme(snapshotContentTestScheme(t)).Build()
	enqueuer := &fakeEnqueuer{}
	_, err := reconcileSnapshotContent(context.Background(), kubeClient, enqueuer, ctrl.Request{NamespacedName: client.ObjectKey{Name: "missing"}})
	require.NoError(t, err)
	assert.Empty(t, enqueuer.calls)
	require.False(t, apierrors.IsNotFound(err)) // IgnoreNotFound already applied
}
