//go:build integration

// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlconfig "sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/yaml"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/ai-dynamo/snapshot/api/v1alpha1/crds"
)

// switchedArtifacts finds every artifact, or none.
type switchedArtifacts struct{ found atomic.Bool }

func (p *switchedArtifacts) ArtifactExists(context.Context, *snapshotv1alpha1.SnapshotStore, string) (bool, error) {
	return p.found.Load(), nil
}

// An import creates content that the API server admits, shares it with a
// second import of the same artifact, and deletes it with its last user. The
// test runs the real manager, so it covers the CRD rules for content with no
// source pod, the field indexes, the watches and the precondition of the
// delete against an API server.
func TestSharedSnapshotImportAgainstAnAPIServer(t *testing.T) {
	var defs []*apiextensionsv1.CustomResourceDefinition
	for _, def := range []string{
		crds.PodSnapshotCRD(), crds.PodSnapshotContentCRD(), crds.SnapshotStoreCRD(), crds.SharedSnapshotCRD(),
	} {
		var crd apiextensionsv1.CustomResourceDefinition
		require.NoError(t, yaml.Unmarshal([]byte(def), &crd))
		defs = append(defs, &crd)
	}
	env := &envtest.Environment{CRDs: defs}
	t.Cleanup(func() { assert.NoError(t, env.Stop()) })
	cfg, err := env.Start()
	require.NoError(t, err)

	scheme := runtime.NewScheme()
	require.NoError(t, snapshotv1alpha1.AddToScheme(scheme))
	require.NoError(t, corev1.AddToScheme(scheme))
	cl, err := client.New(cfg, client.Options{Scheme: scheme})
	require.NoError(t, err)
	ctx := t.Context()

	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:     scheme,
		Metrics:    metricsserver.Options{BindAddress: "0"},
		Controller: ctrlconfig.Controller{SkipNameValidation: ptr.To(true)},
	})
	require.NoError(t, err)
	require.NoError(t, (&PodSnapshotReconciler{
		Client: mgr.GetClient(), NonCacheReadClient: mgr.GetAPIReader(), Recorder: record.NewFakeRecorder(100),
	}).SetupWithManager(mgr))
	inStore := &switchedArtifacts{}
	require.NoError(t, (&SharedSnapshotReconciler{
		Client: mgr.GetClient(), APIReader: mgr.GetAPIReader(), Artifacts: inStore,
		DefaultStoreName: "default", BindingEnabled: true,
	}).SetupWithManager(mgr))
	managerCtx, stop := context.WithCancel(ctx)
	t.Cleanup(stop)
	go func() { _ = mgr.Start(managerCtx) }()

	// No store controller runs, so the test marks the store Ready.
	storeID := "store-v1-" + strings.Repeat("0a", 32)
	store := &snapshotv1alpha1.SnapshotStore{
		ObjectMeta: metav1.ObjectMeta{Name: "models"},
		Spec: snapshotv1alpha1.SnapshotStoreSpec{S3: &snapshotv1alpha1.S3StoreSpec{
			Endpoint: "https://s3.example.com", Region: "region-1", Bucket: "snapshots", Prefix: "models",
		}},
	}
	require.NoError(t, cl.Create(ctx, store))
	store.Status.StoreID = storeID
	meta.SetStatusCondition(&store.Status.Conditions, metav1.Condition{
		Type: snapshotv1alpha1.PodSnapshotConditionReady, Status: metav1.ConditionTrue, Reason: ReasonStoreReachable,
	})
	require.NoError(t, cl.Status().Update(ctx, store))

	artifacts := []snapshotv1alpha1.PublishedContainerArtifact{
		{ContainerName: "main", ArtifactHandle: "artifacts/origin-uid/containers/main"},
	}
	contentName := importedContentName(storeID, artifacts)
	create := func(name string, period int32) *snapshotv1alpha1.SharedSnapshot {
		shared := &snapshotv1alpha1.SharedSnapshot{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec: snapshotv1alpha1.SharedSnapshotSpec{
				AllowedNamespaces: snapshotv1alpha1.AllowedNamespaces{From: snapshotv1alpha1.NamespacesFromAll},
				Source: snapshotv1alpha1.SharedSnapshotSource{Storage: &snapshotv1alpha1.SharedSnapshotStorageSource{
					SnapshotStoreName: "models", Artifacts: artifacts,
				}},
				Containers: []snapshotv1alpha1.ContainerSnapshotConfig{{
					Name: "main",
					Lifecycle: &snapshotv1alpha1.SnapshotLifecycle{PostRestore: &snapshotv1alpha1.PostRestoreAction{
						PostRestoreHandler: snapshotv1alpha1.PostRestoreHandler{
							File: &snapshotv1alpha1.ControlFileAction{Path: "/tmp/restored"},
						},
						PeriodSeconds: period,
					}},
				}},
			},
		}
		require.NoError(t, cl.Create(ctx, shared))
		return shared
	}
	readyReason := func(name string) string {
		shared := &snapshotv1alpha1.SharedSnapshot{}
		if err := cl.Get(ctx, types.NamespacedName{Name: name}, shared); err != nil {
			return "missing"
		}
		if cond := meta.FindStatusCondition(shared.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionReady); cond != nil {
			return cond.Reason
		}
		return ""
	}
	eventuallyReason := func(name, reason string) {
		t.Helper()
		require.Eventually(t, func() bool { return readyReason(name) == reason }, storeEventually, storeTick,
			"SharedSnapshot %s: want reason %s, got %s", name, reason, readyReason(name))
	}
	content := func() *snapshotv1alpha1.PodSnapshotContent {
		stored := &snapshotv1alpha1.PodSnapshotContent{}
		if err := cl.Get(ctx, types.NamespacedName{Name: contentName}, stored); err != nil {
			return nil
		}
		return stored
	}
	listed := func() []string {
		stored := content()
		if stored == nil {
			return nil
		}
		names := make([]string, 0, len(stored.Status.SharedSnapshots))
		for _, bound := range stored.Status.SharedSnapshots {
			names = append(names, bound.Name)
		}
		return names
	}
	remove := func(shared *snapshotv1alpha1.SharedSnapshot) {
		t.Helper()
		require.NoError(t, cl.Delete(ctx, shared))
		require.Eventually(t, func() bool {
			return apierrors.IsNotFound(cl.Get(ctx, client.ObjectKeyFromObject(shared), &snapshotv1alpha1.SharedSnapshot{}))
		}, storeEventually, storeTick)
	}

	// The API server admits the content of an import: no source pod, no
	// PodSnapshot, a store with the policy Retain, and the artifact handles.
	first := create("first", 30)
	eventuallyReason("first", ReasonArtifactNotFound)
	created := content()
	require.NotNil(t, created)
	assert.True(t, created.IsImported())
	assert.Equal(t, snapshotv1alpha1.ReclaimPolicyRetain, created.Spec.Storage.ReclaimPolicy)
	assert.Equal(t, artifacts, created.Status.Storage.Artifacts)
	assert.Empty(t, created.Finalizers)
	assert.False(t, snapshotv1alpha1.IsPodSnapshotContentSucceeded(created))

	// A change of the spec starts the next attempt ahead of the retry delay.
	inStore.found.Store(true)
	require.NoError(t, cl.Get(ctx, client.ObjectKeyFromObject(first), first))
	first.Spec.AllowedNamespaces = snapshotv1alpha1.AllowedNamespaces{
		From: snapshotv1alpha1.NamespacesFromList, Names: []string{"team-a"},
	}
	require.NoError(t, cl.Update(ctx, first))
	eventuallyReason("first", ReasonSnapshotReady)
	assert.True(t, snapshotv1alpha1.IsPodSnapshotContentSucceeded(content()))

	// status.contentName is write-once.
	require.NoError(t, cl.Get(ctx, client.ObjectKeyFromObject(first), first))
	assert.Equal(t, contentName, first.Status.ContentName)
	first.Status.ContentName = "podsnapshotcontent-other"
	require.ErrorContains(t, cl.Status().Update(ctx, first), "write-once")

	// A PodSnapshot in an allowed namespace binds to the content through the
	// SharedSnapshot. One in another namespace waits.
	user := func(namespace, shared string) *snapshotv1alpha1.PodSnapshot {
		t.Helper()
		require.NoError(t, cl.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}}))
		snap := &snapshotv1alpha1.PodSnapshot{
			ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: "llama"},
			Spec: snapshotv1alpha1.PodSnapshotSpec{Source: snapshotv1alpha1.PodSnapshotSource{
				SharedSnapshotRef: &snapshotv1alpha1.SharedSnapshotReference{Name: shared},
			}},
		}
		require.NoError(t, cl.Create(ctx, snap))
		return snap
	}
	userReady := func(snap *snapshotv1alpha1.PodSnapshot) *metav1.Condition {
		stored := &snapshotv1alpha1.PodSnapshot{}
		if cl.Get(ctx, client.ObjectKeyFromObject(snap), stored) != nil {
			return nil
		}
		*snap = *stored
		return meta.FindStatusCondition(stored.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionReady)
	}
	allowed, refused := user("team-a", "first"), user("team-b", "first")
	require.Eventually(t, func() bool {
		ready := userReady(allowed)
		return ready != nil && ready.Status == metav1.ConditionTrue
	}, storeEventually, storeTick)
	assert.Equal(t, contentName, ptr.Deref(allowed.Status.BoundPodSnapshotContentName, ""))
	assert.True(t, content().ListsPodSnapshot(allowed))
	require.Eventually(t, func() bool {
		ready := userReady(refused)
		return ready != nil && ready.Reason == ReasonNamespaceNotAllowed
	}, storeEventually, storeTick)
	assert.False(t, content().ListsPodSnapshot(refused))

	// A change of allowedNamespaces wakes the PodSnapshot that waits.
	require.NoError(t, cl.Get(ctx, client.ObjectKeyFromObject(first), first))
	first.Spec.AllowedNamespaces.Names = []string{"team-a", "team-b"}
	require.NoError(t, cl.Update(ctx, first))
	require.Eventually(t, func() bool {
		ready := userReady(refused)
		return ready != nil && ready.Status == metav1.ConditionTrue
	}, storeEventually, storeTick)

	// A SharedSnapshot of a PodSnapshot uses the content of that PodSnapshot.
	// The PodSnapshot here is itself bound through a SharedSnapshot. A
	// SharedSnapshot whose PodSnapshot does not exist waits for it.
	share := func(name, namespace string) *snapshotv1alpha1.SharedSnapshot {
		t.Helper()
		shared := &snapshotv1alpha1.SharedSnapshot{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec: snapshotv1alpha1.SharedSnapshotSpec{
				AllowedNamespaces: snapshotv1alpha1.AllowedNamespaces{From: snapshotv1alpha1.NamespacesFromAll},
				Source: snapshotv1alpha1.SharedSnapshotSource{
					PodSnapshotRef: &snapshotv1alpha1.SharedPodSnapshotReference{Namespace: namespace, Name: "llama"},
				},
			},
		}
		require.NoError(t, cl.Create(ctx, shared))
		return shared
	}
	ofUser := share("of-user", "team-a")
	eventuallyReason("of-user", ReasonSnapshotReady)
	require.NoError(t, cl.Get(ctx, client.ObjectKeyFromObject(ofUser), ofUser))
	assert.Equal(t, contentName, ofUser.Status.ContentName)
	assert.ElementsMatch(t, []string{"first", "of-user"}, listed())
	waiting := share("waiting", "team-c")
	eventuallyReason("waiting", ReasonPodSnapshotNotFound)

	// The PodSnapshot that it waits for binds through of-user. That wakes the
	// SharedSnapshot, which then uses the same content.
	late := user("team-c", "of-user")
	eventuallyReason("waiting", ReasonSnapshotReady)
	assert.ElementsMatch(t, []string{"first", "of-user", "waiting"}, listed())

	// A SharedSnapshot of a PodSnapshot is a user of the content like an
	// import. Its delete removes only its entry.
	remove(ofUser)
	remove(waiting)
	require.NoError(t, cl.Delete(ctx, late))
	require.Eventually(t, func() bool {
		return apierrors.IsNotFound(cl.Get(ctx, client.ObjectKeyFromObject(late), &snapshotv1alpha1.PodSnapshot{}))
	}, storeEventually, storeTick)
	require.Eventually(t, func() bool { return assert.ObjectsAreEqual([]string{"first"}, listed()) }, storeEventually, storeTick)
	require.Eventually(t, func() bool { return len(content().Status.BoundPodSnapshots) == 2 }, storeEventually, storeTick)

	// A second import of the artifact uses the same content. One with other
	// container settings does not.
	second := create("second", 30)
	eventuallyReason("second", ReasonSnapshotReady)
	assert.ElementsMatch(t, []string{"first", "second"}, listed())
	third := create("third", 60)
	eventuallyReason("third", ReasonContainerSettingsDiffer)

	// The content stays while a SharedSnapshot uses it.
	require.NoError(t, cl.Get(ctx, client.ObjectKeyFromObject(first), first))
	remove(first)
	require.Eventually(t, func() bool { return assert.ObjectsAreEqual([]string{"second"}, listed()) }, storeEventually, storeTick)

	// A binding stays when its SharedSnapshot is deleted. A PodSnapshot that
	// is deleted leaves the list, and the content stays for its other users.
	for _, snap := range []*snapshotv1alpha1.PodSnapshot{allowed, refused} {
		ready := userReady(snap)
		require.NotNil(t, ready)
		assert.Equal(t, metav1.ConditionTrue, ready.Status)
		require.NoError(t, cl.Delete(ctx, snap))
		require.Eventually(t, func() bool {
			return apierrors.IsNotFound(cl.Get(ctx, client.ObjectKeyFromObject(snap), &snapshotv1alpha1.PodSnapshot{}))
		}, storeEventually, storeTick)
	}
	require.Eventually(t, func() bool { return len(content().Status.BoundPodSnapshots) == 0 }, storeEventually, storeTick)

	// The content goes with its last user. The delete wakes the third
	// SharedSnapshot, which then creates content with its own settings.
	remove(second)
	eventuallyReason("third", ReasonSnapshotReady)
	require.Eventually(t, func() bool { return assert.ObjectsAreEqual([]string{"third"}, listed()) }, storeEventually, storeTick)
	assert.Equal(t, int32(60), content().Spec.Containers[0].Lifecycle.PostRestore.PeriodSeconds)

	remove(third)
	require.Eventually(t, func() bool { return content() == nil }, storeEventually, storeTick)
}
