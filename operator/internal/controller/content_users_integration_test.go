//go:build integration

// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlconfig "sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/yaml"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/ai-dynamo/snapshot/api/v1alpha1/crds"
)

// The content of a checkpoint stays while a second PodSnapshot names it, and
// goes with its last user. The test runs the real manager, so it covers the
// field index, the writes of the list and the precondition of the delete
// against an API server.
func TestContentIsDeletedWithItsLastUserAgainstAnAPIServer(t *testing.T) {
	var defs []*apiextensionsv1.CustomResourceDefinition
	// The check for the last user lists SharedSnapshots, so its CRD is installed.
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
	for _, namespace := range []string{"team-a", "team-b"} {
		require.NoError(t, cl.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}}))
	}

	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:     scheme,
		Metrics:    metricsserver.Options{BindAddress: "0"},
		Controller: ctrlconfig.Controller{SkipNameValidation: ptr.To(true)},
	})
	require.NoError(t, err)
	require.NoError(t, (&PodSnapshotReconciler{
		Client: mgr.GetClient(), NonCacheReadClient: mgr.GetAPIReader(), Recorder: record.NewFakeRecorder(100),
	}).SetupWithManager(mgr))
	managerCtx, stop := context.WithCancel(ctx)
	t.Cleanup(stop)
	go func() { _ = mgr.Start(managerCtx) }()

	current := func(snap *snapshotv1alpha1.PodSnapshot) *snapshotv1alpha1.PodSnapshot {
		stored := &snapshotv1alpha1.PodSnapshot{}
		if err := cl.Get(ctx, client.ObjectKeyFromObject(snap), stored); err != nil {
			return nil
		}
		return stored
	}
	hasFinalizer := func(snap *snapshotv1alpha1.PodSnapshot) bool {
		stored := current(snap)
		return stored != nil && controllerutil.ContainsFinalizer(stored, podSnapshotFinalizer)
	}
	bind := func(snap *snapshotv1alpha1.PodSnapshot, contentName string) {
		require.Eventually(t, func() bool { return hasFinalizer(snap) }, storeEventually, storeTick)
		// The operator also writes this status, so a write can get a conflict.
		require.Eventually(t, func() bool {
			stored := current(snap)
			stored.Status.BoundPodSnapshotContentName = ptr.To(contentName)
			return cl.Status().Update(ctx, stored) == nil
		}, storeEventually, storeTick)
	}
	list := func(content *snapshotv1alpha1.PodSnapshotContent) ([]snapshotv1alpha1.BoundPodSnapshot, bool) {
		stored := &snapshotv1alpha1.PodSnapshotContent{}
		if err := cl.Get(ctx, client.ObjectKeyFromObject(content), stored); err != nil {
			return nil, false
		}
		return stored.Status.BoundPodSnapshots, true
	}

	// The source pod is not scheduled, so the operator waits and creates no
	// content. The test creates the content and binds the PodSnapshot to it.
	require.NoError(t, cl.Create(ctx, &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "worker-0"},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "workload:latest"}}},
	}))
	owner := &snapshotv1alpha1.PodSnapshot{
		ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "owner"},
		Spec: snapshotv1alpha1.PodSnapshotSpec{
			Source: snapshotv1alpha1.PodSnapshotSource{PodRef: &snapshotv1alpha1.PodReference{Name: "worker-0", Containers: []string{"main"}}},
		},
	}
	require.NoError(t, cl.Create(ctx, owner))
	content := &snapshotv1alpha1.PodSnapshotContent{
		ObjectMeta: metav1.ObjectMeta{Name: "podsnapshotcontent-" + string(owner.UID)},
		Spec: snapshotv1alpha1.PodSnapshotContentSpec{
			PodSnapshotRef: &snapshotv1alpha1.PodSnapshotReference{Namespace: owner.Namespace, Name: owner.Name, UID: owner.UID},
			Source: &snapshotv1alpha1.PodSnapshotContentSource{
				PodRef:   snapshotv1alpha1.PodReference{Name: "worker-0", UID: "pod-uid", Containers: []string{"main"}},
				NodeName: "node-a",
			},
		},
	}
	require.NoError(t, cl.Create(ctx, content))
	bind(owner, content.Name)

	// The bound path adds the owner to the list of the content.
	require.Eventually(t, func() bool {
		bound, _ := list(content)
		return len(bound) == 1 && bound[0].UID == owner.UID
	}, storeEventually, storeTick)

	// A second PodSnapshot names the content in its status. It is not in the list.
	user := &snapshotv1alpha1.PodSnapshot{
		ObjectMeta: metav1.ObjectMeta{Namespace: "team-b", Name: "user"},
		Spec: snapshotv1alpha1.PodSnapshotSpec{
			Source: snapshotv1alpha1.PodSnapshotSource{SharedSnapshotRef: &snapshotv1alpha1.SharedSnapshotReference{Name: "shared"}},
		},
	}
	require.NoError(t, cl.Create(ctx, user))
	bind(user, content.Name)
	// The delete of the owner reads the index from the cache of the manager.
	require.Eventually(t, func() bool {
		named := &snapshotv1alpha1.PodSnapshotList{}
		err := mgr.GetClient().List(ctx, named, client.MatchingFields{podSnapshotBoundContentField: content.Name})
		return err == nil && len(named.Items) == 2
	}, storeEventually, storeTick)

	require.NoError(t, cl.Delete(ctx, owner))
	require.Eventually(t, func() bool { return current(owner) == nil }, storeEventually, storeTick)
	bound, exists := list(content)
	require.True(t, exists, "the content stays for the PodSnapshot that names it")
	assert.Empty(t, bound, "the owner is removed from the list")

	require.NoError(t, cl.Delete(ctx, user))
	require.Eventually(t, func() bool { return current(user) == nil }, storeEventually, storeTick)
	err = cl.Get(ctx, client.ObjectKeyFromObject(content), &snapshotv1alpha1.PodSnapshotContent{})
	assert.True(t, apierrors.IsNotFound(err), "the last user deletes the content")
}
