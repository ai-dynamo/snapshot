//go:build integration

// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/yaml"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/ai-dynamo/snapshot/api/v1alpha1/crds"
)

func TestSnapshotNodeCacheControllerAgainstAnAPIServer(t *testing.T) {
	var defs []*apiextensionsv1.CustomResourceDefinition
	for _, def := range crds.All() {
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
	require.NoError(t, cl.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team-a"}}))

	// The manager trims the Node as the operator does.
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:  scheme,
		Metrics: metricsserver.Options{BindAddress: "0"},
		Cache: cache.Options{ByObject: map[client.Object]cache.ByObject{
			&corev1.Node{}: {Transform: TrimNodeForCache},
		}},
	})
	require.NoError(t, err)
	require.NoError(t, (&SnapshotNodeCacheReconciler{Client: mgr.GetClient(), NonCacheReadClient: mgr.GetAPIReader(), MaxStoreFills: 1, Now: time.Now}).SetupWithManager(mgr))
	managerCtx, stop := context.WithCancel(ctx)
	t.Cleanup(stop)
	go func() { _ = mgr.Start(managerCtx) }()

	node := func(name string, labels map[string]string) *corev1.Node {
		return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels}}
	}
	pool := map[string]string{"example.com/pool": "a"}
	require.NoError(t, cl.Create(ctx, node("node-a", pool)))
	require.NoError(t, cl.Create(ctx, node("node-b", nil)))

	content := contentFor("snapcontent-warm", "default", "store-v1-"+strings.Repeat("a", 64))
	content.Spec.PodSnapshotRef = snapshotv1alpha1.PodSnapshotReference{Namespace: "team-a", Name: "llm-warm"}
	content.Spec.Source = snapshotv1alpha1.PodSnapshotContentSource{
		NodeName: "node-b", PodRef: snapshotv1alpha1.PodReference{Name: "source", Containers: []string{"main"}},
	}
	content.Spec.Storage.ReclaimPolicy = snapshotv1alpha1.ReclaimPolicyDelete
	require.NoError(t, cl.Create(ctx, content))
	snapshot := &snapshotv1alpha1.PodSnapshot{
		ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "llm-warm"},
		Spec: snapshotv1alpha1.PodSnapshotSpec{Source: snapshotv1alpha1.PodSnapshotSource{
			PodRef: snapshotv1alpha1.PodReference{Name: "source", Containers: []string{"main"}},
		}},
	}
	require.NoError(t, cl.Create(ctx, snapshot))
	snapshot.Status.BoundPodSnapshotContentName = &content.Name
	require.NoError(t, cl.Status().Update(ctx, snapshot))
	policy := &snapshotv1alpha1.SnapshotCachePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-pool-a"},
		Spec: snapshotv1alpha1.SnapshotCachePolicySpec{
			NodeSelector: pool,
			Snapshots:    []snapshotv1alpha1.CachePolicySnapshot{{Namespace: "team-a"}},
		},
	}
	require.NoError(t, cl.Create(ctx, policy))

	// listed returns the content UIDs in the object of a node, or nil when
	// the node has no object.
	listed := func(name string) []string {
		nodeCache := &snapshotv1alpha1.SnapshotNodeCache{}
		if err := cl.Get(ctx, types.NamespacedName{Name: name}, nodeCache); err != nil {
			require.True(t, apierrors.IsNotFound(err), "get cache: %v", err)
			return nil
		}
		uids := []string{}
		for _, entry := range nodeCache.Spec.Snapshots {
			uids = append(uids, entry.ContentUID)
		}
		return uids
	}
	missing := func(name string) bool {
		err := cl.Get(ctx, types.NamespacedName{Name: name}, &snapshotv1alpha1.SnapshotNodeCache{})
		if apierrors.IsNotFound(err) {
			return true
		}
		require.NoError(t, err)
		return false
	}

	var selectedUID types.UID
	require.Eventually(t, func() bool {
		cache := &snapshotv1alpha1.SnapshotNodeCache{}
		err := cl.Get(ctx, types.NamespacedName{Name: "node-a"}, cache)
		if apierrors.IsNotFound(err) {
			return false
		}
		require.NoError(t, err)
		require.Empty(t, cache.Spec.Snapshots)
		selectedUID = cache.UID
		return true
	}, storeEventually, storeTick)
	require.True(t, missing("node-b"))
	t.Run("a copy is listed when its content becomes Ready", func(t *testing.T) {
		require.NoError(t, cl.Create(ctx, &snapshotv1alpha1.SnapshotCachePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "probe"},
			Spec: snapshotv1alpha1.SnapshotCachePolicySpec{
				Snapshots: []snapshotv1alpha1.CachePolicySnapshot{{Namespace: "team-a"}},
			},
		}))
		meta.SetStatusCondition(&content.Status.Conditions, metav1.Condition{
			Type: snapshotv1alpha1.PodSnapshotConditionReady, Status: metav1.ConditionTrue, Reason: "Ready",
		})
		require.NoError(t, cl.Status().Update(ctx, content))
		require.Eventually(t, func() bool { return len(listed("node-b")) == 1 }, storeEventually, storeTick)
	})

	t.Run("a selected node gets its object", func(t *testing.T) {
		require.Eventually(t, func() bool { return len(listed("node-a")) == 1 }, storeEventually, storeTick)
		nodeCache := &snapshotv1alpha1.SnapshotNodeCache{}
		require.NoError(t, cl.Get(ctx, types.NamespacedName{Name: "node-a"}, nodeCache))
		assert.Equal(t, selectedUID, nodeCache.UID)
		assert.Equal(t, []snapshotv1alpha1.NodeCacheSnapshot{{
			Namespace: "team-a", Name: "llm-warm", ContentUID: string(content.UID), ContentName: "snapcontent-warm",
			Policies: []string{"gpu-pool-a", "probe"},
		}}, nodeCache.Spec.Snapshots)
	})

	t.Run("a Ready node that reports gets a source until its copy is Ready", func(t *testing.T) {
		hasSource := func(name string) bool {
			nodeCache := &snapshotv1alpha1.SnapshotNodeCache{}
			err := cl.Get(ctx, types.NamespacedName{Name: name}, nodeCache)
			require.NoError(t, err)
			sources := 0
			for _, entry := range nodeCache.Spec.Snapshots {
				if entry.Source != nil {
					sources++
				}
			}
			require.LessOrEqual(t, sources, 1)
			return sources == 1
		}
		ready := node("node-a", nil)
		require.NoError(t, cl.Get(ctx, types.NamespacedName{Name: "node-a"}, ready))
		ready.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}
		require.NoError(t, cl.Status().Update(ctx, ready))
		nodeCache := &snapshotv1alpha1.SnapshotNodeCache{}
		require.NoError(t, cl.Get(ctx, types.NamespacedName{Name: "node-a"}, nodeCache))
		nodeCache.Status.UpdatedAt = &metav1.Time{Time: time.Now()}
		require.NoError(t, cl.Status().Update(ctx, nodeCache))
		require.Eventually(t, func() bool { return hasSource("node-a") }, storeEventually, storeTick)

		waiting := node("node-b", nil)
		require.NoError(t, cl.Get(ctx, types.NamespacedName{Name: "node-b"}, waiting))
		waiting.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}
		require.NoError(t, cl.Status().Update(ctx, waiting))
		waitingCache := &snapshotv1alpha1.SnapshotNodeCache{}
		require.NoError(t, cl.Get(ctx, types.NamespacedName{Name: "node-b"}, waitingCache))
		waitingCache.Status.UpdatedAt = &metav1.Time{Time: time.Now()}
		require.NoError(t, cl.Status().Update(ctx, waitingCache))
		require.False(t, hasSource("node-b"))

		require.NoError(t, cl.Get(ctx, types.NamespacedName{Name: "node-a"}, nodeCache))
		nodeCache.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{{
			ContentUID: string(content.UID), State: snapshotv1alpha1.NodeCacheCopyReady,
		}}
		require.NoError(t, cl.Status().Update(ctx, nodeCache))
		require.Eventually(t, func() bool { return !hasSource("node-a") && hasSource("node-b") && len(listed("node-a")) == 1 }, storeEventually, storeTick)
	})

	t.Run("the list follows the policies", func(t *testing.T) {
		require.NoError(t, cl.Delete(ctx, &snapshotv1alpha1.SnapshotCachePolicy{ObjectMeta: metav1.ObjectMeta{Name: "probe"}}))
		require.Eventually(t, func() bool { return missing("node-b") }, storeEventually, storeTick)
		require.Eventually(t, func() bool {
			nodeCache := &snapshotv1alpha1.SnapshotNodeCache{}
			return cl.Get(ctx, types.NamespacedName{Name: "node-a"}, nodeCache) == nil &&
				len(nodeCache.Spec.Snapshots) == 1 && len(nodeCache.Spec.Snapshots[0].Policies) == 1
		}, storeEventually, storeTick)
	})

	t.Run("an unselected node keeps its object until it reports no copy", func(t *testing.T) {
		nodeCache := &snapshotv1alpha1.SnapshotNodeCache{}
		require.NoError(t, cl.Get(ctx, types.NamespacedName{Name: "node-a"}, nodeCache))
		nodeCache.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{{
			ContentUID: string(content.UID), State: snapshotv1alpha1.NodeCacheCopyReady,
		}}
		require.NoError(t, cl.Status().Update(ctx, nodeCache))

		require.NoError(t, cl.Delete(ctx, policy))
		require.Eventually(t, func() bool {
			uids := listed("node-a")
			return uids != nil && len(uids) == 0
		}, storeEventually, storeTick)

		require.NoError(t, cl.Get(ctx, types.NamespacedName{Name: "node-a"}, nodeCache))
		nodeCache.Status.Snapshots = nil
		require.NoError(t, cl.Status().Update(ctx, nodeCache))
		require.Eventually(t, func() bool { return missing("node-a") }, storeEventually, storeTick)
	})

	t.Run("the object goes with its Node", func(t *testing.T) {
		policy.ResourceVersion = ""
		require.NoError(t, cl.Create(ctx, policy))
		require.Eventually(t, func() bool { return len(listed("node-a")) == 1 }, storeEventually, storeTick)

		require.NoError(t, cl.Delete(ctx, node("node-a", nil)))
		require.Eventually(t, func() bool { return missing("node-a") }, storeEventually, storeTick)
	})
}
