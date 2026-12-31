//go:build integration

// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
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
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	ctrlconfig "sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/yaml"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/ai-dynamo/snapshot/api/v1alpha1/crds"
)

// Reject one grant without changing its object. The normal queue must retry it.
type nodeCacheAdmissionClient struct {
	client.Client
	rejected atomic.Bool
}

func (c *nodeCacheAdmissionClient) Update(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
	if cache, ok := obj.(*snapshotv1alpha1.SnapshotNodeCache); ok && cache.Spec.Source != nil && c.rejected.CompareAndSwap(false, true) {
		return apierrors.NewForbidden(schema.GroupResource{Group: "nvidia.com", Resource: "snapshotnodecaches"}, cache.Name, fmt.Errorf("temporary admission rejection"))
	}
	return c.Client.Update(ctx, obj, opts...)
}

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

	t.Run("grant delivery after timeout", func(t *testing.T) { testDelayedGrant(t, cl) })
	orphan := &snapshotv1alpha1.SnapshotNodeCache{ObjectMeta: metav1.ObjectMeta{Name: "startup-orphan"}}
	require.NoError(t, cl.Create(ctx, orphan))

	var managerDone chan error
	var managed *nodeCacheAdmissionClient
	startManager := func() func() {
		t.Helper()
		// The manager trims the Node as the operator does.
		mgr, err := ctrl.NewManager(cfg, ctrl.Options{
			Controller: ctrlconfig.Controller{SkipNameValidation: ptr.To(true)},
			Scheme:     scheme,
			Metrics:    metricsserver.Options{BindAddress: "0"},
			Cache: cache.Options{ByObject: map[client.Object]cache.ByObject{
				&corev1.Node{}: {Transform: TrimNodeForCache},
			}},
		})
		require.NoError(t, err)
		managed = &nodeCacheAdmissionClient{Client: mgr.GetClient()}
		require.NoError(t, (&SnapshotNodeCacheReconciler{Client: managed, NonCacheReadClient: mgr.GetAPIReader(), MaxStoreFills: 1, Now: time.Now}).SetupWithManager(mgr))
		managerCtx, stop := context.WithCancel(ctx)
		managerDone = make(chan error, 1)
		shutdown := sync.OnceFunc(func() {
			stop()
			select {
			case err := <-managerDone:
				assert.NoError(t, err, "manager stopped with an error")
			case <-time.After(storeEventually):
				t.Error("manager did not stop before envtest cleanup")
			}
		})
		t.Cleanup(shutdown)
		go func() { managerDone <- mgr.Start(managerCtx) }()
		return shutdown
	}
	shutdown := startManager()

	node := func(name string, labels map[string]string) *corev1.Node {
		return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels}}
	}
	pool := map[string]string{"example.com/pool": "a"}
	require.NoError(t, cl.Create(ctx, node("node-a", pool)))
	require.NoError(t, cl.Create(ctx, node("node-b", nil)))

	content := contentFor("snapcontent-warm", "default", "store-v1-"+strings.Repeat("a", 64))
	content.Spec.PodSnapshotRef = &snapshotv1alpha1.PodSnapshotReference{Namespace: "team-a", Name: "llm-warm"}
	content.Spec.Source = &snapshotv1alpha1.PodSnapshotContentSource{
		NodeName: "node-b", PodRef: snapshotv1alpha1.PodReference{Name: "source", Containers: []string{"main"}},
	}
	content.Spec.Storage.ReclaimPolicy = snapshotv1alpha1.ReclaimPolicyDelete
	require.NoError(t, cl.Create(ctx, content))
	snapshot := &snapshotv1alpha1.PodSnapshot{
		ObjectMeta: metav1.ObjectMeta{Namespace: "team-a", Name: "llm-warm"},
		Spec: snapshotv1alpha1.PodSnapshotSpec{Source: snapshotv1alpha1.PodSnapshotSource{
			PodRef: &snapshotv1alpha1.PodReference{Name: "source", Containers: []string{"main"}},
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

	// Poll synchronously so all assertions and accepted objects belong to the
	// calling test goroutine. Only NotFound is absence; an empty cache is present.
	awaitCache := func(t *testing.T, name string, matches func(*snapshotv1alpha1.SnapshotNodeCache) bool) *snapshotv1alpha1.SnapshotNodeCache {
		t.Helper()
		var accepted *snapshotv1alpha1.SnapshotNodeCache
		err := wait.PollUntilContextTimeout(ctx, storeTick, storeEventually, true, func(ctx context.Context) (bool, error) {
			select {
			case err := <-managerDone:
				managerDone <- err
				return false, fmt.Errorf("manager exited before cache %s converged: %v", name, err)
			default:
			}
			current := &snapshotv1alpha1.SnapshotNodeCache{}
			err := cl.Get(ctx, types.NamespacedName{Name: name}, current)
			if apierrors.IsNotFound(err) {
				current = nil
			} else if err != nil {
				return false, err
			}
			if !matches(current) {
				return false, nil
			}
			accepted = current
			return true, nil
		})
		require.NoError(t, err, "cache %s did not converge", name)
		return accepted
	}
	present := func(count int) func(*snapshotv1alpha1.SnapshotNodeCache) bool {
		return func(obj *snapshotv1alpha1.SnapshotNodeCache) bool {
			return obj != nil && len(obj.Spec.Snapshots) == count
		}
	}
	missing := func(obj *snapshotv1alpha1.SnapshotNodeCache) bool { return obj == nil }
	selectedUID := awaitCache(t, "node-a", present(0)).UID
	awaitCache(t, "node-b", missing)

	awaitCache(t, orphan.Name, missing)
	t.Run("a copy is listed when its content becomes Ready", func(t *testing.T) {
		require.NoError(t, cl.Create(ctx, &snapshotv1alpha1.SnapshotCachePolicy{
			ObjectMeta: metav1.ObjectMeta{Name: "probe"},
			Spec: snapshotv1alpha1.SnapshotCachePolicySpec{
				Snapshots: []snapshotv1alpha1.CachePolicySnapshot{{Namespace: "team-a"}},
			},
		}))
		awaitCache(t, "node-b", present(0))
		meta.SetStatusCondition(&content.Status.Conditions, metav1.Condition{
			Type: snapshotv1alpha1.PodSnapshotConditionReady, Status: metav1.ConditionTrue, Reason: "Ready",
		})
		require.NoError(t, cl.Status().Update(ctx, content))
		awaitCache(t, "node-b", present(1))
	})

	t.Run("a selected node gets its object", func(t *testing.T) {
		awaitCache(t, "node-a", present(1))
		nodeCache := &snapshotv1alpha1.SnapshotNodeCache{}
		require.NoError(t, cl.Get(ctx, types.NamespacedName{Name: "node-a"}, nodeCache))
		assert.Equal(t, selectedUID, nodeCache.UID)
		assert.Equal(t, []snapshotv1alpha1.NodeCacheSnapshot{{
			Namespace: "team-a", Name: "llm-warm", ContentUID: string(content.UID), ArtifactUID: string(content.UID), ContentName: "snapcontent-warm",
			Policies: []string{"gpu-pool-a", "probe"},
		}}, nodeCache.Spec.Snapshots)
	})

	t.Run("binding updates withdraw and select the copy", func(t *testing.T) {
		snapshot.Status.BoundPodSnapshotContentName = nil
		require.NoError(t, cl.Status().Update(ctx, snapshot))
		awaitCache(t, "node-a", present(0))
		awaitCache(t, "node-b", present(0))

		snapshot.Status.BoundPodSnapshotContentName = &content.Name
		require.NoError(t, cl.Status().Update(ctx, snapshot))
		awaitCache(t, "node-a", present(1))
		awaitCache(t, "node-b", present(1))
	})

	t.Run("content readiness updates withdraw and select the copy", func(t *testing.T) {
		for _, status := range []metav1.ConditionStatus{metav1.ConditionFalse, metav1.ConditionTrue} {
			meta.SetStatusCondition(&content.Status.Conditions, metav1.Condition{
				Type: snapshotv1alpha1.PodSnapshotConditionReady, Status: status, Reason: "ReadinessChanged",
			})
			require.NoError(t, cl.Status().Update(ctx, content))
			count := 0
			if status == metav1.ConditionTrue {
				count = 1
			}
			awaitCache(t, "node-a", present(count))
			awaitCache(t, "node-b", present(count))
		}
	})

	t.Run("snapshot labels and policy selectors change selection", func(t *testing.T) {
		probe := &snapshotv1alpha1.SnapshotCachePolicy{}
		require.NoError(t, cl.Get(ctx, types.NamespacedName{Name: "probe"}, probe))
		setSelector := func(value string) {
			t.Helper()
			for _, selected := range []*snapshotv1alpha1.SnapshotCachePolicy{policy, probe} {
				selected.Spec.Snapshots[0].Selector = map[string]string{"preheat": value}
				require.NoError(t, cl.Update(ctx, selected))
			}
		}
		setSelector("true")
		awaitCache(t, "node-a", present(0))
		awaitCache(t, "node-b", present(0))

		for _, value := range []string{"true", "false", "true"} {
			snapshot.Labels = map[string]string{"preheat": value}
			require.NoError(t, cl.Update(ctx, snapshot))
			count := 0
			if value == "true" {
				count = 1
			}
			awaitCache(t, "node-a", present(count))
			awaitCache(t, "node-b", present(count))
		}

		setSelector("false")
		awaitCache(t, "node-a", present(0))
		awaitCache(t, "node-b", present(0))
		setSelector("true")
		awaitCache(t, "node-a", present(1))
		awaitCache(t, "node-b", present(1))
	})

	t.Run("a Ready node gets a source after initialization", func(t *testing.T) {
		hasSource := func(obj *snapshotv1alpha1.SnapshotNodeCache) bool {
			return obj != nil && obj.Spec.Source != nil
		}
		ready := node("node-a", nil)
		require.NoError(t, cl.Get(ctx, types.NamespacedName{Name: "node-a"}, ready))
		ready.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}
		require.NoError(t, cl.Status().Update(ctx, ready))
		nodeCache := awaitCache(t, "node-a", present(1))
		require.Nil(t, nodeCache.Spec.Source)
		nodeCache.Status.Initialized = true
		require.NoError(t, cl.Status().Update(ctx, nodeCache))
		nodeCache = awaitCache(t, "node-a", hasSource)
		require.True(t, nodeCache.Status.Initialized)
		require.True(t, managed.rejected.Load(), "a rejected grant must retry without another user event")
		require.Nil(t, nodeCache.Status.UpdatedAt)
		issued := nodeCache.Spec.Source.GrantedAt.DeepCopy()
		require.NotNil(t, issued)
		require.Zero(t, issued.Nanosecond())
		before := nodeCache.DeepCopy()
		nodeCache.Status.UpdatedAt = &metav1.Time{Time: time.Now()}
		nodeCache.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{{ContentUID: string(content.UID), State: snapshotv1alpha1.NodeCacheCopyFilling}}
		require.NoError(t, cl.Status().Patch(ctx, nodeCache, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{})))
		// Change the selection while the grant is in use.
		// Its persisted policy list is the barrier for that manager pass.
		fillingPolicy := &snapshotv1alpha1.SnapshotCachePolicy{ObjectMeta: metav1.ObjectMeta{Name: "filling-probe"}, Spec: snapshotv1alpha1.SnapshotCachePolicySpec{Snapshots: []snapshotv1alpha1.CachePolicySnapshot{{Namespace: "team-a"}}}}
		require.NoError(t, cl.Create(ctx, fillingPolicy))
		filling := awaitCache(t, "node-a", func(obj *snapshotv1alpha1.SnapshotNodeCache) bool {
			return present(1)(obj) && slices.Contains(obj.Spec.Snapshots[0].Policies, fillingPolicy.Name)
		})
		require.True(t, filling.Status.Initialized)
		require.True(t, hasSource(filling), "the manager retains a fresh Filling source")
		require.True(t, issued.Equal(filling.Spec.Source.GrantedAt))
		require.NoError(t, cl.Delete(ctx, fillingPolicy))
		awaitCache(t, "node-a", func(obj *snapshotv1alpha1.SnapshotNodeCache) bool {
			return present(1)(obj) && !slices.Contains(obj.Spec.Snapshots[0].Policies, fillingPolicy.Name)
		})

		waiting := node("node-b", nil)
		require.NoError(t, cl.Get(ctx, types.NamespacedName{Name: "node-b"}, waiting))
		waiting.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}
		require.NoError(t, cl.Status().Update(ctx, waiting))
		// Wait for selection to observe B while A still holds the slot.
		require.NoError(t, cl.Get(ctx, types.NamespacedName{Name: "node-b"}, waiting))
		waiting.Labels = pool
		require.NoError(t, cl.Update(ctx, waiting))
		observed := awaitCache(t, "node-b", func(obj *snapshotv1alpha1.SnapshotNodeCache) bool {
			return present(1)(obj) && slices.Equal(obj.Spec.Snapshots[0].Policies, []string{"gpu-pool-a", "probe"})
		})
		observed.Status.Initialized = true
		require.NoError(t, cl.Status().Update(ctx, observed))
		require.False(t, hasSource(observed), "B must wait while A holds the only slot")
		require.NoError(t, cl.Get(ctx, types.NamespacedName{Name: "node-a"}, nodeCache))
		require.True(t, hasSource(nodeCache))

		require.NoError(t, cl.Get(ctx, types.NamespacedName{Name: "node-a"}, nodeCache))
		nodeCache.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{{
			ContentUID: string(content.UID), State: snapshotv1alpha1.NodeCacheCopyReady,
		}}
		require.NoError(t, cl.Status().Update(ctx, nodeCache))
		awaitCache(t, "node-a", func(obj *snapshotv1alpha1.SnapshotNodeCache) bool { return present(1)(obj) && !hasSource(obj) })
		awaitCache(t, "node-b", hasSource)
		require.NoError(t, cl.Get(ctx, types.NamespacedName{Name: "node-b"}, waiting))
		waiting.Labels = nil
		require.NoError(t, cl.Update(ctx, waiting))
		awaitCache(t, "node-b", func(obj *snapshotv1alpha1.SnapshotNodeCache) bool {
			return present(1)(obj) && slices.Equal(obj.Spec.Snapshots[0].Policies, []string{"probe"})
		})
	})

	t.Run("the list follows the policies", func(t *testing.T) {
		require.NoError(t, cl.Delete(ctx, &snapshotv1alpha1.SnapshotCachePolicy{ObjectMeta: metav1.ObjectMeta{Name: "probe"}}))
		awaitCache(t, "node-b", missing)
		awaitCache(t, "node-a", func(obj *snapshotv1alpha1.SnapshotNodeCache) bool {
			return present(1)(obj) && len(obj.Spec.Snapshots[0].Policies) == 1
		})
	})

	t.Run("a selected empty node keeps its object after its last row disappears", func(t *testing.T) {
		require.NoError(t, cl.Get(ctx, types.NamespacedName{Name: policy.Name}, policy))
		policy.Spec.Snapshots[0].Selector = map[string]string{"preheat": "no-match"}
		require.NoError(t, cl.Update(ctx, policy))
		empty := awaitCache(t, "node-a", present(0))
		empty.Status.Snapshots = nil
		require.NoError(t, cl.Status().Update(ctx, empty))
		// Restoring the selector proves the manager retains and reuses the object.
		policy.Spec.Snapshots[0].Selector = map[string]string{"preheat": "true"}
		require.NoError(t, cl.Update(ctx, policy))
		selected := awaitCache(t, "node-a", present(1))
		require.Equal(t, empty.UID, selected.UID)
	})

	t.Run("an unselected node keeps its object until it reports no copy", func(t *testing.T) {
		nodeCache := &snapshotv1alpha1.SnapshotNodeCache{}
		require.NoError(t, cl.Get(ctx, types.NamespacedName{Name: "node-a"}, nodeCache))
		nodeCache.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{{
			ContentUID: string(content.UID), State: snapshotv1alpha1.NodeCacheCopyReady,
		}}
		require.NoError(t, cl.Status().Update(ctx, nodeCache))

		require.NoError(t, cl.Delete(ctx, policy))
		awaitCache(t, "node-a", present(0))

		require.NoError(t, cl.Get(ctx, types.NamespacedName{Name: "node-a"}, nodeCache))
		nodeCache.Status.Snapshots = nil
		require.NoError(t, cl.Status().Update(ctx, nodeCache))
		awaitCache(t, "node-a", missing)
	})

	t.Run("restart picks up a policy created while offline", func(t *testing.T) {
		shutdown()
		policy.ResourceVersion = ""
		require.NoError(t, cl.Create(ctx, policy))
		startManager()
		awaitCache(t, "node-a", present(1))
	})
	t.Run("the object goes with its Node", func(t *testing.T) {
		require.NoError(t, cl.Delete(ctx, node("node-a", nil)))
		awaitCache(t, "node-a", missing)
	})
}

// The test controls delivery of the conditional update. Kubernetes stores the
// grants and enforces the field selector and resource versions.
func testDelayedGrant(t *testing.T, live client.Client) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	objects := grantObjects(queuedNode{name: "a"}, queuedNode{name: "b"}, queuedNode{name: "c"})
	for _, o := range objects {
		cache, ok := o.(*snapshotv1alpha1.SnapshotNodeCache)
		if !ok {
			continue
		}
		copy := cache.DeepCopy()
		require.NoError(t, live.Create(ctx, copy))
		t.Cleanup(func() {
			cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
			defer stop()
			assert.NoError(t, client.IgnoreNotFound(live.Delete(cleanup, copy)))
		})
		copy.Status = cache.Status
		require.NoError(t, live.Status().Update(ctx, copy))
	}
	var delayed *snapshotv1alpha1.SnapshotNodeCache
	timeout := apierrors.NewTimeoutError("delayed grant", 1)
	cached := nodeCacheClient(t, objects...).WithInterceptorFuncs(interceptor.Funcs{
		Update: func(ctx context.Context, _ client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if delayed == nil {
				delayed = obj.(*snapshotv1alpha1.SnapshotNodeCache).DeepCopy()
				return timeout
			}
			return live.Update(ctx, obj, opts...)
		}}).Build()
	r := nodeCacheReconciler(cached, 1)
	r.NonCacheReadClient = live
	holders := func() map[string]string {
		var list snapshotv1alpha1.SnapshotNodeCacheList
		require.NoError(t, live.List(ctx, &list, client.MatchingFields{"spec.source.from": "Store"}))
		grants := map[string]string{}
		for _, cache := range list.Items {
			grants[cache.Name] = cache.Spec.Source.ContentUID
		}
		return grants
	}
	dispatch := func() { _, err := r.Reconcile(ctx, nodeCacheDispatch); require.NoError(t, err) }
	_, err := selectAndDispatch(ctx, r)
	require.ErrorIs(t, err, timeout)
	require.NotNil(t, delayed)
	require.Equal(t, "a", delayed.Name)
	require.Empty(t, holders())
	var node corev1.Node
	require.NoError(t, cached.Get(ctx, client.ObjectKey{Name: "a"}, &node))
	node.Status.Conditions[0].Status = corev1.ConditionFalse
	require.NoError(t, cached.Status().Update(ctx, &node))
	dispatch()
	require.Equal(t, map[string]string{"b": "uid-c1"}, holders())
	stale := delayed.DeepCopy()
	require.NoError(t, live.Update(ctx, delayed))
	require.True(t, apierrors.IsConflict(live.Update(ctx, stale)))
	dispatch()
	require.Equal(t, map[string]string{"a": "uid-c1", "b": "uid-c1"}, holders())
	completeNodeCacheCopy(t, live, "a", "uid-c1")
	dispatch()
	require.Equal(t, map[string]string{"b": "uid-c1"}, holders())
	completeNodeCacheCopy(t, live, "b", "uid-c1")
	dispatch()
	require.Equal(t, map[string]string{"c": "uid-c1"}, holders())

	// Restart with a silent grant. Its original issue time survives the restart.
	r = nodeCacheReconciler(cached, 1)
	r.NonCacheReadClient = live
	now := nodeCacheNow.Add(5 * time.Minute)
	r.Now = func() time.Time { return now }
	_, err = r.Reconcile(ctx, nodeCacheRequest(nodeCacheSchedulingWork, "b"))
	require.NoError(t, err)
	dispatch()
	holder, err := getNodeCache(t, live, "c")
	require.NoError(t, err)
	require.NotNil(t, holder.Spec.Source)
	require.NotNil(t, holder.Spec.Source.GrantedAt)
	require.True(t, holder.Spec.Source.GrantedAt.Time.Equal(nodeCacheNow))
	now = now.Add(time.Second)
	dispatch()
	require.Equal(t, map[string]string{"b": "uid-c2"}, holders())
}
