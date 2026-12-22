// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/priorityqueue"
	"sigs.k8s.io/controller-runtime/pkg/event"
)

func nodeCacheWorker(t *testing.T, cl client.Client, limit int) (*SnapshotNodeCacheReconciler, workqueue.TypedRateLimitingInterface[ctrl.Request]) {
	t.Helper()
	q := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[ctrl.Request]())
	t.Cleanup(q.ShutDown)
	r := nodeCacheReconciler(cl, limit)
	r.workQueue = q
	return r, q
}

// Drive the same public reconcile requests that the controller would dequeue.
// Delayed holder checks are driven with the injected clock, not real sleeps.
func drainNodeCacheWork(t *testing.T, r *SnapshotNodeCacheReconciler, q workqueue.TypedRateLimitingInterface[ctrl.Request]) {
	t.Helper()
	for steps := 0; q.Len() > 0; steps++ {
		require.Less(t, steps, 100, "work queue must converge")
		req, stopped := q.Get()
		require.False(t, stopped)
		_, err := r.Reconcile(t.Context(), req)
		q.Done(req)
		require.NoError(t, err, "request %v", req)
		q.Forget(req)
	}
}

func TestNodeCacheEventsCoalesceStartupAndClassifyUpdates(t *testing.T) {
	q := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[ctrl.Request]())
	defer q.ShutDown()
	node := cacheNode("all-nodes", nil)
	backing := nodeCacheClient(t, &node).Build()
	policyReads := 0
	cl := interceptor.NewClient(backing, interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, l client.ObjectList, opts ...client.ListOption) error {
		if _, ok := l.(*snapshotv1alpha1.SnapshotCachePolicyList); ok {
			policyReads++
		}
		return c.List(ctx, l, opts...)
	}})
	r := nodeCacheReconciler(cl, 1)
	h := r.nodeCacheEvents()
	for range 1000 {
		h.Create(t.Context(), event.CreateEvent{Object: &corev1.Node{}, IsInInitialList: true}, q)
		h.Create(t.Context(), event.CreateEvent{Object: &snapshotv1alpha1.SnapshotNodeCache{}, IsInInitialList: true}, q)
	}
	require.Equal(t, 1, q.Len())
	req, _ := q.Get()
	q.Done(req)
	require.Equal(t, nodeCachePass, req)
	_, err := r.Reconcile(t.Context(), req)
	require.NoError(t, err)
	cache := &snapshotv1alpha1.SnapshotNodeCache{ObjectMeta: metav1.ObjectMeta{Name: "all-nodes", UID: "first"}, Spec: snapshotv1alpha1.SnapshotNodeCacheSpec{Snapshots: []snapshotv1alpha1.NodeCacheSnapshot{cacheEntry("team-a", "first", "c1", "p")}}}
	policyReads = 0
	h.Create(t.Context(), event.CreateEvent{Object: cache}, q)
	require.NoError(t, runNextSelection(t, r, q))
	require.Zero(t, policyReads, "a new cache needs scheduling only")

	h.Delete(t.Context(), event.DeleteEvent{Object: cache}, q)
	require.NoError(t, runNextSelection(t, r, q))
	require.Equal(t, 1, policyReads, "deleting the cache must recheck selection")

	for _, tc := range []struct {
		name          string
		before, after client.Object
		kind          string
	}{
		{"Node readiness", &node, func() *corev1.Node {
			x := node.DeepCopy()
			x.Status.Conditions[0].Status = corev1.ConditionFalse
			return x
		}(), nodeCacheSchedulingWork},
		{"Node labels and readiness", &node, func() *corev1.Node {
			x := node.DeepCopy()
			x.Labels = map[string]string{"pool": "b"}
			x.Status.Conditions[0].Status = corev1.ConditionFalse
			return x
		}(), nodeCacheNodeWork},
		{"source only", cache, func() *snapshotv1alpha1.SnapshotNodeCache {
			x := cache.DeepCopy()
			x.Spec.Source = &snapshotv1alpha1.NodeCacheSource{ContentUID: x.Spec.Snapshots[0].ContentUID, From: snapshotv1alpha1.NodeCacheSourceFromStore}
			return x
		}(), nodeCacheSchedulingWork},
		{"desired copies", cache, func() *snapshotv1alpha1.SnapshotNodeCache { x := cache.DeepCopy(); x.Spec.Snapshots = nil; return x }(), nodeCacheSchedulingWork},
		{"missing old object", nil, cache, nodeCacheNodeWork},
		{"unexpected old object", &node, cache, nodeCacheNodeWork},
		{"nil old cache", (*snapshotv1alpha1.SnapshotNodeCache)(nil), cache, nodeCacheNodeWork},
		{"termination and source", cache, func() *snapshotv1alpha1.SnapshotNodeCache {
			x := cache.DeepCopy()
			x.DeletionTimestamp = &metav1.Time{Time: nodeCacheNow}
			x.Spec.Source = &snapshotv1alpha1.NodeCacheSource{ContentUID: x.Spec.Snapshots[0].ContentUID, From: snapshotv1alpha1.NodeCacheSourceFromStore}
			return x
		}(), nodeCacheNodeWork},
		{"replacement and completion", cache, func() *snapshotv1alpha1.SnapshotNodeCache {
			x := cache.DeepCopy()
			x.UID = "second"
			x.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{{ContentUID: "uid-c1", State: snapshotv1alpha1.NodeCacheCopyReady}}
			return x
		}(), nodeCacheNodeWork},
		{"replacement", cache, func() *snapshotv1alpha1.SnapshotNodeCache { x := cache.DeepCopy(); x.UID = "second"; return x }(), nodeCacheNodeWork},
		{"Filling transition", cache, func() *snapshotv1alpha1.SnapshotNodeCache {
			x := cache.DeepCopy()
			x.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{{ContentUID: "uid-c1", State: snapshotv1alpha1.NodeCacheCopyFilling}}
			return x
		}(), nodeCacheSchedulingWork},
		{"reselected removal clearance", func() *snapshotv1alpha1.SnapshotNodeCache {
			x := cache.DeepCopy()
			x.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{{ContentUID: "uid-c1", State: snapshotv1alpha1.NodeCacheCopyRemoving}}
			return x
		}(), cache, nodeCacheSchedulingWork},
		{"withdrawn state change", func() *snapshotv1alpha1.SnapshotNodeCache {
			x := cache.DeepCopy()
			x.Spec.Snapshots = nil
			x.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{{ContentUID: "uid-c1", State: snapshotv1alpha1.NodeCacheCopyReady}}
			return x
		}(), func() *snapshotv1alpha1.SnapshotNodeCache {
			x := cache.DeepCopy()
			x.Spec.Snapshots = nil
			x.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{{ContentUID: "uid-c1", State: snapshotv1alpha1.NodeCacheCopyRemoving}}
			return x
		}(), nodeCacheSchedulingWork},
		{"removal clearance", func() *snapshotv1alpha1.SnapshotNodeCache {
			x := cache.DeepCopy()
			x.Spec.Snapshots = nil
			x.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{{ContentUID: "uid-c1", State: snapshotv1alpha1.NodeCacheCopyReady}}
			return x
		}(), func() *snapshotv1alpha1.SnapshotNodeCache { x := cache.DeepCopy(); x.Spec.Snapshots = nil; return x }(), nodeCacheNodeWork},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h.Update(t.Context(), event.UpdateEvent{ObjectOld: tc.before, ObjectNew: tc.after}, q)
			require.Equal(t, 1, q.Len())
			got, _ := q.Get()
			q.Done(got)
			require.Equal(t, nodeCacheRequest(tc.kind, node.Name), got)
			policyReads = 0
			_, err := r.Reconcile(t.Context(), got)
			require.NoError(t, err)
			require.Equal(t, tc.kind == nodeCacheNodeWork, policyReads > 0)
		})
	}
}

func TestNodeCachePrioritizesFinishedFills(t *testing.T) {
	for _, state := range []snapshotv1alpha1.NodeCacheCopyState{snapshotv1alpha1.NodeCacheCopyReady, snapshotv1alpha1.NodeCacheCopyFailed} {
		t.Run(string(state), func(t *testing.T) {
			ctx := t.Context()
			holder := queuedNode{name: "a", source: "c1", states: map[string]snapshotv1alpha1.NodeCacheCopyState{
				"c1": snapshotv1alpha1.NodeCacheCopyFilling, "c2": snapshotv1alpha1.NodeCacheCopyReady,
			}}
			cl := nodeCacheClient(t, grantObjects(holder, queuedNode{name: "b"}, queuedNode{name: "c"})...).Build()
			r := nodeCacheReconciler(cl, 1)
			q := priorityqueue.New[ctrl.Request](t.Name())
			t.Cleanup(q.ShutDown)
			r.workQueue = q
			q.Add(nodeCachePass)
			drainNodeCacheWork(t, r, q)
			require.Equal(t, map[string]string{"a": "uid-c1"}, storedGrants(t, cl))

			// A completion must also promote a scheduling request already in the queue.
			h := r.nodeCacheEvents()
			for _, name := range []string{"b", "c"} {
				node := cacheNode(name, nil)
				h.Create(ctx, event.CreateEvent{Object: &node}, q)
			}
			q.Add(nodeCacheRequest(nodeCacheSchedulingWork, "a"))
			before, err := getNodeCache(t, cl, "a")
			require.NoError(t, err)
			after := before.DeepCopy()
			after.Status.Snapshots[0].State = state
			require.NoError(t, cl.Status().Update(ctx, after))
			h.Update(ctx, event.UpdateEvent{ObjectOld: before, ObjectNew: after}, q)
			require.Equal(t, 3, q.Len())
			require.NoError(t, runNextSelection(t, r, q))
			require.Empty(t, storedGrants(t, cl), "release the slot before the pending selections")
			require.NoError(t, runNextSelection(t, r, q))
			require.Equal(t, map[string]string{"b": "uid-c1"}, storedGrants(t, cl))
			drainNodeCacheWork(t, r, q)
			require.Equal(t, map[string]string{"b": "uid-c1"}, storedGrants(t, cl))
		})
	}
}

func TestNodeCacheOrdinaryUpdatesKeepQueueOrder(t *testing.T) {
	const (
		filling = snapshotv1alpha1.NodeCacheCopyFilling
		pending = snapshotv1alpha1.NodeCacheCopyPending
		ready   = snapshotv1alpha1.NodeCacheCopyReady
	)
	for _, tc := range []struct {
		name, source         string
		before, after, other snapshotv1alpha1.NodeCacheCopyState
	}{
		{"fill starts", "c1", pending, filling, pending},
		{"retry", "c1", filling, pending, pending},
		{"another copy finishes", "c2", pending, ready, filling},
		{"no grant", "", filling, ready, pending},
		{"granted copy already finished", "c2", pending, filling, ready},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := priorityqueue.New[ctrl.Request](t.Name())
			t.Cleanup(q.ShutDown)
			first := nodeCacheRequest(nodeCacheNodeWork, "first")
			q.Add(first)
			node := queuedNode{name: "a", source: tc.source, states: map[string]snapshotv1alpha1.NodeCacheCopyState{"c1": tc.before, "c2": tc.other}}
			before := node.objects()[1].(*snapshotv1alpha1.SnapshotNodeCache)
			after := before.DeepCopy()
			after.ResourceVersion = "2"
			after.Status.Snapshots[0].State = tc.after
			r := nodeCacheReconciler(nil, 1)
			r.nodeCacheEvents().Update(t.Context(), event.UpdateEvent{ObjectOld: before, ObjectNew: after}, q)
			require.Equal(t, 2, q.Len())
			got, _ := q.Get()
			q.Done(got)
			require.Equal(t, first, got)
		})
	}
}

func TestSnapshotNodeCacheCompletionUsesOnlyNamedReadsWithoutWatchEcho(t *testing.T) {
	objects := grantObjects(queuedNode{name: "a", states: map[string]snapshotv1alpha1.NodeCacheCopyState{"c2": snapshotv1alpha1.NodeCacheCopyFailed}}, queuedNode{name: "b"}, queuedNode{name: "c"})
	backing := nodeCacheClient(t, objects...).Build()
	lists, liveGets := 0, 0
	var cachedCacheGets []string
	var writes []string
	cached := interceptor.NewClient(backing, interceptor.Funcs{
		Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*snapshotv1alpha1.SnapshotNodeCache); ok {
				cachedCacheGets = append(cachedCacheGets, key.Name)
			}
			return cl.Get(ctx, key, obj, opts...)
		},
		List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			lists++
			return cl.List(ctx, list, opts...)
		},
		Update: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			writes = append(writes, obj.GetName())
			return cl.Update(ctx, obj, opts...)
		},
	})
	live := interceptor.NewClient(backing, interceptor.Funcs{
		List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			lists++
			return cl.List(ctx, list, opts...)
		},
		Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			liveGets++
			return cl.Get(ctx, key, obj, opts...)
		},
	})
	r, q := nodeCacheWorker(t, cached, 1)
	r.NonCacheReadClient = live
	_, err := r.Reconcile(t.Context(), nodeCacheRequest(nodeCacheSchedulingWork, "b"))
	require.NoError(t, err)
	drainNodeCacheWork(t, r, q)
	require.Equal(t, map[string]string{"a": "uid-c1"}, storedGrants(t, backing))
	before, err := getNodeCache(t, backing, "a")
	require.NoError(t, err)
	after := before.DeepCopy()
	after.Status.Snapshots = append(after.Status.Snapshots, snapshotv1alpha1.NodeCacheSnapshotStatus{ContentUID: "uid-c1", State: snapshotv1alpha1.NodeCacheCopyReady})
	require.NoError(t, backing.Status().Update(t.Context(), after))
	lists, liveGets, cachedCacheGets = 0, 0, nil
	writes = nil
	r.nodeCacheEvents().Update(t.Context(), event.UpdateEvent{ObjectOld: before, ObjectNew: after}, q)
	drainNodeCacheWork(t, r, q)
	require.Equal(t, map[string]string{"b": "uid-c1"}, storedGrants(t, backing))
	require.Zero(t, lists, "completion and internal follow-ups must not list any resource")
	require.Equal(t, []string{"b"}, cachedCacheGets, "only the waiting candidate needs a heartbeat check")
	require.Equal(t, []string{"a", "b"}, writes)
	require.LessOrEqual(t, liveGets, 3, "read work must stay bounded independently of unrelated nodes")
	// Deliver delayed source events in reverse order. Dequeue must use current state.
	r.nodeCacheEvents().Update(t.Context(), event.UpdateEvent{ObjectOld: after, ObjectNew: before}, q)
	r.nodeCacheEvents().Update(t.Context(), event.UpdateEvent{ObjectOld: before, ObjectNew: after}, q)
	drainNodeCacheWork(t, r, q)
	require.Equal(t, map[string]string{"b": "uid-c1"}, storedGrants(t, backing))
	require.Zero(t, lists)
	require.Equal(t, []string{"a", "b"}, writes)
}

func TestSnapshotNodeCacheUncertainReservationSurvivesRebuildAndLateAcceptance(t *testing.T) {
	for name, retryFailure := range map[string]error{
		"timeout":   apierrors.NewTimeoutError("retry reply lost", 1),
		"forbidden": apierrors.NewForbidden(schema.GroupResource{Group: "nvidia.com", Resource: "snapshotnodecaches"}, "a", errors.New("retry rejected")),
		"invalid":   apierrors.NewInvalid(schema.GroupKind{Group: "nvidia.com", Kind: "SnapshotNodeCache"}, "a", field.ErrorList{field.Forbidden(field.NewPath("spec"), "retry rejected")}),
		"conflict":  apierrors.NewConflict(schema.GroupResource{Group: "nvidia.com", Resource: "snapshotnodecaches"}, "a", errors.New("retry conflict")),
	} {
		t.Run(name, func(t *testing.T) {
			backing := nodeCacheClient(t, grantObjects(queuedNode{name: "a", states: map[string]snapshotv1alpha1.NodeCacheCopyState{"c2": snapshotv1alpha1.NodeCacheCopyFailed}}, queuedNode{name: "b"})...).Build()
			var delayed *snapshotv1alpha1.SnapshotNodeCache
			lost := apierrors.NewTimeoutError("reply lost", 1)
			cl := interceptor.NewClient(backing, interceptor.Funcs{Update: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				cache := obj.(*snapshotv1alpha1.SnapshotNodeCache)
				if cache.Name == "a" && cache.Spec.Source != nil {
					if delayed == nil {
						delayed = cache.DeepCopy()
						return lost
					}
					return retryFailure
				}
				return cl.Update(ctx, obj, opts...)
			}})
			r := nodeCacheReconciler(cl, 1)
			_, err := r.Reconcile(t.Context(), nodeCachePass)
			require.ErrorIs(t, err, lost)
			require.NotNil(t, delayed)
			require.Empty(t, storedGrants(t, backing))
			// An unknown request forces a complete accounting rebuild on the next pass.
			_, err = r.Reconcile(t.Context(), nodeCacheRequest("unreliable", ""))
			require.Error(t, err)
			_, err = r.Reconcile(t.Context(), nodeCachePass)
			require.ErrorIs(t, err, retryFailure)
			require.Empty(t, storedGrants(t, backing), "B cannot consume an unresolved reservation")
			require.NoError(t, backing.Update(t.Context(), delayed), "the original conditional write can still land")
			_, err = r.Reconcile(t.Context(), nodeCacheRequest(nodeCacheSchedulingWork, "a"))
			require.NoError(t, err)
			require.Equal(t, map[string]string{"a": "uid-c1"}, storedGrants(t, backing))
			before, err := getNodeCache(t, backing, "a")
			require.NoError(t, err)
			before.Status.Snapshots = append(before.Status.Snapshots, snapshotv1alpha1.NodeCacheSnapshotStatus{ContentUID: "uid-c1", State: snapshotv1alpha1.NodeCacheCopyReady})
			require.NoError(t, backing.Status().Update(t.Context(), before))
			_, err = r.Reconcile(t.Context(), nodeCacheRequest(nodeCacheSchedulingWork, "a"))
			require.NoError(t, err)
			require.Empty(t, storedGrants(t, backing))
			_, err = r.Reconcile(t.Context(), nodeCacheDispatch)
			require.NoError(t, err)
			require.Equal(t, map[string]string{"b": "uid-c1"}, storedGrants(t, backing))
		})
	}
}

func TestSnapshotNodeCacheTimerChecksOnlyHoldersAndDoesNotPostpone(t *testing.T) {
	backing := nodeCacheClient(t, grantObjects(queuedNode{name: "a"}, queuedNode{name: "b"})...).Build()
	var names []string
	live := interceptor.NewClient(backing, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		names = append(names, key.Name)
		return cl.Get(ctx, key, obj, opts...)
	}})
	r := nodeCacheReconciler(backing, 1)
	r.NonCacheReadClient = live
	now := nodeCacheNow
	r.Now = func() time.Time { return now }
	_, err := r.Reconcile(t.Context(), nodeCachePass)
	require.NoError(t, err)
	result, err := r.Reconcile(t.Context(), nodeCacheDispatch)
	require.NoError(t, err)
	require.Equal(t, time.Minute, result.RequeueAfter)
	names = nil
	now = now.Add(30 * time.Second)
	result, err = r.Reconcile(t.Context(), nodeCacheDispatch)
	require.NoError(t, err)
	require.Equal(t, 30*time.Second, result.RequeueAfter)
	require.Empty(t, names)
	_, err = r.Reconcile(t.Context(), nodeCacheRequest(nodeCacheSchedulingWork, "b"))
	require.NoError(t, err)
	now = now.Add(30 * time.Second)
	names = nil
	result, err = r.Reconcile(t.Context(), nodeCacheDispatch)
	require.NoError(t, err)
	require.Equal(t, []string{"a"}, names)
	require.Equal(t, time.Minute, result.RequeueAfter)
	a, err := getNodeCache(t, backing, "a")
	require.NoError(t, err)
	fresh := a.DeepCopy()
	fresh.Status.UpdatedAt = &metav1.Time{Time: now}
	require.False(t, queuesNodeCacheUpdate(t, r, a, fresh))
	require.NoError(t, backing.Status().Update(t.Context(), fresh))
	now = now.Add(time.Minute)
	names = nil
	_, err = r.Reconcile(t.Context(), nodeCacheDispatch)
	require.NoError(t, err)
	require.Equal(t, []string{"a"}, names)
	require.Equal(t, map[string]string{"a": "uid-c1"}, storedGrants(t, backing))
	// Expired holders release, but their slot belongs only to a later pass.
	now = nodeCacheNow.Add(7 * time.Minute)
	b, err := getNodeCache(t, backing, "b")
	require.NoError(t, err)
	b.Status.UpdatedAt = &metav1.Time{Time: now}
	require.NoError(t, backing.Status().Update(t.Context(), b))
	_, err = r.Reconcile(t.Context(), nodeCacheDispatch)
	require.NoError(t, err)
	require.Empty(t, storedGrants(t, backing))
	_, err = r.Reconcile(t.Context(), nodeCacheDispatch)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"b": "uid-c1"}, storedGrants(t, backing))
	b, err = getNodeCache(t, backing, "b")
	require.NoError(t, err)
	b.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{{ContentUID: "uid-c1", State: snapshotv1alpha1.NodeCacheCopyReady}, {ContentUID: "uid-c2", State: snapshotv1alpha1.NodeCacheCopyReady}}
	require.NoError(t, backing.Status().Update(t.Context(), b))
	_, err = r.Reconcile(t.Context(), nodeCacheRequest(nodeCacheSchedulingWork, "b"))
	require.NoError(t, err)
	names = nil
	for range 3 {
		result, err = r.Reconcile(t.Context(), nodeCacheDispatch)
		require.NoError(t, err)
		require.Zero(t, result)
	}
	require.Empty(t, names, "an idle dispatch must not poll Kubernetes")
}

func TestSnapshotNodeCacheIncompleteBootstrapPageCannotWrite(t *testing.T) {
	objects := grantObjects(queuedNode{name: "a"}, queuedNode{name: "b"})
	backing := nodeCacheClient(t, objects...).Build()
	failed := errors.New("second page failed")
	pages, writes := 0, 0
	live := interceptor.NewClient(backing, interceptor.Funcs{List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
		pages++
		if pages == 2 {
			return failed
		}
		if err := cl.List(ctx, list, opts...); err != nil {
			return err
		}
		caches := list.(*snapshotv1alpha1.SnapshotNodeCacheList)
		caches.Items = caches.Items[:1]
		caches.Continue = "next-page"
		return nil
	}})
	cached := interceptor.NewClient(backing, interceptor.Funcs{Update: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
		writes++
		return cl.Update(ctx, obj, opts...)
	}})
	r := nodeCacheReconciler(cached, 1)
	r.NonCacheReadClient = live
	_, err := r.Reconcile(t.Context(), nodeCachePass)
	require.ErrorIs(t, err, failed)
	require.Equal(t, 2, pages)
	require.Zero(t, writes)
	require.Empty(t, storedGrants(t, backing))
	r.NonCacheReadClient = backing
	_, err = r.Reconcile(t.Context(), nodeCachePass)
	require.NoError(t, err)
	require.Equal(t, 1, writes, "a successful complete bootstrap may finally write a grant")
	require.Equal(t, map[string]string{"a": "uid-c1"}, storedGrants(t, backing))
}

func TestSnapshotNodeCacheCacheReplacementAlwaysWakes(t *testing.T) {
	before := &snapshotv1alpha1.SnapshotNodeCache{ObjectMeta: metav1.ObjectMeta{Name: "n", UID: types.UID("old")}}
	after := before.DeepCopy()
	after.UID = "new"
	assert.True(t, queuesNodeCacheUpdate(t, &SnapshotNodeCacheReconciler{}, before, after))
}

func TestSnapshotNodeCacheReplacementIgnoresOldEvents(t *testing.T) {
	objects := grantObjects(queuedNode{name: "a"}, queuedNode{name: "b"})
	for _, obj := range objects {
		if cache, ok := obj.(*snapshotv1alpha1.SnapshotNodeCache); ok && cache.Name == "a" {
			cache.UID = "old"
		}
	}
	cl := nodeCacheClient(t, objects...).Build()
	r, q := nodeCacheWorker(t, cl, 1)
	_, err := r.Reconcile(t.Context(), nodeCachePass)
	require.NoError(t, err)
	drainNodeCacheWork(t, r, q)
	old, err := getNodeCache(t, cl, "a")
	require.NoError(t, err)
	require.NoError(t, cl.Delete(t.Context(), old))
	replacement := old.DeepCopy()
	replacement.UID = "new"
	replacement.ResourceVersion = ""
	replacement.Spec.Source = nil
	replacement.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{{ContentUID: "uid-c1", State: snapshotv1alpha1.NodeCacheCopyReady}, {ContentUID: "uid-c2", State: snapshotv1alpha1.NodeCacheCopyReady}}
	require.NoError(t, cl.Create(t.Context(), replacement))
	r.nodeCacheEvents().Update(t.Context(), event.UpdateEvent{ObjectOld: old, ObjectNew: replacement}, q)
	drainNodeCacheWork(t, r, q)
	require.Equal(t, map[string]string{"b": "uid-c1"}, storedGrants(t, cl))
	released := old.DeepCopy()
	released.Spec.Source = nil
	r.nodeCacheEvents().Update(t.Context(), event.UpdateEvent{ObjectOld: old, ObjectNew: released}, q)
	r.nodeCacheEvents().Update(t.Context(), event.UpdateEvent{ObjectOld: released, ObjectNew: old}, q)
	drainNodeCacheWork(t, r, q)
	require.Equal(t, map[string]string{"b": "uid-c1"}, storedGrants(t, cl))
	current, err := getNodeCache(t, cl, "a")
	require.NoError(t, err)
	require.Equal(t, types.UID("new"), current.UID)
}

func TestSnapshotNodeCacheFailedReleaseKeepsItsSlotUntilConfirmed(t *testing.T) {
	for _, persist := range []bool{false, true} {
		t.Run(map[bool]string{false: "rejected release", true: "lost release reply"}[persist], func(t *testing.T) {
			backing := nodeCacheClient(t, grantObjects(queuedNode{name: "a", states: map[string]snapshotv1alpha1.NodeCacheCopyState{"c2": snapshotv1alpha1.NodeCacheCopyFailed}}, queuedNode{name: "b"})...).Build()
			fail := false
			lost := apierrors.NewTimeoutError("release reply lost", 1)
			cl := interceptor.NewClient(backing, interceptor.Funcs{Update: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				cache := obj.(*snapshotv1alpha1.SnapshotNodeCache)
				if fail && cache.Name == "a" && cache.Spec.Source == nil {
					if persist {
						if err := cl.Update(ctx, obj, opts...); err != nil {
							return err
						}
					}
					return lost
				}
				return cl.Update(ctx, obj, opts...)
			}})
			r := nodeCacheReconciler(cl, 1)
			_, err := r.Reconcile(t.Context(), nodeCachePass)
			require.NoError(t, err)
			a, err := getNodeCache(t, backing, "a")
			require.NoError(t, err)
			a.Status.Snapshots = append(a.Status.Snapshots, snapshotv1alpha1.NodeCacheSnapshotStatus{ContentUID: "uid-c1", State: snapshotv1alpha1.NodeCacheCopyReady})
			require.NoError(t, backing.Status().Update(t.Context(), a))
			fail = true
			_, err = r.Reconcile(t.Context(), nodeCacheRequest(nodeCacheSchedulingWork, "a"))
			require.ErrorIs(t, err, lost)
			_, err = r.Reconcile(t.Context(), nodeCacheDispatch)
			require.NoError(t, err)
			require.NotContains(t, storedGrants(t, backing), "b", "a failed release cannot fund admission")
			fail = false
			_, err = r.Reconcile(t.Context(), nodeCacheRequest(nodeCacheSchedulingWork, "a"))
			require.NoError(t, err)
			_, err = r.Reconcile(t.Context(), nodeCacheDispatch)
			require.NoError(t, err)
			require.Equal(t, map[string]string{"b": "uid-c1"}, storedGrants(t, backing))
		})
	}
}

func TestSnapshotNodeCachePolicyChangeDuringBootstrapIsNotLost(t *testing.T) {
	backing := nodeCacheClient(t, grantObjects(queuedNode{name: "a"})...).Build()
	r, q := nodeCacheWorker(t, backing, 1)
	edited := false
	live := interceptor.NewClient(backing, interceptor.Funcs{List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
		if err := cl.List(ctx, list, opts...); err != nil {
			return err
		}
		if !edited {
			var before snapshotv1alpha1.SnapshotCachePolicy
			if err := backing.Get(ctx, client.ObjectKey{Name: "p"}, &before); err != nil {
				return err
			}
			after := before.DeepCopy()
			after.Spec.Snapshots[0].Name = "not-selected"
			if err := backing.Update(ctx, after); err != nil {
				return err
			}
			edited = true
			r.nodeCacheEvents().Update(ctx, event.UpdateEvent{ObjectOld: &before, ObjectNew: after}, q)
		}
		return nil
	}})
	r.NonCacheReadClient = live
	q.Add(nodeCachePass)
	drainNodeCacheWork(t, r, q)
	require.True(t, edited)
	cache, err := getNodeCache(t, backing, "a")
	require.NoError(t, err)
	require.Empty(t, cache.Spec.Snapshots)
	require.Empty(t, storedGrants(t, backing))
}

func TestSnapshotNodeCacheNamedNodeAndSharedStoreBudget(t *testing.T) {
	objects := grantObjects(queuedNode{name: "all-nodes", states: map[string]snapshotv1alpha1.NodeCacheCopyState{"c2": snapshotv1alpha1.NodeCacheCopyReady}}, queuedNode{name: "b", states: map[string]snapshotv1alpha1.NodeCacheCopyState{"c1": snapshotv1alpha1.NodeCacheCopyReady}})
	for _, obj := range objects {
		if content, ok := obj.(*snapshotv1alpha1.PodSnapshotContent); ok {
			store := "pvc"
			if content.Name == "c2" {
				store = "s3"
			}
			content.Spec.Storage = &snapshotv1alpha1.CheckpointStorageBinding{SnapshotStoreName: store}
		}
	}
	cl := nodeCacheClient(t, objects...).Build()
	r, q := nodeCacheWorker(t, cl, 1)
	_, err := r.Reconcile(t.Context(), nodeCacheRequest(nodeCacheNodeWork, "all-nodes"))
	require.NoError(t, err)
	drainNodeCacheWork(t, r, q)
	require.Equal(t, map[string]string{"all-nodes": "uid-c1"}, storedGrants(t, cl))
	a, err := getNodeCache(t, cl, "all-nodes")
	require.NoError(t, err)
	before := a.DeepCopy()
	a.Status.Snapshots = append(a.Status.Snapshots, snapshotv1alpha1.NodeCacheSnapshotStatus{ContentUID: "uid-c1", State: snapshotv1alpha1.NodeCacheCopyReady})
	require.NoError(t, cl.Status().Update(t.Context(), a))
	r.nodeCacheEvents().Update(t.Context(), event.UpdateEvent{ObjectOld: before, ObjectNew: a}, q)
	drainNodeCacheWork(t, r, q)
	require.Equal(t, map[string]string{"b": "uid-c2"}, storedGrants(t, cl), "PVC and S3 fills share one budget")
}

func TestSnapshotNodeCacheRoutineNodeSelectionDoesNotListOtherNodes(t *testing.T) {
	for _, tc := range []struct {
		name           string
		noMatch, empty bool
		failList       string
		lists          int
	}{
		{name: "overlapping and nonmatching policies", lists: 3},
		{name: "no matching policies", noMatch: true, lists: 1},
		{name: "selected without usable snapshots", empty: true, lists: 3},
		{name: "snapshot read fails", failList: "snapshots", lists: 2},
		{name: "content read fails", failList: "contents", lists: 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var broadSpec snapshotv1alpha1.SnapshotNodeCacheSpec
			for _, named := range []bool{false, true} {
				objects := grantObjects(queuedNode{name: "a", notReady: true, states: map[string]snapshotv1alpha1.NodeCacheCopyState{"c1": snapshotv1alpha1.NodeCacheCopyReady}}, queuedNode{name: "b", notReady: true})
				for _, object := range objects {
					if node, ok := object.(*corev1.Node); ok && node.Name == "a" {
						node.Labels = map[string]string{"pool": "a"}
					}
				}
				cl := nodeCacheClient(t, objects...).Build()
				r := nodeCacheReconciler(cl, 1)
				_, err := r.Reconcile(t.Context(), nodeCachePass)
				require.NoError(t, err)
				before, err := getNodeCache(t, cl, "a")
				require.NoError(t, err)
				policy := &snapshotv1alpha1.SnapshotCachePolicy{}
				require.NoError(t, cl.Get(t.Context(), client.ObjectKey{Name: "p"}, policy))
				alpha := cachePolicy("alpha", map[string]string{"pool": "a"}, snapshotv1alpha1.CachePolicySnapshot{Namespace: "team-a", Name: "first"})
				if tc.noMatch {
					policy.Spec.NodeSelector = map[string]string{"pool": "b"}
					alpha.Spec.NodeSelector = map[string]string{"pool": "b"}
				}
				if tc.empty {
					policy.Spec.Snapshots[0].Namespace = "missing"
					alpha.Spec.Snapshots[0].Namespace = "missing"
				}
				require.NoError(t, cl.Update(t.Context(), policy))
				require.NoError(t, cl.Create(t.Context(), &alpha))
				other := cachePolicy("other", map[string]string{"pool": "b"}, snapshotv1alpha1.CachePolicySnapshot{Namespace: "team-a"})
				require.NoError(t, cl.Create(t.Context(), &other))
				failure := errors.New("selection input read failed")
				lists := 0
				r.Client = interceptor.NewClient(cl, interceptor.Funcs{List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
					switch list.(type) {
					case *corev1.NodeList, *snapshotv1alpha1.SnapshotNodeCacheList:
						if named {
							t.Errorf("single-node selection listed %T", list)
						}
					case *snapshotv1alpha1.SnapshotCachePolicyList:
						lists++
					case *snapshotv1alpha1.PodSnapshotList:
						lists++
						if tc.failList == "snapshots" {
							return failure
						}
					case *snapshotv1alpha1.PodSnapshotContentList:
						lists++
						if tc.failList == "contents" {
							return failure
						}
					}
					return cl.List(ctx, list, opts...)
				}})
				request := nodeCachePass
				if named {
					request = nodeCacheRequest(nodeCacheNodeWork, "a")
				}
				_, err = r.Reconcile(t.Context(), request)
				if tc.failList != "" {
					require.ErrorIs(t, err, failure)
				} else {
					require.NoError(t, err)
				}
				after, err := getNodeCache(t, cl, "a")
				require.NoError(t, err)
				if tc.failList != "" {
					require.Equal(t, before, after, "a failed read cannot authorize mutation")
				} else {
					var want []snapshotv1alpha1.NodeCacheSnapshot
					if !tc.noMatch && !tc.empty {
						want = []snapshotv1alpha1.NodeCacheSnapshot{cacheEntry("team-a", "first", "c1", "alpha", "p"), cacheEntry("team-a", "second", "c2", "p")}
					}
					require.Equal(t, want, after.Spec.Snapshots)
				}
				require.Equal(t, before.Status, after.Status)
				if named {
					require.Equal(t, tc.lists, lists)
					require.Equal(t, broadSpec, after.Spec)
				} else {
					broadSpec = after.Spec
				}
			}
		})
	}
}

func TestNodeCacheRotatesGrantsAcrossEligibleNodes(t *testing.T) {
	for _, tc := range []struct {
		name   string
		delayA bool
		order  []string
	}{
		{"all ready", false, []string{"a", "b", "c", "a", "b", "c"}},
		{"a becomes ready after b gets a slot", true, []string{"b", "c", "a", "b", "c", "a"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			cl := nodeCacheClient(t, grantObjects(queuedNode{name: "a", notReady: tc.delayA}, queuedNode{name: "b"}, queuedNode{name: "c"})...).Build()
			r, q := nodeCacheWorker(t, cl, 1)
			q.Add(nodeCachePass)
			drainNodeCacheWork(t, r, q)
			for i, name := range tc.order {
				uid := "uid-c1"
				if i >= 3 {
					uid = "uid-c2"
				}
				require.Equal(t, map[string]string{name: uid}, storedGrants(t, cl), "turn %d", i+1)
				if tc.delayA && i == 0 {
					var node corev1.Node
					require.NoError(t, cl.Get(ctx, client.ObjectKey{Name: "a"}, &node))
					previous := node.DeepCopy()
					node.Status.Conditions[0].Status = corev1.ConditionTrue
					require.NoError(t, cl.Status().Update(ctx, &node))
					r.nodeCacheEvents().Update(ctx, event.UpdateEvent{ObjectOld: previous, ObjectNew: &node}, q)
					drainNodeCacheWork(t, r, q)
				}
				before, after := completeNodeCacheCopy(t, cl, name, uid)
				r.nodeCacheEvents().Update(ctx, event.UpdateEvent{ObjectOld: before, ObjectNew: after}, q)
				drainNodeCacheWork(t, r, q)
			}
			require.Empty(t, storedGrants(t, cl))
		})
	}
}

func TestNodeCacheRotatesOnlyAfterConfirmedWrites(t *testing.T) {
	ctx := t.Context()
	for _, lost := range []bool{false, true} {
		t.Run(fmt.Sprintf("lost-reply-%t", lost), func(t *testing.T) {
			backing := nodeCacheClient(t, grantObjects(queuedNode{name: "a", notReady: true}, queuedNode{name: "b"}, queuedNode{name: "c"})...).Build()
			fault := true
			cl := interceptor.NewClient(backing, interceptor.Funcs{Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				if fault && obj.GetName() == "c" {
					if !lost {
						return apierrors.NewForbidden(schema.GroupResource{Resource: "snapshotnodecaches"}, "c", errors.New("refused"))
					}
					if err := c.Update(ctx, obj, opts...); err != nil {
						return err
					}
					return apierrors.NewTimeoutError("reply lost", 1)
				}
				return c.Update(ctx, obj, opts...)
			}})
			r := nodeCacheReconciler(cl, 2)
			_, err := r.Reconcile(ctx, nodeCachePass)
			require.Error(t, err)
			fault = false
			// Free one slot without dispatching. A and C then compete for it.
			if lost {
				completeNodeCacheCopy(t, backing, "c", "uid-c1")
				_, err = r.Reconcile(ctx, nodeCacheRequest(nodeCacheSchedulingWork, "c"))
				require.NoError(t, err)
			}
			require.Equal(t, map[string]string{"b": "uid-c1"}, storedGrants(t, backing))
			var node corev1.Node
			require.NoError(t, backing.Get(ctx, client.ObjectKey{Name: "a"}, &node))
			node.Status.Conditions[0].Status = corev1.ConditionTrue
			require.NoError(t, backing.Status().Update(ctx, &node))
			_, err = r.Reconcile(ctx, nodeCachePass)
			require.NoError(t, err)
			next := "c"
			if lost {
				next = "a"
			}
			require.Equal(t, map[string]string{"b": "uid-c1", next: "uid-c1"}, storedGrants(t, backing))
		})
	}
}

func TestSnapshotNodeCacheBroadWithdrawalIncludesKnownMissingInformerObjects(t *testing.T) {
	objects := grantObjects(queuedNode{name: "a", states: map[string]snapshotv1alpha1.NodeCacheCopyState{"c1": snapshotv1alpha1.NodeCacheCopyPending}}, queuedNode{name: "b", states: map[string]snapshotv1alpha1.NodeCacheCopyState{"c1": snapshotv1alpha1.NodeCacheCopyPending}})
	live := nodeCacheClient(t, objects...).Build()
	var cachedObjects []client.Object
	for _, obj := range objects {
		if _, ok := obj.(*snapshotv1alpha1.SnapshotNodeCache); !ok {
			cachedObjects = append(cachedObjects, obj)
		}
	}
	informer := nodeCacheClient(t, cachedObjects...).Build()
	cached := interceptor.NewClient(informer, interceptor.Funcs{
		Update: func(ctx context.Context, _ client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			return live.Update(ctx, obj, opts...)
		},
		Delete: func(ctx context.Context, _ client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			return live.Delete(ctx, obj, opts...)
		},
	})
	r := nodeCacheReconciler(cached, 1)
	r.NonCacheReadClient = live
	_, err := r.Reconcile(t.Context(), nodeCachePass)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"a": "uid-c1"}, storedGrants(t, live))
	require.NoError(t, informer.Delete(t.Context(), &snapshotv1alpha1.SnapshotCachePolicy{ObjectMeta: metav1.ObjectMeta{Name: "p"}}))
	_, err = r.Reconcile(t.Context(), nodeCachePass)
	require.NoError(t, err)
	require.Empty(t, storedGrants(t, live))
	for _, name := range []string{"a", "b"} {
		cache, err := getNodeCache(t, live, name)
		require.NoError(t, err)
		require.Empty(t, cache.Spec.Snapshots)
		require.Len(t, cache.Status.Snapshots, 1)
		cache.Status.Snapshots = nil
		require.NoError(t, live.Status().Update(t.Context(), cache))
		_, err = r.Reconcile(t.Context(), nodeCacheRequest(nodeCacheNodeWork, name))
		require.NoError(t, err)
		_, err = getNodeCache(t, live, name)
		require.True(t, apierrors.IsNotFound(err))
	}
}

func TestSnapshotNodeCacheLateGrantIsCountedBeforeDispatch(t *testing.T) {
	objects := grantObjects(queuedNode{name: "a"}, queuedNode{name: "y"}, queuedNode{name: "w", source: "c1"}, queuedNode{name: "z", source: "c1", states: map[string]snapshotv1alpha1.NodeCacheCopyState{"c2": snapshotv1alpha1.NodeCacheCopyFailed}})
	live := nodeCacheClient(t, objects...).Build()
	lists := 0
	cached := nodeCacheClient(t, objects...).WithInterceptorFuncs(interceptor.Funcs{
		Update: func(ctx context.Context, _ client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			return live.Update(ctx, obj, opts...)
		},
		List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			lists++
			return cl.List(ctx, list, opts...)
		},
	}).Build()
	r := nodeCacheReconciler(cached, 2)
	r.NonCacheReadClient = live
	_, err := r.Reconcile(t.Context(), nodeCachePass)
	require.NoError(t, err)
	z, err := getNodeCache(t, live, "z")
	require.NoError(t, err)
	z.Status.Snapshots = append(z.Status.Snapshots, snapshotv1alpha1.NodeCacheSnapshotStatus{ContentUID: "uid-c1", State: snapshotv1alpha1.NodeCacheCopyReady})
	require.NoError(t, live.Status().Update(t.Context(), z))
	_, err = r.Reconcile(t.Context(), nodeCacheRequest(nodeCacheSchedulingWork, "z"))
	require.NoError(t, err)
	// A previous leader's grant appears while the informer still shows Y eligible.
	y, err := getNodeCache(t, live, "y")
	require.NoError(t, err)
	y.Spec.Source = &snapshotv1alpha1.NodeCacheSource{ContentUID: y.Spec.Snapshots[0].ContentUID, From: snapshotv1alpha1.NodeCacheSourceFromStore}
	require.NoError(t, live.Update(t.Context(), y))
	lists = 0
	_, err = r.Reconcile(t.Context(), nodeCacheRequest(nodeCacheSchedulingWork, "y"))
	require.NoError(t, err)
	require.Zero(t, lists)
	require.Equal(t, map[string]string{"w": "uid-c1", "y": "uid-c1"}, storedGrants(t, live), "observe the new holder before admitting A")
}

func TestSnapshotNodeCacheNamedFailureUsesControllerBackoffOnce(t *testing.T) {
	backing := nodeCacheClient(t, grantObjects(queuedNode{name: "a", notReady: true})...).Build()
	failure := apierrors.NewTimeoutError("grant reply lost", 1)
	fail := false
	cl := interceptor.NewClient(backing, interceptor.Funcs{Update: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
		if fail {
			return failure
		}
		return cl.Update(ctx, obj, opts...)
	}})
	r, q := nodeCacheWorker(t, cl, 1)
	_, err := r.Reconcile(t.Context(), nodeCachePass)
	require.NoError(t, err)
	node := cacheNode("a", nil)
	require.NoError(t, backing.Get(t.Context(), client.ObjectKey{Name: "a"}, &node))
	node.Status.Conditions[0].Status = corev1.ConditionTrue
	require.NoError(t, backing.Status().Update(t.Context(), &node))
	fail = true
	request := nodeCacheRequest(nodeCacheSchedulingWork, "a")
	_, err = r.Reconcile(t.Context(), request)
	require.ErrorIs(t, err, failure)
	require.Zero(t, q.NumRequeues(request), "the worker must leave the current request's retry to controller-runtime")
	q.AddRateLimited(request)
	require.Equal(t, 1, q.NumRequeues(request))
}

func TestSnapshotNodeCacheBroadSelectionProcessesEachNodeOnce(t *testing.T) {
	for _, failedNode := range []string{"none", "b"} {
		t.Run(failedNode, func(t *testing.T) {
			objects := grantObjects(queuedNode{name: "a", notReady: true}, queuedNode{name: "b"}, queuedNode{name: "c", source: "c1"}, queuedNode{name: "d", notReady: true})
			objects[0].(*snapshotv1alpha1.SnapshotCachePolicy).Spec.NodeSelector = map[string]string{"pool": "selected"}
			for _, object := range objects {
				if node, ok := object.(*corev1.Node); ok {
					node.Labels = map[string]string{"pool": "selected"}
					if node.Name == "d" {
						node.Labels["pool"] = "other"
					}
				}
			}
			backing := nodeCacheClient(t, objects...).Build()
			changed := false
			var attempts []string
			failure := errors.New("node selection write failed")
			cached := interceptor.NewClient(backing, interceptor.Funcs{
				List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
					if err := cl.List(ctx, list, opts...); err != nil {
						return err
					}
					if caches, ok := list.(*snapshotv1alpha1.SnapshotNodeCacheList); ok && changed {
						kept := caches.Items[:0]
						for _, cache := range caches.Items {
							if cache.Name == "a" {
								kept = append(kept, cache)
							}
						}
						caches.Items = kept
					}
					return nil
				},
				Update: func(ctx context.Context, cl client.WithWatch, object client.Object, opts ...client.UpdateOption) error {
					if changed {
						attempts = append(attempts, object.GetName())
						if object.GetName() == failedNode {
							return failure
						}
					}
					return cl.Update(ctx, object, opts...)
				},
				Create: func(ctx context.Context, cl client.WithWatch, object client.Object, opts ...client.CreateOption) error {
					if changed {
						attempts = append(attempts, object.GetName())
					}
					return cl.Create(ctx, object, opts...)
				},
			})
			r, q := nodeCacheWorker(t, cached, 1)
			r.NonCacheReadClient = backing
			_, err := r.Reconcile(t.Context(), nodeCachePass)
			require.NoError(t, err)
			require.Equal(t, map[string]string{"c": "uid-c1"}, storedGrants(t, backing))
			policy := &snapshotv1alpha1.SnapshotCachePolicy{}
			require.NoError(t, backing.Get(t.Context(), client.ObjectKey{Name: "p"}, policy))
			policy.Spec.Snapshots[0].Name = "first"
			require.NoError(t, backing.Update(t.Context(), policy))
			node := &corev1.Node{}
			require.NoError(t, backing.Get(t.Context(), client.ObjectKey{Name: "d"}, node))
			node.Labels["pool"] = "selected"
			require.NoError(t, backing.Update(t.Context(), node))
			changed = true
			_, err = r.Reconcile(t.Context(), nodeCachePass)
			if failedNode == "none" {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, failure)
			}
			// A is cached, B is waiting, C holds a grant, and D is newly selected.
			require.Equal(t, []string{"a", "b", "c", "d"}, attempts)
			for _, name := range []string{"a", "b", "c", "d"} {
				cache, err := getNodeCache(t, backing, name)
				require.NoError(t, err)
				wantRows, wantRetries := 1, 0
				if name == failedNode {
					wantRows, wantRetries = 2, 1
				}
				require.Len(t, cache.Spec.Snapshots, wantRows)
				require.Equal(t, wantRetries, q.NumRequeues(nodeCacheRequest(nodeCacheNodeWork, name)))
			}
			require.Equal(t, map[string]string{"c": "uid-c1"}, storedGrants(t, backing))
		})
	}
}

func TestNodeCacheMixedCompletionKeepsStartingBudgetPerRequest(t *testing.T) {
	for _, order := range []string{"selection first", "scheduling first"} {
		t.Run(order, func(t *testing.T) {
			ctx := t.Context()
			objects := grantObjects(queuedNode{name: "a"}, queuedNode{name: "b"}, queuedNode{name: "c"}, queuedNode{name: "d"})
			backing := nodeCacheClient(t, objects...).Build()
			r, q := nodeCacheWorker(t, backing, 2)
			_, err := r.Reconcile(ctx, nodeCachePass)
			require.NoError(t, err)
			drainNodeCacheWork(t, r, q)
			require.Equal(t, map[string]string{"a": "uid-c1", "b": "uid-c1"}, storedGrants(t, backing))
			a := cacheNode("a", nil)
			h := r.nodeCacheEvents()
			if order == "selection first" {
				h.Create(ctx, event.CreateEvent{Object: &a}, q)
			}
			for _, name := range []string{"a", "b"} {
				before, err := getNodeCache(t, backing, name)
				require.NoError(t, err)
				after := before.DeepCopy()
				after.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{
					{ContentUID: "uid-c1", State: snapshotv1alpha1.NodeCacheCopyReady},
					{ContentUID: "uid-c2", State: snapshotv1alpha1.NodeCacheCopyReady},
				}
				require.NoError(t, backing.Status().Update(ctx, after))
				h.Update(ctx, event.UpdateEvent{ObjectOld: before, ObjectNew: after}, q)
			}
			if order == "scheduling first" {
				h.Create(ctx, event.CreateEvent{Object: &a}, q)
			}
			require.Equal(t, 3, q.Len())
			require.NoError(t, runNextSelection(t, r, q))
			// Both slots were taken at entry. The first request may only release A.
			require.Equal(t, map[string]string{"b": "uid-c1"}, storedGrants(t, backing))
			require.NoError(t, runNextSelection(t, r, q))
			grants := storedGrants(t, backing)
			require.Equal(t, "uid-c1", grants["c"])
			require.NotContains(t, grants, "d")
			drainNodeCacheWork(t, r, q)
			require.Equal(t, map[string]string{"c": "uid-c1", "d": "uid-c1"}, storedGrants(t, backing))
		})
	}
}

func TestNodeCacheGrantRechecksBindingAfterSelection(t *testing.T) {
	ctx := t.Context()
	backing := nodeCacheClient(t, grantObjects(queuedNode{name: "a", notReady: true})...).Build()
	r, q := nodeCacheWorker(t, backing, 1)
	_, err := r.Reconcile(ctx, nodeCachePass)
	require.NoError(t, err)
	var before corev1.Node
	require.NoError(t, backing.Get(ctx, client.ObjectKey{Name: "a"}, &before))
	after := before.DeepCopy()
	after.Status.Conditions[0].Status = corev1.ConditionTrue
	require.NoError(t, backing.Status().Update(ctx, after))
	after.Labels = map[string]string{"pool": "gpu"}
	require.NoError(t, backing.Update(ctx, after))
	changed := false
	r.Client = interceptor.NewClient(backing, interceptor.Funcs{List: func(ctx context.Context, cl client.WithWatch, l client.ObjectList, opts ...client.ListOption) error {
		if err := cl.List(ctx, l, opts...); err != nil {
			return err
		}
		if snaps, ok := l.(*snapshotv1alpha1.PodSnapshotList); ok && !changed {
			for i := range snaps.Items {
				if snaps.Items[i].Name == "first" {
					s := snaps.Items[i].DeepCopy()
					s.Status.BoundPodSnapshotContentName = nil
					changed = true
					return cl.Update(ctx, s)
				}
			}
		}
		return nil
	}})
	r.nodeCacheEvents().Update(ctx, event.UpdateEvent{ObjectOld: &before, ObjectNew: after}, q)
	require.NoError(t, runNextSelection(t, r, q))
	require.True(t, changed)
	require.Empty(t, storedGrants(t, backing))
	drainNodeCacheWork(t, r, q)
	require.Equal(t, map[string]string{"a": "uid-c2"}, storedGrants(t, backing))
}

func completeNodeCacheCopy(t *testing.T, cl client.Client, name, uid string) (*snapshotv1alpha1.SnapshotNodeCache, *snapshotv1alpha1.SnapshotNodeCache) {
	t.Helper()
	before, err := getNodeCache(t, cl, name)
	require.NoError(t, err)
	after := before.DeepCopy()
	after.Status.Snapshots = append(after.Status.Snapshots, snapshotv1alpha1.NodeCacheSnapshotStatus{ContentUID: uid, State: snapshotv1alpha1.NodeCacheCopyReady})
	require.NoError(t, cl.Status().Update(t.Context(), after))
	return before, after
}

func TestNodeCacheCountsWaitingSourceBeforeItsEvent(t *testing.T) {
	for _, age := range []time.Duration{0, 6 * time.Minute} {
		t.Run(age.String(), func(t *testing.T) {
			ctx := t.Context()
			cl := nodeCacheClient(t, grantObjects(queuedNode{name: "a"}, queuedNode{name: "b"}, queuedNode{name: "h", source: "c1"})...).Build()
			r, q := nodeCacheWorker(t, cl, 1)
			_, err := r.Reconcile(ctx, nodeCachePass)
			require.NoError(t, err)
			drainNodeCacheWork(t, r, q)
			require.Equal(t, map[string]string{"h": "uid-c1"}, storedGrants(t, cl))
			completeNodeCacheCopy(t, cl, "h", "uid-c1")
			_, err = r.Reconcile(ctx, nodeCacheRequest(nodeCacheSchedulingWork, "h"))
			require.NoError(t, err)
			require.Empty(t, storedGrants(t, cl))

			// A delayed grant is visible before the worker processes its event.
			a, err := getNodeCache(t, cl, "a")
			require.NoError(t, err)
			a.Spec.Source = &snapshotv1alpha1.NodeCacheSource{ContentUID: a.Spec.Snapshots[0].ContentUID, From: snapshotv1alpha1.NodeCacheSourceFromStore}
			require.NoError(t, cl.Update(ctx, a))
			if age > 0 {
				a.Status.UpdatedAt = &metav1.Time{Time: nodeCacheNow.Add(-age)}
				require.NoError(t, cl.Status().Update(ctx, a))
			}
			require.NoError(t, runNextSelection(t, r, q))
			require.Equal(t, map[string]string{"a": "uid-c1"}, storedGrants(t, cl))
		})
	}
}

func TestNodeCacheDispatchSkipsStaleWaitersUntilHeartbeat(t *testing.T) {
	ctx := t.Context()
	const count = 32
	nodes := []queuedNode{{name: "holder", source: "c1", states: map[string]snapshotv1alpha1.NodeCacheCopyState{"c2": snapshotv1alpha1.NodeCacheCopyReady}}, {name: "z"}}
	for i := range count {
		nodes = append(nodes, queuedNode{name: fmt.Sprintf("w%02d", i)})
	}
	cl := nodeCacheClient(t, grantObjects(nodes...)...).Build()
	var cached, live []string
	countReads := func(names *[]string) client.Client {
		return interceptor.NewClient(cl, interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*snapshotv1alpha1.SnapshotNodeCache); ok {
				*names = append(*names, key.Name)
			}
			return c.Get(ctx, key, obj, opts...)
		}})
	}
	r, q := nodeCacheWorker(t, countReads(&cached), 1)
	r.NonCacheReadClient = countReads(&live)
	_, err := r.Reconcile(ctx, nodeCachePass)
	require.NoError(t, err)
	drainNodeCacheWork(t, r, q)
	now := nodeCacheNow.Add(6 * time.Minute)
	r.Now = func() time.Time { return now }
	refresh := func(name string) (*snapshotv1alpha1.SnapshotNodeCache, *snapshotv1alpha1.SnapshotNodeCache) {
		before, err := getNodeCache(t, cl, name)
		require.NoError(t, err)
		after := before.DeepCopy()
		after.Status.UpdatedAt = &metav1.Time{Time: now}
		require.NoError(t, cl.Status().Update(ctx, after))
		return before, after
	}
	refresh("z")
	completeNodeCacheCopy(t, cl, "holder", "uid-c1")
	_, err = r.Reconcile(ctx, nodeCacheRequest(nodeCacheSchedulingWork, "holder"))
	require.NoError(t, err)
	require.Empty(t, storedGrants(t, cl))
	cached, live = nil, nil
	_, err = r.Reconcile(ctx, nodeCacheDispatch)
	require.NoError(t, err)
	require.Len(t, cached, count+1)
	require.Equal(t, []string{"z"}, live)
	require.Equal(t, map[string]string{"z": "uid-c1"}, storedGrants(t, cl))
	drainNodeCacheWork(t, r, q)

	before, after := refresh("w00")
	r.nodeCacheEvents().Update(ctx, event.UpdateEvent{ObjectOld: before, ObjectNew: after}, q)
	drainNodeCacheWork(t, r, q)
	before, after = completeNodeCacheCopy(t, cl, "z", "uid-c1")
	r.nodeCacheEvents().Update(ctx, event.UpdateEvent{ObjectOld: before, ObjectNew: after}, q)
	drainNodeCacheWork(t, r, q)
	require.Equal(t, map[string]string{"w00": "uid-c1"}, storedGrants(t, cl))
}

func TestNodeCacheDispatchFallsBackToLiveRead(t *testing.T) {
	for _, failure := range []error{apierrors.NewNotFound(schema.GroupResource{Resource: "snapshotnodecaches"}, "a"), errors.New("informer unavailable")} {
		t.Run(failure.Error(), func(t *testing.T) {
			cl := nodeCacheClient(t, grantObjects(queuedNode{name: "a"})...).Build()
			cached, live := 0, 0
			reader := func(fail bool) client.Client {
				return interceptor.NewClient(cl, interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if _, ok := obj.(*snapshotv1alpha1.SnapshotNodeCache); ok {
						if fail {
							cached++
							return failure
						}
						live++
					}
					return c.Get(ctx, key, obj, opts...)
				}})
			}
			r := nodeCacheReconciler(reader(true), 1)
			r.NonCacheReadClient = reader(false)
			_, err := r.Reconcile(t.Context(), nodeCachePass)
			require.NoError(t, err)
			require.Equal(t, 1, cached)
			require.Equal(t, 1, live)
			require.Equal(t, map[string]string{"a": "uid-c1"}, storedGrants(t, cl))
		})
	}
}

func TestNodeCacheNamedStartupRemovesOrphanMissingFromInformer(t *testing.T) {
	ctx := t.Context()
	orphan := queuedNode{name: "orphan", statusAge: -1}.objects()[1]
	backing := nodeCacheClient(t, orphan).Build()
	cached := interceptor.NewClient(nodeCacheClient(t).Build(), interceptor.Funcs{
		Delete: func(ctx context.Context, _ client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			return backing.Delete(ctx, obj, opts...)
		},
	})
	lists := 0
	r := nodeCacheReconciler(cached, 1)
	r.NonCacheReadClient = interceptor.NewClient(backing, interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			lists++
			return c.List(ctx, list, opts...)
		},
	})
	_, err := r.Reconcile(ctx, nodeCacheRequest(nodeCacheSchedulingWork, "other"))
	require.NoError(t, err)
	require.Equal(t, 1, lists)
	_, err = getNodeCache(t, backing, "orphan")
	require.True(t, apierrors.IsNotFound(err))
}

func TestNodeCacheRecountPreservesQueuedWork(t *testing.T) {
	for _, work := range []string{"dispatch only", "completion", "full selection", "failed second page"} {
		t.Run(work, func(t *testing.T) {
			ctx := t.Context()
			holder := queuedNode{name: "a", source: "c1", states: map[string]snapshotv1alpha1.NodeCacheCopyState{"c2": snapshotv1alpha1.NodeCacheCopyReady}}
			backing := nodeCacheClient(t, grantObjects(holder, queuedNode{name: "b"}, queuedNode{name: "c"})...).Build()
			r, q := nodeCacheWorker(t, backing, 1)
			q.Add(nodeCachePass)
			drainNodeCacheWork(t, r, q)

			// A full selection would restore the second copy on B.
			b, err := getNodeCache(t, backing, "b")
			require.NoError(t, err)
			b.Spec.Snapshots = b.Spec.Snapshots[:1]
			require.NoError(t, backing.Update(ctx, b))
			c, err := getNodeCache(t, backing, "c")
			require.NoError(t, err)
			c.Spec.Source = &snapshotv1alpha1.NodeCacheSource{ContentUID: c.Spec.Snapshots[0].ContentUID, From: snapshotv1alpha1.NodeCacheSourceFromStore}
			require.NoError(t, backing.Update(ctx, c))

			var writes []string
			selectionLists, pages := 0, 0
			r.Client = interceptor.NewClient(backing, interceptor.Funcs{
				List: func(ctx context.Context, cl client.WithWatch, l client.ObjectList, opts ...client.ListOption) error {
					if _, nodes := l.(*corev1.NodeList); !nodes {
						selectionLists++
					}
					return cl.List(ctx, l, opts...)
				},
				Update: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
					writes = append(writes, obj.GetName())
					return cl.Update(ctx, obj, opts...)
				},
			})
			failPage := work == "failed second page"
			failed := errors.New("failed to read next page")
			r.NonCacheReadClient = interceptor.NewClient(backing, interceptor.Funcs{
				List: func(ctx context.Context, cl client.WithWatch, l client.ObjectList, opts ...client.ListOption) error {
					pages++
					if failPage && pages == 2 {
						return failed
					}
					if err := cl.List(ctx, l, opts...); err != nil {
						return err
					}
					if failPage && pages == 1 {
						list := l.(*snapshotv1alpha1.SnapshotNodeCacheList)
						list.Items = list.Items[:1]
						list.Continue = "next"
					}
					return nil
				},
			})

			switch work {
			case "completion", "failed second page":
				before, after := completeNodeCacheCopy(t, backing, "a", "uid-c1")
				r.nodeCacheEvents().Update(ctx, event.UpdateEvent{ObjectOld: before, ObjectNew: after}, q)
			case "full selection":
				q.Add(nodeCachePass)
			}
			// Discover C before the next queued request. It must trigger a recount.
			_, err = r.Reconcile(ctx, nodeCacheRequest(nodeCacheSchedulingWork, "c"))
			require.NoError(t, err)
			require.Zero(t, pages)
			require.Empty(t, writes)
			if work == "failed second page" {
				require.ErrorIs(t, runNextSelection(t, r, q), failed)
				require.Equal(t, 2, pages)
				require.Empty(t, writes)
				pages = 0
				failPage = false
				// Simulate the controller retry of the failed scheduling request.
				q.Add(nodeCacheRequest(nodeCacheSchedulingWork, "a"))
			}
			drainNodeCacheWork(t, r, q)
			require.Equal(t, 1, pages)
			switch work {
			case "full selection":
				require.Positive(t, selectionLists)
				require.Equal(t, []string{"b"}, writes)
			case "dispatch only":
				require.Zero(t, selectionLists)
				require.Empty(t, writes)
			default:
				require.Equal(t, []string{"a"}, writes)
				require.Equal(t, map[string]string{"c": "uid-c1"}, storedGrants(t, backing))
				// B must still be waiting after the recount, without another event for B.
				before, after := completeNodeCacheCopy(t, backing, "c", "uid-c1")
				r.nodeCacheEvents().Update(ctx, event.UpdateEvent{ObjectOld: before, ObjectNew: after}, q)
				drainNodeCacheWork(t, r, q)
				require.Equal(t, map[string]string{"b": "uid-c1"}, storedGrants(t, backing))
				require.Zero(t, selectionLists)
				require.Equal(t, 1, pages)
			}
		})
	}
}
