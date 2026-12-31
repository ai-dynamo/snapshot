// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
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
			x.Spec.Source = &snapshotv1alpha1.NodeCacheSource{GrantUID: "4d9d7399-6eb9-476b-8eaf-39f03f269a15", ContentUID: x.Spec.Snapshots[0].ContentUID, From: snapshotv1alpha1.NodeCacheSourceFromStore}
			return x
		}(), nodeCacheSchedulingWork},
		{"desired copies", cache, func() *snapshotv1alpha1.SnapshotNodeCache { x := cache.DeepCopy(); x.Spec.Snapshots = nil; return x }(), nodeCacheSchedulingWork},
		{"missing old object", nil, cache, nodeCacheNodeWork},
		{"unexpected old object", &node, cache, nodeCacheNodeWork},
		{"nil old cache", (*snapshotv1alpha1.SnapshotNodeCache)(nil), cache, nodeCacheNodeWork},
		{"termination and source", cache, func() *snapshotv1alpha1.SnapshotNodeCache {
			x := cache.DeepCopy()
			x.DeletionTimestamp = &metav1.Time{Time: nodeCacheNow}
			x.Spec.Source = &snapshotv1alpha1.NodeCacheSource{GrantUID: "4d9d7399-6eb9-476b-8eaf-39f03f269a15", ContentUID: x.Spec.Snapshots[0].ContentUID, From: snapshotv1alpha1.NodeCacheSourceFromStore}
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
			if tc.name == "source only" || tc.name == "termination and source" {
				require.Equal(t, 2, q.Len())
				dispatch, _ := q.Get()
				q.Done(dispatch)
				require.Equal(t, nodeCacheDispatch, dispatch)
			}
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
	for _, state := range []snapshotv1alpha1.NodeCacheCopyState{snapshotv1alpha1.NodeCacheCopyReady, snapshotv1alpha1.NodeCacheCopyFailed, snapshotv1alpha1.NodeCacheCopyRemoving} {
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

			// A completion must also promote a dispatch request already in the queue.
			h := r.nodeCacheEvents()
			for _, name := range []string{"b", "c"} {
				node := cacheNode(name, nil)
				h.Create(ctx, event.CreateEvent{Object: &node}, q)
			}
			q.Add(nodeCacheDispatch)
			before, err := getNodeCache(t, cl, "a")
			require.NoError(t, err)
			after := before.DeepCopy()
			after.Status.Snapshots[0].State = state
			require.NoError(t, cl.Status().Update(ctx, after))
			h.Update(ctx, event.UpdateEvent{ObjectOld: before, ObjectNew: after}, q)
			require.Equal(t, 4, q.Len())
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

func TestSnapshotNodeCacheCompletionUsesOneFilteredListWithoutWatchEcho(t *testing.T) {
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
	_, err := r.Reconcile(t.Context(), nodeCachePass)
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
	require.Equal(t, 1, lists)
	require.Equal(t, []string{"a"}, cachedCacheGets)
	require.Equal(t, []string{"a", "b"}, writes)
	require.Equal(t, 1, liveGets, "read work must stay bounded independently of unrelated nodes")
	// Deliver delayed source events in reverse order. Dequeue must use current state.
	r.nodeCacheEvents().Update(t.Context(), event.UpdateEvent{ObjectOld: after, ObjectNew: before}, q)
	r.nodeCacheEvents().Update(t.Context(), event.UpdateEvent{ObjectOld: before, ObjectNew: after}, q)
	drainNodeCacheWork(t, r, q)
	require.Equal(t, map[string]string{"b": "uid-c1"}, storedGrants(t, backing))
	require.Equal(t, 2, lists)
	require.Equal(t, []string{"a", "b"}, writes)
}

func TestSnapshotNodeCacheTimeoutRetriesWithAFreshList(t *testing.T) {
	for _, committed := range []bool{true, false} {
		t.Run(fmt.Sprint(committed), func(t *testing.T) {
			backing := nodeCacheClient(t, grantObjects(queuedNode{name: "a"}, queuedNode{name: "b"})...).Build()
			lost := apierrors.NewTimeoutError("grant reply lost", 1)
			var calls []string
			cl := interceptor.NewClient(backing, interceptor.Funcs{
				List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
					if (&client.ListOptions{}).ApplyOptions(opts).FieldSelector != nil {
						calls = append(calls, "list")
					}
					return c.List(ctx, list, opts...)
				},
				Update: func(ctx context.Context, c client.WithWatch, o client.Object, opts ...client.UpdateOption) error {
					calls = append(calls, o.GetName())
					if len(calls) == 2 {
						if committed {
							require.NoError(t, c.Update(ctx, o, opts...))
						}
						return lost
					}
					return c.Update(ctx, o, opts...)
				}})
			r, q := nodeCacheWorker(t, cl, 1)
			q.Add(nodeCachePass)
			require.NoError(t, runNextSelection(t, r, q))
			require.ErrorIs(t, runNextSelection(t, r, q), lost)
			require.Equal(t, []string{"list", "a"}, calls)
			require.Zero(t, q.Len())
			_, err := r.Reconcile(t.Context(), nodeCacheDispatch)
			require.NoError(t, err)
			require.Equal(t, "list", calls[2])
			if committed {
				require.Equal(t, map[string]string{"a": "uid-c1"}, storedGrants(t, backing))
				require.Len(t, calls, 3)
				r.Now = func() time.Time { return nodeCacheNow.Add(6 * time.Minute) }
				b, err := getNodeCache(t, backing, "b")
				require.NoError(t, err)
				b.Status.UpdatedAt = &metav1.Time{Time: r.Now()}
				require.NoError(t, backing.Status().Update(t.Context(), b))
				_, err = r.Reconcile(t.Context(), nodeCacheHolderCheck)
				require.NoError(t, err)
				require.Equal(t, map[string]string{"b": "uid-c1"}, storedGrants(t, backing))
			} else {
				require.Equal(t, []string{"list", "a", "list", "b"}, calls)
				require.Equal(t, map[string]string{"b": "uid-c1"}, storedGrants(t, backing))
			}
		})
	}
}

type holderTimerQueue struct {
	workqueue.TypedRateLimitingInterface[ctrl.Request]
	checks  []time.Duration
	delayed []ctrl.Request
}

func (q *holderTimerQueue) AddAfter(key ctrl.Request, delay time.Duration) {
	if key == nodeCacheHolderCheck {
		q.checks = append(q.checks, delay)
		return
	}
	q.delayed = append(q.delayed, key)
	q.TypedRateLimitingInterface.AddAfter(key, delay)
}

func TestSnapshotNodeCacheFirstGrantArmsTimerWithoutWatchEcho(t *testing.T) {
	ctx := t.Context()
	cl := nodeCacheClient(t, grantObjects(queuedNode{name: "a"}, queuedNode{name: "b"})...).Build()
	r, q := nodeCacheWorker(t, cl, 1)
	timer := &holderTimerQueue{TypedRateLimitingInterface: q}
	r.workQueue = timer
	now := nodeCacheNow
	r.Now = func() time.Time { return now }
	q.Add(nodeCachePass)
	require.NoError(t, runNextSelection(t, r, q))
	require.Empty(t, storedGrants(t, cl))
	require.NoError(t, runNextSelection(t, r, q))
	require.Equal(t, map[string]string{"a": "uid-c1"}, storedGrants(t, cl))
	require.Equal(t, []time.Duration{time.Minute}, timer.checks)
	now = now.Add(6 * time.Minute)
	b, err := getNodeCache(t, cl, "b")
	require.NoError(t, err)
	b.Status.UpdatedAt = &metav1.Time{Time: now}
	require.NoError(t, cl.Status().Update(ctx, b))
	q.Add(nodeCacheHolderCheck)
	drainNodeCacheWork(t, r, q)
	require.Equal(t, map[string]string{"b": "uid-c1"}, storedGrants(t, cl))
	now = now.Add(6 * time.Minute)
	timer.checks = nil
	q.Add(nodeCacheHolderCheck)
	drainNodeCacheWork(t, r, q)
	require.Empty(t, storedGrants(t, cl))
	require.Empty(t, timer.checks)
}

func TestSnapshotNodeCacheFailedHolderListRetriesBeforeGranting(t *testing.T) {
	cl := nodeCacheClient(t, grantObjects(queuedNode{name: "a"}, queuedNode{name: "b"})...).Build()
	failed := errors.New("list failed")
	r := nodeCacheReconciler(cl, 1)
	r.NonCacheReadClient = interceptor.NewClient(cl, interceptor.Funcs{List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error { return failed }})
	_, err := selectAndDispatch(t.Context(), r)
	require.ErrorIs(t, err, failed)
	require.Empty(t, storedGrants(t, cl))
	r.NonCacheReadClient = cl
	_, err = r.Reconcile(t.Context(), nodeCacheDispatch)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"a": "uid-c1"}, storedGrants(t, cl))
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
	_, err := selectAndDispatch(t.Context(), r)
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
			_, err := selectAndDispatch(t.Context(), r)
			require.NoError(t, err)
			a, err := getNodeCache(t, backing, "a")
			require.NoError(t, err)
			a.Status.Snapshots = append(a.Status.Snapshots, snapshotv1alpha1.NodeCacheSnapshotStatus{ContentUID: "uid-c1", State: snapshotv1alpha1.NodeCacheCopyReady})
			require.NoError(t, backing.Status().Update(t.Context(), a))
			fail = true
			_, err = r.Reconcile(t.Context(), nodeCacheDispatch)
			require.ErrorIs(t, err, lost)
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
	q.Add(nodeCachePass)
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
				_, err := selectAndDispatch(t.Context(), r)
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

func TestNodeCacheNewWaiterPrecedesReturningNode(t *testing.T) {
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
			_, err := selectAndDispatch(ctx, r)
			require.Error(t, err)
			fault = false
			r.Now = func() time.Time { return nodeCacheNow.Add(time.Second) }
			want := map[string]string{"b": "uid-c1"}
			if lost {
				want["c"] = "uid-c1"
				completeNodeCacheCopy(t, backing, "c", "uid-c1")
			}
			require.Equal(t, want, storedGrants(t, backing))
			var node corev1.Node
			require.NoError(t, backing.Get(ctx, client.ObjectKey{Name: "a"}, &node))
			node.Status.Conditions[0].Status = corev1.ConditionTrue
			require.NoError(t, backing.Status().Update(ctx, &node))
			_, err = selectAndDispatch(ctx, r)
			require.NoError(t, err)
			require.Equal(t, map[string]string{"a": "uid-c1", "b": "uid-c1"}, storedGrants(t, backing), "A joins the queue before C returns")
		})
	}
}

func TestSnapshotNodeCacheWithdrawalPromotesDispatch(t *testing.T) {
	ctx := t.Context()
	cl := nodeCacheClient(t, grantObjects(queuedNode{name: "a", source: "c1", states: map[string]snapshotv1alpha1.NodeCacheCopyState{"c1": snapshotv1alpha1.NodeCacheCopyPending}}, queuedNode{name: "b"})...).Build()
	r := nodeCacheReconciler(cl, 1)
	q := priorityqueue.New[ctrl.Request](t.Name())
	t.Cleanup(q.ShutDown)
	r.workQueue = q
	q.Add(nodeCachePass)
	drainNodeCacheWork(t, r, q)
	var policy snapshotv1alpha1.SnapshotCachePolicy
	require.NoError(t, cl.Get(ctx, client.ObjectKey{Name: "p"}, &policy))
	policy.Spec.NodeSelector = map[string]string{"pool": "selected"}
	require.NoError(t, cl.Update(ctx, &policy))
	var node corev1.Node
	require.NoError(t, cl.Get(ctx, client.ObjectKey{Name: "b"}, &node))
	node.Labels = policy.Spec.NodeSelector
	require.NoError(t, cl.Update(ctx, &node))
	q.Add(nodeCacheRequest(nodeCacheNodeWork, "a"))
	q.Add(nodeCacheRequest(nodeCacheNodeWork, "b"))
	q.Add(nodeCacheDispatch)
	require.NoError(t, runNextSelection(t, r, q))
	a, err := getNodeCache(t, cl, "a")
	require.NoError(t, err)
	require.Nil(t, a.Spec.Source)
	require.Empty(t, a.Spec.Snapshots)
	require.Len(t, a.Status.Snapshots, 1)
	require.NoError(t, runNextSelection(t, r, q))
	require.Equal(t, map[string]string{"b": "uid-c1"}, storedGrants(t, cl))
	require.Equal(t, 1, q.Len())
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
	_, err := selectAndDispatch(t.Context(), r)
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
	y.Spec.Source = &snapshotv1alpha1.NodeCacheSource{GrantUID: "4d9d7399-6eb9-476b-8eaf-39f03f269a15", ContentUID: y.Spec.Snapshots[0].ContentUID, From: snapshotv1alpha1.NodeCacheSourceFromStore}
	require.NoError(t, live.Update(t.Context(), y))
	lists = 0
	_, err = r.Reconcile(t.Context(), nodeCacheDispatch)
	require.NoError(t, err)
	require.Zero(t, lists)
	require.Equal(t, map[string]string{"w": "uid-c1", "y": "uid-c1"}, storedGrants(t, live), "observe the new holder before admitting A")
}

func TestSnapshotNodeCacheDispatchFailureLeavesRetryToController(t *testing.T) {
	failure := apierrors.NewTimeoutError("grant reply lost", 1)
	cl := nodeCacheClient(t, grantObjects(queuedNode{name: "a"})...).WithInterceptorFuncs(interceptor.Funcs{
		Update: func(context.Context, client.WithWatch, client.Object, ...client.UpdateOption) error {
			return failure
		},
	}).Build()
	r, q := nodeCacheWorker(t, cl, 1)
	timer := &holderTimerQueue{TypedRateLimitingInterface: q}
	r.workQueue = timer
	_, err := r.Reconcile(t.Context(), nodeCacheRequest(nodeCacheSchedulingWork, "a"))
	require.NoError(t, err)
	require.Equal(t, 1, q.Len())
	request, stopped := q.Get()
	require.False(t, stopped)
	require.Equal(t, nodeCacheDispatch, request)
	result, err := r.Reconcile(t.Context(), request)
	q.Done(request)
	require.ErrorIs(t, err, failure)
	require.Zero(t, result)
	require.Zero(t, q.Len())
	require.Zero(t, q.NumRequeues(request))
	require.Empty(t, timer.delayed)
	require.Equal(t, []time.Duration{time.Minute}, timer.checks)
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
			_, err := selectAndDispatch(t.Context(), r)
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
			_, err = selectAndDispatch(t.Context(), r)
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

func TestNodeCacheCoalescesCompletionsAcrossSelection(t *testing.T) {
	for _, order := range []string{"selection first", "scheduling first"} {
		t.Run(order, func(t *testing.T) {
			ctx := t.Context()
			objects := grantObjects(queuedNode{name: "a"}, queuedNode{name: "b"}, queuedNode{name: "c"}, queuedNode{name: "d"})
			backing := nodeCacheClient(t, objects...).Build()
			r, q := nodeCacheWorker(t, backing, 2)
			_, err := selectAndDispatch(ctx, r)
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
			require.Equal(t, 4, q.Len())
			require.NoError(t, runNextSelection(t, r, q))
			require.LessOrEqual(t, len(storedGrants(t, backing)), 2)
			drainNodeCacheWork(t, r, q)
			require.Equal(t, map[string]string{"c": "uid-c1", "d": "uid-c1"}, storedGrants(t, backing))
		})
	}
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
			_, err := selectAndDispatch(ctx, r)
			require.NoError(t, err)
			drainNodeCacheWork(t, r, q)
			require.Equal(t, map[string]string{"h": "uid-c1"}, storedGrants(t, cl))
			before, after := completeNodeCacheCopy(t, cl, "h", "uid-c1")
			r.nodeCacheEvents().Update(ctx, event.UpdateEvent{ObjectOld: before, ObjectNew: after}, q)
			// A delayed grant is visible before the worker processes its event.
			a, err := getNodeCache(t, cl, "a")
			require.NoError(t, err)
			a.Spec.Source = &snapshotv1alpha1.NodeCacheSource{GrantUID: "4d9d7399-6eb9-476b-8eaf-39f03f269a15", ContentUID: a.Spec.Snapshots[0].ContentUID, From: snapshotv1alpha1.NodeCacheSourceFromStore}
			require.NoError(t, cl.Update(ctx, a))
			if age > 0 {
				a.Status.UpdatedAt = &metav1.Time{Time: nodeCacheNow.Add(-age)}
				require.NoError(t, cl.Status().Update(ctx, a))
			}
			require.NoError(t, runNextSelection(t, r, q))
			want := "a"
			if age > 0 {
				want = "b"
			}
			require.Equal(t, map[string]string{want: "uid-c1"}, storedGrants(t, cl))
		})
	}
}

func TestNodeCacheDispatchReadsOnlyTheFirstEligibleWaiter(t *testing.T) {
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
	_, err := selectAndDispatch(ctx, r)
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
	cached, live = nil, nil
	_, err = r.Reconcile(ctx, nodeCacheDispatch)
	require.NoError(t, err)
	require.Empty(t, cached)
	require.Equal(t, []string{"w00"}, live)
	require.Equal(t, map[string]string{"w00": "uid-c1"}, storedGrants(t, cl))
	drainNodeCacheWork(t, r, q)
	before, after := refresh("w00")
	r.nodeCacheEvents().Update(ctx, event.UpdateEvent{ObjectOld: before, ObjectNew: after}, q)
	require.Zero(t, q.Len(), "a heartbeat alone needs no dispatch")
}

func TestNodeCacheDispatchUsesOnlyLiveCacheRead(t *testing.T) {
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
			_, err := selectAndDispatch(t.Context(), r)
			require.NoError(t, err)
			require.Zero(t, cached)
			require.Equal(t, 1, live)
			require.Equal(t, map[string]string{"a": "uid-c1"}, storedGrants(t, cl))
		})
	}
}

func TestNodeCacheRepairsInitialAndDelayedOrphans(t *testing.T) {
	ctx := t.Context()
	orphan := queuedNode{name: "orphan", statusAge: -1}.objects()[1]
	cl := nodeCacheClient(t, orphan).Build()
	r, q := nodeCacheWorker(t, cl, 1)
	lists := 0
	r.NonCacheReadClient = interceptor.NewClient(cl, interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, l client.ObjectList, opts ...client.ListOption) error {
		require.Equal(t, "spec.source.from=Store", (&client.ListOptions{}).ApplyOptions(opts).FieldSelector.String())
		lists++
		return c.List(ctx, l, opts...)
	}})
	q.Add(nodeCacheRequest(nodeCacheNodeWork, "other"))
	r.nodeCacheEvents().Create(ctx, event.CreateEvent{Object: orphan, IsInInitialList: true}, q)
	drainNodeCacheWork(t, r, q)
	_, err := getNodeCache(t, cl, "orphan")
	require.True(t, apierrors.IsNotFound(err))
	require.Equal(t, 1, lists)
	delayed := queuedNode{name: "delayed", statusAge: -1}.objects()[1]
	require.NoError(t, cl.Create(ctx, delayed))
	require.Zero(t, q.Len())
	r.nodeCacheEvents().Create(ctx, event.CreateEvent{Object: delayed}, q)
	drainNodeCacheWork(t, r, q)
	_, err = getNodeCache(t, cl, "delayed")
	require.True(t, apierrors.IsNotFound(err))
	require.Equal(t, 1, lists)
}

func TestNodeCacheLateSourcesRestartChecksAndBlockAdmissions(t *testing.T) {
	ctx := t.Context()
	cl := nodeCacheClient(t, grantObjects(queuedNode{name: "a", notReady: true}, queuedNode{name: "b", notReady: true}, queuedNode{name: "c", notReady: true}, queuedNode{name: "d", notReady: true})...).Build()
	r, q := nodeCacheWorker(t, cl, 1)
	timer := &holderTimerQueue{TypedRateLimitingInterface: q}
	r.workQueue = timer
	q.Add(nodeCachePass)
	drainNodeCacheWork(t, r, q)
	require.Empty(t, timer.checks)
	events := r.nodeCacheEvents()
	for _, name := range []string{"a", "b", "c"} {
		before, err := getNodeCache(t, cl, name)
		require.NoError(t, err)
		after := before.DeepCopy()
		after.Spec.Source = &snapshotv1alpha1.NodeCacheSource{GrantUID: "4d9d7399-6eb9-476b-8eaf-39f03f269a15", ContentUID: "uid-c1", From: snapshotv1alpha1.NodeCacheSourceFromStore}
		require.NoError(t, cl.Update(ctx, after))
		events.Update(ctx, event.UpdateEvent{ObjectOld: before, ObjectNew: after}, q)
	}
	drainNodeCacheWork(t, r, q)
	require.Equal(t, []time.Duration{time.Minute}, timer.checks)
	var d corev1.Node
	require.NoError(t, cl.Get(ctx, client.ObjectKey{Name: "d"}, &d))
	d.Status.Conditions[0].Status = corev1.ConditionTrue
	require.NoError(t, cl.Status().Update(ctx, &d))
	r, q = nodeCacheWorker(t, cl, 1)
	q.Add(nodeCachePass)
	drainNodeCacheWork(t, r, q)
	require.Len(t, storedGrants(t, cl), 3)
	for i, name := range []string{"a", "b", "c"} {
		before, after := completeNodeCacheCopy(t, cl, name, "uid-c1")
		r.nodeCacheEvents().Update(ctx, event.UpdateEvent{ObjectOld: before, ObjectNew: after}, q)
		drainNodeCacheWork(t, r, q)
		if i < 2 {
			require.NotContains(t, storedGrants(t, cl), "d")
		}
	}
	require.Equal(t, map[string]string{"d": "uid-c1"}, storedGrants(t, cl))
}

func TestNodeCachePolicyBurstUsesOneHolderList(t *testing.T) {
	ctx := t.Context()
	nodes := []queuedNode{{name: "a", source: "c1"}, {name: "b", source: "c1"}}
	for i := range 64 {
		nodes = append(nodes, queuedNode{name: fmt.Sprintf("n%02d", i)})
	}
	objects := grantObjects(nodes...)
	cl := nodeCacheClient(t, objects...).Build()
	r := nodeCacheReconciler(cl, 2)
	q := priorityqueue.New[ctrl.Request](t.Name())
	t.Cleanup(q.ShutDown)
	r.workQueue = q
	lists := 0
	r.NonCacheReadClient = interceptor.NewClient(cl, interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, l client.ObjectList, opts ...client.ListOption) error {
			options := (&client.ListOptions{}).ApplyOptions(opts)
			require.NotNil(t, options.FieldSelector)
			require.Equal(t, "spec.source.from=Store", options.FieldSelector.String())
			lists++
			return c.List(ctx, l, opts...)
		}})
	// Start the delayed holder check before the normal requests arrive.
	q.Add(nodeCacheDispatch)
	drainNodeCacheWork(t, r, q)
	require.Equal(t, 1, lists)
	lists = 0
	r.nodeCacheEvents().Create(ctx, event.CreateEvent{Object: objects[0]}, q)
	require.Equal(t, len(nodes), q.Len())
	drainNodeCacheWork(t, r, q)
	require.Equal(t, 1, lists)
	require.Equal(t, map[string]string{"a": "uid-c1", "b": "uid-c1"}, storedGrants(t, cl))
}

func TestNodeCacheUnexpectedGrantRequiresAnotherList(t *testing.T) {
	cl := nodeCacheClient(t, grantObjects(queuedNode{name: "a"}, queuedNode{name: "b"})...).Build()
	r, q := nodeCacheWorker(t, cl, 1)
	lists := 0
	r.NonCacheReadClient = interceptor.NewClient(cl, interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, l client.ObjectList, opts ...client.ListOption) error {
		if err := c.List(ctx, l, opts...); err != nil {
			return err
		}
		lists++
		if lists == 1 {
			a, err := getNodeCache(t, c, "a")
			require.NoError(t, err)
			a.Spec.Source = &snapshotv1alpha1.NodeCacheSource{GrantUID: "4d9d7399-6eb9-476b-8eaf-39f03f269a15", ContentUID: "uid-c1", From: snapshotv1alpha1.NodeCacheSourceFromStore}
			return c.Update(ctx, a)
		}
		return nil
	}})
	q.Add(nodeCachePass)
	drainNodeCacheWork(t, r, q)
	require.Equal(t, 2, lists)
	require.Equal(t, map[string]string{"a": "uid-c1"}, storedGrants(t, cl))
}

func TestNodeCachePeriodicSelectionRepairsLateEvents(t *testing.T) {
	for _, update := range []bool{false, true} {
		for _, active := range []bool{false, true} {
			t.Run(fmt.Sprintf("update=%t/active=%t", update, active), func(t *testing.T) {
				ctx := t.Context()
				node := cacheNode("a", nil)
				cl := nodeCacheClient(t, &node).Build()
				r, q := nodeCacheWorker(t, cl, 1)
				h := r.nodeCacheEvents()
				result, err := r.Reconcile(ctx, nodeCachePass)
				require.NoError(t, err)
				require.Equal(t, 30*time.Minute, result.RequeueAfter)
				drainNodeCacheWork(t, r, q)

				// The withdrawal arrives before the earlier selection write becomes visible.
				policy := cachePolicy("p", nil, snapshotv1alpha1.CachePolicySnapshot{Namespace: "team-a"})
				late := queuedNode{name: "a"}.objects()[1].(*snapshotv1alpha1.SnapshotNodeCache)
				if !active {
					node.Status.Conditions[0].Status = corev1.ConditionFalse
					require.NoError(t, cl.Status().Update(ctx, &node))
				}
				if update {
					require.NoError(t, cl.Create(ctx, &policy))
					empty := late.DeepCopy()
					empty.Spec.Snapshots = nil
					require.NoError(t, cl.Create(ctx, empty))
					old := boundSnapshot("team-a", "first", "c1", nil)
					h.Delete(ctx, event.DeleteEvent{Object: &old}, q)
					drainNodeCacheWork(t, r, q)
					late.ResourceVersion = empty.ResourceVersion
					require.NoError(t, cl.Update(ctx, late))
					h.Update(ctx, event.UpdateEvent{ObjectOld: empty, ObjectNew: late}, q)
				} else {
					h.Delete(ctx, event.DeleteEvent{Object: &policy}, q)
					drainNodeCacheWork(t, r, q)
					require.NoError(t, cl.Create(ctx, late))
					h.Create(ctx, event.CreateEvent{Object: late}, q)
				}
				late.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{{ContentUID: "uid-c1", State: snapshotv1alpha1.NodeCacheCopyPending}}
				require.NoError(t, cl.Status().Update(ctx, late))
				drainNodeCacheWork(t, r, q)
				before, err := getNodeCache(t, cl, "a")
				require.NoError(t, err)
				require.NotEmpty(t, before.Spec.Snapshots)
				require.Equal(t, active, before.Spec.Source != nil)

				r.Now = func() time.Time { return nodeCacheNow.Add(result.RequeueAfter) }
				q.Add(nodeCachePass)
				drainNodeCacheWork(t, r, q)
				after, err := getNodeCache(t, cl, "a")
				require.NoError(t, err)
				require.Empty(t, after.Spec.Snapshots)
				require.Nil(t, after.Spec.Source)
				require.Equal(t, before.Status, after.Status)
			})
		}
	}
}

func TestNodeCacheRejectedGrantBacksOffAcrossEvents(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var attempts, lists int
		refused := apierrors.NewBadRequest("grant refused")
		// Dispatch releases the completed c1, then tries to grant c2 on the same cache.
		objects := grantObjects(queuedNode{name: "a", source: "c1", states: map[string]snapshotv1alpha1.NodeCacheCopyState{
			"c1": snapshotv1alpha1.NodeCacheCopyReady,
		}})
		cl := nodeCacheClient(t, objects...).WithInterceptorFuncs(interceptor.Funcs{
			List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				if _, ok := list.(*snapshotv1alpha1.SnapshotNodeCacheList); ok && len(opts) > 0 {
					lists++
				}
				return c.List(ctx, list, opts...)
			},
			Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				if source := obj.(*snapshotv1alpha1.SnapshotNodeCache).Spec.Source; source != nil {
					require.Equal(t, "uid-c2", source.ContentUID)
					attempts++
					return refused
				}
				return c.Update(ctx, obj, opts...)
			},
		}).Build()
		stale, err := getNodeCache(t, cl, "a")
		require.NoError(t, err)
		r := nodeCacheReconciler(cl, 1)
		showOldSource := false
		r.Client = interceptor.NewClient(cl, interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if cache, ok := obj.(*snapshotv1alpha1.SnapshotNodeCache); ok && showOldSource {
					stale.DeepCopyInto(cache)
					return nil
				}
				return c.Get(ctx, key, obj, opts...)
			},
		})
		start := time.Now()
		r.Now = func() time.Time { return nodeCacheNow.Add(time.Since(start)) }
		q := priorityqueue.New[ctrl.Request]("")
		defer q.ShutDown()
		r.workQueue = q
		drain := func() {
			t.Helper()
			synctest.Wait()
			for steps := 0; q.Len() > 0; steps++ {
				require.Less(t, steps, 10)
				req, priority, shutdown := q.GetWithPriority()
				require.False(t, shutdown)
				_, err := r.Reconcile(t.Context(), req)
				if err != nil {
					require.ErrorIs(t, err, refused)
					q.AddWithOpts(priorityqueue.AddOpts{RateLimited: true, Priority: &priority}, req)
				} else {
					q.Forget(req)
				}
				q.Done(req)
				synctest.Wait()
			}
		}
		q.Add(nodeCachePass)
		drain()
		for i, seconds := range []int{1, 2, 4, 8, 16, 32, 60, 60} {
			require.Equal(t, i+1, attempts)
			time.Sleep(time.Duration(seconds)*time.Second - time.Millisecond)
			drain()
			// First observe c1, then its removal. Neither can shorten the delay.
			showOldSource = true
			q.Add(nodeCacheRequest(nodeCacheSchedulingWork, "a"))
			drain()
			if i == 0 {
				showOldSource = false
				q.Add(nodeCacheRequest(nodeCacheSchedulingWork, "a"))
				q.Add(nodeCachePass)
				drain()
			}
			// On later retries the informer is still behind at the deadline.
			// The delayed request must make progress without another watch event.
			require.Equal(t, i+1, attempts)
			require.LessOrEqual(t, lists, 3*(i+1))
			time.Sleep(time.Millisecond)
			drain()
		}
		require.Equal(t, 9, attempts)
	})
}

func TestNodeCacheGrantRetryResets(t *testing.T) {
	for _, reset := range []string{"success", "live grant", "replacement", "not ready", "deletion"} {
		t.Run(reset, func(t *testing.T) {
			ctx := t.Context()
			deny := true
			cl := nodeCacheClient(t, grantObjects(queuedNode{name: "a"})...).WithInterceptorFuncs(interceptor.Funcs{
				Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
					if deny && obj.(*snapshotv1alpha1.SnapshotNodeCache).Spec.Source != nil {
						return apierrors.NewBadRequest("refused")
					}
					return c.Update(ctx, obj, opts...)
				},
			}).Build()
			r := nodeCacheReconciler(cl, 1)
			_, err := selectAndDispatch(ctx, r)
			require.Error(t, err)
			require.Contains(t, r.grantRetries, "a")
			deny = false
			cache, err := getNodeCache(t, cl, "a")
			require.NoError(t, err)
			switch reset {
			case "success":
				r.Now = func() time.Time { return nodeCacheNow.Add(time.Second) }
			case "live grant":
				// A failed deadline read must leave the retry intact. The next
				// read confirms a grant that arrived independently.
				r.Now = func() time.Time { return nodeCacheNow.Add(time.Second) }
				request := nodeCacheRequest(nodeCacheSchedulingWork, "a")
				failure := errors.New("live cache read failed")
				r.NonCacheReadClient = interceptor.NewClient(cl, interceptor.Funcs{
					Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
						return failure
					},
				})
				_, err = r.Reconcile(ctx, request)
				require.ErrorIs(t, err, failure)
				require.Contains(t, r.grantRetries, "a")
				cache.Spec.Source = &snapshotv1alpha1.NodeCacheSource{GrantUID: "4d9d7399-6eb9-476b-8eaf-39f03f269a15", ContentUID: "uid-c1", From: snapshotv1alpha1.NodeCacheSourceFromStore}
				require.NoError(t, cl.Update(ctx, cache))
				r.NonCacheReadClient = cl
				_, err = r.Reconcile(ctx, request)
				require.NoError(t, err)
				require.Empty(t, r.grantRetries)
			case "replacement", "deletion":
				require.NoError(t, cl.Delete(ctx, cache))
				if reset == "replacement" {
					cache.UID, cache.ResourceVersion = "new", ""
					require.NoError(t, cl.Create(ctx, cache))
				}
			case "not ready":
				node := &corev1.Node{}
				require.NoError(t, cl.Get(ctx, client.ObjectKey{Name: "a"}, node))
				node.Status.Conditions[0].Status = corev1.ConditionFalse
				require.NoError(t, cl.Status().Update(ctx, node))
			}
			_, err = selectAndDispatch(ctx, r)
			require.NoError(t, err)
			require.Empty(t, r.grantRetries)
			if reset == "replacement" || reset == "success" {
				require.Equal(t, map[string]string{"a": "uid-c1"}, storedGrants(t, cl))
			}
		})
	}
}

func TestNodeCacheInvalidImportKeepsSelectionInterval(t *testing.T) {
	ctx := t.Context()
	a, b := cacheNode("a", nil), cacheNode("b", nil)
	policy := cachePolicy("p", nil, snapshotv1alpha1.CachePolicySnapshot{Namespace: "team-a"})
	first, second := boundSnapshot("team-a", "model", "c1", nil), boundSnapshot("team-a", "import", "c2", nil)
	valid, invalid := readyContent("c1"), readyContent("c2")
	invalid.Spec.Source = nil
	invalid.Status.Storage = &snapshotv1alpha1.CheckpointStorageStatus{Artifacts: []snapshotv1alpha1.PublishedContainerArtifact{{ContainerName: "main", ArtifactHandle: "artifacts/" + strings.Repeat("a", 257) + "/containers/main"}}}
	cl := nodeCacheClient(t, &a, &b, &policy, &first, &second, &valid, &invalid).Build()
	r, q := nodeCacheWorker(t, cl, 1)
	for range 2 {
		result, err := r.Reconcile(ctx, nodeCachePass)
		require.NoError(t, err)
		require.Equal(t, nodeCacheSelectionInterval, result.RequeueAfter)
		for _, name := range []string{a.Name, b.Name} {
			request := nodeCacheRequest(nodeCacheNodeWork, name)
			require.Zero(t, q.NumRequeues(request))
			_, err = r.Reconcile(ctx, request)
			require.NoError(t, err)
			cache, err := getNodeCache(t, cl, name)
			require.NoError(t, err)
			require.Equal(t, []snapshotv1alpha1.NodeCacheSnapshot{cacheEntry("team-a", "model", "c1", "p")}, cache.Spec.Snapshots)
		}
	}
}

func TestNodeCacheLateGrantAfterLeaderChangeBlocksNewFills(t *testing.T) {
	ctx := t.Context()
	objects := grantObjects(
		queuedNode{name: "a", states: map[string]snapshotv1alpha1.NodeCacheCopyState{"c2": snapshotv1alpha1.NodeCacheCopyReady}},
		queuedNode{name: "b", states: map[string]snapshotv1alpha1.NodeCacheCopyState{"c1": snapshotv1alpha1.NodeCacheCopyReady}},
		queuedNode{name: "c"},
	)
	for _, obj := range objects {
		if content, ok := obj.(*snapshotv1alpha1.PodSnapshotContent); ok {
			content.Spec.Storage = &snapshotv1alpha1.CheckpointStorageBinding{SnapshotStoreName: "store-" + content.Name}
		}
	}
	cl := nodeCacheClient(t, objects...).Build()
	late, err := getNodeCache(t, cl, "a")
	require.NoError(t, err)
	late.Spec.Source = &snapshotv1alpha1.NodeCacheSource{
		GrantUID:   "4d9d7399-6eb9-476b-8eaf-39f03f269a15",
		ContentUID: "uid-c1", From: snapshotv1alpha1.NodeCacheSourceFromStore, GrantedAt: &metav1.Time{Time: nodeCacheNow},
	}

	// The new leader grants B before the old leader's write for A arrives.
	r := nodeCacheReconciler(cl, 1)
	_, err = r.Reconcile(ctx, nodeCacheRequest(nodeCacheSchedulingWork, "b"))
	require.NoError(t, err)
	_, err = r.Reconcile(ctx, nodeCacheDispatch)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"b": "uid-c2"}, storedGrants(t, cl))
	require.NoError(t, cl.Update(ctx, late))

	// A restart must count both live grants and leave C waiting.
	r = nodeCacheReconciler(cl, 1)
	_, err = selectAndDispatch(ctx, r)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"a": "uid-c1", "b": "uid-c2"}, storedGrants(t, cl))
	complete := func(name string) {
		t.Helper()
		cache, err := getNodeCache(t, cl, name)
		require.NoError(t, err)
		require.NotNil(t, cache.Spec.Source)
		cache.Status.Snapshots = append(cache.Status.Snapshots, snapshotv1alpha1.NodeCacheSnapshotStatus{
			ContentUID: cache.Spec.Source.ContentUID, State: snapshotv1alpha1.NodeCacheCopyReady,
		})
		require.NoError(t, cl.Status().Update(ctx, cache))
		_, err = r.Reconcile(ctx, nodeCacheDispatch)
		require.NoError(t, err)
	}
	complete("a")
	require.Equal(t, map[string]string{"b": "uid-c2"}, storedGrants(t, cl))
	complete("b")
	require.Equal(t, map[string]string{"c": "uid-c1"}, storedGrants(t, cl))
}

func TestFailedCopyWaitsForSharedGrantCheck(t *testing.T) {
	for _, delay := range []time.Duration{time.Minute, 5 * time.Minute} {
		t.Run(delay.String(), func(t *testing.T) {
			ctx := t.Context()
			cl := nodeCacheClient(t, grantObjects(queuedNode{name: "a", states: map[string]snapshotv1alpha1.NodeCacheCopyState{"c2": snapshotv1alpha1.NodeCacheCopyReady}})...).Build()
			r, q := nodeCacheWorker(t, cl, 1)
			timer := &holderTimerQueue{TypedRateLimitingInterface: q}
			r.workQueue = timer
			now := nodeCacheNow
			r.Now = func() time.Time { return now }
			q.Add(nodeCachePass)
			drainNodeCacheWork(t, r, q)
			a, err := getNodeCache(t, cl, "a")
			require.NoError(t, err)
			first := a.Spec.Source.GrantUID
			require.NotEmpty(t, first)
			attempts := int32(1)
			if delay > time.Minute {
				attempts = 2
			}
			before := a.DeepCopy()
			a.Status.LastGrantUID = first
			a.Status.Snapshots = append(a.Status.Snapshots, snapshotv1alpha1.NodeCacheSnapshotStatus{ContentUID: "uid-c1", State: snapshotv1alpha1.NodeCacheCopyPending, Attempts: attempts, LastFailureTime: &metav1.Time{Time: now}})
			require.NoError(t, cl.Status().Update(ctx, a))
			timer.checks = nil
			onNodeCacheChange(before, a, false, q)
			drainNodeCacheWork(t, r, q)
			require.Empty(t, storedGrants(t, cl))
			require.Contains(t, timer.checks, time.Minute)
			require.Empty(t, timer.delayed)
			now = now.Add(delay - time.Second)
			// A restart rebuilds the queue when no node holds a grant.
			r, q = nodeCacheWorker(t, cl, 1)
			r.Now = func() time.Time { return now }
			q.Add(nodeCachePass)
			drainNodeCacheWork(t, r, q)
			require.Empty(t, storedGrants(t, cl))
			now = now.Add(time.Minute)
			q.Add(nodeCacheHolderCheck)
			drainNodeCacheWork(t, r, q)
			a, err = getNodeCache(t, cl, "a")
			require.NoError(t, err)
			require.NotNil(t, a.Spec.Source)
			require.NotEmpty(t, a.Spec.Source.GrantUID)
			require.NotEqual(t, first, a.Spec.Source.GrantUID)
			require.Equal(t, first, a.Status.LastGrantUID)
		})
	}
}

func TestFailedNodeRejoinsBehindOtherWaiters(t *testing.T) {
	cl := nodeCacheClient(t, grantObjects(queuedNode{name: "a"}, queuedNode{name: "b"}, queuedNode{name: "c"})...).Build()
	r, q := nodeCacheWorker(t, cl, 2)
	q.Add(nodeCachePass)
	drainNodeCacheWork(t, r, q)
	a, err := getNodeCache(t, cl, "a")
	require.NoError(t, err)
	before := a.DeepCopy()
	a.Status.LastGrantUID = a.Spec.Source.GrantUID
	a.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{{ContentUID: "uid-c1", State: snapshotv1alpha1.NodeCacheCopyPending, Attempts: 1, LastFailureTime: &metav1.Time{Time: nodeCacheNow}}}
	require.NoError(t, cl.Status().Update(t.Context(), a))
	onNodeCacheChange(before, a, false, q)
	drainNodeCacheWork(t, r, q)
	require.Equal(t, map[string]string{"b": "uid-c1", "c": "uid-c1"}, storedGrants(t, cl))
	completeNodeCacheCopy(t, cl, "b", "uid-c1")
	q.Add(nodeCacheDispatch)
	drainNodeCacheWork(t, r, q)
	require.Equal(t, map[string]string{"a": "uid-c2", "c": "uid-c1"}, storedGrants(t, cl))
}

func TestDelayedNodeCanStartAnotherCopyOnAStatusChange(t *testing.T) {
	cl := nodeCacheClient(t, grantObjects(queuedNode{name: "a", states: map[string]snapshotv1alpha1.NodeCacheCopyState{"c1": snapshotv1alpha1.NodeCacheCopyPending, "c2": snapshotv1alpha1.NodeCacheCopyFailed}})...).Build()
	a, err := getNodeCache(t, cl, "a")
	require.NoError(t, err)
	a.Status.Snapshots[0].Attempts = 1
	a.Status.Snapshots[0].LastFailureTime = &metav1.Time{Time: nodeCacheNow}
	require.NoError(t, cl.Status().Update(t.Context(), a))
	r, q := nodeCacheWorker(t, cl, 1)
	q.Add(nodeCachePass)
	drainNodeCacheWork(t, r, q)
	require.Empty(t, storedGrants(t, cl))
	// A capacity reset clears the second copy's failure before the next minute check.
	before := a.DeepCopy()
	a.Status.Snapshots = a.Status.Snapshots[:1]
	require.NoError(t, cl.Status().Update(t.Context(), a))
	onNodeCacheChange(before, a, false, q)
	drainNodeCacheWork(t, r, q)
	require.Equal(t, map[string]string{"a": "uid-c2"}, storedGrants(t, cl))
}

func TestNodeCacheFirstReportSettlesGrant(t *testing.T) {
	for _, state := range []snapshotv1alpha1.NodeCacheCopyState{
		snapshotv1alpha1.NodeCacheCopyReady, snapshotv1alpha1.NodeCacheCopyFilling, snapshotv1alpha1.NodeCacheCopyFailed,
	} {
		t.Run(string(state), func(t *testing.T) {
			cl := nodeCacheClient(t, grantObjects(queuedNode{name: "a", states: map[string]snapshotv1alpha1.NodeCacheCopyState{"c2": snapshotv1alpha1.NodeCacheCopyReady}})...).Build()
			r, q := nodeCacheWorker(t, cl, 1)
			q.Add(nodeCachePass)
			drainNodeCacheWork(t, r, q)
			a, err := getNodeCache(t, cl, "a")
			require.NoError(t, err)
			require.NotNil(t, a.Spec.Source)
			require.Equal(t, "uid-c1", a.Spec.Source.ContentUID)
			for _, existing := range a.Status.Snapshots {
				require.NotEqual(t, "uid-c1", existing.ContentUID)
			}
			before := a.DeepCopy()
			row := snapshotv1alpha1.NodeCacheSnapshotStatus{ContentUID: "uid-c1", State: state}
			if state == snapshotv1alpha1.NodeCacheCopyFailed {
				row.Reason = snapshotv1alpha1.NodeCacheCopySizeLimit
			}
			a.Status.LastGrantUID = a.Spec.Source.GrantUID
			a.Status.Snapshots = append(a.Status.Snapshots, row)
			require.NoError(t, cl.Status().Update(t.Context(), a))
			onNodeCacheChange(before, a, false, q)
			drainNodeCacheWork(t, r, q)
			after, err := getNodeCache(t, cl, "a")
			require.NoError(t, err)
			if state == snapshotv1alpha1.NodeCacheCopyFilling {
				require.Equal(t, before.Spec.Source, after.Spec.Source)
			} else {
				require.Nil(t, after.Spec.Source)
			}
		})
	}
}
