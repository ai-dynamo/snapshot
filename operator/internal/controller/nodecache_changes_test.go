// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	api "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"
)

func batchQueue(t *testing.T) workqueue.TypedRateLimitingInterface[ctrl.Request] {
	q := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[ctrl.Request]())
	t.Cleanup(q.ShutDown)
	return q
}

func runNodeCacheBatch(t *testing.T, r *SnapshotNodeCacheReconciler, q workqueue.TypedRateLimitingInterface[ctrl.Request]) error {
	t.Helper()
	require.Positive(t, q.Len())
	req, stop := q.Get()
	require.False(t, stop)
	defer q.Done(req)
	_, err := r.Reconcile(t.Context(), req)
	return err
}

func TestNodeCacheBatchOverlappingEventsShareReads(t *testing.T) {
	ctx := t.Context()
	p := cachePolicy("p", map[string]string{"a": "yes"}, api.CachePolicySnapshot{Namespace: "team-a"})
	other := cachePolicy("other", map[string]string{"b": "yes"}, api.CachePolicySnapshot{Namespace: "team-a"})
	last := cachePolicy("last", map[string]string{"c": "yes"}, api.CachePolicySnapshot{Namespace: "team-b"})
	snap := boundSnapshot("team-b", "model", "content", nil)
	content := readyContent("content")
	objects := []client.Object{&p, &other, &last, &snap, &content}
	var nodes []corev1.Node
	for i := 1; i <= 6; i++ {
		labels := map[string]string{}
		for j, key := range []string{"a", "b", "c"} {
			if i > j && i <= j+3 {
				labels[key] = "yes"
			}
		}
		node := cacheNode(fmt.Sprintf("n%d", i), labels)
		nodes = append(nodes, node)
		objects = append(objects, &node)
	}
	backing := nodeCacheClient(t, objects...).Build()
	lists := map[string]int{}
	reads := map[string]int{}
	cl := interceptor.NewClient(backing, interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, l client.ObjectList, opts ...client.ListOption) error {
			lists[fmt.Sprintf("%T", l)]++
			return c.List(ctx, l, opts...)
		},
		Get: func(ctx context.Context, c client.WithWatch, k client.ObjectKey, o client.Object, opts ...client.GetOption) error {
			if _, ok := o.(*api.SnapshotNodeCache); ok {
				reads[k.Name]++
			}
			return c.Get(ctx, k, o, opts...)
		},
	})
	r := reselectionReconciler(cl)
	_, err := r.Reconcile(ctx, nodeCachePass)
	require.NoError(t, err)
	unrelated := &api.SnapshotNodeCache{ObjectMeta: metav1.ObjectMeta{Name: "n6"}}
	require.NoError(t, backing.Create(ctx, unrelated))
	clear(lists)
	clear(reads)
	q := batchQueue(t)
	h := r.nodeCacheEvents()
	var wg sync.WaitGroup
	for _, o := range []client.Object{&p, &other, &snap, &nodes[2], &content} {
		wg.Go(func() { h.Create(ctx, event.CreateEvent{Object: o}, q) })
	}
	wg.Wait()
	require.Equal(t, 1, q.Len())
	require.NoError(t, runNodeCacheBatch(t, r, q))
	require.Equal(t, map[string]int{"n1": 1, "n2": 1, "n3": 1, "n4": 1, "n5": 1}, reads)
	require.Len(t, lists, 4)
	for _, l := range []client.ObjectList{&corev1.NodeList{}, &api.SnapshotCachePolicyList{}, &api.PodSnapshotList{}, &api.PodSnapshotContentList{}} {
		require.Equal(t, 1, lists[fmt.Sprintf("%T", l)])
	}
	_, err = getNodeCache(t, backing, "n6")
	require.NoError(t, err)
}

func TestNodeCacheBatchPreservesOldSelectorsAndSnapshotLabels(t *testing.T) {
	ctx := t.Context()
	rule := api.CachePolicySnapshot{Namespace: "team-a", Selector: map[string]string{"model": "yes"}}
	p := cachePolicy("p", map[string]string{"pool": "a"}, rule)
	snap := boundSnapshot("team-a", "model", "content", map[string]string{"model": "yes"})
	content := readyContent("content")
	a, b, c := cacheNode("a", p.Spec.NodeSelector), cacheNode("b", map[string]string{"pool": "b"}), cacheNode("c", map[string]string{"pool": "c"})
	cl := nodeCacheClient(t, &p, &snap, &content, &a, &b, &c).Build()
	r := reselectionReconciler(cl)
	_, err := r.Reconcile(ctx, nodeCachePass)
	require.NoError(t, err)
	q := batchQueue(t)
	h := r.nodeCacheEvents()
	for _, pool := range []string{"b", "c"} {
		before := p.DeepCopy()
		p.Spec.NodeSelector = map[string]string{"pool": pool}
		require.NoError(t, cl.Update(ctx, &p))
		h.Update(ctx, event.UpdateEvent{ObjectOld: before, ObjectNew: &p}, q)
	}
	require.NoError(t, runNodeCacheBatch(t, r, q))
	for _, name := range []string{"a", "b"} {
		_, err = getNodeCache(t, cl, name)
		require.True(t, apierrors.IsNotFound(err))
	}
	cache, err := getNodeCache(t, cl, "c")
	require.NoError(t, err)
	require.Len(t, cache.Spec.Snapshots, 1)
	before := snap.DeepCopy()
	snap.Labels = nil
	require.NoError(t, cl.Update(ctx, &snap))
	h.Update(ctx, event.UpdateEvent{ObjectOld: before, ObjectNew: &snap}, q)
	require.NoError(t, runNodeCacheBatch(t, r, q))
	cache, err = getNodeCache(t, cl, "c")
	require.NoError(t, err)
	require.Empty(t, cache.Spec.Snapshots)
	require.NoError(t, cl.Delete(ctx, &p))
	h.Delete(ctx, event.DeleteEvent{Object: &p}, q)
	require.NoError(t, runNodeCacheBatch(t, r, q))
	_, err = getNodeCache(t, cl, "c")
	require.True(t, apierrors.IsNotFound(err))
}

func TestNodeCacheBatchKeepsChangesDuringRead(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprintf("failure=%t", fail), func(t *testing.T) {
			ctx := t.Context()
			p := cachePolicy("p", nil, api.CachePolicySnapshot{Namespace: "team-a"})
			a, b := cacheNode("a", nil), cacheNode("b", nil)
			backing := nodeCacheClient(t, &p).Build()
			q := batchQueue(t)
			r := reselectionReconciler(backing)
			_, err := r.Reconcile(ctx, nodeCachePass)
			require.NoError(t, err)
			h := r.nodeCacheEvents()
			require.NoError(t, backing.Create(ctx, &a))
			h.Create(ctx, event.CreateEvent{Object: &a}, q)
			readErr := errors.New("failed to list policies")
			injected := false
			r.Client = interceptor.NewClient(backing, interceptor.Funcs{
				List: func(ctx context.Context, c client.WithWatch, l client.ObjectList, opts ...client.ListOption) error {
					if _, ok := l.(*api.SnapshotCachePolicyList); ok && !injected {
						injected = true
						if err := backing.Create(ctx, &b); err != nil {
							return err
						}
						h.Create(ctx, event.CreateEvent{Object: &b}, q)
						if fail {
							return readErr
						}
					}
					return c.List(ctx, l, opts...)
				},
			})
			err = runNodeCacheBatch(t, r, q)
			if fail {
				require.ErrorIs(t, err, readErr)
				_, err = getNodeCache(t, backing, "a")
				require.True(t, apierrors.IsNotFound(err))
			} else {
				require.NoError(t, err)
			}
			require.True(t, injected)
			_, err = getNodeCache(t, backing, "b")
			require.True(t, apierrors.IsNotFound(err))
			require.NoError(t, runNodeCacheBatch(t, r, q))
			for _, name := range []string{"a", "b"} {
				_, err = getNodeCache(t, backing, name)
				require.NoError(t, err)
			}
		})
	}
}

func TestNodeCacheBatchReusesBindingsAndRetriesOnlyFailedNode(t *testing.T) {
	ctx := t.Context()
	a, b := cacheNode("a", nil), cacheNode("b", nil)
	p := cachePolicy("p", nil, api.CachePolicySnapshot{Namespace: "team-a"})
	first := boundSnapshot("team-a", "model", "c", nil)
	c := readyContent("c")
	backing := nodeCacheClient(t, &a, &b, &p, &first).Build()
	r := reselectionReconciler(backing)
	_, err := r.Reconcile(ctx, nodeCachePass)
	require.NoError(t, err)
	require.NoError(t, backing.Create(ctx, &c))
	failure := errors.New("update conflict")
	var writes []string
	lists := 0
	r.Client = interceptor.NewClient(backing, interceptor.Funcs{
		List: func(ctx context.Context, cl client.WithWatch, l client.ObjectList, opts ...client.ListOption) error {
			if _, ok := l.(*api.PodSnapshotList); ok {
				lists++
			}
			return cl.List(ctx, l, opts...)
		},
		Update: func(ctx context.Context, cl client.WithWatch, o client.Object, opts ...client.UpdateOption) error {
			writes = append(writes, o.GetName())
			if len(writes) == 1 {
				return failure
			}
			return cl.Update(ctx, o, opts...)
		},
	})
	q := batchQueue(t)
	r.workQueue = q
	r.nodeCacheEvents().Create(ctx, event.CreateEvent{Object: &c}, q)
	require.ErrorIs(t, runNodeCacheBatch(t, r, q), failure)
	require.Equal(t, []string{"a", "b"}, writes)
	require.Equal(t, 1, lists)
	require.Equal(t, 1, q.NumRequeues(nodeCacheRequest(nodeCacheNodeWork, "a")))
	require.Zero(t, q.NumRequeues(nodeCacheRequest(nodeCacheNodeWork, "b")))
	// Replay the rate-limited request without depending on a wall clock.
	q.Add(nodeCacheRequest(nodeCacheNodeWork, "a"))
	require.NoError(t, runNodeCacheBatch(t, r, q))
	require.Equal(t, []string{"a", "b", "a"}, writes)
	for _, name := range []string{"a", "b"} {
		cache, err := getNodeCache(t, backing, name)
		require.NoError(t, err)
		require.Equal(t, []api.NodeCacheSnapshot{cacheEntry("team-a", "model", "c", "p")}, cache.Spec.Snapshots)
	}
}

func TestNodeCacheBatchUpdatesCopiesWhenOnlyContentChanges(t *testing.T) {
	ctx := t.Context()
	policy := cachePolicy("p", nil, api.CachePolicySnapshot{Namespace: "team-a"})
	node := cacheNode("n", nil)
	content := readyContent("content")
	snapshot := boundSnapshot("team-a", "model", content.Name, nil)
	cl := nodeCacheClient(t, &policy, &node, &snapshot).Build()
	r := reselectionReconciler(cl)
	_, err := r.Reconcile(ctx, nodeCachePass)
	require.NoError(t, err)
	q := batchQueue(t)
	h := r.nodeCacheEvents()
	require.NoError(t, cl.Create(ctx, &content))
	h.Create(ctx, event.CreateEvent{Object: &content}, q)
	require.NoError(t, runNodeCacheBatch(t, r, q))
	cache, err := getNodeCache(t, cl, node.Name)
	require.NoError(t, err)
	require.Len(t, cache.Spec.Snapshots, 1)
	require.Equal(t, string(content.UID), cache.Spec.Snapshots[0].ContentUID)

	require.NoError(t, cl.Delete(ctx, &content))
	h.Delete(ctx, event.DeleteEvent{Object: &content}, q)
	require.NoError(t, runNodeCacheBatch(t, r, q))
	cache, err = getNodeCache(t, cl, node.Name)
	require.NoError(t, err)
	require.Empty(t, cache.Spec.Snapshots)
}

func TestNodeCacheBatchDistinguishesDeletedNodeFromFailedRead(t *testing.T) {
	ctx := t.Context()
	a, b := cacheNode("a", nil), cacheNode("b", nil)
	policy := cachePolicy("p", nil, api.CachePolicySnapshot{Namespace: "team-a"})
	backing := nodeCacheClient(t, &a, &b, &policy).Build()
	r := reselectionReconciler(backing)
	_, err := r.Reconcile(ctx, nodeCachePass)
	require.NoError(t, err)
	require.NoError(t, backing.Delete(ctx, &b))

	failure := errors.New("node unavailable")
	r.Client = interceptor.NewClient(backing, interceptor.Funcs{
		Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*corev1.Node); ok && key.Name == a.Name {
				return failure
			}
			return cl.Get(ctx, key, obj, opts...)
		},
	})
	q := batchQueue(t)
	h := r.nodeCacheEvents()
	h.Create(ctx, event.CreateEvent{Object: &a}, q)
	h.Delete(ctx, event.DeleteEvent{Object: &b}, q)
	require.ErrorIs(t, runNodeCacheBatch(t, r, q), failure)
	_, err = getNodeCache(t, backing, a.Name)
	require.NoError(t, err)
	_, err = getNodeCache(t, backing, b.Name)
	require.True(t, apierrors.IsNotFound(err))
}

func TestNodeCacheFullScanSkipsSnapshotsWhenNoNodeMatches(t *testing.T) {
	node := cacheNode("a", nil)
	policy := cachePolicy("p", map[string]string{"pool": "gpu"}, api.CachePolicySnapshot{Namespace: "team-a"})
	orphan := &api.SnapshotNodeCache{ObjectMeta: metav1.ObjectMeta{Name: "gone"}}
	cl := nodeCacheClient(t, &node, &policy, orphan).WithInterceptorFuncs(interceptor.Funcs{
		List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			switch list.(type) {
			case *api.PodSnapshotList, *api.PodSnapshotContentList:
				return errors.New("unexpected snapshot read")
			}
			return cl.List(ctx, list, opts...)
		},
	}).Build()
	_, err := reselectionReconciler(cl).Reconcile(t.Context(), nodeCachePass)
	require.NoError(t, err)
	_, err = getNodeCache(t, cl, orphan.Name)
	require.True(t, apierrors.IsNotFound(err))
}
