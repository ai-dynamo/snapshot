// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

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

func newSelectionQueue(t *testing.T) workqueue.TypedRateLimitingInterface[ctrl.Request] {
	q := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[ctrl.Request]())
	t.Cleanup(q.ShutDown)
	return q
}

func runNextSelection(t *testing.T, r *SnapshotNodeCacheReconciler, q workqueue.TypedRateLimitingInterface[ctrl.Request]) error {
	t.Helper()
	require.Positive(t, q.Len())
	req, stop := q.Get()
	require.False(t, stop)
	defer q.Done(req)
	_, err := r.Reconcile(t.Context(), req)
	return err
}

func runSelections(t *testing.T, r *SnapshotNodeCacheReconciler, q nodeCacheQueue, count int) {
	t.Helper()
	require.Equal(t, count, q.Len())
	for range count {
		require.NoError(t, runNextSelection(t, r, q))
	}
	require.Zero(t, q.Len())
}

func TestNodeCacheOverlappingEventsEnqueueEachNodeOnce(t *testing.T) {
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
	reads := map[string]int{}
	cl := interceptor.NewClient(backing, interceptor.Funcs{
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
	clear(reads)
	q := newSelectionQueue(t)
	h := r.nodeCacheEvents()
	var wg sync.WaitGroup
	for _, o := range []client.Object{&p, &other, &snap, &nodes[2], &content} {
		wg.Go(func() { h.Create(ctx, event.CreateEvent{Object: o}, q) })
	}
	wg.Wait()
	runSelections(t, r, q, 5)
	require.Equal(t, map[string]int{"n1": 1, "n2": 1, "n3": 1, "n4": 1, "n5": 1}, reads)
	_, err = getNodeCache(t, backing, "n6")
	require.NoError(t, err)
}

func TestNodeCachePreservesOldSelectorsAndSnapshotLabels(t *testing.T) {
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
	q := newSelectionQueue(t)
	h := r.nodeCacheEvents()
	for _, pool := range []string{"b", "c"} {
		before := p.DeepCopy()
		p.Spec.NodeSelector = map[string]string{"pool": pool}
		require.NoError(t, cl.Update(ctx, &p))
		h.Update(ctx, event.UpdateEvent{ObjectOld: before, ObjectNew: &p}, q)
	}
	runSelections(t, r, q, 3)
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
	require.NoError(t, runNextSelection(t, r, q))
	cache, err = getNodeCache(t, cl, "c")
	require.NoError(t, err)
	require.Empty(t, cache.Spec.Snapshots)
	require.NoError(t, cl.Delete(ctx, &p))
	h.Delete(ctx, event.DeleteEvent{Object: &p}, q)
	require.NoError(t, runNextSelection(t, r, q))
	_, err = getNodeCache(t, cl, "c")
	require.True(t, apierrors.IsNotFound(err))
}

func TestNodeCacheKeepsChangesDuringRead(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprintf("failure=%t", fail), func(t *testing.T) {
			ctx := t.Context()
			p := cachePolicy("p", nil, api.CachePolicySnapshot{Namespace: "team-a"})
			a, b := cacheNode("a", nil), cacheNode("b", nil)
			backing := nodeCacheClient(t, &p).Build()
			q := newSelectionQueue(t)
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
						h.Create(ctx, event.CreateEvent{Object: &a}, q)
						if fail {
							return readErr
						}
					}
					return c.List(ctx, l, opts...)
				},
			})
			err = runNextSelection(t, r, q)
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
			runSelections(t, r, q, 2)
			for _, name := range []string{"a", "b"} {
				_, err = getNodeCache(t, backing, name)
				require.NoError(t, err)
			}
		})
	}
}

func TestNodeCacheRetriesOnlyFailedNode(t *testing.T) {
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
	r.Client = interceptor.NewClient(backing, interceptor.Funcs{
		Update: func(ctx context.Context, cl client.WithWatch, o client.Object, opts ...client.UpdateOption) error {
			writes = append(writes, o.GetName())
			if len(writes) == 1 {
				return failure
			}
			return cl.Update(ctx, o, opts...)
		},
	})
	q := newSelectionQueue(t)
	r.nodeCacheEvents().Create(ctx, event.CreateEvent{Object: &c}, q)
	require.ErrorIs(t, runNextSelection(t, r, q), failure)
	require.Len(t, writes, 1)
	failed := writes[0]
	require.Equal(t, 1, q.Len())
	require.NoError(t, runNextSelection(t, r, q))
	require.ElementsMatch(t, []string{"a", "b"}, writes)
	// Direct Reconcile calls bypass controller backoff. Replay only the failed key.
	q.Add(nodeCacheRequest(nodeCacheNodeWork, failed))
	runSelections(t, r, q, 1)
	require.Len(t, writes, 3)
	require.Equal(t, failed, writes[2])
	for _, name := range []string{"a", "b"} {
		cache, err := getNodeCache(t, backing, name)
		require.NoError(t, err)
		require.Equal(t, []api.NodeCacheSnapshot{cacheEntry("team-a", "model", "c", "p")}, cache.Spec.Snapshots)
	}
}

func TestNodeCacheUpdatesCopiesWhenOnlyContentChanges(t *testing.T) {
	ctx := t.Context()
	policy := cachePolicy("p", nil, api.CachePolicySnapshot{Namespace: "team-a"})
	node := cacheNode("n", nil)
	content := readyContent("content")
	snapshot := boundSnapshot("team-a", "model", content.Name, nil)
	cl := nodeCacheClient(t, &policy, &node, &snapshot).Build()
	r := reselectionReconciler(cl)
	_, err := r.Reconcile(ctx, nodeCachePass)
	require.NoError(t, err)
	q := newSelectionQueue(t)
	h := r.nodeCacheEvents()
	require.NoError(t, cl.Create(ctx, &content))
	h.Create(ctx, event.CreateEvent{Object: &content}, q)
	require.NoError(t, runNextSelection(t, r, q))
	cache, err := getNodeCache(t, cl, node.Name)
	require.NoError(t, err)
	require.Len(t, cache.Spec.Snapshots, 1)
	require.Equal(t, string(content.UID), cache.Spec.Snapshots[0].ContentUID)

	require.NoError(t, cl.Delete(ctx, &content))
	h.Delete(ctx, event.DeleteEvent{Object: &content}, q)
	require.NoError(t, runNextSelection(t, r, q))
	cache, err = getNodeCache(t, cl, node.Name)
	require.NoError(t, err)
	require.Empty(t, cache.Spec.Snapshots)
}

func TestNodeCacheDistinguishesDeletedNodeFromFailedRead(t *testing.T) {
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
	q := newSelectionQueue(t)
	h := r.nodeCacheEvents()
	h.Create(ctx, event.CreateEvent{Object: &a}, q)
	h.Delete(ctx, event.DeleteEvent{Object: &b}, q)
	require.ErrorIs(t, runNextSelection(t, r, q), failure)
	runSelections(t, r, q, 1)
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

func TestNodeCacheInitialListAndNamedNode(t *testing.T) {
	r := selectionEventReconciler(t)
	q := newSelectionQueue(t)
	h := r.nodeCacheEvents()
	n := cacheNode("all-nodes", nil)
	for range 2000 {
		h.Create(t.Context(), event.CreateEvent{Object: &n, IsInInitialList: true}, q)
	}
	require.Equal(t, 1, q.Len())
	full, _ := q.Get()
	q.Done(full)
	require.Equal(t, nodeCachePass, full)
	h.Create(t.Context(), event.CreateEvent{Object: &n}, q)
	require.Equal(t, 1, q.Len())
	named, _ := q.Get()
	q.Done(named)
	require.Equal(t, nodeCacheRequest(nodeCacheNodeWork, n.Name), named)
}

func TestNodeCacheMappingFailureRepairsSelection(t *testing.T) {
	ctx := t.Context()
	p := cachePolicy("p", nil, api.CachePolicySnapshot{Namespace: "team-a"})
	n := cacheNode("n", nil)
	backing := nodeCacheClient(t, &p, &n).Build()
	r := reselectionReconciler(backing)
	_, err := r.Reconcile(ctx, nodeCachePass)
	require.NoError(t, err)
	_, err = getNodeCache(t, backing, "n")
	require.NoError(t, err)
	require.NoError(t, backing.Delete(ctx, &p))
	fail := true
	r.Client = interceptor.NewClient(backing, interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, l client.ObjectList, opts ...client.ListOption) error {
			if _, ok := l.(*corev1.NodeList); ok && fail {
				fail = false
				return errors.New("node list unavailable")
			}
			return c.List(ctx, l, opts...)
		},
	})
	q := newSelectionQueue(t)
	r.nodeCacheEvents().Delete(ctx, event.DeleteEvent{Object: &p}, q)
	require.False(t, fail)
	runSelections(t, r, q, 1)
	_, err = getNodeCache(t, backing, "n")
	require.True(t, apierrors.IsNotFound(err))
}

func TestNodeCacheScansNodesOncePerRelevantEvent(t *testing.T) {
	ctx := t.Context()
	n := cacheNode("n", map[string]string{"pool": "gpu"})
	p := cachePolicy("p", nil, api.CachePolicySnapshot{Namespace: "team-a"})
	other := cachePolicy("other", n.Labels, p.Spec.Snapshots...)
	s := boundSnapshot("team-a", "model", "c", nil)
	content := readyContent("c")
	scans := 0
	cl := nodeCacheClient(t, &n, &p, &other, &s, &content).WithInterceptorFuncs(interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, l client.ObjectList, opts ...client.ListOption) error {
			if _, ok := l.(*corev1.NodeList); ok {
				scans++
			}
			return c.List(ctx, l, opts...)
		},
	}).Build()
	r := reselectionReconciler(cl)
	q := newSelectionQueue(t)
	h := r.nodeCacheEvents()
	_, err := r.Reconcile(ctx, nodeCachePass)
	require.NoError(t, err)
	scans = 0
	before := p.DeepCopy()
	before.Spec.NodeSelector = n.Labels
	h.Update(ctx, event.UpdateEvent{ObjectOld: before, ObjectNew: &p}, q)
	require.Equal(t, 1, scans)
	for i := range 20 {
		old := s.DeepCopy()
		s.Labels = map[string]string{"revision": fmt.Sprint(i)}
		h.Update(ctx, event.UpdateEvent{ObjectOld: old, ObjectNew: &s}, q)
		require.Equal(t, i+2, scans)
	}
	irrelevant := boundSnapshot("team-b", "model", "c", nil)
	h.Create(ctx, event.CreateEvent{Object: &irrelevant}, q)
	h.Update(ctx, event.UpdateEvent{ObjectOld: &s, ObjectNew: s.DeepCopy()}, q)
	require.Equal(t, 21, scans)
	runSelections(t, r, q, 1)
	cache, err := getNodeCache(t, cl, n.Name)
	require.NoError(t, err)
	require.Equal(t, []api.NodeCacheSnapshot{cacheEntry("team-a", "model", "c", "other", "p")}, cache.Spec.Snapshots)
}

func TestNodeCacheStaleCreateRetriesAfterInformerCatchesUp(t *testing.T) {
	ctx := t.Context()
	n := cacheNode("n", nil)
	p := cachePolicy("p", nil, api.CachePolicySnapshot{Namespace: "team-a"})
	cl := nodeCacheClient(t, &n, &p).Build()
	r := reselectionReconciler(cl)
	_, err := r.Reconcile(ctx, nodeCachePass)
	require.NoError(t, err)
	cache, err := getNodeCache(t, cl, n.Name)
	require.NoError(t, err)
	cache.Status.UpdatedAt = &metav1.Time{Time: time.Unix(10, 0)}
	require.NoError(t, cl.Status().Update(ctx, cache))
	request := nodeCacheRequest(nodeCacheNodeWork, n.Name)
	miss := true
	attempts := 0
	r.Client = interceptor.NewClient(cl, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*api.SnapshotNodeCache); ok && miss {
				miss = false
				return apierrors.NewNotFound(api.GroupVersion.WithResource("snapshotnodecaches").GroupResource(), key.Name)
			}
			return c.Get(ctx, key, obj, opts...)
		},
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			attempts++
			return c.Create(ctx, obj, opts...)
		},
	})
	result, err := r.Reconcile(ctx, request)
	require.NoError(t, err)
	require.Equal(t, time.Second, result.RequeueAfter)
	result, err = r.Reconcile(ctx, request)
	require.NoError(t, err)
	require.Zero(t, result)
	require.Equal(t, 1, attempts)
	after, err := getNodeCache(t, cl, n.Name)
	require.NoError(t, err)
	require.Equal(t, cache, after)
}

func TestNodeCacheMissingOldSelectorRequiresFullSelection(t *testing.T) {
	h := selectionEventReconciler(t).nodeCacheEvents()
	for _, old := range []client.Object{nil, (*api.SnapshotCachePolicy)(nil), &corev1.Node{}} {
		q := newSelectionQueue(t)
		h.Update(t.Context(), event.UpdateEvent{ObjectOld: old, ObjectNew: &api.SnapshotCachePolicy{}}, q)
		require.Equal(t, 1, q.Len())
		req, stop := q.Get()
		require.False(t, stop)
		q.Done(req)
		require.Equal(t, nodeCachePass, req)
	}
}

func TestNodeCacheRetriesCompetingCreateOnce(t *testing.T) {
	ctx := t.Context()
	n := cacheNode("n", nil)
	p := cachePolicy("p", nil, api.CachePolicySnapshot{Namespace: "team-a"})
	cl := nodeCacheClient(t, &p).Build()
	r, q := nodeCacheWorker(t, cl, 1)
	_, err := r.Reconcile(ctx, nodeCachePass)
	require.NoError(t, err)
	drainNodeCacheWork(t, r, q)
	require.NoError(t, cl.Create(ctx, &n))
	request := nodeCacheRequest(nodeCacheNodeWork, n.Name)
	attempts := 0
	r.Client = interceptor.NewClient(cl, interceptor.Funcs{Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
		attempts++
		require.NoError(t, c.Create(ctx, &api.SnapshotNodeCache{ObjectMeta: metav1.ObjectMeta{Name: n.Name}}))
		return c.Create(ctx, obj, opts...)
	}})
	result, err := r.Reconcile(ctx, request)
	require.NoError(t, err)
	require.Equal(t, time.Second, result.RequeueAfter)
	require.Zero(t, q.Len())
	existing, err := getNodeCache(t, cl, n.Name)
	require.NoError(t, err)
	result, err = r.Reconcile(ctx, request)
	require.NoError(t, err)
	require.Zero(t, result)
	require.Equal(t, 1, attempts)
	after, err := getNodeCache(t, cl, n.Name)
	require.NoError(t, err)
	require.Equal(t, existing, after)
}

func TestNodeCacheInvalidImportDoesNotRetrySelection(t *testing.T) {
	ctx := t.Context()
	node := cacheNode("n1", nil)
	policy := cachePolicy("p", nil, api.CachePolicySnapshot{Namespace: "team-a"})
	imported := boundSnapshot("team-a", "import", "c1", nil)
	bad := readyContent("c1")
	bad.Spec.Source = nil
	bad.Status.Storage = &api.CheckpointStorageStatus{Artifacts: []api.PublishedContainerArtifact{{ContainerName: "main", ArtifactHandle: "invalid"}}}
	good := readyContent("c2")
	sibling := boundSnapshot("team-a", "model", "c2", nil)
	cl := nodeCacheClient(t, &node, &policy, &imported, &bad, &good, &sibling).Build()
	r := reselectionReconciler(cl)
	writes := 0
	failure := errors.New("cache update failed")
	r.Client = interceptor.NewClient(cl, interceptor.Funcs{
		Update: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			writes++
			if writes == 1 {
				return failure
			}
			return cl.Update(ctx, obj, opts...)
		},
	})
	named := nodeCacheRequest(nodeCacheNodeWork, node.Name)
	for _, request := range []ctrl.Request{nodeCachePass, nodeCachePass, named} {
		result, err := r.Reconcile(ctx, request)
		require.NoError(t, err)
		if request == nodeCachePass {
			require.Equal(t, ctrl.Result{RequeueAfter: nodeCacheSelectionInterval}, result)
		} else {
			require.Zero(t, result)
		}
		cache, err := getNodeCache(t, cl, node.Name)
		require.NoError(t, err)
		require.Equal(t, []api.NodeCacheSnapshot{cacheEntry("team-a", "model", "c2", "p")}, cache.Spec.Snapshots)
	}
	require.Zero(t, writes)

	// A real write failure must still reach the worker while the import is invalid.
	require.NoError(t, cl.Delete(ctx, &sibling))
	_, err := r.Reconcile(ctx, named)
	require.ErrorIs(t, err, failure)
	for range 2 {
		_, err = r.Reconcile(ctx, named)
		require.NoError(t, err)
	}
	require.Equal(t, 2, writes)
	cache, err := getNodeCache(t, cl, node.Name)
	require.NoError(t, err)
	require.Empty(t, cache.Spec.Snapshots)

	repaired := bad.DeepCopy()
	repaired.Status.Storage.Artifacts[0].ArtifactHandle = "artifacts/original/containers/main"
	require.NoError(t, cl.Update(ctx, repaired))
	q := newSelectionQueue(t)
	r.nodeCacheEvents().Update(ctx, event.UpdateEvent{ObjectOld: &bad, ObjectNew: repaired}, q)
	runSelections(t, r, q, 1)
	cache, err = getNodeCache(t, cl, node.Name)
	require.NoError(t, err)
	require.Len(t, cache.Spec.Snapshots, 1)
	require.Equal(t, "original", cache.Spec.Snapshots[0].ArtifactUID)
}
