// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

func grantObjects(nodes ...queuedNode) []client.Object {
	policy := cachePolicy("p", nil, snapshotv1alpha1.CachePolicySnapshot{Namespace: "team-a"})
	first, second := boundSnapshot("team-a", "first", "c1", nil), boundSnapshot("team-a", "second", "c2", nil)
	c1, c2 := readyContent("c1"), readyContent("c2")
	objects := []client.Object{&policy, &first, &second, &c1, &c2}
	for _, node := range nodes {
		objects = append(objects, node.objects()...)
	}
	return objects
}

func storedGrants(t *testing.T, cl client.Client) map[string]string {
	t.Helper()
	var caches snapshotv1alpha1.SnapshotNodeCacheList
	require.NoError(t, cl.List(t.Context(), &caches))
	grants := map[string]string{}
	for _, cache := range caches.Items {
		for _, entry := range cache.Spec.Snapshots {
			if entry.Source != nil {
				require.NotContains(t, grants, cache.Name)
				grants[cache.Name] = entry.ContentUID
			}
		}
	}
	return grants
}

func TestSnapshotNodeCacheCountsLiveGrantsAfterStaleReadAndRestart(t *testing.T) {
	objects := grantObjects(queuedNode{name: "a", notReady: true}, queuedNode{name: "b"})
	stale := nodeCacheClient(t, objects...).Build()
	live := nodeCacheClient(t, objects...).Build()
	r := nodeCacheReconciler(live, 1)
	_, err := r.Reconcile(t.Context(), nodeCachePass)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"b": "uid-c1"}, storedGrants(t, live))
	node := cacheNode("a", nil)
	require.NoError(t, stale.Get(t.Context(), client.ObjectKey{Name: "a"}, &node))
	node.Status.Conditions[0].Status = corev1.ConditionTrue
	require.NoError(t, stale.Update(t.Context(), &node))
	r = nodeCacheReconciler(stale, 1)
	r.NonCacheReadClient = live
	_, err = r.Reconcile(t.Context(), nodeCachePass)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"b": "uid-c1"}, storedGrants(t, live))
	require.Empty(t, storedGrants(t, stale))
}

func TestSnapshotNodeCacheReleaseConflictCannotFundGrant(t *testing.T) {
	for _, holder := range []string{"a", "z"} {
		t.Run(holder, func(t *testing.T) {
			once := true
			cl := nodeCacheClient(t, grantObjects(queuedNode{name: holder, source: "c1", statusAge: 6 * time.Minute}, queuedNode{name: "m"})...).WithInterceptorFuncs(interceptor.Funcs{
				Update: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
					if once && obj.GetName() == holder {
						once = false
						latest := &snapshotv1alpha1.SnapshotNodeCache{}
						if err := cl.Get(ctx, client.ObjectKeyFromObject(obj), latest); err != nil {
							return err
						}
						latest.Status.UpdatedAt = &metav1.Time{Time: nodeCacheNow}
						if err := cl.Status().Update(ctx, latest); err != nil {
							return err
						}
					}
					return cl.Update(ctx, obj, opts...)
				},
			}).Build()
			_, err := nodeCacheReconciler(cl, 1).Reconcile(t.Context(), nodeCachePass)
			require.True(t, apierrors.IsConflict(err), "got %v", err)
			require.Equal(t, map[string]string{holder: "uid-c1"}, storedGrants(t, cl))
		})
	}
}

func TestSnapshotNodeCacheLostGrantReplyIsCountedAfterRestart(t *testing.T) {
	lost := errors.New("grant reply timed out")
	once := true
	cl := nodeCacheClient(t, grantObjects(queuedNode{name: "a"}, queuedNode{name: "b"})...).WithInterceptorFuncs(interceptor.Funcs{
		Update: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if err := cl.Update(ctx, obj, opts...); err != nil {
				return err
			}
			if once {
				once = false
				return lost
			}
			return nil
		},
	}).Build()
	_, err := nodeCacheReconciler(cl, 1).Reconcile(t.Context(), nodeCachePass)
	require.ErrorIs(t, err, lost)
	require.Equal(t, map[string]string{"a": "uid-c1"}, storedGrants(t, cl))
	_, err = nodeCacheReconciler(cl, 1).Reconcile(t.Context(), nodeCachePass)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"a": "uid-c1"}, storedGrants(t, cl))
}

func TestSnapshotNodeCacheReleaseThenRestartGrantsNextNode(t *testing.T) {
	cl := nodeCacheClient(t, grantObjects(queuedNode{name: "a", source: "c1", states: map[string]snapshotv1alpha1.NodeCacheCopyState{"c1": snapshotv1alpha1.NodeCacheCopyReady, "c2": snapshotv1alpha1.NodeCacheCopyFailed}}, queuedNode{name: "b"})...).Build()
	result, err := nodeCacheReconciler(cl, 1).Reconcile(t.Context(), nodeCachePass)
	require.NoError(t, err)
	require.Equal(t, time.Minute, result.RequeueAfter)
	require.Empty(t, storedGrants(t, cl))
	_, err = nodeCacheReconciler(cl, 1).Reconcile(t.Context(), nodeCachePass)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"b": "uid-c1"}, storedGrants(t, cl))
}

func TestSnapshotNodeCacheDirectListFailureDoesNotWrite(t *testing.T) {
	objects := grantObjects(queuedNode{name: "a"})
	failed := errors.New("direct list failed")
	direct := nodeCacheClient(t).WithInterceptorFuncs(interceptor.Funcs{
		List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error { return failed },
	}).Build()
	writes := 0
	cached := nodeCacheClient(t, objects...).WithInterceptorFuncs(interceptor.Funcs{
		Create: func(context.Context, client.WithWatch, client.Object, ...client.CreateOption) error {
			writes++
			return nil
		},
		Update: func(context.Context, client.WithWatch, client.Object, ...client.UpdateOption) error {
			writes++
			return nil
		},
		Delete: func(context.Context, client.WithWatch, client.Object, ...client.DeleteOption) error {
			writes++
			return nil
		},
	}).Build()
	r := nodeCacheReconciler(cached, 1)
	r.NonCacheReadClient = direct
	_, err := r.Reconcile(t.Context(), nodeCachePass)
	require.ErrorIs(t, err, failed)
	require.Zero(t, writes)
}

func TestSnapshotNodeCacheCapacityCountsOriginalSources(t *testing.T) {
	for _, tc := range []struct {
		name  string
		limit int
		nodes []queuedNode
		want  map[string]string
	}{
		{"one free slot during release", 2, []queuedNode{{name: "a", source: "c1", statusAge: 6 * time.Minute}, {name: "b"}, {name: "c"}}, map[string]string{"b": "uid-c1"}},
		{"lower limit drains existing grants", 1, []queuedNode{{name: "a", source: "c1"}, {name: "b", source: "c2"}, {name: "c"}}, map[string]string{"a": "uid-c1", "b": "uid-c2"}},
		{"pending at five minutes keeps its source", 1, []queuedNode{{name: "a", source: "c1", statusAge: 5 * time.Minute, states: map[string]snapshotv1alpha1.NodeCacheCopyState{"c1": snapshotv1alpha1.NodeCacheCopyPending}}, {name: "b"}}, map[string]string{"a": "uid-c1"}},
		{"pending beyond five minutes releases its source", 1, []queuedNode{{name: "a", source: "c1", statusAge: 5*time.Minute + time.Second}, {name: "b"}}, map[string]string{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cl := nodeCacheClient(t, grantObjects(tc.nodes...)...).Build()
			result, err := nodeCacheReconciler(cl, tc.limit).Reconcile(t.Context(), nodeCachePass)
			require.NoError(t, err)
			require.Equal(t, tc.want, storedGrants(t, cl))
			require.Equal(t, time.Minute, result.RequeueAfter)
		})
	}
}

func TestSnapshotNodeCacheFailedDeleteRetainsGrant(t *testing.T) {
	objects := grantObjects(queuedNode{name: "a", source: "c1"}, queuedNode{name: "b"})
	// Select only B. A has no reported copies and would otherwise be deleted.
	objects[0].(*snapshotv1alpha1.SnapshotCachePolicy).Spec.NodeSelector = map[string]string{"pool": "b"}
	for _, obj := range objects {
		if obj.GetName() == "b" {
			obj.SetLabels(map[string]string{"pool": "b"})
		}
	}
	failed := errors.New("delete failed")
	cl := nodeCacheClient(t, objects...).WithInterceptorFuncs(interceptor.Funcs{
		Delete: func(context.Context, client.WithWatch, client.Object, ...client.DeleteOption) error { return failed },
	}).Build()
	_, err := nodeCacheReconciler(cl, 1).Reconcile(t.Context(), nodeCachePass)
	require.ErrorIs(t, err, failed)
	require.Equal(t, map[string]string{"a": "uid-c1"}, storedGrants(t, cl))
}

func TestSnapshotNodeCacheTerminatingGrantCountsAndPreventsRecreation(t *testing.T) {
	objects := grantObjects(queuedNode{name: "a", source: "c1"}, queuedNode{name: "b"})
	for _, obj := range objects {
		if cache, ok := obj.(*snapshotv1alpha1.SnapshotNodeCache); ok && cache.Name == "a" {
			now := metav1.NewTime(nodeCacheNow)
			cache.DeletionTimestamp = &now
			cache.Finalizers = []string{"example.com/held"}
		}
	}
	cl := nodeCacheClient(t, objects...).Build()
	result, err := nodeCacheReconciler(cl, 1).Reconcile(t.Context(), nodeCachePass)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"a": "uid-c1"}, storedGrants(t, cl))
	require.Equal(t, time.Minute, result.RequeueAfter)
}

func TestSnapshotNodeCacheFailureOfOneNodeDoesNotBlockTheOthers(t *testing.T) {
	for _, operation := range []string{"update", "create", "delete"} {
		t.Run(operation, func(t *testing.T) {
			var objects []client.Object
			for _, obj := range grantObjects(queuedNode{name: "n1"}, queuedNode{name: "n2"}) {
				if cache, ok := obj.(*snapshotv1alpha1.SnapshotNodeCache); ok {
					if operation == "create" {
						continue
					}
					// Both nodes need the second selected copy added to their spec.
					cache.Spec.Snapshots = cache.Spec.Snapshots[:1]
					if operation == "delete" && cache.Name == "n1" {
						cache.Spec.Snapshots[0].Source = &snapshotv1alpha1.NodeCacheSource{From: snapshotv1alpha1.NodeCacheSourceFromStore}
					}
				}
				if _, ok := obj.(*corev1.Node); ok && operation == "delete" && obj.GetName() == "n1" {
					continue
				}
				objects = append(objects, obj)
			}
			failed := errors.New("injected write failure")
			cl := nodeCacheClient(t, objects...).WithInterceptorFuncs(interceptor.Funcs{
				Update: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
					if operation == "update" && obj.GetName() == "n1" {
						return failed
					}
					return cl.Update(ctx, obj, opts...)
				},
				Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
					if operation == "create" && obj.GetName() == "n1" {
						return failed
					}
					return cl.Create(ctx, obj, opts...)
				},
				Delete: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
					if operation == "delete" && obj.GetName() == "n1" {
						return failed
					}
					return cl.Delete(ctx, obj, opts...)
				},
			}).Build()
			result, err := nodeCacheReconciler(cl, 1).Reconcile(t.Context(), nodeCachePass)
			require.ErrorIs(t, err, failed)
			require.ErrorContains(t, err, operation+" SnapshotNodeCache n1")
			require.Zero(t, result, "errors must use controller-runtime backoff rather than an explicit requeue")
			second, err := getNodeCache(t, cl, "n2")
			require.NoError(t, err)
			require.Equal(t, []snapshotv1alpha1.NodeCacheSnapshot{cacheEntry("team-a", "first", "c1", "p"), cacheEntry("team-a", "second", "c2", "p")}, second.Spec.Snapshots)
			if operation == "update" {
				require.LessOrEqual(t, len(storedGrants(t, cl)), 1, "one free slot must not fund multiple grants after a failed update")
			}
			if operation == "delete" {
				require.Equal(t, map[string]string{"n1": "uid-c1"}, storedGrants(t, cl), "a failed delete must keep consuming its slot")
			}
		})
	}
}
