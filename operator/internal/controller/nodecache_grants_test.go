// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation/field"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/priorityqueue"
	"sigs.k8s.io/controller-runtime/pkg/event"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// selectAndDispatch drives both requests for tests without a running worker.
func selectAndDispatch(ctx context.Context, r *SnapshotNodeCacheReconciler) (ctrl.Result, error) {
	result, err := r.Reconcile(ctx, nodeCachePass)
	if err != nil {
		return result, err
	}
	return r.Reconcile(ctx, nodeCacheDispatch)
}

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
		if cache.Spec.Source != nil {
			grants[cache.Name] = cache.Spec.Source.ContentUID
		}
	}
	return grants
}

func TestNodeCacheHeartbeatRacingGrantRetriesWithoutAnotherEvent(t *testing.T) {
	cl := nodeCacheClient(t, grantObjects(queuedNode{name: "a", statusAge: 299 * time.Second})...).Build()
	r, q := nodeCacheWorker(t, cl, 1)
	now := nodeCacheNow
	r.Now = func() time.Time { return now }
	injected := false
	r.NonCacheReadClient = interceptor.NewClient(cl, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			err := c.Get(ctx, key, obj, opts...)
			if err == nil && !injected {
				injected = true
				old := obj.(*snapshotv1alpha1.SnapshotNodeCache)
				fresh := old.DeepCopy()
				fresh.Status.UpdatedAt = &metav1.Time{Time: now}
				require.NoError(t, c.Status().Update(ctx, fresh))
				r.nodeCacheEvents().Update(ctx, event.UpdateEvent{ObjectOld: old, ObjectNew: fresh}, q)
				now = now.Add(2 * time.Second)
			}
			return err
		},
	})
	q.Add(nodeCacheRequest(nodeCacheSchedulingWork, "a"))
	require.NoError(t, runNextSelection(t, r, q))
	require.True(t, apierrors.IsConflict(runNextSelection(t, r, q)))
	require.Zero(t, q.Len())
	now = now.Add(time.Second)
	q.Add(nodeCacheRequest(nodeCacheSchedulingWork, "a"))
	drainNodeCacheWork(t, r, q)
	require.Equal(t, map[string]string{"a": "uid-c1"}, storedGrants(t, cl))
}

func TestSnapshotNodeCacheCountsLiveGrantsAfterStaleReadAndRestart(t *testing.T) {
	objects := grantObjects(queuedNode{name: "a", notReady: true}, queuedNode{name: "b"})
	stale := nodeCacheClient(t, objects...).Build()
	live := nodeCacheClient(t, objects...).Build()
	r := nodeCacheReconciler(live, 1)
	_, err := selectAndDispatch(t.Context(), r)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"b": "uid-c1"}, storedGrants(t, live))
	node := cacheNode("a", nil)
	require.NoError(t, stale.Get(t.Context(), client.ObjectKey{Name: "a"}, &node))
	node.Status.Conditions[0].Status = corev1.ConditionTrue
	require.NoError(t, stale.Status().Update(t.Context(), &node))
	require.NoError(t, stale.Get(t.Context(), client.ObjectKey{Name: "a"}, &node))
	require.True(t, nodeIsReady(&node), "the cached Node must actually be eligible")
	r = nodeCacheReconciler(stale, 1)
	r.NonCacheReadClient = live
	_, err = selectAndDispatch(t.Context(), r)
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
			_, err := selectAndDispatch(t.Context(), nodeCacheReconciler(cl, 1))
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
	_, err := selectAndDispatch(t.Context(), nodeCacheReconciler(cl, 1))
	require.ErrorIs(t, err, lost)
	require.Equal(t, map[string]string{"a": "uid-c1"}, storedGrants(t, cl))
	_, err = selectAndDispatch(t.Context(), nodeCacheReconciler(cl, 1))
	require.NoError(t, err)
	require.Equal(t, map[string]string{"a": "uid-c1"}, storedGrants(t, cl))
}

func TestSnapshotNodeCacheReleaseThenRestartGrantsNextNode(t *testing.T) {
	for _, tc := range []struct {
		name   string
		holder queuedNode
	}{
		{"completed", queuedNode{name: "a", source: "c1", states: map[string]snapshotv1alpha1.NodeCacheCopyState{"c1": snapshotv1alpha1.NodeCacheCopyReady, "c2": snapshotv1alpha1.NodeCacheCopyFailed}}},
		{"completed while NotReady", queuedNode{name: "a", source: "c1", notReady: true, states: map[string]snapshotv1alpha1.NodeCacheCopyState{"c1": snapshotv1alpha1.NodeCacheCopyReady}}},
		{"stale while NotReady", queuedNode{name: "a", source: "c1", notReady: true, statusAge: 6 * time.Minute}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cl := nodeCacheClient(t, grantObjects(tc.holder, queuedNode{name: "b"})...).Build()
			result, err := selectAndDispatch(t.Context(), nodeCacheReconciler(cl, 1))
			require.NoError(t, err)
			require.Zero(t, result.RequeueAfter, "only dispatch schedules the holder timer")
			require.Equal(t, map[string]string{"b": "uid-c1"}, storedGrants(t, cl))
			_, err = selectAndDispatch(t.Context(), nodeCacheReconciler(cl, 1))
			require.NoError(t, err)
			require.Equal(t, map[string]string{"b": "uid-c1"}, storedGrants(t, cl))
		})
	}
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
	_, err := selectAndDispatch(t.Context(), r)
	require.ErrorIs(t, err, failed)
	require.Zero(t, writes)
}

func TestSnapshotNodeCacheCapacityCountsConfirmedReleases(t *testing.T) {
	for _, tc := range []struct {
		name  string
		limit int
		nodes []queuedNode
		want  map[string]string
	}{
		{"two free slots after release", 2, []queuedNode{{name: "a", source: "c1", statusAge: 6 * time.Minute}, {name: "b"}, {name: "c"}}, map[string]string{"b": "uid-c1", "c": "uid-c1"}},
		{"lower limit drains existing grants", 1, []queuedNode{{name: "a", source: "c1"}, {name: "b", source: "c2"}, {name: "c"}}, map[string]string{"a": "uid-c1", "b": "uid-c2"}},
		{"pending at five minutes keeps its source", 1, []queuedNode{{name: "a", source: "c1", statusAge: 5 * time.Minute, states: map[string]snapshotv1alpha1.NodeCacheCopyState{"c1": snapshotv1alpha1.NodeCacheCopyPending}}, {name: "b"}}, map[string]string{"a": "uid-c1"}},
		{"pending beyond five minutes releases its source", 1, []queuedNode{{name: "a", source: "c1", statusAge: 5*time.Minute + time.Second}, {name: "b"}}, map[string]string{"b": "uid-c1"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cl := nodeCacheClient(t, grantObjects(tc.nodes...)...).Build()
			result, err := selectAndDispatch(t.Context(), nodeCacheReconciler(cl, tc.limit))
			require.NoError(t, err)
			require.Equal(t, tc.want, storedGrants(t, cl))
			require.Zero(t, result.RequeueAfter, "only dispatch schedules the holder timer")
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
	_, err := selectAndDispatch(t.Context(), nodeCacheReconciler(cl, 1))
	require.ErrorIs(t, err, failed)
	require.Equal(t, map[string]string{"a": "uid-c1"}, storedGrants(t, cl))
}

func TestNodeCacheDeleteChecksForAReplacementGrant(t *testing.T) {
	ctx := t.Context()
	// Only the cache remains for A. The worker tries to remove it before granting B.
	old := queuedNode{name: "a"}.objects()[1].(*snapshotv1alpha1.SnapshotNodeCache)
	old.UID = "old"
	backing := nodeCacheClient(t, append(grantObjects(queuedNode{name: "b"}), old)...).Build()
	cl := interceptor.NewClient(backing, interceptor.Funcs{Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
		preconditions := (&client.DeleteOptions{}).ApplyOptions(opts).Preconditions
		require.NotNil(t, preconditions)
		require.Equal(t, obj.GetUID(), *preconditions.UID)
		require.Equal(t, obj.GetResourceVersion(), *preconditions.ResourceVersion)
		if err := c.Delete(ctx, obj, opts...); err != nil {
			return err
		}
		replacement := queuedNode{name: "a", source: "c1"}.objects()[1].(*snapshotv1alpha1.SnapshotNodeCache)
		replacement.UID = "new"
		return c.Create(ctx, replacement)
	}})
	r := nodeCacheReconciler(cl, 1)
	_, err := selectAndDispatch(ctx, r)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"a": "uid-c1"}, storedGrants(t, backing))
}

func TestSnapshotNodeCacheTerminatingGrantCountsAndPreventsRecreation(t *testing.T) {
	objects := grantObjects(queuedNode{name: "a", source: "c1", statusAge: 6 * time.Minute}, queuedNode{name: "b"})
	for _, obj := range objects {
		if cache, ok := obj.(*snapshotv1alpha1.SnapshotNodeCache); ok && cache.Name == "a" {
			now := metav1.NewTime(nodeCacheNow)
			cache.DeletionTimestamp = &now
			cache.Finalizers = []string{"example.com/held"}
		}
	}
	cl := nodeCacheClient(t, objects...).Build()
	result, err := selectAndDispatch(t.Context(), nodeCacheReconciler(cl, 1))
	require.NoError(t, err)
	require.Equal(t, map[string]string{"a": "uid-c1"}, storedGrants(t, cl))
	require.Zero(t, result.RequeueAfter, "only dispatch schedules the holder timer")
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
						cache.Spec.Source = &snapshotv1alpha1.NodeCacheSource{GrantUID: "4d9d7399-6eb9-476b-8eaf-39f03f269a15", ContentUID: cache.Spec.Snapshots[0].ContentUID, From: snapshotv1alpha1.NodeCacheSourceFromStore}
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
			r := nodeCacheReconciler(cl, 1)
			result, err := r.Reconcile(t.Context(), nodeCachePass)
			_, dispatchErr := r.Reconcile(t.Context(), nodeCacheDispatch)
			require.NoError(t, dispatchErr)
			require.ErrorIs(t, err, failed)
			require.ErrorContains(t, err, operation+" SnapshotNodeCache n1")
			require.Zero(t, result, "errors must use controller-runtime backoff rather than an explicit requeue")
			second, err := getNodeCache(t, cl, "n2")
			require.NoError(t, err)
			want := []snapshotv1alpha1.NodeCacheSnapshot{cacheEntry("team-a", "first", "c1", "p"), cacheEntry("team-a", "second", "c2", "p")}
			if operation == "update" {
				require.NotNil(t, second.Spec.Source)
				require.Equal(t, "uid-c1", second.Spec.Source.ContentUID)
			}
			require.Equal(t, want, second.Spec.Snapshots)
			if operation == "update" {
				require.LessOrEqual(t, len(storedGrants(t, cl)), 1, "one free slot must not fund multiple grants after a failed update")
			}
			if operation == "delete" {
				require.Equal(t, map[string]string{"n1": "uid-c1"}, storedGrants(t, cl), "a failed delete must keep consuming its slot")
			}
		})
	}
}

func TestSnapshotNodeCacheRejectedGrantAllowsProgress(t *testing.T) {
	resource := schema.GroupResource{Group: "nvidia.com", Resource: "snapshotnodecaches"}
	for name, rejected := range map[string]error{
		"bad request": apierrors.NewBadRequest("grant refused"),
		"bare 400":    &apierrors.StatusError{ErrStatus: metav1.Status{Code: 400}},
		"forbidden":   apierrors.NewForbidden(resource, "a", errors.New("grant refused")),
		"not found":   apierrors.NewNotFound(resource, "a"),
		"conflict":    apierrors.NewConflict(resource, "a", errors.New("status changed")),
		"invalid":     apierrors.NewInvalid(schema.GroupKind{Group: "nvidia.com", Kind: "SnapshotNodeCache"}, "a", field.ErrorList{field.Forbidden(field.NewPath("spec"), "grant refused")}),
	} {
		for _, limit := range []int{1, 2} {
			t.Run(fmt.Sprintf("%s/limit-%d", name, limit), func(t *testing.T) {
				cl := nodeCacheClient(t, grantObjects(queuedNode{name: "d"}, queuedNode{name: "b"}, queuedNode{name: "a"}, queuedNode{name: "c"})...).WithInterceptorFuncs(interceptor.Funcs{Update: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
					if cache, ok := obj.(*snapshotv1alpha1.SnapshotNodeCache); ok && cache.Name == "a" && cache.Spec.Source != nil {
						return rejected
					}
					return cl.Update(ctx, obj, opts...)
				}}).Build()
				want := map[string]string{"b": "uid-c1"}
				if limit == 2 {
					want["c"] = "uid-c1"
				}
				for pass := 0; pass < 5; pass++ {
					result, err := selectAndDispatch(t.Context(), nodeCacheReconciler(cl, limit))
					if pass == 0 {
						require.ErrorIs(t, err, rejected)
						require.ErrorContains(t, err, "update SnapshotNodeCache a")
						require.Zero(t, result)
					} else {
						require.NoError(t, err)
					}
					require.Equal(t, want, storedGrants(t, cl))
				}
			})
		}
	}
}

func TestSnapshotNodeCacheUncertainGrantStopsThisPass(t *testing.T) {
	for _, tc := range []struct {
		name    string
		failure error
		persist bool
	}{
		{"success", nil, true}, {"lost committed reply", apierrors.NewTimeoutError("reply lost", 1), true},
		{"timeout without write", apierrors.NewTimeoutError("no reply", 1), false}, {"unknown without write", errors.New("unknown transport result"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			objects := grantObjects(queuedNode{name: "a"}, queuedNode{name: "b"})
			for _, obj := range objects {
				if cache, ok := obj.(*snapshotv1alpha1.SnapshotNodeCache); ok && cache.Name == "b" {
					cache.Spec.Snapshots = cache.Spec.Snapshots[:1]
				}
			}
			cl := nodeCacheClient(t, objects...).WithInterceptorFuncs(interceptor.Funcs{Update: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				if obj.GetName() == "a" {
					if tc.persist {
						if err := cl.Update(ctx, obj, opts...); err != nil {
							return err
						}
					}
					return tc.failure
				}
				return cl.Update(ctx, obj, opts...)
			}}).Build()
			result, err := selectAndDispatch(t.Context(), nodeCacheReconciler(cl, 1))
			if tc.failure != nil {
				require.ErrorIs(t, err, tc.failure)
				require.Zero(t, result)
			} else {
				require.NoError(t, err)
			}
			want := map[string]string{}
			if tc.persist {
				want["a"] = "uid-c1"
			}
			require.Equal(t, want, storedGrants(t, cl))
			b, err := getNodeCache(t, cl, "b")
			require.NoError(t, err)
			require.Len(t, b.Spec.Snapshots, 2, "unrelated selection updates must continue")
			if tc.persist {
				_, err = selectAndDispatch(t.Context(), nodeCacheReconciler(cl, 1))
				require.NoError(t, err)
				require.Equal(t, want, storedGrants(t, cl))
			}
		})
	}
}

func occupiedCacheRows(count int) []snapshotv1alpha1.NodeCacheSnapshotStatus {
	rows := make([]snapshotv1alpha1.NodeCacheSnapshotStatus, count)
	for i := range rows {
		uid := fmt.Sprintf("removed-%03d", i)
		rows[i] = snapshotv1alpha1.NodeCacheSnapshotStatus{ContentUID: uid, ArtifactUID: uid, Namespace: "team-a", Name: uid, State: snapshotv1alpha1.NodeCacheCopyReady, Size: resource.NewQuantity(1, resource.BinarySI)}
	}
	return rows
}

func TestSnapshotNodeCacheFullStatusDoesNotHoldTheQueue(t *testing.T) {
	objects := grantObjects(queuedNode{name: "a"}, queuedNode{name: "b"})
	for _, obj := range objects {
		if cache, ok := obj.(*snapshotv1alpha1.SnapshotNodeCache); ok && cache.Name == "a" {
			cache.Status.Snapshots = occupiedCacheRows(snapshotv1alpha1.NodeCacheMaxSnapshots)
			cache.Status.Snapshots[0].State = snapshotv1alpha1.NodeCacheCopyRemoving
		}
	}
	cl := nodeCacheClient(t, objects...).Build()
	r := nodeCacheReconciler(cl, 1)
	now := nodeCacheNow
	r.Now = func() time.Time { return now }
	for minute := range 8 {
		now = nodeCacheNow.Add(time.Duration(minute) * time.Minute)
		for _, name := range []string{"a", "b"} {
			cache, err := getNodeCache(t, cl, name)
			require.NoError(t, err)
			cache.Status.UpdatedAt = &metav1.Time{Time: now}
			require.NoError(t, cl.Status().Update(t.Context(), cache))
		}
		_, err := selectAndDispatch(t.Context(), r)
		require.NoError(t, err)
		require.Equal(t, map[string]string{"b": "uid-c1"}, storedGrants(t, cl))
	}
	b, err := getNodeCache(t, cl, "b")
	require.NoError(t, err)
	b.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{{ContentUID: "uid-c1", ArtifactUID: "uid-c1", State: snapshotv1alpha1.NodeCacheCopyReady, Size: resource.NewQuantity(1, resource.BinarySI)}, {ContentUID: "uid-c2", State: snapshotv1alpha1.NodeCacheCopyFailed}}
	require.NoError(t, cl.Status().Update(t.Context(), b))
	_, err = selectAndDispatch(t.Context(), r)
	require.NoError(t, err)
	require.Empty(t, storedGrants(t, cl), "a new row needs space")
	a, err := getNodeCache(t, cl, "a")
	require.NoError(t, err)
	a.Status.Snapshots = a.Status.Snapshots[1:]
	require.NoError(t, cl.Status().Update(t.Context(), a))
	_, err = selectAndDispatch(t.Context(), r)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"a": "uid-c1"}, storedGrants(t, cl))
}

func TestSnapshotNodeCacheStatusCapacityPreservesPending(t *testing.T) {
	for _, tc := range []struct {
		name                       string
		rows                       int
		pending, existing, release bool
		want                       map[string]string
	}{
		{name: "one free row", rows: snapshotv1alpha1.NodeCacheMaxSnapshots - 1, want: map[string]string{"a": "uid-c1"}},
		{name: "full but later Pending", rows: snapshotv1alpha1.NodeCacheMaxSnapshots, pending: true, want: map[string]string{"a": "uid-c2"}},
		{name: "full retains Pending grant", rows: snapshotv1alpha1.NodeCacheMaxSnapshots, pending: true, existing: true, want: map[string]string{"a": "uid-c2"}},
		{name: "full releases unusable grant", rows: snapshotv1alpha1.NodeCacheMaxSnapshots, existing: true, release: true, want: map[string]string{"b": "uid-c1"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := queuedNode{name: "a"}
			if tc.existing {
				a.source = "c1"
				if tc.pending {
					a.source = "c2"
				}
			}
			objects := grantObjects(a, queuedNode{name: "b"})
			for _, obj := range objects {
				if cache, ok := obj.(*snapshotv1alpha1.SnapshotNodeCache); ok && cache.Name == "a" {
					cache.Status.Snapshots = occupiedCacheRows(tc.rows)
					if tc.pending {
						cache.Status.Snapshots[0] = snapshotv1alpha1.NodeCacheSnapshotStatus{ContentUID: "uid-c2", State: snapshotv1alpha1.NodeCacheCopyPending, Attempts: 1, LastFailureTime: &metav1.Time{Time: nodeCacheNow.Add(-time.Minute)}}
					}
				}
			}
			cl := nodeCacheClient(t, objects...).Build()
			r := nodeCacheReconciler(cl, 1)
			_, err := selectAndDispatch(t.Context(), r)
			require.NoError(t, err)
			require.Equal(t, tc.want, storedGrants(t, cl))
			if tc.release {
				_, err = selectAndDispatch(t.Context(), r)
				require.NoError(t, err)
				require.Equal(t, map[string]string{"b": "uid-c1"}, storedGrants(t, cl))
			}
		})
	}
}

func TestSnapshotNodeCacheWithdrawalPrecedesReplacement(t *testing.T) {
	objects := grantObjects(queuedNode{name: "a", source: "c1", states: map[string]snapshotv1alpha1.NodeCacheCopyState{"c1": snapshotv1alpha1.NodeCacheCopyPending}})
	objects[0].(*snapshotv1alpha1.SnapshotCachePolicy).Spec.Snapshots = []snapshotv1alpha1.CachePolicySnapshot{{Namespace: "team-a", Name: "second"}}
	cl := nodeCacheClient(t, objects...).Build()
	r := nodeCacheReconciler(cl, 2)
	_, err := r.Reconcile(t.Context(), nodeCachePass)
	require.NoError(t, err)
	require.Empty(t, storedGrants(t, cl))
	stored, err := getNodeCache(t, cl, "a")
	require.NoError(t, err)
	require.Equal(t, []snapshotv1alpha1.NodeCacheSnapshot{cacheEntry("team-a", "second", "c2", "p")}, stored.Spec.Snapshots)
	require.Equal(t, []snapshotv1alpha1.NodeCacheSnapshotStatus{{ContentUID: "uid-c1", State: snapshotv1alpha1.NodeCacheCopyPending}}, stored.Status.Snapshots)
	_, err = r.Reconcile(t.Context(), nodeCacheDispatch)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"a": "uid-c2"}, storedGrants(t, cl))
}

func TestSnapshotNodeCacheNoPoliciesCleansUpLiveObjects(t *testing.T) {
	objects := queuedNode{name: "a", source: "c1", states: map[string]snapshotv1alpha1.NodeCacheCopyState{"c1": snapshotv1alpha1.NodeCacheCopyPending}}.objects()
	cache := objects[1].(*snapshotv1alpha1.SnapshotNodeCache)
	cache.UID = "live-cache"
	liveLists := 0
	live := nodeCacheClient(t, objects...).WithInterceptorFuncs(interceptor.Funcs{
		List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if (&client.ListOptions{}).ApplyOptions(opts).FieldSelector != nil {
				liveLists++
			}
			return cl.List(ctx, list, opts...)
		},
	}).Build()
	updates, deletes := 0, 0
	cached := interceptor.NewClient(live, interceptor.Funcs{
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			updates++
			return c.Update(ctx, obj, opts...)
		},
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			deletes++
			return c.Delete(ctx, obj, opts...)
		},
	})
	before, err := getNodeCache(t, live, "a")
	require.NoError(t, err)
	r := nodeCacheReconciler(cached, 2)
	r.NonCacheReadClient = live
	_, err = selectAndDispatch(t.Context(), r)
	require.NoError(t, err)
	require.Equal(t, 1, liveLists)
	require.Equal(t, 1, updates)
	require.Zero(t, deletes)
	stored, err := getNodeCache(t, live, "a")
	require.NoError(t, err)
	require.Empty(t, stored.Spec.Snapshots)
	require.Equal(t, before.Status, stored.Status)
	require.Equal(t, cache.UID, stored.UID)

	stored.Status.Snapshots = nil
	require.NoError(t, live.Status().Update(t.Context(), stored))
	liveLists = 0
	_, err = r.Reconcile(t.Context(), nodeCacheRequest(nodeCacheNodeWork, "a"))
	require.NoError(t, err)
	require.Zero(t, liveLists)
	require.Equal(t, 1, updates)
	require.Equal(t, 1, deletes)
	_, err = getNodeCache(t, live, "a")
	require.True(t, apierrors.IsNotFound(err))
}

func TestSnapshotNodeCacheTimestampsEachGrantAfterSlowWrite(t *testing.T) {
	for _, tc := range []struct {
		name  string
		delay time.Duration
		want  map[string]string
	}{
		{"at five minutes", 10 * time.Second, map[string]string{"a": "uid-c1", "b": "uid-c1"}},
		{"after five minutes", 20 * time.Second, map[string]string{"a": "uid-c1", "b": "uid-c1"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := nodeCacheNow
			advanced := false
			cl := nodeCacheClient(t, grantObjects(queuedNode{name: "a"}, queuedNode{name: "b", statusAge: 4*time.Minute + 50*time.Second})...).WithInterceptorFuncs(interceptor.Funcs{
				Update: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
					if err := cl.Update(ctx, obj, opts...); err != nil {
						return err
					}
					if obj.GetName() == "a" && !advanced {
						now = now.Add(tc.delay)
						advanced = true
					}
					return nil
				},
			}).Build()
			r := nodeCacheReconciler(cl, 2)
			r.Now = func() time.Time { return now }
			_, err := selectAndDispatch(t.Context(), r)
			require.NoError(t, err)
			require.True(t, advanced, "A's successful update must advance the clock")
			for name, expected := range map[string]time.Time{"a": nodeCacheNow, "b": now} {
				cache, err := getNodeCache(t, cl, name)
				require.NoError(t, err)
				require.NotNil(t, cache.Spec.Source)
				require.NotNil(t, cache.Spec.Source.GrantedAt)
				require.True(t, cache.Spec.Source.GrantedAt.Time.Equal(expected))
			}
			require.Equal(t, tc.want, storedGrants(t, cl))
		})
	}
}

func TestSnapshotNodeCacheFillingGrantStaysUntilCompletion(t *testing.T) {
	for _, completed := range []snapshotv1alpha1.NodeCacheCopyState{snapshotv1alpha1.NodeCacheCopyReady, snapshotv1alpha1.NodeCacheCopyFailed} {
		t.Run(string(completed), func(t *testing.T) {
			cl := nodeCacheClient(t, grantObjects(queuedNode{name: "a", states: map[string]snapshotv1alpha1.NodeCacheCopyState{"c2": snapshotv1alpha1.NodeCacheCopyFailed}}, queuedNode{name: "b"})...).Build()
			r := nodeCacheReconciler(cl, 1)
			_, err := selectAndDispatch(t.Context(), r)
			require.NoError(t, err)
			require.Equal(t, map[string]string{"a": "uid-c1"}, storedGrants(t, cl))
			cache, err := getNodeCache(t, cl, "a")
			require.NoError(t, err)
			cache.Status.Snapshots = append(cache.Status.Snapshots, snapshotv1alpha1.NodeCacheSnapshotStatus{ContentUID: "uid-c1", State: snapshotv1alpha1.NodeCacheCopyFilling})
			require.NoError(t, cl.Status().Update(t.Context(), cache))
			for range 2 {
				_, err = selectAndDispatch(t.Context(), r)
				require.NoError(t, err)
				require.Equal(t, map[string]string{"a": "uid-c1"}, storedGrants(t, cl), "Filling retains the only global slot, including after restart")
				r = nodeCacheReconciler(cl, 1)
			}
			cache, err = getNodeCache(t, cl, "a")
			require.NoError(t, err)
			cache.Status.Snapshots[1].State = completed
			require.NoError(t, cl.Status().Update(t.Context(), cache))
			_, err = selectAndDispatch(t.Context(), r)
			require.NoError(t, err)
			require.Equal(t, map[string]string{"b": "uid-c1"}, storedGrants(t, cl))
		})
	}
}

func TestSnapshotNodeCacheWithdrawnFillingReleasesSourceButWaitsForAgent(t *testing.T) {
	cl := nodeCacheClient(t, grantObjects(queuedNode{name: "a", source: "c1", states: map[string]snapshotv1alpha1.NodeCacheCopyState{"c1": snapshotv1alpha1.NodeCacheCopyFilling}})...).Build()
	policy := &snapshotv1alpha1.SnapshotCachePolicy{}
	require.NoError(t, cl.Get(t.Context(), client.ObjectKey{Name: "p"}, policy))
	policy.Spec.Snapshots[0].Name = "second"
	require.NoError(t, cl.Update(t.Context(), policy))
	for range 2 {
		_, err := selectAndDispatch(t.Context(), nodeCacheReconciler(cl, 2))
		require.NoError(t, err)
		require.Empty(t, storedGrants(t, cl), "withdrawal releases Filling, but its status blocks another fill after restart")
	}
	cache, err := getNodeCache(t, cl, "a")
	require.NoError(t, err)
	require.Len(t, cache.Spec.Snapshots, 1)
	require.Equal(t, "uid-c2", cache.Spec.Snapshots[0].ContentUID)
	cache.Status.Snapshots = nil
	require.NoError(t, cl.Status().Update(t.Context(), cache))
	_, err = selectAndDispatch(t.Context(), nodeCacheReconciler(cl, 2))
	require.NoError(t, err)
	require.Equal(t, map[string]string{"a": "uid-c2"}, storedGrants(t, cl))
}

func TestSnapshotNodeCacheCancelledGrantReturnsEarlierFailures(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	backing := nodeCacheClient(t, grantObjects(queuedNode{name: "a"}, queuedNode{name: "b"}, queuedNode{name: "c"})...).Build()
	rejected := apierrors.NewForbidden(schema.GroupResource{Group: "nvidia.com", Resource: "snapshotnodecaches"}, "a", errors.New("grant rejected"))
	var current string
	var reads, writes []string
	cl := interceptor.NewClient(backing, interceptor.Funcs{
		Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			err := cl.Get(ctx, key, obj, opts...)
			switch obj.(type) {
			case *corev1.Node:
				current = key.Name
				reads = append(reads, key.Name)
				if current == "b" {
					cancel()
				}
			}
			return err
		},
		Update: func(context.Context, client.WithWatch, client.Object, ...client.UpdateOption) error {
			writes = append(writes, current)
			return rejected
		},
	})
	_, err := selectAndDispatch(ctx, nodeCacheReconciler(cl, 1))
	require.ErrorIs(t, err, rejected)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, []string{"a", "b"}, reads, "cancellation stops before the next node")
	require.Equal(t, []string{"a"}, writes)
	require.Empty(t, storedGrants(t, backing))
}

func TestNodeCacheConflictLeavesRoomForTheNextCandidate(t *testing.T) {
	ctx := t.Context()
	cl := nodeCacheClient(t, grantObjects(queuedNode{name: "a"}, queuedNode{name: "b"})...).Build()
	conflict := apierrors.NewConflict(schema.GroupResource{Resource: "snapshotnodecaches"}, "a", errors.New("agent updated status"))
	writer := interceptor.NewClient(cl, interceptor.Funcs{Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
		if obj.GetName() == "a" {
			// Simulate a status update racing the grant.
			latest, err := getNodeCache(t, c, "a")
			require.NoError(t, err)
			latest.Status.UpdatedAt = &metav1.Time{Time: nodeCacheNow.Add(-time.Second)}
			require.NoError(t, c.Status().Update(ctx, latest))
			return conflict
		}
		return c.Update(ctx, obj, opts...)
	}})
	r := nodeCacheReconciler(writer, 1)
	_, err := selectAndDispatch(ctx, r)
	require.ErrorIs(t, err, conflict)
	require.Equal(t, map[string]string{"b": "uid-c1"}, storedGrants(t, cl))
}

func TestNodeCacheDispatchRechecksNodeAndCache(t *testing.T) {
	for _, change := range []string{"node unready", "cache terminating"} {
		t.Run(change, func(t *testing.T) {
			ctx := t.Context()
			cl := nodeCacheClient(t, grantObjects(queuedNode{name: "a"})...).Build()
			r := nodeCacheReconciler(cl, 1)
			_, err := r.Reconcile(ctx, nodeCachePass)
			require.NoError(t, err)
			switch change {
			case "node unready":
				var node corev1.Node
				require.NoError(t, cl.Get(ctx, client.ObjectKey{Name: "a"}, &node))
				node.Status.Conditions[0].Status = corev1.ConditionFalse
				require.NoError(t, cl.Status().Update(ctx, &node))
			case "cache terminating":
				a, err := getNodeCache(t, cl, "a")
				require.NoError(t, err)
				a.Finalizers = []string{"example.com/hold"}
				require.NoError(t, cl.Update(ctx, a))
				require.NoError(t, cl.Delete(ctx, a))
			}
			_, err = r.Reconcile(ctx, nodeCacheDispatch)
			require.NoError(t, err)
			require.Empty(t, storedGrants(t, cl))
		})
	}
}

// Dispatch trusts the stored selection. Selection withdraws a grant for a copy it removes.
func TestNodeCacheSelectionWithdrawsGrantForDeselectedCopy(t *testing.T) {
	for _, change := range []string{"policy removed", "content replaced"} {
		t.Run(change, func(t *testing.T) {
			ctx := t.Context()
			cl := nodeCacheClient(t, grantObjects(queuedNode{name: "a"})...).Build()
			r := nodeCacheReconciler(cl, 1)
			_, err := r.Reconcile(ctx, nodeCachePass)
			require.NoError(t, err)
			switch change {
			case "policy removed":
				require.NoError(t, cl.Delete(ctx, &snapshotv1alpha1.SnapshotCachePolicy{ObjectMeta: metav1.ObjectMeta{Name: "p"}}))
			case "content replaced":
				c := readyContent("c1")
				require.NoError(t, cl.Delete(ctx, &c))
				c.UID = "replacement"
				require.NoError(t, cl.Create(ctx, &c))
			}
			_, err = r.Reconcile(ctx, nodeCacheDispatch)
			require.NoError(t, err)
			require.Equal(t, map[string]string{"a": "uid-c1"}, storedGrants(t, cl))
			_, err = r.Reconcile(ctx, nodeCacheRequest(nodeCacheNodeWork, "a"))
			require.NoError(t, err)
			require.NotContains(t, storedGrants(t, cl), "a")
		})
	}
}

func TestNodeCacheGrantSurvivesRestartAndExpiresOnce(t *testing.T) {
	for _, age := range []time.Duration{-1, time.Hour} {
		t.Run(age.String(), func(t *testing.T) {
			ctx := t.Context()
			cl := nodeCacheClient(t, grantObjects(queuedNode{name: "a", statusAge: age}, queuedNode{name: "b", statusAge: -1})...).Build()
			r := nodeCacheReconciler(cl, 1)
			_, err := selectAndDispatch(ctx, r)
			require.NoError(t, err)
			first, err := getNodeCache(t, cl, "a")
			require.NoError(t, err)
			require.NotNil(t, first.Spec.Source)
			require.NotNil(t, first.Spec.Source.GrantedAt)
			require.True(t, first.Spec.Source.GrantedAt.Time.Equal(nodeCacheNow))
			r = nodeCacheReconciler(cl, 1)
			now := nodeCacheNow.Add(4 * time.Minute)
			r.Now = func() time.Time { return now }
			for range 2 {
				_, err = selectAndDispatch(ctx, r)
				require.NoError(t, err)
				unchanged, err := getNodeCache(t, cl, "a")
				require.NoError(t, err)
				require.Equal(t, first.ResourceVersion, unchanged.ResourceVersion)
				now = now.Add(time.Minute)
			}
			now = nodeCacheNow.Add(5*time.Minute + time.Second)
			_, err = r.Reconcile(ctx, nodeCacheHolderCheck)
			require.NoError(t, err)
			require.Equal(t, map[string]string{"b": "uid-c1"}, storedGrants(t, cl))
			after, err := getNodeCache(t, cl, "a")
			require.NoError(t, err)
			require.Equal(t, first.Status, after.Status)
		})
	}
}

func TestNodeCacheSilentGrantRetriesWithoutAnotherWatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cl := nodeCacheClient(t, grantObjects(queuedNode{name: "a", statusAge: -1})...).Build()
		q := priorityqueue.New[ctrl.Request]("")
		defer q.ShutDown()
		r := nodeCacheReconciler(cl, 1)
		r.workQueue = q
		start := time.Now()
		r.Now = func() time.Time { return nodeCacheNow.Add(time.Since(start)) }
		q.Add(nodeCachePass)
		drainNodeCacheWork(t, r, q)
		stale, err := getNodeCache(t, cl, "a")
		require.NoError(t, err)
		require.NotNil(t, stale.Spec.Source)
		for range 6 {
			time.Sleep(time.Minute)
			synctest.Wait()
			drainNodeCacheWork(t, r, q)
		}
		require.Empty(t, storedGrants(t, cl))
		// A full pass and a delayed source echo cannot cancel the pause.
		r.Client = interceptor.NewClient(cl, interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if cache, ok := obj.(*snapshotv1alpha1.SnapshotNodeCache); ok {
				stale.DeepCopyInto(cache)
				return nil
			}
			return c.Get(ctx, key, obj, opts...)
		}})
		q.Add(nodeCacheRequest(nodeCacheSchedulingWork, "a"))
		q.Add(nodeCachePass)
		drainNodeCacheWork(t, r, q)
		time.Sleep(5*time.Minute - time.Second)
		synctest.Wait()
		require.Zero(t, q.Len())
		require.Empty(t, storedGrants(t, cl))
		time.Sleep(time.Second)
		synctest.Wait()
		drainNodeCacheWork(t, r, q)
		fresh, err := getNodeCache(t, cl, "a")
		require.NoError(t, err)
		require.NotNil(t, fresh.Spec.Source)
		require.True(t, fresh.Spec.Source.GrantedAt.Time.Equal(r.Now()))
	})
}

func TestNodeCacheHeartbeatsExtendGrantWithoutChangingIssueTime(t *testing.T) {
	ctx := t.Context()
	cl := nodeCacheClient(t, grantObjects(queuedNode{name: "a", statusAge: -1})...).Build()
	r := nodeCacheReconciler(cl, 1)
	now := nodeCacheNow
	r.Now = func() time.Time { return now }
	_, err := selectAndDispatch(ctx, r)
	require.NoError(t, err)
	for range 15 {
		now = now.Add(time.Minute)
		cache, err := getNodeCache(t, cl, "a")
		require.NoError(t, err)
		cache.Status.UpdatedAt = &metav1.Time{Time: now}
		cache.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{{ContentUID: "uid-c1", State: snapshotv1alpha1.NodeCacheCopyFilling}}
		require.NoError(t, cl.Status().Update(ctx, cache))
		_, err = selectAndDispatch(ctx, r)
		require.NoError(t, err)
		require.Equal(t, map[string]string{"a": "uid-c1"}, storedGrants(t, cl))
	}
	now = now.Add(5 * time.Minute)
	_, err = r.Reconcile(ctx, nodeCacheHolderCheck)
	require.NoError(t, err)
	cache, err := getNodeCache(t, cl, "a")
	require.NoError(t, err)
	require.NotNil(t, cache.Spec.Source)
	require.True(t, cache.Spec.Source.GrantedAt.Time.Equal(nodeCacheNow))
	now = now.Add(time.Second)
	_, err = r.Reconcile(ctx, nodeCacheHolderCheck)
	require.NoError(t, err)
	require.Empty(t, storedGrants(t, cl))
}

func TestLegacyGrantWaitsOnlyForAnActiveFill(t *testing.T) {
	for _, state := range []snapshotv1alpha1.NodeCacheCopyState{snapshotv1alpha1.NodeCacheCopyPending, snapshotv1alpha1.NodeCacheCopyFilling} {
		t.Run(string(state), func(t *testing.T) {
			cl := nodeCacheClient(t, grantObjects(queuedNode{name: "a", source: "c1", states: map[string]snapshotv1alpha1.NodeCacheCopyState{"c1": state}})...).Build()
			cache, err := getNodeCache(t, cl, "a")
			require.NoError(t, err)
			cache.Spec.Source.GrantUID = ""
			require.NoError(t, cl.Update(t.Context(), cache))
			_, err = selectAndDispatch(t.Context(), nodeCacheReconciler(cl, 1))
			require.NoError(t, err)
			live, err := getNodeCache(t, cl, "a")
			require.NoError(t, err)
			require.NotNil(t, live.Spec.Source)
			require.Equal(t, "uid-c1", live.Spec.Source.ContentUID)
			if state == snapshotv1alpha1.NodeCacheCopyPending {
				require.NotEmpty(t, live.Spec.Source.GrantUID)
			} else {
				require.Empty(t, live.Spec.Source.GrantUID)
			}
		})
	}
}
