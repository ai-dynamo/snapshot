// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

func nodeCacheClient(t *testing.T, objects ...client.Object) *ctrlfake.ClientBuilder {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, snapshotv1alpha1.AddToScheme(scheme))
	require.NoError(t, corev1.AddToScheme(scheme))
	return ctrlfake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).
		WithStatusSubresource(&snapshotv1alpha1.SnapshotNodeCache{}).
		WithIndex(&snapshotv1alpha1.SnapshotNodeCache{}, nodeCacheSourceField, func(o client.Object) []string {
			if grant := o.(*snapshotv1alpha1.SnapshotNodeCache).Spec.Source; grant != nil {
				return []string{string(grant.From)}
			}
			return nil
		})
}

// nodeCacheNow is the time of every pass in these tests.
var nodeCacheNow = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

func nodeCacheReconciler(cl client.Client, maxStoreFills int) *SnapshotNodeCacheReconciler {
	return &SnapshotNodeCacheReconciler{Client: cl, NonCacheReadClient: cl, MaxStoreFills: maxStoreFills, Now: func() time.Time { return nodeCacheNow }}
}

func getNodeCache(t *testing.T, cl client.Client, name string) (*snapshotv1alpha1.SnapshotNodeCache, error) {
	t.Helper()
	cache := &snapshotv1alpha1.SnapshotNodeCache{}
	err := cl.Get(t.Context(), client.ObjectKey{Name: name}, cache)
	return cache, err
}

func TestSnapshotNodeCacheReconcilerCreatesAndUpdatesTheList(t *testing.T) {
	node := cacheNode("n1", nil)
	policy := cachePolicy("p", nil, snapshotv1alpha1.CachePolicySnapshot{Namespace: "team-a"})
	first := boundSnapshot("team-a", "first", "c1", nil)
	c1, c2 := readyContent("c1"), readyContent("c2")
	cl := nodeCacheClient(t, &node, &policy, &first, &c1, &c2).Build()
	reconciler := nodeCacheReconciler(cl, 2)

	_, err := reconciler.Reconcile(t.Context(), nodeCachePass)
	require.NoError(t, err)
	cache, err := getNodeCache(t, cl, "n1")
	require.NoError(t, err)
	assert.Equal(t, []snapshotv1alpha1.NodeCacheSnapshot{cacheEntry("team-a", "first", "c1", "p")}, cache.Spec.Snapshots)

	// The same copy keeps its grant when the list grows.
	cache.Spec.Source = &snapshotv1alpha1.NodeCacheSource{GrantUID: "4d9d7399-6eb9-476b-8eaf-39f03f269a15", ContentUID: cache.Spec.Snapshots[0].ContentUID, From: snapshotv1alpha1.NodeCacheSourceFromStore}
	require.NoError(t, cl.Update(t.Context(), cache))
	cache.Status.UpdatedAt = &metav1.Time{Time: nodeCacheNow}
	require.NoError(t, cl.Status().Update(t.Context(), cache))
	second := boundSnapshot("team-a", "second", "c2", nil)
	require.NoError(t, cl.Create(t.Context(), &second))
	_, err = reconciler.Reconcile(t.Context(), nodeCachePass)
	require.NoError(t, err)

	cache, err = getNodeCache(t, cl, "n1")
	require.NoError(t, err)
	require.NotNil(t, cache.Spec.Source)
	assert.Equal(t, "uid-c1", cache.Spec.Source.ContentUID)
	assert.Equal(t, []snapshotv1alpha1.NodeCacheSnapshot{cacheEntry("team-a", "first", "c1", "p"), cacheEntry("team-a", "second", "c2", "p")}, cache.Spec.Snapshots)
}

func TestSnapshotNodeCacheReconcilerKeepsTheObjectUntilTheNodeRemovedItsCopies(t *testing.T) {
	node := cacheNode("n1", nil)
	cache := &snapshotv1alpha1.SnapshotNodeCache{
		ObjectMeta: metav1.ObjectMeta{Name: "n1"},
		Spec:       snapshotv1alpha1.SnapshotNodeCacheSpec{Snapshots: []snapshotv1alpha1.NodeCacheSnapshot{cacheEntry("team-a", "llm", "c1", "p")}},
		Status: snapshotv1alpha1.SnapshotNodeCacheStatus{Snapshots: []snapshotv1alpha1.NodeCacheSnapshotStatus{
			{ContentUID: "uid-c1", State: snapshotv1alpha1.NodeCacheCopyReady},
		}},
	}
	cl := nodeCacheClient(t, &node, cache).Build()
	reconciler := nodeCacheReconciler(cl, 2)

	// No policy selects the node: the list empties, and the object stays
	// while the status still reports a copy.
	_, err := reconciler.Reconcile(t.Context(), nodeCachePass)
	require.NoError(t, err)
	stored, err := getNodeCache(t, cl, "n1")
	require.NoError(t, err)
	assert.Empty(t, stored.Spec.Snapshots)

	stored.Status.Snapshots = nil
	require.NoError(t, cl.Status().Update(t.Context(), stored))
	_, err = reconciler.Reconcile(t.Context(), nodeCachePass)
	require.NoError(t, err)
	_, err = getNodeCache(t, cl, "n1")
	assert.True(t, apierrors.IsNotFound(err), "got %v", err)
}

func TestSnapshotNodeCacheReconcilerDeletesTheObjectOfADeletedNode(t *testing.T) {
	cache := &snapshotv1alpha1.SnapshotNodeCache{
		ObjectMeta: metav1.ObjectMeta{Name: "gone"},
		Status: snapshotv1alpha1.SnapshotNodeCacheStatus{Snapshots: []snapshotv1alpha1.NodeCacheSnapshotStatus{
			{ContentUID: "uid-c1", State: snapshotv1alpha1.NodeCacheCopyReady},
		}},
	}
	cl := nodeCacheClient(t, cache).Build()

	_, err := nodeCacheReconciler(cl, 2).Reconcile(t.Context(), nodeCachePass)
	require.NoError(t, err)
	_, err = getNodeCache(t, cl, "gone")
	assert.True(t, apierrors.IsNotFound(err), "got %v", err)
}

func TestSnapshotNodeCacheReconcilerChangesNothingWhenAListFails(t *testing.T) {
	// Without the Node list, the pass would delete this object.
	cache := &snapshotv1alpha1.SnapshotNodeCache{ObjectMeta: metav1.ObjectMeta{Name: "n1"}}
	listFailed := errors.New("list failed")
	cl := nodeCacheClient(t, cache).WithInterceptorFuncs(interceptor.Funcs{
		List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if _, ok := list.(*corev1.NodeList); ok && listFailed != nil {
				return listFailed
			}
			return cl.List(ctx, list, opts...)
		},
	}).Build()

	r := nodeCacheReconciler(cl, 2)
	result, err := r.Reconcile(t.Context(), nodeCachePass)
	require.ErrorIs(t, err, listFailed)
	require.Zero(t, result)
	_, err = getNodeCache(t, cl, "n1")
	require.NoError(t, err)
	listFailed = nil
	result, err = r.Reconcile(t.Context(), nodeCachePass)
	require.NoError(t, err)
	require.Equal(t, 30*time.Minute, result.RequeueAfter)
	result, err = r.Reconcile(t.Context(), nodeCacheRequest(nodeCacheNodeWork, "n1"))
	require.NoError(t, err)
	require.Zero(t, result)
}

func TestNodeSelectionChangedPassesLabelAndReadyChanges(t *testing.T) {
	before := cacheNode("n1", map[string]string{"pool": "a"})
	statusOnly := before.DeepCopy()
	statusOnly.Status.Conditions[0].LastHeartbeatTime = metav1.Time{Time: nodeCacheNow}
	notReady := before.DeepCopy()
	notReady.Status.Conditions[0].Status = corev1.ConditionFalse
	relabeled := before.DeepCopy()
	relabeled.Labels = map[string]string{"pool": "b"}

	r := &SnapshotNodeCacheReconciler{}
	assert.False(t, queuesNodeCacheUpdate(t, r, &before, statusOnly))
	assert.True(t, queuesNodeCacheUpdate(t, r, &before, relabeled))
	assert.True(t, queuesNodeCacheUpdate(t, r, &before, notReady))
	assertNodeCacheSelectionEventDefaults(t, &before)
}

func TestTrimNodeForCacheKeepsTheNameLabelsAndReadyCondition(t *testing.T) {
	node := cacheNode("n1", map[string]string{"pool": "a"})
	node.Annotations = map[string]string{"large": "value"}
	node.Spec.ProviderID = "provider://n1"
	node.Status.Conditions = append(node.Status.Conditions, corev1.NodeCondition{Type: corev1.NodeDiskPressure})
	node.Status.Images = []corev1.ContainerImage{{Names: []string{"image"}}}

	trimmed, err := TrimNodeForCache(&node)
	require.NoError(t, err)

	assert.Equal(t, &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "n1", Labels: map[string]string{"pool": "a"}},
		Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{
			{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
		}},
	}, trimmed)
}

func TestSnapshotNodeCacheDeleteConflictsWithNewStatus(t *testing.T) {
	node := cacheNode("n1", nil)
	cache := &snapshotv1alpha1.SnapshotNodeCache{ObjectMeta: metav1.ObjectMeta{Name: "n1"}}
	once := true
	cl := nodeCacheClient(t, &node, cache).WithInterceptorFuncs(interceptor.Funcs{
		Delete: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if once {
				once = false
				latest := &snapshotv1alpha1.SnapshotNodeCache{}
				if err := cl.Get(ctx, client.ObjectKeyFromObject(obj), latest); err != nil {
					return err
				}
				latest.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{{ContentUID: "uid-c1", State: snapshotv1alpha1.NodeCacheCopyReady}}
				if err := cl.Status().Update(ctx, latest); err != nil {
					return err
				}
			}
			return cl.Delete(ctx, obj, opts...)
		},
	}).Build()
	reconciler := nodeCacheReconciler(cl, 2)
	_, err := reconciler.Reconcile(t.Context(), nodeCachePass)
	require.True(t, apierrors.IsConflict(err), "got %v", err)
	stored, err := getNodeCache(t, cl, "n1")
	require.NoError(t, err)
	require.Len(t, stored.Status.Snapshots, 1)
	_, err = reconciler.Reconcile(t.Context(), nodeCachePass)
	require.NoError(t, err)
	stored, err = getNodeCache(t, cl, "n1")
	require.NoError(t, err)
	stored.Status.Snapshots = nil
	require.NoError(t, cl.Status().Update(t.Context(), stored))
	_, err = reconciler.Reconcile(t.Context(), nodeCachePass)
	require.NoError(t, err)
	_, err = getNodeCache(t, cl, "n1")
	require.True(t, apierrors.IsNotFound(err))
}

func TestSnapshotNodeCacheAliasesPreserveSourceAndStatus(t *testing.T) {
	node := cacheNode("n1", nil)
	policy := cachePolicy("p", nil, snapshotv1alpha1.CachePolicySnapshot{Namespace: "team-a"})
	first := boundSnapshot("team-a", "first", "c1", nil)
	second := boundSnapshot("team-a", "second", "c1", nil)
	content := readyContent("c1")
	cl := nodeCacheClient(t, &node, &policy, &first, &second, &content).Build()
	reconciler := nodeCacheReconciler(cl, 2)
	_, err := reconciler.Reconcile(t.Context(), nodeCachePass)
	require.NoError(t, err)
	stored, err := getNodeCache(t, cl, "n1")
	require.NoError(t, err)
	stored.Spec.Source = &snapshotv1alpha1.NodeCacheSource{GrantUID: "4d9d7399-6eb9-476b-8eaf-39f03f269a15", ContentUID: stored.Spec.Snapshots[0].ContentUID, From: snapshotv1alpha1.NodeCacheSourceFromStore}
	require.NoError(t, cl.Update(t.Context(), stored))
	stored.Status.UpdatedAt = &metav1.Time{Time: nodeCacheNow}
	stored.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{{ContentUID: "uid-c1", State: snapshotv1alpha1.NodeCacheCopyPending}}
	require.NoError(t, cl.Status().Update(t.Context(), stored))
	require.NoError(t, cl.Delete(t.Context(), &first))
	_, err = reconciler.Reconcile(t.Context(), nodeCachePass)
	require.NoError(t, err)
	stored, err = getNodeCache(t, cl, "n1")
	require.NoError(t, err)
	require.Len(t, stored.Spec.Snapshots, 1)
	assert.Equal(t, "second", stored.Spec.Snapshots[0].Name)
	require.NotNil(t, stored.Spec.Source)
	require.Equal(t, "uid-c1", stored.Spec.Source.ContentUID)
	require.NoError(t, cl.Delete(t.Context(), &second))
	_, err = reconciler.Reconcile(t.Context(), nodeCachePass)
	require.NoError(t, err)
	stored, err = getNodeCache(t, cl, "n1")
	require.NoError(t, err)
	assert.Empty(t, stored.Spec.Snapshots)
	assert.Nil(t, stored.Spec.Source)
	require.Len(t, stored.Status.Snapshots, 1)
}

func TestSnapshotNodeCacheContentReplacementLosesOldSource(t *testing.T) {
	node := cacheNode("n1", nil)
	policy := cachePolicy("p", nil, snapshotv1alpha1.CachePolicySnapshot{Namespace: "team-a"})
	snapshot := boundSnapshot("team-a", "first", "c1", nil)
	content := readyContent("c1")
	cl := nodeCacheClient(t, &node, &policy, &snapshot, &content).Build()
	reconciler := nodeCacheReconciler(cl, 2)
	_, err := reconciler.Reconcile(t.Context(), nodeCachePass)
	require.NoError(t, err)
	stored, err := getNodeCache(t, cl, "n1")
	require.NoError(t, err)
	stored.Spec.Source = &snapshotv1alpha1.NodeCacheSource{GrantUID: "4d9d7399-6eb9-476b-8eaf-39f03f269a15", ContentUID: stored.Spec.Snapshots[0].ContentUID, From: snapshotv1alpha1.NodeCacheSourceFromStore}
	require.NoError(t, cl.Update(t.Context(), stored))
	require.NoError(t, cl.Delete(t.Context(), &content))
	replacement := readyContent("c1")
	replacement.UID = "uid-replacement"
	require.NoError(t, cl.Create(t.Context(), &replacement))
	_, err = reconciler.Reconcile(t.Context(), nodeCachePass)
	require.NoError(t, err)
	stored, err = getNodeCache(t, cl, "n1")
	require.NoError(t, err)
	require.Len(t, stored.Spec.Snapshots, 1)
	assert.Equal(t, "first", stored.Spec.Snapshots[0].Name)
	assert.Equal(t, "uid-replacement", stored.Spec.Snapshots[0].ContentUID)
	assert.Nil(t, stored.Spec.Source)
}

func TestNodeCacheChangedDropsHeartbeats(t *testing.T) {
	fresh := &snapshotv1alpha1.SnapshotNodeCache{
		ObjectMeta: metav1.ObjectMeta{Name: "n1"},
		Spec:       snapshotv1alpha1.SnapshotNodeCacheSpec{Snapshots: []snapshotv1alpha1.NodeCacheSnapshot{cacheEntry("team-a", "first", "c1", "p")}},
		Status: snapshotv1alpha1.SnapshotNodeCacheStatus{
			UpdatedAt: &metav1.Time{Time: nodeCacheNow.Add(-time.Minute)},
			Snapshots: []snapshotv1alpha1.NodeCacheSnapshotStatus{{ContentUID: "uid-c1", State: snapshotv1alpha1.NodeCacheCopyPending}},
		},
	}
	for _, tc := range []struct {
		name   string
		before func(*snapshotv1alpha1.SnapshotNodeCache)
		after  func(*snapshotv1alpha1.SnapshotNodeCache)
		want   bool
	}{
		{name: "fresh heartbeat"},
		{name: "first heartbeat", before: func(o *snapshotv1alpha1.SnapshotNodeCache) { o.Status.UpdatedAt = nil }},
		{name: "stale status becomes fresh", before: func(o *snapshotv1alpha1.SnapshotNodeCache) {
			o.Status.UpdatedAt = &metav1.Time{Time: nodeCacheNow.Add(-nodeCacheStatusMaxAge - time.Second)}
		}},
		{name: "status at freshness boundary", before: func(o *snapshotv1alpha1.SnapshotNodeCache) {
			o.Status.UpdatedAt = &metav1.Time{Time: nodeCacheNow.Add(-nodeCacheStatusMaxAge)}
		}},
		{name: "retry details only", want: true, after: func(o *snapshotv1alpha1.SnapshotNodeCache) {
			row := &o.Status.Snapshots[0]
			row.Attempts = 1
			row.Message = "store unavailable"
			row.LastFailureTime = &metav1.Time{Time: nodeCacheNow}
			row.LastTransitionTime = &metav1.Time{Time: nodeCacheNow}
		}},
		{name: "artifact and size only", before: func(o *snapshotv1alpha1.SnapshotNodeCache) {
			o.Status.Snapshots[0].State = snapshotv1alpha1.NodeCacheCopyReady
		}, after: func(o *snapshotv1alpha1.SnapshotNodeCache) {
			row := &o.Status.Snapshots[0]
			row.State = snapshotv1alpha1.NodeCacheCopyReady
			row.ArtifactUID = "artifact"
			row.Size = resource.NewQuantity(10, resource.BinarySI)
		}},
		{name: "failure reason only", before: func(o *snapshotv1alpha1.SnapshotNodeCache) {
			o.Status.Snapshots[0].State = snapshotv1alpha1.NodeCacheCopyFailed
			o.Status.Snapshots[0].Reason = snapshotv1alpha1.NodeCacheCopySizeLimit
		}, after: func(o *snapshotv1alpha1.SnapshotNodeCache) {
			o.Status.Snapshots[0].State = snapshotv1alpha1.NodeCacheCopyFailed
			o.Status.Snapshots[0].Reason = snapshotv1alpha1.NodeCacheCopyMissing
		}},
		{name: "same state with another content UID", after: func(o *snapshotv1alpha1.SnapshotNodeCache) {
			o.Status.Snapshots[0].ContentUID = "uid-c2"
		}, want: true},
		{name: "fill starts", after: func(o *snapshotv1alpha1.SnapshotNodeCache) {
			o.Status.Snapshots[0].State = snapshotv1alpha1.NodeCacheCopyFilling
		}, want: true},
		{name: "removal starts", before: func(o *snapshotv1alpha1.SnapshotNodeCache) {
			o.Status.Snapshots[0].State = snapshotv1alpha1.NodeCacheCopyReady
		}, after: func(o *snapshotv1alpha1.SnapshotNodeCache) {
			o.Status.Snapshots[0].State = snapshotv1alpha1.NodeCacheCopyRemoving
		}, want: true},
		{name: "copy state changes", after: func(o *snapshotv1alpha1.SnapshotNodeCache) {
			o.Status.Snapshots[0].State = snapshotv1alpha1.NodeCacheCopyReady
		}, want: true},
		{name: "used size changes", before: func(o *snapshotv1alpha1.SnapshotNodeCache) {
			o.Status.UpdatedAt = &metav1.Time{Time: nodeCacheNow}
		}, after: func(o *snapshotv1alpha1.SnapshotNodeCache) {
			o.Status.Used = resource.NewQuantity(10, resource.BinarySI)
		}},
		{name: "maximum size changes", before: func(o *snapshotv1alpha1.SnapshotNodeCache) {
			o.Status.UpdatedAt = &metav1.Time{Time: nodeCacheNow}
			o.Status.MaxSize = resource.NewQuantity(10, resource.BinarySI)
		}, after: func(o *snapshotv1alpha1.SnapshotNodeCache) {
			o.Status.MaxSize = resource.NewQuantity(20, resource.BinarySI)
		}},
		{name: "both sizes change with a fresh heartbeat", before: func(o *snapshotv1alpha1.SnapshotNodeCache) {
			o.Status.Used = resource.NewQuantity(10, resource.BinarySI)
			o.Status.MaxSize = resource.NewQuantity(20, resource.BinarySI)
		}, after: func(o *snapshotv1alpha1.SnapshotNodeCache) {
			o.Status.Used = resource.NewQuantity(20, resource.BinarySI)
			o.Status.MaxSize = resource.NewQuantity(30, resource.BinarySI)
		}},
		{name: "size changes as stale status becomes fresh", before: func(o *snapshotv1alpha1.SnapshotNodeCache) {
			o.Status.UpdatedAt = &metav1.Time{Time: nodeCacheNow.Add(-nodeCacheStatusMaxAge - time.Second)}
			o.Status.Used = resource.NewQuantity(10, resource.BinarySI)
		}, after: func(o *snapshotv1alpha1.SnapshotNodeCache) {
			o.Status.Used = resource.NewQuantity(20, resource.BinarySI)
		}},
		{name: "maximum size increases and a SizeLimit failure clears", before: func(o *snapshotv1alpha1.SnapshotNodeCache) {
			o.Status.MaxSize = resource.NewQuantity(10, resource.BinarySI)
			o.Status.Snapshots[0].State = snapshotv1alpha1.NodeCacheCopyFailed
			o.Status.Snapshots[0].Reason = snapshotv1alpha1.NodeCacheCopySizeLimit
		}, after: func(o *snapshotv1alpha1.SnapshotNodeCache) {
			o.Status.MaxSize = resource.NewQuantity(20, resource.BinarySI)
			o.Status.Snapshots = nil
		}, want: true},
		{name: "used size changes as a copy becomes Ready", before: func(o *snapshotv1alpha1.SnapshotNodeCache) {
			o.Status.Used = resource.NewQuantity(10, resource.BinarySI)
		}, after: func(o *snapshotv1alpha1.SnapshotNodeCache) {
			o.Status.Used = resource.NewQuantity(20, resource.BinarySI)
			o.Status.Snapshots[0].State = snapshotv1alpha1.NodeCacheCopyReady
		}, want: true},
		{name: "source granted", after: func(o *snapshotv1alpha1.SnapshotNodeCache) {
			o.Spec.Source = &snapshotv1alpha1.NodeCacheSource{GrantUID: "4d9d7399-6eb9-476b-8eaf-39f03f269a15", ContentUID: o.Spec.Snapshots[0].ContentUID, From: snapshotv1alpha1.NodeCacheSourceFromStore}
		}, want: true},
		{name: "deletion begins", after: func(o *snapshotv1alpha1.SnapshotNodeCache) { o.DeletionTimestamp = &metav1.Time{Time: nodeCacheNow} }, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before, after := fresh.DeepCopy(), fresh.DeepCopy()
			after.Status.UpdatedAt = &metav1.Time{Time: nodeCacheNow}
			if tc.before != nil {
				tc.before(before)
			}
			if tc.after != nil {
				tc.after(after)
			}
			savedBefore, savedAfter := before.DeepCopy(), after.DeepCopy()
			r := &SnapshotNodeCacheReconciler{Now: func() time.Time { return nodeCacheNow }}
			assert.Equal(t, tc.want, queuesNodeCacheUpdate(t, r, before, after))
			assert.Equal(t, savedBefore, before, "handler must not modify the old cached object")
			assert.Equal(t, savedAfter, after, "handler must not modify the new cached object")
		})
	}
	saved := fresh.DeepCopy()
	assertNodeCacheSelectionEventDefaults(t, fresh)
	assert.Equal(t, saved, fresh)
}

func TestSnapshotNodeCacheIdleNeedsOnlyPolicyAndCacheLists(t *testing.T) {
	var lists []client.ObjectList
	writes := 0
	cl := nodeCacheClient(t).WithInterceptorFuncs(interceptor.Funcs{
		List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			lists = append(lists, list)
			return cl.List(ctx, list, opts...)
		},
		Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			writes++
			return cl.Create(ctx, obj, opts...)
		},
		Update: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			writes++
			return cl.Update(ctx, obj, opts...)
		},
		Delete: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			writes++
			return cl.Delete(ctx, obj, opts...)
		},
	}).Build()
	r := nodeCacheReconciler(cl, 2)
	result, err := r.Reconcile(t.Context(), nodeCachePass)
	require.NoError(t, err)
	require.Equal(t, 30*time.Minute, result.RequeueAfter)
	require.Zero(t, writes)
	require.Len(t, lists, 2)
	require.IsType(t, &snapshotv1alpha1.SnapshotCachePolicyList{}, lists[0])
	require.IsType(t, &snapshotv1alpha1.SnapshotNodeCacheList{}, lists[1])
	var caches snapshotv1alpha1.SnapshotNodeCacheList
	require.NoError(t, cl.List(t.Context(), &caches))
	require.Empty(t, caches.Items)
	node := cacheNode("n1", nil)
	policy := cachePolicy("p", nil, snapshotv1alpha1.CachePolicySnapshot{Namespace: "team-a"})
	require.NoError(t, cl.Create(t.Context(), &node))
	require.NoError(t, cl.Create(t.Context(), &policy))
	lists = nil
	writes = 0
	_, err = r.Reconcile(t.Context(), nodeCachePass)
	require.NoError(t, err)
	require.Len(t, lists, 5)
	require.IsType(t, &snapshotv1alpha1.SnapshotCachePolicyList{}, lists[0])
	require.IsType(t, &corev1.NodeList{}, lists[2])
	require.IsType(t, &snapshotv1alpha1.PodSnapshotList{}, lists[3])
	require.IsType(t, &snapshotv1alpha1.PodSnapshotContentList{}, lists[4])
	require.IsType(t, &snapshotv1alpha1.SnapshotNodeCacheList{}, lists[1])
	require.Equal(t, 1, writes)
	stored, err := getNodeCache(t, cl, "n1")
	require.NoError(t, err)
	require.Empty(t, stored.Spec.Snapshots)
}

func TestSnapshotNodeCacheNoPoliciesFinishesWithdrawal(t *testing.T) {
	for _, state := range []snapshotv1alpha1.NodeCacheCopyState{
		snapshotv1alpha1.NodeCacheCopyReady, snapshotv1alpha1.NodeCacheCopyPending,
		snapshotv1alpha1.NodeCacheCopyFilling, snapshotv1alpha1.NodeCacheCopyRemoving,
	} {
		t.Run(string(state), func(t *testing.T) {
			node := cacheNode("n1", nil)
			entry := cacheEntry("team-a", "first", "c1", "p")
			cache := &snapshotv1alpha1.SnapshotNodeCache{ObjectMeta: metav1.ObjectMeta{Name: "n1", UID: "cache-uid"}, Spec: snapshotv1alpha1.SnapshotNodeCacheSpec{Snapshots: []snapshotv1alpha1.NodeCacheSnapshot{entry}}, Status: snapshotv1alpha1.SnapshotNodeCacheStatus{Snapshots: []snapshotv1alpha1.NodeCacheSnapshotStatus{{ContentUID: "uid-c1", State: state}}}}
			cache.Spec.Source = &snapshotv1alpha1.NodeCacheSource{GrantUID: "4d9d7399-6eb9-476b-8eaf-39f03f269a15", ContentUID: entry.ContentUID, From: snapshotv1alpha1.NodeCacheSourceFromStore}
			var lists []client.ObjectList
			cl := nodeCacheClient(t, &node, cache).WithInterceptorFuncs(interceptor.Funcs{
				List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
					lists = append(lists, list)
					return cl.List(ctx, list, opts...)
				},
				Update: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
					require.Len(t, lists, 3, "finish the required reads before withdrawal")
					return cl.Update(ctx, obj, opts...)
				},
			}).Build()
			r := nodeCacheReconciler(cl, 2)
			_, err := r.Reconcile(t.Context(), nodeCachePass)
			require.NoError(t, err)
			stored, err := getNodeCache(t, cl, "n1")
			require.NoError(t, err)
			require.Nil(t, stored.Spec.Source)
			require.Len(t, lists, 3)
			require.IsType(t, &snapshotv1alpha1.SnapshotCachePolicyList{}, lists[0])
			require.IsType(t, &snapshotv1alpha1.SnapshotNodeCacheList{}, lists[1])
			require.IsType(t, &corev1.NodeList{}, lists[2])
			require.Empty(t, stored.Spec.Snapshots)
			require.Equal(t, cache.Status, stored.Status)
			require.Equal(t, cache.UID, stored.UID)
			stored.Status.Snapshots = nil
			require.NoError(t, cl.Status().Update(t.Context(), stored))
			_, err = r.Reconcile(t.Context(), nodeCachePass)
			require.NoError(t, err)
			_, err = getNodeCache(t, cl, "n1")
			require.True(t, apierrors.IsNotFound(err))
		})
	}
}

func TestSnapshotNodeCacheRequiredListFailureNeverWrites(t *testing.T) {
	for _, failed := range []client.ObjectList{&snapshotv1alpha1.SnapshotCachePolicyList{}, &snapshotv1alpha1.SnapshotNodeCacheList{}, &corev1.NodeList{}, &snapshotv1alpha1.PodSnapshotList{}, &snapshotv1alpha1.PodSnapshotContentList{}} {
		t.Run(fmt.Sprintf("%T", failed), func(t *testing.T) {
			failure := errors.New("required list unavailable")
			node := cacheNode("n1", nil)
			cache := &snapshotv1alpha1.SnapshotNodeCache{ObjectMeta: metav1.ObjectMeta{Name: "n1"}, Spec: snapshotv1alpha1.SnapshotNodeCacheSpec{Snapshots: []snapshotv1alpha1.NodeCacheSnapshot{cacheEntry("team-a", "first", "c1", "p")}}, Status: snapshotv1alpha1.SnapshotNodeCacheStatus{Snapshots: []snapshotv1alpha1.NodeCacheSnapshotStatus{{ContentUID: "uid-c1", State: snapshotv1alpha1.NodeCacheCopyReady}}}}
			objects := []client.Object{&node, cache}
			switch failed.(type) {
			case *snapshotv1alpha1.PodSnapshotList, *snapshotv1alpha1.PodSnapshotContentList:
				policy := cachePolicy("p", nil, snapshotv1alpha1.CachePolicySnapshot{Namespace: "team-a"})
				objects = append(objects, &policy)
			}
			writes := 0
			cl := nodeCacheClient(t, objects...).WithInterceptorFuncs(interceptor.Funcs{
				List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
					if failure != nil && reflect.TypeOf(list) == reflect.TypeOf(failed) {
						return failure
					}
					return cl.List(ctx, list, opts...)
				},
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
			r := nodeCacheReconciler(cl, 2)
			_, err := r.Reconcile(t.Context(), nodeCachePass)
			require.ErrorIs(t, err, failure)
			require.Zero(t, writes)
			stored, err := getNodeCache(t, cl, "n1")
			require.NoError(t, err)
			require.Equal(t, cache.Spec, stored.Spec)
			require.Equal(t, cache.Status, stored.Status)
			failure = nil
			_, err = r.Reconcile(t.Context(), nodeCachePass)
			require.NoError(t, err)
			require.Equal(t, 1, writes, "retry must apply the missed selection")
		})
	}
}

func queuesNodeCacheUpdate(t *testing.T, r *SnapshotNodeCacheReconciler, before, after client.Object) bool {
	t.Helper()
	q := newSelectionQueue(t)
	r.nodeCacheEvents().Update(t.Context(), event.UpdateEvent{ObjectOld: before, ObjectNew: after}, q)
	return q.Len() > 0
}

func selectionEventReconciler(t *testing.T) *SnapshotNodeCacheReconciler {
	t.Helper()
	n := cacheNode("n1", map[string]string{"pool": "a"})
	p := cachePolicy("p", nil, snapshotv1alpha1.CachePolicySnapshot{Namespace: "team-a"})
	s := boundSnapshot("team-a", "snapshot", "c1", nil)
	return reselectionReconciler(nodeCacheClient(t, &n, &p, &s).Build())
}

func assertNodeCacheSelectionEventDefaults(t *testing.T, obj client.Object) {
	t.Helper()
	r := selectionEventReconciler(t)
	h := r.nodeCacheEvents()
	q := newSelectionQueue(t)
	expect := func(want ctrl.Request) {
		t.Helper()
		require.Equal(t, 1, q.Len())
		req, stopped := q.Get()
		require.False(t, stopped)
		q.Done(req)
		require.Equal(t, want, req)
	}
	h.Create(t.Context(), event.CreateEvent{Object: obj}, q)
	kind := nodeCacheNodeWork
	if _, ok := obj.(*snapshotv1alpha1.SnapshotNodeCache); ok {
		kind = nodeCacheSchedulingWork
	}
	expect(nodeCacheRequest(kind, "n1"))
	h.Delete(t.Context(), event.DeleteEvent{Object: obj}, q)
	expect(nodeCacheRequest(nodeCacheNodeWork, "n1"))
	h.Generic(t.Context(), event.GenericEvent{Object: obj}, q)
	expect(nodeCachePass)
	assert.True(t, queuesNodeCacheUpdate(t, r, nil, obj))
	if _, isNode := obj.(*corev1.Node); !isNode {
		assert.True(t, queuesNodeCacheUpdate(t, r, &corev1.Node{}, obj))
		assert.True(t, queuesNodeCacheUpdate(t, r, obj, &corev1.Node{}))
	}
}

func TestSnapshotSelectionChanged(t *testing.T) {
	base := boundSnapshot("team-a", "snapshot", "c1", map[string]string{"app": "a"})
	base.UID = "snapshot-uid"
	for _, tc := range []struct {
		name   string
		change func(*snapshotv1alpha1.PodSnapshot, *snapshotv1alpha1.PodSnapshot)
		want   bool
	}{
		{"unchanged", func(a, b *snapshotv1alpha1.PodSnapshot) {}, false},
		{"same binding through another pointer", func(a, b *snapshotv1alpha1.PodSnapshot) {
			value := *a.Status.BoundPodSnapshotContentName
			b.Status.BoundPodSnapshotContentName = &value
		}, false},
		{"new binding", func(a, b *snapshotv1alpha1.PodSnapshot) { a.Status.BoundPodSnapshotContentName = nil }, true},
		{"binding removed", func(a, b *snapshotv1alpha1.PodSnapshot) { b.Status.BoundPodSnapshotContentName = nil }, true},
		{"rebound", func(a, b *snapshotv1alpha1.PodSnapshot) { value := "c2"; b.Status.BoundPodSnapshotContentName = &value }, true},
		{"labels changed", func(a, b *snapshotv1alpha1.PodSnapshot) { b.Labels["app"] = "b" }, true},
		{"present empty label", func(a, b *snapshotv1alpha1.PodSnapshot) { b.Labels["empty"] = "" }, true},
		{"labels removed", func(a, b *snapshotv1alpha1.PodSnapshot) { b.Labels = nil }, true},
		{"replacement", func(a, b *snapshotv1alpha1.PodSnapshot) { b.UID = "replacement" }, true},
		{"annotations and finalizers", func(a, b *snapshotv1alpha1.PodSnapshot) {
			b.Annotations = map[string]string{"note": "new"}
			b.Finalizers = []string{"test.example/hold"}
			b.ResourceVersion = "2"
		}, false},
		{"own readiness ignored", func(a, b *snapshotv1alpha1.PodSnapshot) {
			b.Status.Conditions = []metav1.Condition{{Type: snapshotv1alpha1.PodSnapshotConditionReady, Status: metav1.ConditionTrue, Message: "updated"}}
		}, false},
		{"relevant labels with ignored metadata", func(a, b *snapshotv1alpha1.PodSnapshot) {
			b.Labels["app"] = "b"
			b.Annotations = map[string]string{"note": "new"}
		}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, b := base.DeepCopy(), base.DeepCopy()
			tc.change(a, b)
			assert.Equal(t, tc.want, queuesNodeCacheUpdate(t, selectionEventReconciler(t), a, b))
		})
	}
	assertNodeCacheSelectionEventDefaults(t, &base)
}

func TestContentSelectionChanged(t *testing.T) {
	base := readyContent("c1")
	stamp := metav1.NewTime(time.Unix(1, 0))
	for _, tc := range []struct {
		name   string
		change func(*snapshotv1alpha1.PodSnapshotContent, *snapshotv1alpha1.PodSnapshotContent)
		want   bool
	}{
		{"unchanged", func(a, b *snapshotv1alpha1.PodSnapshotContent) {}, false},
		{"readiness lost", func(a, b *snapshotv1alpha1.PodSnapshotContent) { b.Status.Conditions[0].Status = metav1.ConditionFalse }, true},
		{"readiness gained", func(a, b *snapshotv1alpha1.PodSnapshotContent) { a.Status.Conditions[0].Status = metav1.ConditionFalse }, true},
		{"missing becomes Ready", func(a, b *snapshotv1alpha1.PodSnapshotContent) { a.Status.Conditions = nil }, true},
		{"Ready becomes missing", func(a, b *snapshotv1alpha1.PodSnapshotContent) { b.Status.Conditions = nil }, true},
		{"false becomes missing", func(a, b *snapshotv1alpha1.PodSnapshotContent) {
			a.Status.Conditions[0].Status = metav1.ConditionFalse
			b.Status.Conditions = nil
		}, false},
		{"missing becomes false", func(a, b *snapshotv1alpha1.PodSnapshotContent) {
			a.Status.Conditions = nil
			b.Status.Conditions[0].Status = metav1.ConditionFalse
		}, false},
		{"deletion starts while Ready", func(a, b *snapshotv1alpha1.PodSnapshotContent) { b.DeletionTimestamp = &stamp }, true},
		{"deletion ends", func(a, b *snapshotv1alpha1.PodSnapshotContent) { a.DeletionTimestamp = &stamp }, true},
		{"deletion remains in progress", func(a, b *snapshotv1alpha1.PodSnapshotContent) {
			a.DeletionTimestamp = &stamp
			other := metav1.NewTime(time.Unix(2, 0))
			b.DeletionTimestamp = &other
		}, false},
		{"replacement", func(a, b *snapshotv1alpha1.PodSnapshotContent) { b.UID = "replacement" }, true},
		{"Ready reason and message", func(a, b *snapshotv1alpha1.PodSnapshotContent) {
			b.Status.Conditions[0].Reason = "AnotherReason"
			b.Status.Conditions[0].Message = "progress"
		}, false},
		{"unrelated progress condition", func(a, b *snapshotv1alpha1.PodSnapshotContent) {
			b.Status.Conditions = append(b.Status.Conditions, metav1.Condition{Type: "Progressing", Status: metav1.ConditionTrue})
		}, false},
		{"metadata only", func(a, b *snapshotv1alpha1.PodSnapshotContent) {
			b.Labels = map[string]string{"extra": "label"}
			b.Annotations = map[string]string{"note": "new"}
			b.Finalizers = []string{"test.example/hold"}
		}, false},
		{"readiness with annotation", func(a, b *snapshotv1alpha1.PodSnapshotContent) {
			b.Status.Conditions[0].Status = metav1.ConditionFalse
			b.Annotations = map[string]string{"note": "new"}
		}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, b := base.DeepCopy(), base.DeepCopy()
			tc.change(a, b)
			assert.Equal(t, tc.want, queuesNodeCacheUpdate(t, selectionEventReconciler(t), a, b))
		})
	}
	assertNodeCacheSelectionEventDefaults(t, &base)
}

func TestCachePolicySelectionChanged(t *testing.T) {
	base := cachePolicy("p", map[string]string{"pool": "a"}, snapshotv1alpha1.CachePolicySnapshot{Namespace: "team-a"})
	base.UID = "policy-uid"
	for _, tc := range []struct {
		name   string
		change func(*snapshotv1alpha1.SnapshotCachePolicy)
		want   bool
	}{
		{"unchanged", func(b *snapshotv1alpha1.SnapshotCachePolicy) {}, false},
		{"replacement", func(b *snapshotv1alpha1.SnapshotCachePolicy) { b.UID = "replacement" }, true},
		{"node selector", func(b *snapshotv1alpha1.SnapshotCachePolicy) { b.Spec.NodeSelector["pool"] = "b" }, true},
		{"namespace", func(b *snapshotv1alpha1.SnapshotCachePolicy) { b.Spec.Snapshots[0].Namespace = "team-b" }, true},
		{"name", func(b *snapshotv1alpha1.SnapshotCachePolicy) { b.Spec.Snapshots[0].Name = "warm" }, true},
		{"snapshot selector", func(b *snapshotv1alpha1.SnapshotCachePolicy) {
			b.Spec.Snapshots[0].Selector = map[string]string{"preheat": "true"}
		}, true},
		{"entries removed", func(b *snapshotv1alpha1.SnapshotCachePolicy) { b.Spec.Snapshots = nil }, true},
		{"metadata only", func(b *snapshotv1alpha1.SnapshotCachePolicy) {
			b.Labels = map[string]string{"new": "label"}
			b.Annotations = map[string]string{"note": "new"}
			b.Finalizers = []string{"test.example/hold"}
			b.ResourceVersion = "2"
			b.Generation++
		}, false},
		{"spec and annotation", func(b *snapshotv1alpha1.SnapshotCachePolicy) {
			b.Spec.NodeSelector["pool"] = "b"
			b.Annotations = map[string]string{"note": "new"}
		}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, b := base.DeepCopy(), base.DeepCopy()
			tc.change(b)
			assert.Equal(t, tc.want, queuesNodeCacheUpdate(t, selectionEventReconciler(t), a, b))
		})
	}
	assertNodeCacheSelectionEventDefaults(t, &base)
}
