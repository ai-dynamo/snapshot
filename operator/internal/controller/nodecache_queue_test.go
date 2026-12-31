// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// queuedNode is one node of a queue test. Every node lists the copies c1 and
// c2, in this order.
type queuedNode struct {
	name     string
	notReady bool
	// source is the copy that has a source before the pass, or empty.
	source string
	// statusAge is the age of the status. A negative age means no status.
	statusAge time.Duration
	states    map[string]snapshotv1alpha1.NodeCacheCopyState
}

func (n queuedNode) objects() []client.Object {
	node := cacheNode(n.name, nil)
	if n.notReady {
		node.Status.Conditions[0].Status = corev1.ConditionFalse
	}
	cache := &snapshotv1alpha1.SnapshotNodeCache{
		ObjectMeta: metav1.ObjectMeta{Name: n.name},
		Status:     snapshotv1alpha1.SnapshotNodeCacheStatus{Initialized: true},
		Spec: snapshotv1alpha1.SnapshotNodeCacheSpec{Snapshots: []snapshotv1alpha1.NodeCacheSnapshot{
			cacheEntry("team-a", "first", "c1", "p"), cacheEntry("team-a", "second", "c2", "p"),
		}},
	}
	for i := range cache.Spec.Snapshots {
		if cache.Spec.Snapshots[i].ContentName == n.source {
			cache.Spec.Source = &snapshotv1alpha1.NodeCacheSource{GrantUID: "4d9d7399-6eb9-476b-8eaf-39f03f269a15", ContentUID: cache.Spec.Snapshots[i].ContentUID, From: snapshotv1alpha1.NodeCacheSourceFromStore}
		}
	}
	if n.statusAge >= 0 {
		cache.Status.UpdatedAt = &metav1.Time{Time: nodeCacheNow.Add(-n.statusAge)}
	}
	for _, content := range []string{"c1", "c2"} {
		if state, ok := n.states[content]; ok {
			cache.Status.Snapshots = append(cache.Status.Snapshots,
				snapshotv1alpha1.NodeCacheSnapshotStatus{ContentUID: "uid-" + content, State: state})
		}
	}
	return []client.Object{&node, cache}
}

func TestNodeCacheWaitsForInitializationBeforeGranting(t *testing.T) {
	objects := grantObjects(queuedNode{name: "a", source: "c1"}, queuedNode{name: "b"})
	var pending *snapshotv1alpha1.SnapshotNodeCache
	for _, obj := range objects {
		if c, ok := obj.(*snapshotv1alpha1.SnapshotNodeCache); ok && c.Name == "a" {
			pending = c
			pending.Status = snapshotv1alpha1.SnapshotNodeCacheStatus{}
		}
	}
	require.NotNil(t, pending)
	cl := nodeCacheClient(t, objects...).Build()
	_, err := selectAndDispatch(t.Context(), nodeCacheReconciler(cl, 1))
	require.NoError(t, err)
	require.Contains(t, storedGrants(t, cl), "b")
	require.NotContains(t, storedGrants(t, cl), "a")
	pending.Spec.Source = nil
	initialized := pending.DeepCopy()
	initialized.Status.Initialized = true
	require.True(t, schedulingChanged(pending, initialized))
	index, waiting := nextFillIndex(initialized, true, nodeCacheNow)
	require.True(t, waiting)
	require.Zero(t, index)
}

func TestSnapshotNodeCacheReconcilerQueuesTheFills(t *testing.T) {
	const (
		pending = snapshotv1alpha1.NodeCacheCopyPending
		ready   = snapshotv1alpha1.NodeCacheCopyReady
		failed  = snapshotv1alpha1.NodeCacheCopyFailed
	)
	type states = map[string]snapshotv1alpha1.NodeCacheCopyState

	for _, tc := range []struct {
		name  string
		limit int
		nodes []queuedNode
		// want names the copy that has a source after the pass, by node.
		want map[string]string
	}{
		{
			name:  "nodes get a source up to the store limit, in name order",
			limit: 2,
			nodes: []queuedNode{{name: "n1"}, {name: "n2"}, {name: "n3"}},
			want:  map[string]string{"n1": "c1", "n2": "c1"},
		},
		{
			name:  "a node that has a source counts against the limit and keeps it during retries",
			limit: 1,
			nodes: []queuedNode{{name: "n1"}, {name: "n2", source: "c2", states: states{"c2": pending}}},
			want:  map[string]string{"n2": "c2"},
		},
		{
			name:  "a node that is not Ready keeps its fresh Pending source",
			limit: 1,
			nodes: []queuedNode{{name: "n1", notReady: true, source: "c2", states: states{"c2": pending}}, {name: "n2"}},
			want:  map[string]string{"n1": "c2"},
		},
		{
			name:  "a node that is not Ready waits",
			limit: 1,
			nodes: []queuedNode{{name: "n1", notReady: true}, {name: "n2"}},
			want:  map[string]string{"n2": "c1"},
		},
		{
			name:  "a node with a status older than five minutes can fill",
			limit: 1,
			nodes: []queuedNode{{name: "n1", statusAge: 5*time.Minute + time.Second}, {name: "n2", statusAge: 5 * time.Minute}},
			want:  map[string]string{"n1": "c1"},
		},
		{
			name:  "a node that never wrote its status can fill",
			limit: 1,
			nodes: []queuedNode{{name: "n1", statusAge: -1}, {name: "n2"}},
			want:  map[string]string{"n1": "c1"},
		},
		{
			name:  "a Ready copy releases its source before replacement",
			limit: 1,
			nodes: []queuedNode{{name: "n1", source: "c1", states: states{"c1": ready}}, {name: "n2"}},
			want:  map[string]string{"n2": "c1"},
		},
		{
			name:  "a Failed copy frees the place for another node",
			limit: 1,
			nodes: []queuedNode{{name: "n1", source: "c2", states: states{"c1": ready, "c2": failed}}, {name: "n2"}},
			want:  map[string]string{"n2": "c1"},
		},
		{
			name:  "a legacy grant with no timestamp expires",
			limit: 1,
			nodes: []queuedNode{{name: "n1", source: "c1", statusAge: -1}, {name: "n2"}},
			want:  map[string]string{"n2": "c1"},
		},
		{
			name:  "a legacy grant remains at five minutes",
			limit: 1,
			nodes: []queuedNode{{name: "n1"}, {name: "n2", source: "c1", statusAge: 5 * time.Minute}},
			want:  map[string]string{"n2": "c1"},
		},
		{
			name:  "a node that stopped reporting loses its source",
			limit: 1,
			nodes: []queuedNode{{name: "n1", source: "c1", statusAge: 6 * time.Minute}, {name: "n2"}},
			want:  map[string]string{"n2": "c1"},
		},
		{
			name:  "a node with nothing to fill gets no source",
			limit: 2,
			nodes: []queuedNode{{name: "n1", states: states{"c1": ready, "c2": failed}}},
			want:  map[string]string{},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cl := nodeCacheClient(t, grantObjects(tc.nodes...)...).Build()

			result, err := selectAndDispatch(t.Context(), nodeCacheReconciler(cl, tc.limit))
			require.NoError(t, err)

			got := map[string]string{}
			for _, node := range tc.nodes {
				cache, err := getNodeCache(t, cl, node.name)
				require.NoError(t, err)
				for _, entry := range cache.Spec.Snapshots {
					if cache.Spec.Source != nil && cache.Spec.Source.ContentUID == entry.ContentUID {
						require.NotContains(t, got, node.name, "a node has at most one source")
						got[node.name] = entry.ContentName
					}
				}
			}
			assert.Equal(t, tc.want, got)
			assert.Zero(t, result.RequeueAfter, "only dispatch schedules the holder timer")
		})
	}
}

func TestSnapshotNodeCacheUnsourcedFillingBlocksOnlyItsNode(t *testing.T) {
	for _, uid := range []string{"uid-c2", "uid-withdrawn"} {
		t.Run(uid, func(t *testing.T) {
			objects := grantObjects(queuedNode{name: "a"}, queuedNode{name: "b"})
			for _, object := range objects {
				if cache, ok := object.(*snapshotv1alpha1.SnapshotNodeCache); ok && cache.Name == "a" {
					// A Pending candidate precedes Filling in both spec and status.
					cache.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{
						{ContentUID: "uid-c1", State: snapshotv1alpha1.NodeCacheCopyPending},
						{ContentUID: uid, State: snapshotv1alpha1.NodeCacheCopyFilling},
					}
				}
			}
			cl := nodeCacheClient(t, objects...).Build()
			for range 2 {
				_, err := selectAndDispatch(t.Context(), nodeCacheReconciler(cl, 1))
				require.NoError(t, err)
				require.Equal(t, map[string]string{"b": "uid-c1"}, storedGrants(t, cl), "an unsourced Filling row blocks its node without reserving a global slot")
			}
		})
	}
}

func TestSnapshotNodeCacheStateAndStatusCapacity(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		state                 snapshotv1alpha1.NodeCacheCopyState
		rows                  int
		newSource, keepSource bool
		stale, notReady       bool
	}{
		{"no row", "", 0, true, true, false, false},
		{"Pending retry", snapshotv1alpha1.NodeCacheCopyPending, 1, true, true, false, false},
		{"Filling", snapshotv1alpha1.NodeCacheCopyFilling, 1, false, true, false, false},
		{"Ready", snapshotv1alpha1.NodeCacheCopyReady, 1, false, false, false, false},
		{"Removing", snapshotv1alpha1.NodeCacheCopyRemoving, 1, false, false, false, false},
		{"Failed", snapshotv1alpha1.NodeCacheCopyFailed, 1, false, false, false, false},
		{"new UID with one room", "", 499, true, true, false, false},
		{"new UID at capacity", "", 500, false, false, false, false},
		{"Pending reuses its row", snapshotv1alpha1.NodeCacheCopyPending, 500, true, true, false, false},
		{"Filling heartbeat expired", snapshotv1alpha1.NodeCacheCopyFilling, 1, false, false, true, false},
		{"NotReady Filling", snapshotv1alpha1.NodeCacheCopyFilling, 1, false, true, false, true},
		{"Filling at capacity", snapshotv1alpha1.NodeCacheCopyFilling, 500, false, true, false, false},
	} {
		for _, existing := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/existing-%t", tc.name, existing), func(t *testing.T) {
				age := time.Duration(0)
				if tc.stale {
					age = 5*time.Minute + time.Nanosecond
				}
				objects := grantObjects(queuedNode{name: "a", statusAge: age, notReady: tc.notReady})
				objects[0].(*snapshotv1alpha1.SnapshotCachePolicy).Spec.Snapshots[0].Name = "first"
				for _, obj := range objects {
					if cache, ok := obj.(*snapshotv1alpha1.SnapshotNodeCache); ok {
						cache.Spec.Snapshots = cache.Spec.Snapshots[:1]
						if existing {
							cache.Spec.Source = &snapshotv1alpha1.NodeCacheSource{GrantUID: "4d9d7399-6eb9-476b-8eaf-39f03f269a15", ContentUID: cache.Spec.Snapshots[0].ContentUID, From: snapshotv1alpha1.NodeCacheSourceFromStore}
						}
						if tc.state != "" {
							cache.Status.Snapshots = append(cache.Status.Snapshots, snapshotv1alpha1.NodeCacheSnapshotStatus{
								ContentUID: "uid-c1", State: tc.state, Attempts: 1,
								LastFailureTime:    &metav1.Time{Time: nodeCacheNow.Add(-time.Minute)},
								LastTransitionTime: &metav1.Time{Time: nodeCacheNow.Add(-24 * time.Hour)},
							})
						}
						for len(cache.Status.Snapshots) < tc.rows {
							cache.Status.Snapshots = append(cache.Status.Snapshots, snapshotv1alpha1.NodeCacheSnapshotStatus{ContentUID: fmt.Sprintf("removing-%d", len(cache.Status.Snapshots)), State: snapshotv1alpha1.NodeCacheCopyRemoving})
						}
					}
				}
				cl := nodeCacheClient(t, objects...).Build()
				before, err := getNodeCache(t, cl, "a")
				require.NoError(t, err)
				_, err = selectAndDispatch(t.Context(), nodeCacheReconciler(cl, 1))
				require.NoError(t, err)
				after, err := getNodeCache(t, cl, "a")
				require.NoError(t, err)
				want := tc.newSource
				if existing {
					want = tc.keepSource
				}
				assert.Equal(t, want, after.Spec.Source != nil)
				assert.Equal(t, before.Status, after.Status, "the operator never changes agent status")
			})
		}
	}
}
