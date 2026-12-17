// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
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
		Spec: snapshotv1alpha1.SnapshotNodeCacheSpec{Snapshots: []snapshotv1alpha1.NodeCacheSnapshot{
			cacheEntry("team-a", "first", "c1", "p"), cacheEntry("team-a", "second", "c2", "p"),
		}},
	}
	for i := range cache.Spec.Snapshots {
		if cache.Spec.Snapshots[i].ContentName == n.source {
			cache.Spec.Snapshots[i].Source = &snapshotv1alpha1.NodeCacheSource{From: snapshotv1alpha1.NodeCacheSourceFromStore}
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
			name:  "a node that is not Ready waits",
			limit: 1,
			nodes: []queuedNode{{name: "n1", notReady: true}, {name: "n2"}},
			want:  map[string]string{"n2": "c1"},
		},
		{
			name:  "a node with a status older than five minutes waits",
			limit: 1,
			nodes: []queuedNode{{name: "n1", statusAge: 5*time.Minute + time.Second}, {name: "n2", statusAge: 5 * time.Minute}},
			want:  map[string]string{"n2": "c1"},
		},
		{
			name:  "a node that never wrote its status waits",
			limit: 1,
			nodes: []queuedNode{{name: "n1", statusAge: -1}, {name: "n2"}},
			want:  map[string]string{"n2": "c1"},
		},
		{
			name:  "a Ready copy releases its source before replacement",
			limit: 1,
			nodes: []queuedNode{{name: "n1", source: "c1", states: states{"c1": ready}}, {name: "n2"}},
			want:  map[string]string{},
		},
		{
			name:  "a Failed copy frees the place for another node",
			limit: 1,
			nodes: []queuedNode{{name: "n1", source: "c2", states: states{"c1": ready, "c2": failed}}, {name: "n2"}},
			want:  map[string]string{},
		},
		{
			name:  "a node that stopped reporting loses its source",
			limit: 1,
			nodes: []queuedNode{{name: "n1", source: "c1", statusAge: 6 * time.Minute}, {name: "n2"}},
			want:  map[string]string{},
		},
		{
			name:  "a node with nothing to fill gets no source",
			limit: 2,
			nodes: []queuedNode{{name: "n1", states: states{"c1": ready, "c2": failed}}},
			want:  map[string]string{},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			policy := cachePolicy("p", nil, snapshotv1alpha1.CachePolicySnapshot{Namespace: "team-a"})
			first, second := boundSnapshot("team-a", "first", "c1", nil), boundSnapshot("team-a", "second", "c2", nil)
			c1, c2 := readyContent("c1"), readyContent("c2")
			objects := []client.Object{&policy, &first, &second, &c1, &c2}
			for _, node := range tc.nodes {
				objects = append(objects, node.objects()...)
			}
			cl := nodeCacheClient(t, objects...).Build()

			result, err := nodeCacheReconciler(cl, tc.limit).Reconcile(t.Context(), nodeCachePass)
			require.NoError(t, err)

			got := map[string]string{}
			for _, node := range tc.nodes {
				cache, err := getNodeCache(t, cl, node.name)
				require.NoError(t, err)
				for _, entry := range cache.Spec.Snapshots {
					if entry.Source != nil {
						require.NotContains(t, got, node.name, "a node has at most one source")
						got[node.name] = entry.ContentName
					}
				}
			}
			assert.Equal(t, tc.want, got)
			// The next pass comes by itself only while a node has a source.
			wantRequeue := time.Duration(0)
			hadSource := false
			for _, node := range tc.nodes {
				hadSource = hadSource || node.source != ""
			}
			if len(tc.want) > 0 || hadSource {
				wantRequeue = time.Minute
			}
			assert.Equal(t, wantRequeue, result.RequeueAfter)
		})
	}
}
