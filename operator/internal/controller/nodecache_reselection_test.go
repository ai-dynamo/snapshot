// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"fmt"
	"testing"
	"time"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func reselectionReconciler(cl client.Client) *SnapshotNodeCacheReconciler {
	return &SnapshotNodeCacheReconciler{Client: cl}
}

func TestSnapshotNodeCacheReselectionWaitsForPersistedReadyRemoval(t *testing.T) {
	node := cacheNode("n1", nil)
	policy := cachePolicy("p", nil, snapshotv1alpha1.CachePolicySnapshot{Namespace: "team-a"})
	first := boundSnapshot("team-a", "first", "c1", nil)
	second := boundSnapshot("team-a", "second", "c2", nil)
	c1, c2 := readyContent("c1"), readyContent("c2")
	cl := nodeCacheClient(t, &node, &policy, &first, &second, &c1, &c2).Build()
	r := reselectionReconciler(cl)
	_, err := r.Reconcile(t.Context(), nodeCachePass)
	require.NoError(t, err)
	cache, err := getNodeCache(t, cl, "n1")
	require.NoError(t, err)
	cache.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{{ContentUID: "uid-c1", State: snapshotv1alpha1.NodeCacheCopyReady}}
	require.NoError(t, cl.Status().Update(t.Context(), cache))
	// Persist withdrawal first; changing policy alone is not a removal marker.
	require.NoError(t, cl.Delete(t.Context(), &first))
	_, err = r.Reconcile(t.Context(), nodeCachePass)
	require.NoError(t, err)
	cache, err = getNodeCache(t, cl, "n1")
	require.NoError(t, err)
	require.Len(t, cache.Spec.Snapshots, 1)
	replacementAlias := boundSnapshot("team-a", "reselected", "c1", nil)
	require.NoError(t, cl.Create(t.Context(), &replacementAlias))
	r = reselectionReconciler(cl)
	_, err = r.Reconcile(t.Context(), nodeCachePass)
	require.NoError(t, err)
	held, err := getNodeCache(t, cl, "n1")
	require.NoError(t, err)
	require.Len(t, held.Spec.Snapshots, 1)
	assert.Equal(t, "uid-c2", held.Spec.Snapshots[0].ContentUID)
	assert.Equal(t, cache.Status, held.Status)
	held.Status.Snapshots = nil
	require.NoError(t, cl.Status().Update(t.Context(), held))
	_, err = reselectionReconciler(cl).Reconcile(t.Context(), nodeCachePass)
	require.NoError(t, err)
	admitted, err := getNodeCache(t, cl, "n1")
	require.NoError(t, err)
	require.Len(t, admitted.Spec.Snapshots, 2)
	assert.ElementsMatch(t, []string{"uid-c1", "uid-c2"}, []string{admitted.Spec.Snapshots[0].ContentUID, admitted.Spec.Snapshots[1].ContentUID})
}

func TestSnapshotNodeCacheReselectionKeepsActiveAndBackoffCopies(t *testing.T) {
	for _, tc := range []struct {
		name             string
		state            snapshotv1alpha1.NodeCacheCopyState
		current, backoff bool
	}{
		{"withdrawn backoff", snapshotv1alpha1.NodeCacheCopyPending, false, true},
		{"selected start", snapshotv1alpha1.NodeCacheCopyPending, true, false},
		{"selected backoff", snapshotv1alpha1.NodeCacheCopyPending, true, true},
		{"selected Ready", snapshotv1alpha1.NodeCacheCopyReady, true, false},
		{"withdrawn Failed", snapshotv1alpha1.NodeCacheCopyFailed, false, false},
		{"no status", "", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			node := cacheNode("n1", nil)
			policy := cachePolicy("p", nil, snapshotv1alpha1.CachePolicySnapshot{Namespace: "team-a"})
			snapshot := boundSnapshot("team-a", "alias", "c1", nil)
			content := readyContent("c1")
			cache := &snapshotv1alpha1.SnapshotNodeCache{ObjectMeta: metav1.ObjectMeta{Name: "n1", UID: "cache"}}
			if tc.state != "" {
				row := snapshotv1alpha1.NodeCacheSnapshotStatus{ContentUID: "uid-c1", State: tc.state}
				if tc.backoff {
					row.Attempts = 1
					stamp := metav1.NewTime(time.Date(2026, 12, 15, 9, 0, 0, 0, time.UTC))
					row.LastFailureTime = &stamp
				}
				cache.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{row}
			}
			if tc.current {
				cache.Spec.Snapshots = []snapshotv1alpha1.NodeCacheSnapshot{cacheEntry("team-a", "previous-alias", "c1", "previous-policy")}
			}
			cl := nodeCacheClient(t, &node, &policy, &snapshot, &content, cache).Build()
			_, err := reselectionReconciler(cl).Reconcile(t.Context(), nodeCachePass)
			require.NoError(t, err)
			stored, err := getNodeCache(t, cl, "n1")
			require.NoError(t, err)
			require.Len(t, stored.Spec.Snapshots, 1)
			assert.Equal(t, "alias", stored.Spec.Snapshots[0].Name)
		})
	}
}

func TestSnapshotNodeCacheReselectionHoldsWithdrawnStartedPending(t *testing.T) {
	for _, attempts := range []int32{0, 2} {
		for _, stillSelected := range []bool{true, false} {
			t.Run(fmt.Sprintf("attempts-%d/selected-%t", attempts, stillSelected), func(t *testing.T) {
				node := cacheNode("n1", nil)
				policy := cachePolicy("p", nil, snapshotv1alpha1.CachePolicySnapshot{Namespace: "team-a"})
				snapshot := boundSnapshot("team-a", "first", "c1", nil)
				content := readyContent("c1")
				cache := &snapshotv1alpha1.SnapshotNodeCache{ObjectMeta: metav1.ObjectMeta{Name: "n1", UID: "cache"}, Status: snapshotv1alpha1.SnapshotNodeCacheStatus{Snapshots: []snapshotv1alpha1.NodeCacheSnapshotStatus{{ContentUID: "uid-c1", State: snapshotv1alpha1.NodeCacheCopyPending, Attempts: attempts}}}}
				cl := nodeCacheClient(t, &node, &policy, &snapshot, &content, cache).Build()
				_, err := reselectionReconciler(cl).Reconcile(t.Context(), nodeCachePass)
				require.NoError(t, err)
				held, err := getNodeCache(t, cl, "n1")
				require.NoError(t, err)
				assert.Empty(t, held.Spec.Snapshots)
				assert.Equal(t, cache.Status, held.Status)
				require.NoError(t, cl.Delete(t.Context(), &snapshot))
				alias := boundSnapshot("team-a", "current-alias", "c1", nil)
				require.NoError(t, cl.Create(t.Context(), &alias))
				_, err = reselectionReconciler(cl).Reconcile(t.Context(), nodeCachePass)
				require.NoError(t, err)
				held, err = getNodeCache(t, cl, "n1")
				require.NoError(t, err)
				assert.Empty(t, held.Spec.Snapshots)
				if !stillSelected {
					require.NoError(t, cl.Delete(t.Context(), &alias))
				}
				held.Status.Snapshots = nil
				require.NoError(t, cl.Status().Update(t.Context(), held))
				_, err = reselectionReconciler(cl).Reconcile(t.Context(), nodeCachePass)
				require.NoError(t, err)
				current, err := getNodeCache(t, cl, "n1")
				require.NoError(t, err)
				if stillSelected {
					require.Len(t, current.Spec.Snapshots, 1)
					assert.Equal(t, "current-alias", current.Spec.Snapshots[0].Name)
				} else {
					assert.Empty(t, current.Spec.Snapshots)
				}
			})
		}
	}
}

func TestSnapshotNodeCacheReselectionKeepsCapAndOverflow(t *testing.T) {
	node := cacheNode("n1", nil)
	policy := cachePolicy("p", nil, snapshotv1alpha1.CachePolicySnapshot{Namespace: "team-a"})
	objects := []client.Object{&node, &policy}
	for i := 0; i < 501; i++ {
		name := fmt.Sprintf("copy-%03d", i)
		snapshot := boundSnapshot("team-a", name, name, nil)
		content := readyContent(name)
		objects = append(objects, &snapshot, &content)
	}
	cache := &snapshotv1alpha1.SnapshotNodeCache{ObjectMeta: metav1.ObjectMeta{Name: "n1", UID: "cache"}, Status: snapshotv1alpha1.SnapshotNodeCacheStatus{Snapshots: []snapshotv1alpha1.NodeCacheSnapshotStatus{{ContentUID: "uid-copy-000", State: snapshotv1alpha1.NodeCacheCopyReady}}}}
	objects = append(objects, cache)
	cl := nodeCacheClient(t, objects...).Build()
	_, err := reselectionReconciler(cl).Reconcile(t.Context(), nodeCachePass)
	require.NoError(t, err)
	held, err := getNodeCache(t, cl, "n1")
	require.NoError(t, err)
	assert.Equal(t, 499, len(held.Spec.Snapshots))
	assert.Equal(t, int32(1), held.Spec.UnlistedSnapshotCount)
	for _, entry := range held.Spec.Snapshots {
		assert.NotEqual(t, "uid-copy-000", entry.ContentUID)
		assert.NotEqual(t, "uid-copy-500", entry.ContentUID)
	}
	require.NoError(t, cl.Delete(t.Context(), held))
	recreated := &snapshotv1alpha1.SnapshotNodeCache{ObjectMeta: metav1.ObjectMeta{Name: "n1", UID: "replacement"}}
	require.NoError(t, cl.Create(t.Context(), recreated))
	_, err = reselectionReconciler(cl).Reconcile(t.Context(), nodeCachePass)
	require.NoError(t, err)
	stored, err := getNodeCache(t, cl, "n1")
	require.NoError(t, err)
	require.Equal(t, 500, len(stored.Spec.Snapshots))
	assert.Equal(t, "uid-copy-000", stored.Spec.Snapshots[0].ContentUID)
	assert.Equal(t, int32(1), stored.Spec.UnlistedSnapshotCount)
}
