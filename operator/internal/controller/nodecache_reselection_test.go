// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"fmt"
	"testing"
	"time"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func reselectionReconciler(cl client.Client) *SnapshotNodeCacheReconciler {
	return &SnapshotNodeCacheReconciler{Client: cl}
}

func TestSnapshotNodeCacheReselectionImmediatelyListsSelectedCopy(t *testing.T) {
	for _, tc := range []struct {
		name    string
		state   snapshotv1alpha1.NodeCacheCopyState
		backoff bool
	}{
		{"Ready", snapshotv1alpha1.NodeCacheCopyReady, false},
		{"Removing", snapshotv1alpha1.NodeCacheCopyRemoving, false},
		{"Filling", snapshotv1alpha1.NodeCacheCopyFilling, false},
		{"Pending", snapshotv1alpha1.NodeCacheCopyPending, false},
		{"Pending retry", snapshotv1alpha1.NodeCacheCopyPending, true},
		{"Failed", snapshotv1alpha1.NodeCacheCopyFailed, false},
		{"no row", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			node := cacheNode("n1", nil)
			policy := cachePolicy("p", nil, snapshotv1alpha1.CachePolicySnapshot{Namespace: "team-a"})
			first, second := boundSnapshot("team-a", "first", "c1", nil), boundSnapshot("team-a", "second", "c2", nil)
			c1, c2 := readyContent("c1"), readyContent("c2")
			// c1 was withdrawn; its agent-owned row can outlive that selection.
			cache := &snapshotv1alpha1.SnapshotNodeCache{ObjectMeta: metav1.ObjectMeta{Name: "n1", UID: "cache"}, Spec: snapshotv1alpha1.SnapshotNodeCacheSpec{Snapshots: []snapshotv1alpha1.NodeCacheSnapshot{cacheEntry("team-a", "second", "c2", "p")}}}
			if tc.state != "" {
				row := snapshotv1alpha1.NodeCacheSnapshotStatus{ContentUID: "uid-c1", State: tc.state, LastTransitionTime: &metav1.Time{Time: time.Date(2026, 12, 14, 9, 0, 0, 0, time.UTC)}}
				if tc.backoff {
					row.Attempts = 1
					row.LastFailureTime = &metav1.Time{Time: time.Date(2026, 12, 15, 9, 0, 0, 0, time.UTC)}
				}
				cache.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{row}
			}
			cl := nodeCacheClient(t, &node, &policy, &first, &second, &c1, &c2, cache).Build()
			before, err := getNodeCache(t, cl, "n1")
			require.NoError(t, err)
			_, err = reselectionReconciler(cl).Reconcile(t.Context(), nodeCachePass)
			require.NoError(t, err)
			stored, err := getNodeCache(t, cl, "n1")
			require.NoError(t, err)
			require.Equal(t, []snapshotv1alpha1.NodeCacheSnapshot{cacheEntry("team-a", "first", "c1", "p"), cacheEntry("team-a", "second", "c2", "p")}, stored.Spec.Snapshots)
			require.Equal(t, before.Status, stored.Status)
			require.Equal(t, before.UID, stored.UID)
		})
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
	stored, err := getNodeCache(t, cl, "n1")
	require.NoError(t, err)
	require.Len(t, stored.Spec.Snapshots, 500)
	require.Equal(t, int32(1), stored.Spec.UnlistedSnapshotCount)
	require.Equal(t, "uid-copy-000", stored.Spec.Snapshots[0].ContentUID)
	require.Equal(t, "uid-copy-499", stored.Spec.Snapshots[499].ContentUID)
	require.Nil(t, stored.Spec.Snapshots[0].Source)
	require.Len(t, stored.Status.Snapshots, 1)
	// A same-name replacement has no removal history from the previous UID.
	require.NoError(t, cl.Delete(t.Context(), stored))
	replacement := &snapshotv1alpha1.SnapshotNodeCache{ObjectMeta: metav1.ObjectMeta{Name: "n1", UID: "replacement"}}
	require.NoError(t, cl.Create(t.Context(), replacement))
	_, err = reselectionReconciler(cl).Reconcile(t.Context(), nodeCachePass)
	require.NoError(t, err)
	stored, err = getNodeCache(t, cl, "n1")
	require.NoError(t, err)
	require.Len(t, stored.Spec.Snapshots, 500)
	require.Equal(t, int32(1), stored.Spec.UnlistedSnapshotCount)
	require.Equal(t, "uid-copy-000", stored.Spec.Snapshots[0].ContentUID)
	require.Equal(t, replacement.UID, stored.UID)
}
