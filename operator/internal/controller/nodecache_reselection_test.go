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
	ctrl "sigs.k8s.io/controller-runtime"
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
	require.Nil(t, stored.Spec.Source)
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

func TestNodeCacheImportSelectionLimit(t *testing.T) {
	const limit = snapshotv1alpha1.NodeCacheMaxSnapshots
	for _, tc := range []struct {
		name                        string
		unresolved, valid, overflow int
	}{
		{"last valid copy keeps its grant", 1, limit, 0},
		{"unresolved imports cannot crowd out all copies", limit, 1, 0},
		{"only valid copies count toward overflow", 1, limit + 1, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			node := cacheNode("n1", nil)
			policy := cachePolicy("p", nil, snapshotv1alpha1.CachePolicySnapshot{Namespace: "team-a"})
			objects := []client.Object{&node, &policy}
			for i := range tc.unresolved {
				name := fmt.Sprintf("bad-%03d", i)
				snapshot := boundSnapshot("team-a", name, name, nil)
				content := readyContent(name)
				content.Spec.Source = nil
				objects = append(objects, &snapshot, &content)
			}
			var want []snapshotv1alpha1.NodeCacheSnapshot
			for i := range tc.valid {
				name := fmt.Sprintf("copy-%03d", i)
				snapshot := boundSnapshot("team-a", name, name, nil)
				content := readyContent(name)
				objects = append(objects, &snapshot, &content)
				if i < limit {
					want = append(want, cacheEntry("team-a", name, name, "p"))
				}
			}
			alias := boundSnapshot("team-a", "second-name", "copy-000", nil)
			last := want[len(want)-1]
			grant := &snapshotv1alpha1.NodeCacheSource{GrantUID: "4d9d7399-6eb9-476b-8eaf-39f03f269a15", ContentUID: last.ContentUID, From: snapshotv1alpha1.NodeCacheSourceFromStore}
			cache := &snapshotv1alpha1.SnapshotNodeCache{
				ObjectMeta: metav1.ObjectMeta{Name: node.Name},
				Spec:       snapshotv1alpha1.SnapshotNodeCacheSpec{Snapshots: []snapshotv1alpha1.NodeCacheSnapshot{last}, Source: grant},
			}
			objects = append(objects, &alias, cache)
			for _, request := range []ctrl.Request{nodeCachePass, nodeCacheRequest(nodeCacheNodeWork, node.Name)} {
				cl := nodeCacheClient(t, objects...).Build()
				_, err := reselectionReconciler(cl).Reconcile(t.Context(), request)
				require.NoError(t, err)
				got, err := getNodeCache(t, cl, node.Name)
				require.NoError(t, err)
				require.EqualValues(t, tc.overflow, got.Spec.UnlistedSnapshotCount)
				require.Equal(t, want, got.Spec.Snapshots)
				require.Equal(t, grant, got.Spec.Source)
			}
		})
	}
}

func TestNodeCacheImportUsesOnlyTheNodesKnownDirectory(t *testing.T) {
	a, b := cacheNode("a", nil), cacheNode("b", nil)
	policy := cachePolicy("p", nil, snapshotv1alpha1.CachePolicySnapshot{Namespace: "team-a"})
	snapshot := boundSnapshot("team-a", "import", "c1", nil)
	imported := readyContent("c1")
	imported.Spec.Source = nil
	known := cacheEntry("team-a", "import", "c1", "p")
	known.ArtifactUID = "original"
	cache := &snapshotv1alpha1.SnapshotNodeCache{ObjectMeta: metav1.ObjectMeta{Name: a.Name}}
	cache.Spec.Snapshots = []snapshotv1alpha1.NodeCacheSnapshot{known}
	cl := nodeCacheClient(t, &a, &b, &policy, &snapshot, &imported, cache).Build()
	r := reselectionReconciler(cl)
	_, err := r.Reconcile(t.Context(), nodeCachePass)
	require.NoError(t, err)
	first, err := getNodeCache(t, cl, a.Name)
	require.NoError(t, err)
	require.Equal(t, []snapshotv1alpha1.NodeCacheSnapshot{known}, first.Spec.Snapshots)
	second, err := getNodeCache(t, cl, b.Name)
	require.NoError(t, err)
	require.Empty(t, second.Spec.Snapshots)

	imported.Status.Storage = &snapshotv1alpha1.CheckpointStorageStatus{Artifacts: []snapshotv1alpha1.PublishedContainerArtifact{
		{ContainerName: "main", ArtifactHandle: "artifacts/original/containers/main"},
	}}
	require.NoError(t, cl.Update(t.Context(), &imported))
	_, err = r.Reconcile(t.Context(), nodeCachePass)
	require.NoError(t, err)
	for _, name := range []string{a.Name, b.Name} {
		got, err := getNodeCache(t, cl, name)
		require.NoError(t, err)
		require.Equal(t, []snapshotv1alpha1.NodeCacheSnapshot{known}, got.Spec.Snapshots)
	}
}
