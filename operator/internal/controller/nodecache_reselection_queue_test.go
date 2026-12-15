// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"fmt"
	"testing"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestSnapshotNodeCacheQueueKeepsRemovalAbsentUntilClearance(t *testing.T) {
	for _, tc := range []struct {
		state    snapshotv1alpha1.NodeCacheCopyState
		attempts int32
	}{
		{snapshotv1alpha1.NodeCacheCopyReady, 0}, {snapshotv1alpha1.NodeCacheCopyPending, 0}, {snapshotv1alpha1.NodeCacheCopyPending, 2},
	} {
		t.Run(fmt.Sprintf("%s/attempts-%d", tc.state, tc.attempts), func(t *testing.T) {
			objects := grantObjects(queuedNode{name: "n1", statusAge: 0, states: map[string]snapshotv1alpha1.NodeCacheCopyState{"c1": tc.state}})
			cl := nodeCacheClient(t, objects...).Build()
			current, err := getNodeCache(t, cl, "n1")
			require.NoError(t, err)
			current.Status.Snapshots[0].Attempts = tc.attempts
			require.NoError(t, cl.Status().Update(t.Context(), current))
			current.Spec.Snapshots = current.Spec.Snapshots[1:]
			require.NoError(t, cl.Update(t.Context(), current))
			_, err = nodeCacheReconciler(cl, 1).Reconcile(t.Context(), nodeCachePass)
			require.NoError(t, err)
			held, err := getNodeCache(t, cl, "n1")
			require.NoError(t, err)
			require.Len(t, held.Spec.Snapshots, 1)
			assert.Equal(t, "uid-c2", held.Spec.Snapshots[0].ContentUID)
			require.NotNil(t, held.Spec.Snapshots[0].Source)
			// The unrelated copy uses the normal grant while the first is being removed.
			held.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{{ContentUID: "uid-c2", State: snapshotv1alpha1.NodeCacheCopyReady}}
			require.NoError(t, cl.Status().Update(t.Context(), held))
			_, err = nodeCacheReconciler(cl, 1).Reconcile(t.Context(), nodeCachePass)
			require.NoError(t, err)
			// Releasing c2's stored grant cannot fund another grant in the same pass.
			assert.Empty(t, storedGrants(t, cl))
			_, err = nodeCacheReconciler(cl, 1).Reconcile(t.Context(), nodeCachePass)
			require.NoError(t, err)
			assert.Equal(t, map[string]string{"n1": "uid-c1"}, storedGrants(t, cl))
		})
	}
}

func TestSnapshotNodeCacheReselectionUsesLiveRemovalState(t *testing.T) {
	for _, tc := range []struct {
		state    snapshotv1alpha1.NodeCacheCopyState
		attempts int32
	}{
		{snapshotv1alpha1.NodeCacheCopyReady, 0}, {snapshotv1alpha1.NodeCacheCopyPending, 0}, {snapshotv1alpha1.NodeCacheCopyPending, 2},
	} {
		t.Run(fmt.Sprintf("%s/attempts-%d", tc.state, tc.attempts), func(t *testing.T) {
			node := cacheNode("n1", nil)
			policy := cachePolicy("p", nil, snapshotv1alpha1.CachePolicySnapshot{Namespace: "team-a"})
			snapshot := boundSnapshot("team-a", "first", "c1", nil)
			content := readyContent("c1")
			current := &snapshotv1alpha1.SnapshotNodeCache{ObjectMeta: metav1.ObjectMeta{Name: "n1", UID: "cache"}, Status: snapshotv1alpha1.SnapshotNodeCacheStatus{UpdatedAt: &metav1.Time{Time: nodeCacheNow}, Snapshots: []snapshotv1alpha1.NodeCacheSnapshotStatus{{ContentUID: "uid-c1", State: tc.state, Attempts: tc.attempts}}}}
			live := nodeCacheClient(t, &node, &policy, &snapshot, &content, current).Build()
			stale := current.DeepCopy()
			stale.Spec.Snapshots = []snapshotv1alpha1.NodeCacheSnapshot{cacheEntry("team-a", "first", "c1", "p")}
			cached := nodeCacheClient(t, &node, &policy, &snapshot, &content, stale).WithInterceptorFuncs(interceptor.Funcs{Update: func(ctx context.Context, _ client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				return live.Update(ctx, obj, opts...)
			}}).Build()
			r := nodeCacheReconciler(cached, 1)
			r.NonCacheReadClient = live
			_, err := r.Reconcile(t.Context(), nodeCachePass)
			require.NoError(t, err)
			held, err := getNodeCache(t, live, "n1")
			require.NoError(t, err)
			assert.Empty(t, held.Spec.Snapshots)
			held.Status.Snapshots = nil
			require.NoError(t, live.Status().Update(t.Context(), held))
			r = nodeCacheReconciler(cached, 1)
			r.NonCacheReadClient = live
			_, err = r.Reconcile(t.Context(), nodeCachePass)
			require.NoError(t, err)
			assert.Equal(t, map[string]string{"n1": "uid-c1"}, storedGrants(t, live))
		})
	}
}
