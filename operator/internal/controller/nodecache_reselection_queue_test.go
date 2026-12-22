// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"fmt"
	"testing"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSnapshotNodeCacheQueueReselectsDuringRemoval(t *testing.T) {
	for _, tc := range []struct {
		state    snapshotv1alpha1.NodeCacheCopyState
		attempts int32
	}{
		{snapshotv1alpha1.NodeCacheCopyRemoving, 0},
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
			require.Len(t, held.Spec.Snapshots, 2)
			assert.Equal(t, "uid-c1", held.Spec.Snapshots[0].ContentUID)
			assert.Nil(t, held.Spec.Snapshots[0].Source)
			require.NotNil(t, held.Spec.Snapshots[1].Source)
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
