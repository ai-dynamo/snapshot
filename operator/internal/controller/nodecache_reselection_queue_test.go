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
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestSnapshotNodeCacheQueueReselectsDuringRemoval(t *testing.T) {
	for _, restart := range []bool{false, true} {
		t.Run(fmt.Sprintf("restart-%t", restart), func(t *testing.T) {
			cl := nodeCacheClient(t, grantObjects(queuedNode{name: "n1", states: map[string]snapshotv1alpha1.NodeCacheCopyState{"c1": snapshotv1alpha1.NodeCacheCopyRemoving}})...).Build()
			current, err := getNodeCache(t, cl, "n1")
			require.NoError(t, err)
			current.Spec.Snapshots = current.Spec.Snapshots[1:]
			require.NoError(t, cl.Update(t.Context(), current))
			r := nodeCacheReconciler(cl, 1)
			_, err = r.Reconcile(t.Context(), nodeCachePass)
			require.NoError(t, err)
			held, err := getNodeCache(t, cl, "n1")
			require.NoError(t, err)
			require.Len(t, held.Spec.Snapshots, 2)
			assert.Equal(t, "uid-c1", held.Spec.Snapshots[0].ContentUID)
			assert.Nil(t, held.Spec.Snapshots[0].Source)
			require.NotNil(t, held.Spec.Snapshots[1].Source)
			// Removing blocks only c1. Once its row is gone and c2 completes,
			// c1 can fill on a pass after the confirmed release of c2.
			held.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{{ContentUID: "uid-c2", State: snapshotv1alpha1.NodeCacheCopyReady}}
			require.NoError(t, cl.Status().Update(t.Context(), held))
			if restart {
				r = nodeCacheReconciler(cl, 1)
			}
			_, err = r.Reconcile(t.Context(), nodeCachePass)
			require.NoError(t, err)
			assert.Empty(t, storedGrants(t, cl))
			if restart {
				r = nodeCacheReconciler(cl, 1)
			}
			_, err = r.Reconcile(t.Context(), nodeCachePass)
			require.NoError(t, err)
			assert.Equal(t, map[string]string{"n1": "uid-c1"}, storedGrants(t, cl))
		})
	}
}

func TestSnapshotNodeCacheSelectionUsesOnlyLiveSources(t *testing.T) {
	for _, liveSource := range []string{"", "c2", "absent"} {
		t.Run("live-"+liveSource, func(t *testing.T) {
			objects := grantObjects(queuedNode{name: "n1", source: "c1", statusAge: -1})
			for _, object := range objects {
				if cache, ok := object.(*snapshotv1alpha1.SnapshotNodeCache); ok {
					cache.Spec.Snapshots[0].Policies = []string{"old-policy"}
				}
			}
			liveObjects := grantObjects(queuedNode{name: "n1", source: liveSource, statusAge: -1})
			for _, object := range liveObjects {
				if cache, ok := object.(*snapshotv1alpha1.SnapshotNodeCache); ok {
					cache.Spec.Snapshots[0].Policies = []string{"old-policy"}
				}
			}
			if liveSource == "absent" {
				liveObjects = liveObjects[:len(liveObjects)-1]
			}
			live := nodeCacheClient(t, liveObjects...).Build()
			var selectedSource string
			cached := nodeCacheClient(t, objects...).WithInterceptorFuncs(interceptor.Funcs{
				Update: func(ctx context.Context, _ client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
					cache := obj.(*snapshotv1alpha1.SnapshotNodeCache)
					if len(cache.Spec.Snapshots[0].Policies) == 1 && cache.Spec.Snapshots[0].Policies[0] == "p" && selectedSource == "" {
						selectedSource = "none"
						if i := sourceIndex(cache.Spec.Snapshots); i >= 0 {
							selectedSource = cache.Spec.Snapshots[i].ContentName
						}
					}
					return live.Update(ctx, obj, opts...)
				},
				Create: func(ctx context.Context, _ client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
					selectedSource = "none"
					cache := obj.(*snapshotv1alpha1.SnapshotNodeCache)
					if i := sourceIndex(cache.Spec.Snapshots); i >= 0 {
						selectedSource = cache.Spec.Snapshots[i].ContentName
					}
					return live.Create(ctx, obj, opts...)
				},
			}).Build()
			before, err := getNodeCache(t, cached, "n1")
			require.NoError(t, err)
			r := nodeCacheReconciler(cached, 1)
			r.NonCacheReadClient = live
			_, err = r.Reconcile(t.Context(), nodeCachePass)
			require.NoError(t, err)
			wantSource := "none"
			if liveSource == "c2" {
				wantSource = "c2"
			}
			require.Equal(t, wantSource, selectedSource, "selection preserves only the live source, including recreation")
			stored, err := getNodeCache(t, live, "n1")
			require.NoError(t, err)
			require.Len(t, stored.Spec.Snapshots, 2)
			require.Empty(t, storedGrants(t, live))
			after, err := getNodeCache(t, cached, "n1")
			require.NoError(t, err)
			assert.Equal(t, before, after, "the cached object must remain immutable")
		})
	}
}
