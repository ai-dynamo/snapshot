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
	apierrors "k8s.io/apimachinery/pkg/api/errors"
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
			_, err = selectAndDispatch(t.Context(), r)
			require.NoError(t, err)
			held, err := getNodeCache(t, cl, "n1")
			require.NoError(t, err)
			require.Len(t, held.Spec.Snapshots, 2)
			assert.Equal(t, "uid-c1", held.Spec.Snapshots[0].ContentUID)
			require.NotNil(t, held.Spec.Source)
			assert.Equal(t, "uid-c2", held.Spec.Source.ContentUID)
			// Removing blocks only c1. Once its row is gone and c2 completes,
			// the confirmed release of c2 lets c1 fill immediately.
			held.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{{ContentUID: "uid-c2", State: snapshotv1alpha1.NodeCacheCopyReady}}
			require.NoError(t, cl.Status().Update(t.Context(), held))
			if restart {
				r = nodeCacheReconciler(cl, 1)
			}
			_, err = selectAndDispatch(t.Context(), r)
			require.NoError(t, err)
			assert.Equal(t, map[string]string{"n1": "uid-c1"}, storedGrants(t, cl))
			if restart {
				r = nodeCacheReconciler(cl, 1)
			}
			_, err = selectAndDispatch(t.Context(), r)
			require.NoError(t, err)
			assert.Equal(t, map[string]string{"n1": "uid-c1"}, storedGrants(t, cl))
		})
	}
}

func TestSnapshotNodeCacheStaleSelectionRetriesWithTheCurrentGrant(t *testing.T) {
	for _, source := range []string{"", "c2", "absent"} {
		t.Run("live-"+source, func(t *testing.T) {
			ctx := t.Context()
			cl := nodeCacheClient(t, grantObjects(queuedNode{name: "n1", source: "c1"})...).Build()
			stale, err := getNodeCache(t, cl, "n1")
			require.NoError(t, err)
			stale.Spec.Snapshots[0].Policies = []string{"old-policy"}
			require.NoError(t, cl.Update(ctx, stale))
			current := stale.DeepCopy()
			if source == "absent" {
				require.NoError(t, cl.Delete(ctx, current))
			} else {
				current.Spec.Source = nil
				if source == "c2" {
					current.Spec.Source = &snapshotv1alpha1.NodeCacheSource{GrantUID: "4d9d7399-6eb9-476b-8eaf-39f03f269a15", ContentUID: "uid-c2", From: snapshotv1alpha1.NodeCacheSourceFromStore}
				}
				require.NoError(t, cl.Update(ctx, current))
			}
			r := nodeCacheReconciler(interceptor.NewClient(cl, interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, k client.ObjectKey, o client.Object, opts ...client.GetOption) error {
				if cache, ok := o.(*snapshotv1alpha1.SnapshotNodeCache); ok {
					stale.DeepCopyInto(cache)
					return nil
				}
				return c.Get(ctx, k, o, opts...)
			}}), 1)
			request := nodeCacheRequest(nodeCacheNodeWork, "n1")
			_, err = r.Reconcile(ctx, request)
			if source == "absent" {
				require.True(t, apierrors.IsNotFound(err))
			} else {
				require.True(t, apierrors.IsConflict(err))
			}
			r.Client = cl
			_, err = r.Reconcile(ctx, request)
			require.NoError(t, err)
			stored, err := getNodeCache(t, cl, "n1")
			require.NoError(t, err)
			require.Equal(t, []string{"p"}, stored.Spec.Snapshots[0].Policies)
			if source == "c2" {
				require.Equal(t, current.Spec.Source, stored.Spec.Source)
			} else {
				require.Nil(t, stored.Spec.Source)
			}
		})
	}
}
