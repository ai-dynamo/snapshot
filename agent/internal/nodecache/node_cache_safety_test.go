// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func readNodeCache(t *testing.T, h *cacheHarness) *snapshotv1alpha1.SnapshotNodeCache {
	o := &snapshotv1alpha1.SnapshotNodeCache{}
	require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: "node-a"}, o))
	return o
}

func TestCacheFullTableDefersFillUntilRemoval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(true)
		a := obj.Spec.Snapshots[0]
		b := a
		b.ContentUID = "other"
		b.ArtifactUID = "other"
		b.ContentName = "other"
		b.Name = "other"
		obj.Spec.Snapshots = append(obj.Spec.Snapshots, b)
		for i := 0; i < 499; i++ {
			s := a
			s.ContentUID = fmt.Sprintf("prev-%d", i)
			s.ArtifactUID = s.ContentUID
			s.Name = s.ContentUID
			s.ContentName = s.ContentUID
			if i > 0 {
				obj.Spec.Snapshots = append(obj.Spec.Snapshots, s)
			}
			row := snapshotv1alpha1.NodeCacheSnapshotStatus{ContentUID: s.ContentUID, Name: s.Name, Namespace: s.Namespace, State: snapshotv1alpha1.NodeCacheCopyReady, ArtifactUID: s.ContentUID, Size: resource.NewQuantity(1, resource.BinarySI)}
			obj.Status.Snapshots = append(obj.Status.Snapshots, row)
		}
		var rejected atomic.Int32
		h := newCacheHarness(t, obj, content, interceptor.Funcs{SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, o client.Object, p client.Patch, opts ...client.SubResourcePatchOption) error {
			if len(o.(*snapshotv1alpha1.SnapshotNodeCache).Status.Snapshots) > 500 {
				rejected.Add(1)
				return errors.New("more than 500 rows")
			}
			return cl.SubResource(sub).Patch(ctx, o, p, opts...)
		}})
		other := content.DeepCopy()
		other.Name = "other"
		other.UID = "other"
		other.ResourceVersion = ""
		require.NoError(t, h.client.Create(context.Background(), other))
		h.broker.delete = func(context.Context, string) error { return nil }
		h.start()
		h.call("clean")
		synctest.Wait()
		h.grant(1)
		for range 3 {
			h.tick(time.Minute)
			synctest.Wait()
		}
		require.Zero(t, rejected.Load())
		live := readNodeCache(t, h)
		require.Len(t, live.Status.Snapshots, 500)
		require.Nil(t, cacheRow(live, "prev-0"))
		for _, uid := range []string{"other", "content-uid"} {
			require.Equal(t, snapshotv1alpha1.NodeCacheCopyReady, cacheRow(live, uid).State)
		}
	})
}

func TestCacheAbortFailurePreservesSizeRefusal(t *testing.T) {
	for _, attempts := range []int32{0, 2} {
		synctest.Test(t, func(t *testing.T) {
			obj, content := cacheFixture(true)
			if attempts != 0 {
				row := cachePending(obj.Spec.Snapshots[0], nil)
				row.Attempts = attempts
				obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{*row}
			}
			h := newCacheHarness(t, obj, content, interceptor.Funcs{})
			h.broker.stage = func(ctx context.Context, r FillRequest) (uint64, error) { return 0, errCacheSizeLimit }
			h.broker.abort = func(context.Context) error { return errors.New("broker unavailable") }
			h.start()
			h.call("clean")
			synctest.Wait()
			row := cacheRow(readNodeCache(t, h), "content-uid")
			require.Equal(t, attempts, row.Attempts)
			require.Equal(t, []string{"clean", "stage", "abort"}, cacheOperations(h.broker))
			require.Equal(t, snapshotv1alpha1.NodeCacheCopySizeLimit, row.Reason)
		})
	}
}

func TestCacheWithdrawalWithFailedAbortPreservesHistory(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(true)
		pending := cachePending(obj.Spec.Snapshots[0], nil)
		pending.Attempts = 2
		obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{*pending}
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		h.broker.stage = func(ctx context.Context, _ FillRequest) (uint64, error) { <-ctx.Done(); return 0, ctx.Err() }
		h.broker.abort = func(context.Context) error { return errors.New("abort reply lost") }
		h.start()
		h.call("stage")
		h.edit(withdrawCacheGrant)
		synctest.Wait()
		row := cacheRow(readNodeCache(t, h), "content-uid")
		require.Equal(t, snapshotv1alpha1.NodeCacheCopyPending, row.State)
		require.EqualValues(t, 2, row.Attempts)
		require.Equal(t, []string{"clean", "stage", "abort", "clean"}, cacheOperations(h.broker))
		require.Empty(t, h.events)
	})
}

func TestCacheSelectionDuringStageWaitsForGrant(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(true)
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		other := content.DeepCopy()
		other.Name, other.UID, other.ResourceVersion = "late", "late", ""
		require.NoError(t, h.client.Create(context.Background(), other))
		writeManagedCopy(t, h.broker.basePath, "late", "late", "main")
		release := make(chan struct{})
		h.broker.stage = func(ctx context.Context, r FillRequest) (uint64, error) {
			select {
			case <-release:
				return r.FreeBytes, nil
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		}
		h.start()
		h.call("stage")
		h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) {
			s := o.Spec.Snapshots[0]
			s.ContentUID, s.ContentName, s.ArtifactUID = "late", "late", "late"
			o.Spec.Snapshots = append(o.Spec.Snapshots, s)
		})
		synctest.Wait()
		during := readNodeCache(t, h)
		close(release)
		synctest.Wait()
		require.Nil(t, cacheRow(during, "late"))
		require.Nil(t, cacheRow(readNodeCache(t, h), "late"))
		h.grant(1)
		synctest.Wait()
		after := readNodeCache(t, h)
		require.Equal(t, snapshotv1alpha1.NodeCacheCopySizeLimit, cacheRow(after, "late").Reason)
		require.Zero(t, after.Status.Used.Cmp(*after.Status.MaxSize))
		require.Equal(t, []string{"clean", "stage", "commit"}, cacheOperations(h.broker))
	})
}
