// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/stretchr/testify/require"
	ktypes "k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func readNodeCache(t *testing.T, h *cacheHarness) *snapshotv1alpha1.SnapshotNodeCache {
	o := &snapshotv1alpha1.SnapshotNodeCache{}
	require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: "node-a"}, o))
	return o
}

func TestCacheNewSelectionReducesAllowanceBeforeStage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(true)
		witness := obj.Spec.Snapshots[0]
		witness.ContentUID = "witness"
		witness.ArtifactUID = "witness"
		witness.ContentName = "witness"
		witness.Name = "witness"
		other := witness
		other.ContentUID = "other"
		other.ArtifactUID = "other"
		other.ContentName = "other"
		other.Name = "other"
		obj.Spec.Snapshots = append(obj.Spec.Snapshots, witness)
		var added atomic.Bool
		h := newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, k client.ObjectKey, o client.Object, opts ...client.GetOption) error {
			if k.Name == "witness" && !added.Swap(true) {
				live := &snapshotv1alpha1.SnapshotNodeCache{}
				if err := cl.Get(ctx, client.ObjectKey{Name: "node-a"}, live); err != nil {
					return err
				}
				live.Spec.Snapshots = append(live.Spec.Snapshots, other)
				if err := cl.Update(ctx, live); err != nil {
					return err
				}
			}
			return cl.Get(ctx, k, o, opts...)
		}})
		for _, uid := range []string{"witness", "other"} {
			c := content.DeepCopy()
			c.Name = uid
			c.UID = ktypes.UID(uid)
			c.ResourceVersion = ""
			require.NoError(t, h.client.Create(context.Background(), c))
			writeManagedCopy(t, h.controller.basePath, uid, uid, "main")
		}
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
		h.call("clean")
		synctest.Wait()
		before := readNodeCache(t, h)
		close(release)
		synctest.Wait()
		after := readNodeCache(t, h)
		require.NotNil(t, cacheRow(before, "other"))
		require.Equal(t, snapshotv1alpha1.NodeCacheCopyFilling, cacheRow(before, "content-uid").State)
		require.Equal(t, snapshotv1alpha1.NodeCacheCopyReady, cacheRow(after, "content-uid").State)
		require.LessOrEqual(t, after.Status.Used.Cmp(*after.Status.MaxSize), 0)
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
			require.Equal(t, []string{"clean", "stage", "abort", "clean"}, cacheOperations(h.broker))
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

func TestCacheSelectionDuringStageWaitsForPublication(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(true)
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		other := content.DeepCopy()
		other.Name, other.UID, other.ResourceVersion = "late", "late", ""
		require.NoError(t, h.client.Create(context.Background(), other))
		writeManagedCopy(t, h.controller.basePath, "late", "late", "main")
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
		after := readNodeCache(t, h)
		require.Equal(t, snapshotv1alpha1.NodeCacheCopyReady, cacheRow(after, "late").State)
		require.Positive(t, after.Status.Used.Cmp(*after.Status.MaxSize))
		require.Equal(t, []string{"clean", "stage", "commit"}, cacheOperations(h.broker))
	})
}
