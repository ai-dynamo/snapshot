// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestCacheDecimalQuantityProvidesExactAllowance(t *testing.T) {
	for _, limit := range []string{"1.5Gi", "1536Mi"} {
		for _, used := range []int64{0, 10} {
			t.Run(fmt.Sprintf("%s/used-%d", limit, used), func(t *testing.T) {
				obj, content := cacheFixture(true)
				if used > 0 {
					obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{{ContentUID: "old", State: snapshotv1alpha1.NodeCacheCopyReady, Size: resource.NewQuantity(used, resource.BinarySI)}}
				}
				refused := make(chan struct{}, 1)
				h := newCacheHarness(t, obj, content, interceptor.Funcs{SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
					err := cl.SubResource(sub).Patch(ctx, obj, patch, opts...)
					if row := cacheRow(obj.(*snapshotv1alpha1.SnapshotNodeCache), "content-uid"); row != nil && row.Reason == snapshotv1alpha1.NodeCacheCopySizeLimit {
						select {
						case refused <- struct{}{}:
						default:
						}
					}
					return err
				}})
				h.controller.maxSize = resource.MustParse(limit)
				staged := make(chan FillRequest, 1)
				h.broker.stage = func(_ context.Context, r FillRequest) (uint64, error) { staged <- r; return 10, nil }
				h.start()
				select {
				case request := <-staged:
					assert.Equal(t, uint64(1610612736-used), request.FreeBytes)
				case <-refused:
					t.Fatal("exact decimal bytes were rejected as SizeLimit")
				case <-time.After(10 * time.Second):
					t.Fatal("Stage did not run")
				}
				h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
			})
		}
	}
}

func TestCacheInvalidByteAccountingDoesNotRefuseCapacity(t *testing.T) {
	for _, tc := range []struct{ name, limit, size string }{
		{"fractional limit", "0.1", ""}, {"overflow limit", "9223372036854775808", ""},
		{"negative limit", "-1", ""}, {"fractional Ready", "1Mi", "0.1"}, {"overflow Ready", "1Mi", "9223372036854775808"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				obj, content := cacheFixture(true)
				if tc.size != "" {
					q := resource.MustParse(tc.size)
					obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{{ContentUID: "old", State: snapshotv1alpha1.NodeCacheCopyReady, Size: &q}}
				}
				h := newCacheHarness(t, obj, content, interceptor.Funcs{})
				h.controller.maxSize = resource.MustParse(tc.limit)
				h.start()
				// Wait for watch startup and the whole reconciliation, including any worker.
				<-h.progress
				synctest.Wait()
				require.NotContains(t, cacheOperations(h.broker), "stage")
				live := readNodeCache(t, h)
				assert.Nil(t, cacheRow(live, "content-uid"), "invalid accounting must not become a SizeLimit refusal")
				if tc.size == "" {
					assert.Nil(t, live.Status.MaxSize, "invalid limit must not be published")
				} else {
					assert.Nil(t, live.Status.Used, "invalid Ready size must not enter accounting")
				}
			})
		})
	}
}

func TestCacheAggregateUsedStaysExactAboveSupportedSingleCopySize(t *testing.T) {
	obj, content := cacheFixture(true)
	size := resource.MustParse("9223372036854775807")
	obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{
		{ContentUID: "old-one", State: snapshotv1alpha1.NodeCacheCopyReady, Size: &size},
		{ContentUID: "old-two", State: snapshotv1alpha1.NodeCacheCopyReady, Size: &size},
	}
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	h.start()
	refused := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyFailed))
	row := cacheRow(refused, "content-uid")
	assert.Equal(t, snapshotv1alpha1.NodeCacheCopySizeLimit, row.Reason)
	assert.Zero(t, row.Attempts)
	expected := resource.MustParse("18446744073709551614")
	assert.Zero(t, refused.Status.Used.Cmp(expected))
	for _, call := range h.broker.recorded() {
		assert.NotEqual(t, "stage", call.operation)
	}
}

func TestCacheCommitAllowanceShrinksDuringStage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(true)
		other := obj.Spec.Snapshots[0]
		other.ContentUID, other.ContentName, other.ArtifactUID = "other", "other", "other"
		obj.Spec.Snapshots = append(obj.Spec.Snapshots, other)
		obj.Status.Snapshots = append(obj.Status.Snapshots, readyRow(*cachePending(other, nil), other.ArtifactUID, 10))
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		release := make(chan struct{})
		unblock := sync.OnceFunc(func() { close(release) })
		defer unblock()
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
		synctest.Wait()

		// Correct the other copy's size while Stage still holds the original allowance.
		live := readNodeCache(t, h)
		cacheRow(live, "other").Size = resource.NewQuantity(11, resource.BinarySI)
		require.NoError(t, h.client.Status().Update(h.queryContext, live))
		h.controller.wakeController()
		synctest.Wait()
		unblock()
		synctest.Wait()

		row := cacheRow(readNodeCache(t, h), "content-uid")
		require.NotNil(t, row)
		require.Equal(t, snapshotv1alpha1.NodeCacheCopyFailed, row.State)
		require.Equal(t, snapshotv1alpha1.NodeCacheCopySizeLimit, row.Reason)
		require.Zero(t, row.Attempts)
		require.Equal(t, []string{"clean", "stage", "abort"}, cacheOperations(h.broker))
	})
}

func TestCacheRejectsOneByteOverAllowance(t *testing.T) {
	obj, content := cacheFixture(true)
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	h.broker.stage = func(_ context.Context, r FillRequest) (uint64, error) { return r.FreeBytes + 1, nil }
	h.start()
	refused := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyFailed))
	assert.Equal(t, snapshotv1alpha1.NodeCacheCopySizeLimit, cacheRow(refused, "content-uid").Reason)
	assert.Zero(t, cacheRow(refused, "content-uid").Attempts)
	assert.Equal(t, []string{"clean", "stage", "abort"}, cacheOperations(h.broker))
}

func TestCacheRetryAtCapacityRefusesWithoutInspection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(true)
		grant := obj.Spec.Snapshots[0]
		alias := grant
		alias.ContentUID, alias.ContentName = "alias", "alias"
		obj.Spec.Snapshots = append(obj.Spec.Snapshots, alias)
		pending := cachePending(grant, nil)
		pending.Attempts = 1
		obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{
			*pending, readyRow(*cachePending(alias, nil), alias.ArtifactUID, 1<<20),
		}
		addSelection := func(cache *snapshotv1alpha1.SnapshotNodeCache, uid string) {
			s := grant
			s.ContentUID, s.ContentName, s.ArtifactUID = uid, uid, uid
			cache.Spec.Snapshots = append(cache.Spec.Snapshots, s)
		}
		addSelection(obj, "first")
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		h.start()
		h.call("clean")
		synctest.Wait()
		h.edit(func(cache *snapshotv1alpha1.SnapshotNodeCache) { addSelection(cache, "second") })
		h.tick(time.Minute)
		synctest.Wait()
		require.Empty(t, h.broker.inspected())
		require.Equal(t, []string{"clean"}, cacheOperations(h.broker))
		row := cacheRow(readNodeCache(t, h), grant.ContentUID)
		require.NotNil(t, row)
		require.Equal(t, snapshotv1alpha1.NodeCacheCopySizeLimit, row.Reason)
		require.EqualValues(t, 1, row.Attempts)
	})
}

func TestNodeCacheSizeRefusalDoesNotSpendAttempt(t *testing.T) {
	for _, size := range []uint64{1 << 20, (1 << 20) + 1} {
		t.Run(resource.NewQuantity(int64(size), resource.DecimalSI).String(), func(t *testing.T) {
			obj, content := cacheFixture(true)
			h := newCacheHarness(t, obj, content, interceptor.Funcs{})
			h.broker.stage = func(context.Context, FillRequest) (uint64, error) { return size, nil }
			h.start()
			h.call("stage")
			if size == 1<<20 {
				h.call("commit")
				h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
				return
			}
			h.call("abort")
			failed := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyFailed))
			row := cacheRow(failed, "content-uid")
			assert.Equal(t, snapshotv1alpha1.NodeCacheCopySizeLimit, row.Reason)
			assert.Zero(t, row.Attempts)
		})
	}
}

func TestNodeCacheCapacityTurnoverKeepsOwnedRows(t *testing.T) {
	obj, content := cacheFixture(true)
	for i := range snapshotv1alpha1.NodeCacheMaxSnapshots {
		obj.Status.Snapshots = append(obj.Status.Snapshots, snapshotv1alpha1.NodeCacheSnapshotStatus{ContentUID: fmt.Sprintf("old-%03d", i), State: snapshotv1alpha1.NodeCacheCopyReady, Size: resource.NewQuantity(1, resource.BinarySI)})
	}
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	h.start()
	status := h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool { return o.Status.UpdatedAt != nil })
	assert.Len(t, status.Status.Snapshots, snapshotv1alpha1.NodeCacheMaxSnapshots)
	assert.Equal(t, int64(500), status.Status.Used.Value())
}

func TestCacheRetryAtCapacityAfterCancelledFirstFill(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(true)
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		h.controller.maxSize = resource.MustParse("10")
		var stages int
		var published bool
		h.broker.stage = func(ctx context.Context, _ FillRequest) (uint64, error) {
			stages++
			if stages == 1 {
				<-ctx.Done()
				return 0, ctx.Err()
			}
			return 10, nil
		}
		h.broker.commit = func(context.Context, string) error {
			published = true
			return nil
		}
		h.broker.inspect = func(_ context.Context, uid string) (CopyStatus, error) {
			if published && uid == "imported-uid" {
				return CopyStatus{State: CopyPresent, Size: 10}, nil
			}
			return CopyStatus{State: CopyAbsent}, nil
		}
		h.start()
		h.call("stage")
		h.edit(withdrawCacheGrant)
		h.call("abort")
		pending := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyPending))
		require.Zero(t, cacheRow(pending, "content-uid").Attempts)

		imported := content.DeepCopy()
		imported.Name, imported.UID, imported.ResourceVersion = "imported", "imported-uid", ""
		imported.Spec.Source = nil
		imported.Status.Storage.Artifacts[0].ArtifactHandle = "artifacts/content-uid/containers/main"
		require.NoError(t, h.client.Create(h.queryContext, imported))
		h.edit(func(live *snapshotv1alpha1.SnapshotNodeCache) {
			alias := live.Spec.Snapshots[0]
			alias.Name, alias.ContentName, alias.ContentUID = "imported", "imported", "imported-uid"
			live.Spec.Snapshots = append(live.Spec.Snapshots, alias)
			grantCacheCopy(live, 1)
		})
		atCapacity := h.status(func(live *snapshotv1alpha1.SnapshotNodeCache) bool {
			row := cacheRow(live, "imported-uid")
			return row != nil && row.State == snapshotv1alpha1.NodeCacheCopyReady
		})
		require.EqualValues(t, 10, atCapacity.Status.Used.Value())

		h.edit(func(live *snapshotv1alpha1.SnapshotNodeCache) { grantCacheCopy(live, 0) })
		refused := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyFailed))
		require.Equal(t, snapshotv1alpha1.NodeCacheCopySizeLimit, cacheRow(refused, "content-uid").Reason)
		require.Zero(t, cacheRow(refused, "content-uid").Attempts)
		require.EqualValues(t, 10, refused.Status.Used.Value())
		require.Empty(t, h.broker.inspected())
		require.Equal(t, []string{"clean", "stage", "abort", "stage", "commit"}, cacheOperations(h.broker))
	})
}
