// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	api "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func newEmptyCache() *api.SnapshotNodeCache {
	return &api.SnapshotNodeCache{ObjectMeta: metav1.ObjectMeta{Name: "node-a", UID: "first"}}
}

func (h *cacheHarness) liveCache() *api.SnapshotNodeCache {
	h.t.Helper()
	obj := &api.SnapshotNodeCache{}
	require.NoError(h.t, h.client.Get(h.queryContext, client.ObjectKey{Name: "node-a"}, obj))
	return obj
}

func TestNodeCacheBusyResetUsesSharedRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newCacheHarness(t, newEmptyCache(), nil, interceptor.Funcs{})
		busy := true
		h.broker.reset = func(context.Context) error {
			if busy {
				busy = false
				return errors.New("cache in use")
			}
			return nil
		}
		h.start()
		h.call("reset")
		synctest.Wait()
		h.tick(time.Minute - time.Second)
		synctest.Wait()
		require.Empty(t, h.liveCache().Status)
		require.Equal(t, []string{"clean", "reset"}, cacheOperations(h.broker))
		h.tick(time.Second)
		synctest.Wait()
		obj := h.liveCache()
		require.True(t, obj.Status.Initialized)
		require.True(t, obj.Status.Used.IsZero())
		require.Equal(t, []string{"clean", "reset", "clean", "reset"}, cacheOperations(h.broker))
		h.stop()
		restarted := newCacheHarness(t, obj, nil, interceptor.Funcs{})
		restarted.start()
		restarted.call("clean")
		synctest.Wait()
		require.Equal(t, []string{"clean"}, cacheOperations(restarted.broker))
	})
}

func TestNodeCacheReplacementCancelsResetAndRequiresItsOwnConfirmation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newCacheHarness(t, newEmptyCache(), nil, interceptor.Funcs{})
		started := make(chan struct{})
		finish := make(chan struct{})
		first := true
		h.broker.reset = func(ctx context.Context) error {
			if first {
				first = false
				close(started)
				<-ctx.Done()
				// Even a late success belongs only to the old object.
				return nil
			}
			select {
			case <-finish:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		h.start()
		<-started
		require.NoError(t, h.client.Delete(t.Context(), h.liveCache()))
		next := newEmptyCache()
		next.UID = "second"
		require.NoError(t, h.client.Create(t.Context(), next))
		h.controller.wakeController()
		synctest.Wait()
		require.False(t, h.liveCache().Status.Initialized)
		require.Equal(t, []string{"clean", "reset", "clean", "reset"}, cacheOperations(h.broker))
		close(finish)
		synctest.Wait()
		require.True(t, h.liveCache().Status.Initialized)
	})
}

func TestNodeCacheRetriesOnlyTheInitializationPatch(t *testing.T) {
	for _, applied := range []bool{false, true} {
		t.Run(map[bool]string{true: "lost reply", false: "conflict"}[applied], func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				first := true
				h := newCacheHarness(t, newEmptyCache(), nil, interceptor.Funcs{SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
					if first {
						first = false
						if applied {
							if err := cl.SubResource(sub).Patch(ctx, obj, patch, opts...); err != nil {
								return err
							}
						}
						return errors.New("initialization response unavailable")
					}
					return cl.SubResource(sub).Patch(ctx, obj, patch, opts...)
				}})
				h.start()
				h.call("reset")
				synctest.Wait()
				h.tick(cacheRetryInterval)
				synctest.Wait()
				require.True(t, h.liveCache().Status.Initialized)
				require.Equal(t, []string{"clean", "reset"}, cacheOperations(h.broker))
			})
		})
	}
}

func TestNodeCacheResetNeedsLiveConfirmationAfterDrain(t *testing.T) {
	for _, scenario := range []string{"deleted", "read failed", "already initialized"} {
		t.Run(scenario, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				draining := make(chan struct{})
				finish := make(chan struct{})
				var reads int
				h := newCacheHarness(t, newEmptyCache(), nil, interceptor.Funcs{
					Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
						reads++
						if scenario == "read failed" && reads == 2 {
							return errors.New("API unavailable after drain")
						}
						return cl.Get(ctx, key, obj, opts...)
					},
				})
				h.broker.clean = func(ctx context.Context) error {
					close(draining)
					select {
					case <-finish:
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				h.start()
				<-draining
				switch scenario {
				case "deleted":
					require.NoError(t, h.client.Delete(t.Context(), newEmptyCache()))
				case "already initialized":
					obj := h.liveCache()
					obj.Status.Initialized = true
					require.NoError(t, h.client.Status().Update(t.Context(), obj))
				}
				close(finish)
				synctest.Wait()
				require.Equal(t, []string{"clean"}, cacheOperations(h.broker))
				if scenario == "read failed" {
					require.False(t, h.liveCache().Status.Initialized)
				}
			})
		})
	}
}

func TestNodeCacheRestartBeforeAcknowledgmentRepeatsReset(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newCacheHarness(t, newEmptyCache(), nil, interceptor.Funcs{
			SubResourcePatch: func(context.Context, client.Client, string, client.Object, client.Patch, ...client.SubResourcePatchOption) error {
				return errors.New("status update failed")
			},
		})
		h.start()
		h.call("reset")
		synctest.Wait()
		obj := h.liveCache()
		require.False(t, obj.Status.Initialized)
		h.stop()
		restarted := newCacheHarness(t, obj, nil, interceptor.Funcs{})
		restarted.start()
		restarted.call("reset")
		synctest.Wait()
		require.True(t, restarted.liveCache().Status.Initialized)
		require.Equal(t, []string{"clean", "reset"}, cacheOperations(restarted.broker))
	})
}
