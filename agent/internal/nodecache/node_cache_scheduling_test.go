// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestNodeCacheCleanupRetriesEachMinuteWithoutHeartbeat(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(true)
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		h.broker.storeUnavailable = true
		var cleans atomic.Int64
		h.broker.clean = func(context.Context) error { cleans.Add(1); return errors.New("cleanup unavailable") }
		h.start()
		h.call("clean")
		synctest.Wait()
		for len(h.patches) > 0 {
			<-h.patches
		}
		for i := range 2 {
			attempt := int64(i + 1)
			require.Equal(t, attempt, cleans.Load())
			for len(h.progress) > 0 {
				<-h.progress
			}
			h.clock.Step(time.Minute - time.Second)
			synctest.Wait()
			require.Equal(t, attempt, cleans.Load(), "cleanup retried before one minute")
			require.Empty(t, h.progress, "store polling must respect cleanup backoff")
			require.Empty(t, h.patches)
			h.clock.Step(time.Second)
			synctest.Wait()
		}
		require.Equal(t, int64(3), cleans.Load())
		require.NotContains(t, cacheOperations(h.broker), "stage")
		live := &snapshotv1alpha1.SnapshotNodeCache{}
		require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: obj.Name}, live))
		require.Empty(t, live.Status.Snapshots)
	})
}

func TestNodeCacheConsumedGrantStopsCapacityChecks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(true)
		other := obj.Spec.Snapshots[0]
		other.ContentUID, other.ArtifactUID, other.ContentName = "other", "other", "other"
		obj.Spec.Snapshots = append(obj.Spec.Snapshots, other)
		row := cachePending(obj.Spec.Snapshots[0], nil)
		row.Attempts = 1
		obj.Status.Snapshots = append(obj.Status.Snapshots, *row)
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		var checks int
		h.broker.inspect = func(_ context.Context, uid string) (CopyStatus, error) {
			if uid == "other" {
				checks++
				return CopyStatus{}, errCacheUnavailable
			}
			return CopyStatus{State: CopyAbsent}, nil
		}
		h.broker.stage = func(context.Context, FillRequest) (uint64, error) {
			h.clock.Step(20 * time.Second)
			return 0, errCacheDiskFull
		}
		h.start()
		h.call("abort")
		synctest.Wait()
		failed := readNodeCache(t, h)
		require.EqualValues(t, 2, cacheRow(failed, "content-uid").Attempts)
		require.Zero(t, checks)

		// A spent grant needs no further checks or heartbeat.
		h.clock.Step(40 * time.Second)
		synctest.Wait()
		require.Zero(t, checks)
		require.Equal(t, failed.Status.UpdatedAt, readNodeCache(t, h).Status.UpdatedAt)
		h.clock.Step(20 * time.Second)
		synctest.Wait()
		live := readNodeCache(t, h)
		require.Equal(t, failed.Status.UpdatedAt, live.Status.UpdatedAt)
		require.Zero(t, checks)
		require.Equal(t, []string{"clean", "stage", "abort"}, cacheOperations(h.broker))
	})
}

func TestNodeCacheUnsyncedGrantWithdrawalBeforeReadiness(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(true)
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		h.broker.storeUnavailable = true
		h.start()
		h.call("clean")
		synctest.Wait()
		for len(h.patches) > 0 {
			<-h.patches
		}
		for range 15 {
			h.clock.Step(5 * time.Second)
			synctest.Wait()
		}
		require.Empty(t, h.patches)
		require.Equal(t, []string{"clean"}, cacheOperations(h.broker))
		h.edit(withdrawCacheGrant)
		synctest.Wait()
		h.broker.storeUnavailable = false
		h.clock.Step(2 * time.Minute)
		synctest.Wait()
		require.Equal(t, []string{"clean"}, cacheOperations(h.broker))
		h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) { grantCacheCopy(o, 0) })
		synctest.Wait()
		require.Equal(t, []string{"clean", "stage", "commit"}, cacheOperations(h.broker))
	})
}

func TestNodeCacheStatusPassUsesAcceptedRead(t *testing.T) {
	for _, failure := range []string{"none", "conflict", "lost reply"} {
		t.Run(failure, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				obj, content := cacheFixture(false)
				var h *cacheHarness
				var gets, patches atomic.Int64
				var extraRead atomic.Bool
				h = newCacheHarness(t, obj, content, interceptor.Funcs{
					Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
						if _, ok := result.(*snapshotv1alpha1.SnapshotNodeCache); ok && ctx != h.queryContext {
							gets.Add(1)
						}
						return cl.Get(ctx, key, result, opts...)
					},
					SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, result client.Object, p client.Patch, opts ...client.SubResourcePatchOption) error {
						n := patches.Add(1)
						// The accounting patch is the first operation after the initial owner GET.
						if n != gets.Load() {
							extraRead.Store(true)
						}
						if n == 1 && failure == "conflict" {
							return errors.New("conflict")
						}
						err := cl.SubResource(sub).Patch(ctx, result, p, opts...)
						if n == 1 && failure == "lost reply" {
							return errors.New("response lost")
						}
						return err
					},
				})
				// Keep startup from producing an independent worker-result read.
				release := make(chan struct{})
				h.broker.clean = func(context.Context) error { <-release; return nil }
				defer close(release)
				h.start()
				select {
				case <-h.patches:
				case <-time.After(10 * time.Second):
					t.Fatal("initial patch missing")
				}
				synctest.Wait()
				require.EqualValues(t, 1, gets.Load())
				require.EqualValues(t, 1, patches.Load())
				if failure != "none" {
					require.Empty(t, cacheOperations(h.broker), "cleanup must wait for a confirmed status write")
				}
				h.clock.Step(time.Second)
				synctest.Wait()
				require.Equal(t, []string{"clean"}, cacheOperations(h.broker))
				require.False(t, extraRead.Load(), "one fresh GET authorizes one status patch")
				if failure == "conflict" {
					require.EqualValues(t, 2, patches.Load())
				} else {
					require.EqualValues(t, 1, patches.Load())
				}
			})
		})
	}
}

func TestNodeCacheAttemptProbeRejectsWithdrawalAndReplacement(t *testing.T) {
	for _, replace := range []bool{false, true} {
		t.Run(fmt.Sprintf("replace-%t", replace), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				obj, content := cacheFixture(true)
				entered, release := make(chan struct{}), make(chan struct{})
				var once sync.Once
				defer once.Do(func() { close(release) })
				var first atomic.Bool
				h := newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
					if _, ok := result.(*snapshotv1alpha1.PodSnapshotContent); ok && !first.Swap(true) {
						close(entered)
						<-release
					}
					return cl.Get(ctx, key, result, opts...)
				}})
				h.start()
				h.call("clean")
				select {
				case <-entered:
				case <-time.After(10 * time.Second):
					t.Fatal("attempt probe did not start")
				}
				if replace {
					require.NoError(t, h.client.Delete(h.queryContext, obj))
					replacement := obj.DeepCopy()
					replacement.UID = "new-cache"
					replacement.ResourceVersion = ""
					replacement.Spec.Snapshots = nil
					replacement.Spec.Source = nil
					require.NoError(t, h.client.Create(h.queryContext, replacement))
					h.controller.wakeController()
				} else {
					h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) { o.Spec.Snapshots = nil; o.Spec.Source = nil })
				}
				synctest.Wait()
				once.Do(func() { close(release) })
				synctest.Wait()
				live := &snapshotv1alpha1.SnapshotNodeCache{}
				require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: obj.Name}, live))
				require.Empty(t, live.Status.Snapshots)
				want := []string{"clean"}
				if replace {
					want = append(want, "clean")
				}
				require.Equal(t, want, cacheOperations(h.broker))
			})
		})
	}
}

func TestNodeCacheTerminalPermissionFailureBecomesIdle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(true)
		row := cachePending(obj.Spec.Snapshots[0], nil)
		row.Attempts = 2
		stamp := metav1.NewTime(time.Date(2026, 12, 15, 9, 0, 0, 0, time.UTC))
		row.LastFailureTime = &stamp
		obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{*row}
		var h *cacheHarness
		var gets atomic.Int64
		h = newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
			if _, ok := result.(*snapshotv1alpha1.SnapshotNodeCache); ok && ctx != h.queryContext {
				gets.Add(1)
			}
			return cl.Get(ctx, key, result, opts...)
		}})
		denyCacheInspection(t, h, "manifest")
		h.start()
		h.call("clean")
		failed := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyFailed))
		require.EqualValues(t, 3, cacheRow(failed, "content-uid").Attempts)
		h.edit(withdrawCacheGrant)
		synctest.Wait()
		for len(h.patches) > 0 {
			<-h.patches
		}
		before := gets.Load()
		for range 10 {
			h.clock.Step(time.Minute)
			synctest.Wait()
		}
		require.Equal(t, before, gets.Load())
		require.Empty(t, h.patches)
		require.Equal(t, []string{"clean", "stage", "abort"}, cacheOperations(h.broker))
	})
}

func TestCacheLastStatusEntryGoesToGrantedCopy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(true)
		absent := obj.Spec.Snapshots[0]
		absent.ContentUID, absent.ArtifactUID, absent.ContentName = "absent", "absent", "absent"
		obj.Spec.Snapshots = append([]snapshotv1alpha1.NodeCacheSnapshot{absent}, obj.Spec.Snapshots...)
		for i := range snapshotv1alpha1.NodeCacheMaxSnapshots - 2 {
			uid := fmt.Sprintf("old-%03d", i)
			entry := obj.Spec.Snapshots[0]
			entry.ContentUID, entry.ArtifactUID, entry.ContentName = uid, uid, uid
			obj.Spec.Snapshots = append(obj.Spec.Snapshots, entry)
			obj.Status.Snapshots = append(obj.Status.Snapshots, readyRow(*cachePending(entry, nil), uid, 1))
		}
		obj.Status.Snapshots = append(obj.Status.Snapshots, snapshotv1alpha1.NodeCacheSnapshotStatus{
			ContentUID: "removing", ArtifactUID: "removing", State: snapshotv1alpha1.NodeCacheCopyRemoving, Size: resource.NewQuantity(1, resource.BinarySI),
		})
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		h.broker.delete = func(context.Context, string) error { return errCacheCopyInUse }

		h.start()
		h.call("clean")
		synctest.Wait()
		require.Empty(t, h.broker.inspected())
		live := readNodeCache(t, h)
		require.Len(t, live.Status.Snapshots, snapshotv1alpha1.NodeCacheMaxSnapshots)
		require.Nil(t, cacheRow(live, "absent"))
		require.True(t, cacheHasState(snapshotv1alpha1.NodeCacheCopyReady)(live))
	})
}

func TestCacheRemovalUsesConfirmedRow(t *testing.T) {
	for _, reply := range []string{"confirmed", "gone"} {
		t.Run(reply, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				obj, content := cacheFixture(true)
				old := snapshotv1alpha1.NodeCacheSnapshotStatus{ContentUID: "old"}
				obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{readyRow(old, "old", 10)}
				var proposed atomic.Bool
				h := newCacheHarness(t, obj, content, interceptor.Funcs{
					SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, o client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
						next := o.(*snapshotv1alpha1.SnapshotNodeCache)
						row := cacheRow(next, "old")
						if row != nil && row.State == snapshotv1alpha1.NodeCacheCopyRemoving {
							proposed.Store(true)
							// Model the accepted row changing between planning and launch.
							if reply == "gone" {
								dropRow(next, "old")
							} else {
								stamp := metav1.NewTime(time.Date(2026, 12, 15, 11, 0, 0, 0, time.UTC))
								row.LastTransitionTime = &stamp
							}
						}
						return cl.SubResource(sub).Patch(ctx, o, patch, opts...)
					},
				})
				release := make(chan struct{})
				h.broker.clean = func(ctx context.Context) error {
					select {
					case <-release:
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				h.broker.delete = func(context.Context, string) error { return nil }
				h.start()
				h.call("clean")
				synctest.Wait()
				before := readNodeCache(t, h)
				close(release)
				synctest.Wait()
				require.NotNil(t, cacheRow(before, "old"))
				require.Equal(t, snapshotv1alpha1.NodeCacheCopyReady, cacheRow(before, "old").State)
				require.True(t, proposed.Load())
				final := readNodeCache(t, h)
				require.Nil(t, cacheRow(final, "old"))
				require.True(t, cacheHasState(snapshotv1alpha1.NodeCacheCopyReady)(final))
				want := []string{"clean", "stage", "commit"}
				if reply == "confirmed" {
					want = append(want, "delete")
				}
				require.ElementsMatch(t, want, cacheOperations(h.broker))
			})
		})
	}
}

func holdCacheDelete(h *cacheHarness) chan struct{} {
	release := make(chan struct{})
	h.broker.delete = func(ctx context.Context, _ string) error {
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return release
}

func TestCacheFillOverlapsUnrelatedRemoval(t *testing.T) {
	for _, tc := range []struct {
		name         string
		grantAtStart bool
	}{
		{"planned removal", true},
		{"running removal", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				obj, content := cacheFixture(tc.grantAtStart)
				obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{{
					ContentUID: "old", ArtifactUID: "other",
					State: snapshotv1alpha1.NodeCacheCopyRemoving, Size: resource.NewQuantity(10, resource.BinarySI),
				}}
				if !tc.grantAtStart {
					obj.Status.Snapshots = append(obj.Status.Snapshots, *cachePending(obj.Spec.Snapshots[0], nil))
				}
				h := newCacheHarness(t, obj, content, interceptor.Funcs{})
				release := holdCacheDelete(h)
				h.start()
				h.call("clean")
				synctest.Wait()
				before := cacheOperations(h.broker)
				if !tc.grantAtStart {
					h.edit(func(cache *snapshotv1alpha1.SnapshotNodeCache) { grantCacheCopy(cache, 0) })
					synctest.Wait()
				}
				during := cacheOperations(h.broker)
				close(release)
				synctest.Wait()
				if !tc.grantAtStart {
					require.Equal(t, []string{"clean", "delete"}, before)
				}
				require.ElementsMatch(t, []string{"clean", "delete", "stage", "commit"}, during)
				require.True(t, cacheHasState(snapshotv1alpha1.NodeCacheCopyReady)(readNodeCache(t, h)))
			})
		})
	}
}

func TestNodeCacheSelectionWaitsForGrant(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(false)
		for i := 1; i < snapshotv1alpha1.NodeCacheMaxSnapshots; i++ {
			s := obj.Spec.Snapshots[0]
			uid := fmt.Sprintf("ungranted-%d", i)
			s.ContentUID, s.ArtifactUID, s.ContentName = uid, uid, uid
			obj.Spec.Snapshots = append(obj.Spec.Snapshots, s)
		}
		var reads int
		h := newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, dst client.Object, opts ...client.GetOption) error {
			if _, ok := dst.(*snapshotv1alpha1.PodSnapshotContent); ok {
				reads++
			}
			return cl.Get(ctx, key, dst, opts...)
		}})

		h.start()
		h.call("clean")
		synctest.Wait()
		h.tick(time.Minute)
		synctest.Wait()
		live := &snapshotv1alpha1.SnapshotNodeCache{}
		require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: obj.Name}, live))
		require.Empty(t, live.Status.Snapshots)
		require.Empty(t, h.broker.inspected())
		require.Zero(t, reads)

		h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) { grantCacheCopy(o, 0) })
		synctest.Wait()
		ready := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
		require.Len(t, ready.Status.Snapshots, 1)
		require.Equal(t, ready.Spec.Source.GrantUID, ready.Status.LastGrantUID)
		require.Equal(t, 1, reads)
		require.Empty(t, h.broker.inspected())
		require.Equal(t, []string{"clean", "stage", "commit"}, cacheOperations(h.broker))
	})
}
