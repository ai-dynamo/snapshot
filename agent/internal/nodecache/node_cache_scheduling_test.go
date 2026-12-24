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
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestNodeCacheCleanupRetryBacksOffToOneMinuteWithoutHeartbeat(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(true)
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		var cleans atomic.Int64
		h.broker.clean = func(context.Context) error { cleans.Add(1); return errors.New("cleanup unavailable") }
		h.start()
		h.call("clean")
		synctest.Wait()
		for len(h.patches) > 0 {
			<-h.patches
		}
		delays := []time.Duration{5 * time.Second, 10 * time.Second, 20 * time.Second, 40 * time.Second, time.Minute, time.Minute, time.Minute}
		for i, delay := range delays {
			attempt := int64(i + 1)
			require.Equal(t, attempt, cleans.Load())
			h.clock.Step(delay - time.Second)
			synctest.Wait()
			require.Equal(t, attempt, cleans.Load(), "cleanup retried before %s", delay)
			require.Empty(t, h.patches)
			h.clock.Step(time.Second)
			synctest.Wait()
		}
		require.Equal(t, int64(len(delays)+1), cleans.Load())
		require.NotContains(t, cacheOperations(h.broker), "stage")
		live := &snapshotv1alpha1.SnapshotNodeCache{}
		require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: obj.Name}, live))
		require.Empty(t, live.Status.Snapshots)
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
				h.clock.Step(time.Second)
				synctest.Wait()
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
					h.controller.notify()
				} else {
					h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) { o.Spec.Snapshots = nil; o.Spec.Source = nil })
				}
				synctest.Wait()
				once.Do(func() { close(release) })
				synctest.Wait()
				live := &snapshotv1alpha1.SnapshotNodeCache{}
				require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: obj.Name}, live))
				require.Empty(t, live.Status.Snapshots)
				require.Equal(t, []string{"clean"}, cacheOperations(h.broker))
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
		require.Equal(t, []string{"clean"}, cacheOperations(h.broker))
	})
}

func TestNodeCacheFullRowTableDoesNotReadForACopyItCannotInspect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(false)
		for i := range snapshotv1alpha1.NodeCacheMaxSnapshots - 1 {
			uid := fmt.Sprintf("old-%03d", i)
			obj.Spec.Snapshots = append(obj.Spec.Snapshots, snapshotv1alpha1.NodeCacheSnapshot{
				Namespace: "work", Name: uid, ContentUID: uid, ArtifactUID: uid, ContentName: uid, Policies: []string{"policy"},
			})
			obj.Status.Snapshots = append(obj.Status.Snapshots, snapshotv1alpha1.NodeCacheSnapshotStatus{
				Namespace: "work", Name: uid, ContentUID: uid, ArtifactUID: uid,
				State: snapshotv1alpha1.NodeCacheCopyReady, Size: resource.NewQuantity(1, resource.BinarySI),
			})
		}
		var reads, inspections, stopAt, deletes atomic.Int64
		var allowContent atomic.Bool
		release := make(chan struct{}, 1)
		defer close(release)
		var h *cacheHarness
		h = newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, o client.Object, opts ...client.GetOption) error {
			if _, ok := o.(*snapshotv1alpha1.PodSnapshotContent); ok {
				inspections.Add(1)
				if !allowContent.Load() {
					return apierrors.NewServiceUnavailable("content read unavailable")
				}
			}
			if _, ok := o.(*snapshotv1alpha1.SnapshotNodeCache); ok && ctx != h.queryContext {
				// Stop a read loop so that the assertion below reports it.
				if n := reads.Add(1); n == stopAt.Load() {
					h.cancel()
				}
			}
			return cl.Get(ctx, key, o, opts...)
		}})
		h.broker.delete = func(ctx context.Context, _, _ string) error {
			deletes.Add(1)
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-release:
				return nil
			}
		}
		writeManagedCopy(t, h.broker.basePath, "content-uid", "content-uid", "main")
		h.start()
		h.call("clean")
		synctest.Wait()
		require.Positive(t, inspections.Load(), "the selected copy has an inconclusive inspection")

		setRows := func(edit func(*snapshotv1alpha1.SnapshotNodeCache)) {
			live := &snapshotv1alpha1.SnapshotNodeCache{}
			require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: obj.Name}, live))
			edit(live)
			require.NoError(t, h.client.Status().Update(h.queryContext, live))
			h.controller.notify()
			synctest.Wait()
		}
		allowContent.Store(true)
		setRows(func(live *snapshotv1alpha1.SnapshotNodeCache) {
			live.Status.Snapshots = append(live.Status.Snapshots, snapshotv1alpha1.NodeCacheSnapshotStatus{
				ContentUID: "old-499", Name: "old-499", Namespace: "work", ArtifactUID: "old-499",
				State: snapshotv1alpha1.NodeCacheCopyRemoving, Size: resource.NewQuantity(1, resource.BinarySI),
			})
		})
		require.EqualValues(t, 1, deletes.Load())
		readsBefore, inspectionsBefore := reads.Load(), inspections.Load()
		stopAt.Store(readsBefore + 8)
		for range 12 {
			h.clock.Step(cacheProbeRetryInterval)
			synctest.Wait()
		}
		t.Logf("full table: %d cache reads, %d content reads", reads.Load()-readsBefore, inspections.Load()-inspectionsBefore)
		require.Equal(t, readsBefore, reads.Load(), "a full row table must not cause API reads")
		require.Equal(t, inspectionsBefore, inspections.Load())

		release <- struct{}{}
		synctest.Wait()
		h.clock.Step(cacheProbeRetryInterval)
		synctest.Wait()
		t.Logf("after freeing a row: %d content reads", inspections.Load()-inspectionsBefore)
		require.Equal(t, inspectionsBefore+1, inspections.Load(), "retry once when a row is free")
	})
}

func TestNodeCacheInspectionTimeoutDoesNotBlockOtherTargets(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(true)
		for i := 1; i < snapshotv1alpha1.NodeCacheMaxSnapshots; i++ {
			s := *obj.Spec.Snapshots[0].DeepCopy()
			s.ContentUID = fmt.Sprintf("other-%d", i)
			s.ArtifactUID = s.ContentUID
			s.ContentName = s.ContentUID
			obj.Spec.Snapshots = append(obj.Spec.Snapshots, s)
		}
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		var attempts, others atomic.Int32
		h.broker.inspect = func(ctx context.Context, uid string) (CopyStatus, error) {
			if uid != "content-uid" {
				others.Add(1)
				return CopyStatus{}, nil
			}
			switch attempts.Add(1) {
			case 1:
				return CopyStatus{}, context.DeadlineExceeded
			case 2:
				return CopyStatus{}, errCacheUnavailable
			default:
				return CopyStatus{}, nil
			}
		}
		h.start()
		h.call("clean")
		synctest.Wait()
		require.Equal(t, int32(1), attempts.Load())
		require.Equal(t, int32(snapshotv1alpha1.NodeCacheMaxSnapshots-1), others.Load())
		h.tick(5 * time.Second)
		synctest.Wait()
		require.Equal(t, int32(2), attempts.Load())
		require.Equal(t, []string{"clean"}, cacheOperations(h.broker))
		h.tick(time.Minute)
		h.call("stage")
		h.call("commit")
		r := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
		require.Zero(t, cacheRow(r, "content-uid").Attempts)
	})
}
