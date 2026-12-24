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

	"github.com/ai-dynamo/snapshot/agent/internal/localcopy"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/go-logr/logr"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"
	ktypes "k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func readNodeCache(t *testing.T, h *cacheHarness) *snapshotv1alpha1.SnapshotNodeCache {
	o := &snapshotv1alpha1.SnapshotNodeCache{}
	require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: "node-a"}, o))
	return o
}

func TestCacheRestoreDirectoryIdentity(t *testing.T) {
	for _, tc := range []struct {
		name, selected, request string
		ready, local            bool
	}{
		{"matching directory", "original", "original", true, true},
		{"request matches stale row", "other", "original", false, false},
		{"incomplete selection", "", "original", false, false},
		{"different request", "original", "other", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				obj, content := cacheReadyFixture()
				content.Spec.Source = nil
				content.Status.Storage.Artifacts[0].ArtifactHandle = "artifacts/original/containers/main"
				obj.Spec.Snapshots[0].ArtifactUID = tc.selected
				obj.Status.Snapshots[0].ArtifactUID = "original"
				h := newCacheHarness(t, obj, content, interceptor.Funcs{})
				// Either request could read a valid copy if the identity check were missing.
				path := writeManagedCopy(t, h.broker.basePath, "original", "original", "main")
				writeManagedCopy(t, h.broker.basePath, "other", "other", "main")
				h.start()
				h.call("clean")
				synctest.Wait()
				decision := waitCacheDecision(t, h, func(d localcopy.Decision) bool {
					return d.Synced && d.Selected && d.Tracked
				})
				require.Equal(t, tc.ready, decision.Ready)
				copy, miss := localcopy.ForRestore(logr.Discard(), "pod", h.broker.basePath, "content-uid", tc.request, "main", h.controller.RestoreAccess())
				if tc.local {
					require.Empty(t, miss)
					require.NotNil(t, copy)
					require.Equal(t, path, copy.Path)
				} else {
					require.Nil(t, copy)
					require.NotEmpty(t, miss)
				}
				synctest.Wait()
				row := cacheRow(readNodeCache(t, h), "content-uid")
				require.NotNil(t, row)
				require.Equal(t, snapshotv1alpha1.NodeCacheCopyReady, row.State)
				require.Equal(t, []string{"clean"}, cacheOperations(h.broker))
			})
		})
	}
}

func TestCacheIncompleteImportProtectsSharedDirectory(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheReadyFixture()
		obj.Spec.Snapshots[0].ArtifactUID = ""
		obj.Spec.Snapshots[0].ContentUID = "import-uid"
		obj.Spec.Snapshots[0].ContentName = "imported"
		content.Name, content.UID = "imported", "import-uid"
		content.Spec.Source = nil
		content.Status.Storage.Artifacts[0].ArtifactHandle = "artifacts/content-uid/containers/main"
		row := obj.Status.Snapshots[0]
		row.ArtifactUID = "content-uid"
		row.ContentUID = "import-uid"
		row.Name = "imported"
		obj.Status.Snapshots = append(obj.Status.Snapshots, row)
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		writeManagedCopy(t, h.broker.basePath, "content-uid", "content-uid", "main")
		h.start()
		h.call("clean")
		synctest.Wait()
		live := readNodeCache(t, h)
		require.NotNil(t, cacheRow(live, "import-uid"))
		h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) { o.Spec.Snapshots[0].ArtifactUID = "content-uid" })
		synctest.Wait()
		h.tick(time.Minute)
		synctest.Wait()
		live = readNodeCache(t, h)
		require.Nil(t, cacheRow(live, "content-uid"))
		require.Equal(t, snapshotv1alpha1.NodeCacheCopyReady, cacheRow(live, "import-uid").State)
		for _, call := range h.broker.recorded() {
			if call.operation == "delete" {
				t.Errorf("Delete(%s) shares selected Ready directory", call.uid)
			}
		}
	})
}

func TestCacheMissingPatchRetry(t *testing.T) {
	for _, reappears := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			obj, content := cacheReadyFixture()
			var tries atomic.Int32
			h := newCacheHarness(t, obj, content, interceptor.Funcs{
				SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, o client.Object, p client.Patch, opts ...client.SubResourcePatchOption) error {
					row := cacheRow(o.(*snapshotv1alpha1.SnapshotNodeCache), "content-uid")
					if row != nil && row.Reason == snapshotv1alpha1.NodeCacheCopyMissing && tries.Add(1) == 1 {
						return errors.New("transient patch error")
					}
					return cl.SubResource(sub).Patch(ctx, o, p, opts...)
				},
			})
			h.start()
			h.call("clean")
			synctest.Wait()
			h.restoreMiss("this node holds no copy")
			synctest.Wait()
			require.EqualValues(t, 1, tries.Load())
			if reappears {
				writeManagedCopy(t, h.broker.basePath, "content-uid", "content-uid", "main")
			}
			for range 3 {
				h.tick(time.Minute)
				synctest.Wait()
			}
			row := cacheRow(readNodeCache(t, h), "content-uid")
			if reappears {
				require.Equal(t, snapshotv1alpha1.NodeCacheCopyReady, row.State)
				require.Empty(t, h.events)
				return
			}
			require.Equal(t, snapshotv1alpha1.NodeCacheCopyMissing, row.Reason)
			h.event(eventCopyMissing)
			require.Empty(t, h.events)
		})
	}
}

func TestCacheFullTableDefersAdoptionUntilRemoval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(false)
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
		for _, uid := range []string{"content-uid", "other"} {
			writeManagedCopy(t, h.broker.basePath, uid, uid, "main")
		}
		h.broker.delete = func(context.Context, string, string) error { return nil }
		h.start()
		h.call("clean")
		synctest.Wait()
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
			writeManagedCopy(t, h.broker.basePath, uid, uid, "main")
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

func TestCacheNewOwnerAfterRemovingProtectsDirectory(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheReadyFixture()
		other := obj.Spec.Snapshots[0]
		other.ContentUID, other.ContentName, other.Name, other.ArtifactUID = "import-uid", "imported", "imported", "content-uid"
		content.Name, content.UID = "imported", "import-uid"
		content.Spec.Source = nil
		content.Status.Storage.Artifacts[0].ArtifactHandle = "artifacts/content-uid/containers/main"
		obj.Spec.Snapshots = nil
		var added atomic.Bool
		h := newCacheHarness(t, obj, content, interceptor.Funcs{
			SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, o client.Object, p client.Patch, opts ...client.SubResourcePatchOption) error {
				if err := cl.SubResource(sub).Patch(ctx, o, p, opts...); err != nil {
					return err
				}
				after := o.(*snapshotv1alpha1.SnapshotNodeCache).DeepCopy()
				if row := cacheRow(after, "content-uid"); row != nil && row.State == snapshotv1alpha1.NodeCacheCopyRemoving && !added.Swap(true) {
					after.Spec.Snapshots = []snapshotv1alpha1.NodeCacheSnapshot{other}
					return cl.Update(ctx, after)
				}
				return nil
			},
		})
		writeManagedCopy(t, h.broker.basePath, "content-uid", "content-uid", "main")
		h.start()
		h.call("clean")
		synctest.Wait()
		require.True(t, added.Load())
		require.NotContains(t, cacheOperations(h.broker), "delete")
	})
}

func TestCacheRestoreDuringFillAndRemoval(t *testing.T) {
	obj, content := cacheFixture(true)
	ready, _ := cacheReadyFixture()
	for _, uid := range []string{"b", "c"} {
		s := ready.Spec.Snapshots[0]
		s.ContentName = uid
		s.ContentUID = uid
		s.ArtifactUID = uid
		s.Name = uid
		r := *ready.Status.Snapshots[0].DeepCopy()
		r.ArtifactUID = uid
		r.ContentUID = uid
		r.Name = uid
		obj.Spec.Snapshots = append(obj.Spec.Snapshots, s)
		obj.Status.Snapshots = append(obj.Status.Snapshots, r)
	}
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	writeManagedCopy(t, h.broker.basePath, "b", "b", "main")
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	stage := make(chan struct{})
	deleting := make(chan string, 1)
	h.broker.stage = func(ctx context.Context, r FillRequest) (uint64, error) {
		close(stage)
		select {
		case <-release:
			return 10, nil
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	h.broker.delete = func(ctx context.Context, id, uid string) error {
		deleting <- uid
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	h.start()
	select {
	case <-stage:
	case <-time.After(5 * time.Second):
		t.Fatal("stage not started")
	}
	h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) { o.Spec.Snapshots = o.Spec.Snapshots[:2] })
	select {
	case name := <-deleting:
		require.Equal(t, "c", name)
	case <-time.After(4 * time.Second):
		t.Fatal("delete did not start during fill")
	}
	access := h.controller.RestoreAccess()
	copy, reason := localcopy.ForRestore(logr.Discard(), "pod", h.broker.basePath, "b", "b", "main", access)
	require.NotNil(t, copy, reason)
	partial, reason := localcopy.ForRestore(logr.Discard(), "pod", h.broker.basePath, "content-uid", "content-uid", "main", access)
	require.Nil(t, partial)
	require.NotEmpty(t, reason)
	unblock()
	h.call("commit")
}

func TestCacheMissBurstRechecksEveryReadyCopy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheReadyFixture()
		other := obj.Spec.Snapshots[0]
		other.ContentUID, other.ContentName, other.ArtifactUID = "other", "other", "other"
		obj.Spec.Snapshots = append(obj.Spec.Snapshots, other)
		row := obj.Status.Snapshots[0]
		row.ContentUID, row.ArtifactUID = "other", "other"
		obj.Status.Snapshots = append(obj.Status.Snapshots, row)
		release := make(chan struct{})
		var hold atomic.Bool
		h := newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, o client.Object, opts ...client.GetOption) error {
			if hold.Swap(false) {
				select {
				case <-release:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return cl.Get(ctx, key, o, opts...)
		}})
		second := content.DeepCopy()
		second.Name, second.UID, second.ResourceVersion = "other", "other", ""
		require.NoError(t, h.client.Create(context.Background(), second))
		writeManagedCopy(t, h.broker.basePath, "content-uid", "content-uid", "main")
		h.start()
		h.call("clean")
		synctest.Wait()
		access := h.controller.RestoreAccess()
		hold.Store(true)
		h.controller.notify()
		synctest.Wait()
		for range 64 {
			access.ReportMissing(access.Lookup("content-uid"), "main")
		}
		access.ReportMissing(access.Lookup("other"), "main")
		close(release)
		synctest.Wait()
		live := readNodeCache(t, h)
		require.Equal(t, snapshotv1alpha1.NodeCacheCopyReady, cacheRow(live, "content-uid").State)
		require.Equal(t, snapshotv1alpha1.NodeCacheCopyMissing, cacheRow(live, "other").Reason)
		h.event(eventCopyMissing)
		require.Empty(t, h.events)
	})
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
		after := readNodeCache(t, h)
		require.Equal(t, snapshotv1alpha1.NodeCacheCopyReady, cacheRow(after, "late").State)
		require.Positive(t, after.Status.Used.Cmp(*after.Status.MaxSize))
		require.Equal(t, []string{"clean", "stage", "commit"}, cacheOperations(h.broker))
	})
}

func TestCacheMergedMissOnlyConfirmsAnAbsentRoot(t *testing.T) {
	testRootProbe(t, false)
}

func TestCacheMissOverflowOnlyConfirmsAnAbsentRoot(t *testing.T) {
	testRootProbe(t, true)
}

func testRootProbe(t *testing.T, overflow bool) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheReadyFixture()
		// Hold the owner in a read until the reports are queued.
		hold := make(chan struct{}, 1)
		release := make(chan struct{}, 1)
		h := newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, o client.Object, opts ...client.GetOption) error {
			select {
			case <-hold:
				select {
				case <-release:
				case <-ctx.Done():
					return ctx.Err()
				}
			default:
			}
			return cl.Get(ctx, key, o, opts...)
		}})
		var count atomic.Int32
		probes := make(chan string, 4)
		h.broker.probe = func(_ context.Context, uid, name string) (bool, error) {
			probes <- name
			return count.Add(1) == 1, nil
		}
		h.start()
		h.call("clean")
		synctest.Wait()
		access := h.controller.RestoreAccess()
		for i := 0; i < 2; i++ {
			observed := access.Lookup("content-uid")
			hold <- struct{}{}
			access.ReportMissing(observed, "main")
			synctest.Wait()
			if overflow {
				// Overflow the 16-entry channel with reports for the same container.
				for range 17 {
					access.ReportMissing(observed, "main")
				}
			} else {
				access.ReportMissing(observed, "other")
			}
			release <- struct{}{}
			synctest.Wait()
			require.Len(t, probes, 1)
			require.Empty(t, <-probes)
			row := cacheRow(readNodeCache(t, h), "content-uid")
			if i == 0 {
				require.Equal(t, snapshotv1alpha1.NodeCacheCopyReady, row.State)
			} else {
				require.Equal(t, snapshotv1alpha1.NodeCacheCopyMissing, row.Reason)
			}
		}
	})
}

func TestCacheReplacementIgnoresMissingReportFromPreviousObject(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheReadyFixture()
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		var probes atomic.Int32
		h.broker.probe = func(context.Context, string, string) (bool, error) {
			probes.Add(1)
			return false, nil
		}
		h.start()
		h.call("clean")
		synctest.Wait()
		access := h.controller.RestoreAccess()
		old := access.Lookup("content-uid")
		require.True(t, old.Ready)
		replacement := readNodeCache(t, h)
		require.NoError(t, h.client.Delete(h.queryContext, replacement))
		replacement.UID = "replacement"
		replacement.ResourceVersion = ""
		require.NoError(t, h.client.Create(h.queryContext, replacement))
		h.controller.notify()
		synctest.Wait()
		require.EqualValues(t, "replacement", access.Lookup("content-uid").CacheUID)
		access.ReportMissing(old, "main")
		synctest.Wait()
		require.Zero(t, probes.Load())
		require.True(t, access.Lookup("content-uid").Ready)
	})
}
