// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ai-dynamo/snapshot/agent/internal/localcopy"
	"github.com/ai-dynamo/snapshot/agent/internal/localcopy/testutil"
	"github.com/ai-dynamo/snapshot/agent/pkg/artifact"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func cacheReadyFixture() (*snapshotv1alpha1.SnapshotNodeCache, *snapshotv1alpha1.PodSnapshotContent) {
	obj, content := cacheFixture(false)
	row := cachePending(obj.Spec.Snapshots[0], nil)
	row.State = snapshotv1alpha1.NodeCacheCopyReady
	row.ArtifactUID = "content-uid"
	row.Size = resource.NewQuantity(10, resource.BinarySI)
	obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{*row}
	return obj, content
}

func TestCacheRemovalBusyReaderExcludesRestoreAndKeepsBytes(t *testing.T) {
	obj, content := cacheReadyFixture()
	obj.Spec.Snapshots = nil
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	writeManagedCopy(t, h.broker.basePath, "content-uid", "content-uid", "main")
	refused := make(chan struct{}, 1)
	var busy atomic.Bool
	busy.Store(true)
	h.broker.delete = func(context.Context, string) error {
		if busy.Load() {
			select {
			case refused <- struct{}{}:
			default:
			}
			return errCacheCopyInUse
		}
		return nil
	}
	h.start()
	h.call("delete")
	h.restoreMiss("the copy on this node is being removed")
	live := &snapshotv1alpha1.SnapshotNodeCache{}
	require.NoError(t, h.client.Get(context.Background(), client.ObjectKey{Name: "node-a"}, live))
	assert.Equal(t, int64(10), live.Status.Used.Value())
	select {
	case <-refused:
	case <-time.After(10 * time.Second):
		t.Fatal("expected a busy reader refusal")
	}
	busy.Store(false)
	h.retryCall("delete")
	removed := h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool { return cacheRow(o, "content-uid") == nil })
	assert.Zero(t, removed.Status.Used.Value())
	h.event("CopyRemoved")
}

func TestCacheRemovalReselectionFinishesBeforeRefill(t *testing.T) {
	obj, content := cacheReadyFixture()
	selected := obj.Spec.Snapshots[0]
	obj.Spec.Snapshots = nil
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })
	h.broker.delete = func(context.Context, string) error { close(entered); <-release; return nil }
	h.start()
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("Delete did not start")
	}
	h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) {
		o.Spec.Snapshots = []snapshotv1alpha1.NodeCacheSnapshot{selected}
	})
	h.restoreMiss("the copy on this node is being removed")
	once.Do(func() { close(release) })
	h.event(eventCopyRemoved)
	h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) {
		grantCacheCopy(o, 0)
	})
	h.call("stage")
	h.call("commit")
	h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
}

func TestCacheRemovalLostReplyAndPatchAreRetried(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheReadyFixture()
		obj.Spec.Snapshots = nil
		var lostPatch atomic.Bool
		h := newCacheHarness(t, obj, content, interceptor.Funcs{SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			err := cl.SubResource(sub).Patch(ctx, obj, patch, opts...)
			if err != nil {
				return err
			}
			if len(obj.(*snapshotv1alpha1.SnapshotNodeCache).Status.Snapshots) == 0 && !lostPatch.Swap(true) {
				return errors.New("status reply lost")
			}
			return nil
		}})
		var calls atomic.Int32
		h.broker.delete = func(context.Context, string) error {
			if calls.Add(1) == 1 {
				return errors.New("delete response lost after removal")
			}
			return nil
		}
		h.start()
		h.call("delete")
		synctest.Wait()
		h.clock.Step(time.Minute)
		synctest.Wait()
		require.True(t, lostPatch.Load())
		h.clock.Step(time.Second)
		synctest.Wait()
		status := readNodeCache(t, h)
		require.Empty(t, status.Status.Snapshots)
		assert.Zero(t, status.Status.Used.Value())
		h.event("CopyRemoved")
		assert.Empty(t, h.events)
		assert.Equal(t, int32(2), calls.Load())
	})
}

func TestCacheRemovalRefusesIncompleteLiveState(t *testing.T) {
	for _, mode := range []string{"read error", "not found", "terminating", "replacement"} {
		t.Run(mode, func(t *testing.T) {
			obj, content := cacheReadyFixture()
			obj.Spec.Snapshots = nil
			var refuse atomic.Bool
			observed := make(chan struct{}, 1)
			h := newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
				err := cl.Get(ctx, key, result, opts...)
				cache, ok := result.(*snapshotv1alpha1.SnapshotNodeCache)
				if !ok || !refuse.Load() {
					return err
				}
				select {
				case observed <- struct{}{}:
				default:
				}
				switch mode {
				case "read error":
					return errors.New("API unavailable")
				case "not found":
					return apierrors.NewNotFound(schema.GroupResource{Group: "nvidia.com", Resource: "snapshotnodecaches"}, key.Name)
				case "terminating":
					stamp := metav1.Now()
					cache.DeletionTimestamp = &stamp
				case "replacement":
					cache.UID = "replacement"
					cache.Status = snapshotv1alpha1.SnapshotNodeCacheStatus{}
				}
				return err
			}})
			h.broker.clean = func(context.Context) error { refuse.Store(true); return nil }
			h.start()
			h.call("clean")
			select {
			case <-observed:
			case <-time.After(10 * time.Second):
				t.Fatal("live state was not rechecked")
			}
			for _, call := range h.broker.recorded() {
				assert.NotEqual(t, "delete", call.operation)
			}
		})
	}
}

func TestCacheRemovalDoesNotTouchManualDirectory(t *testing.T) {
	obj, content := cacheFixture(false)
	obj.Spec.Snapshots = nil
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	path := testutil.WriteNodeCacheCopy(t, h.broker.basePath, "manual", "manual", "main")
	h.start()
	h.call("clean")
	require.DirExists(t, path)
	for _, call := range h.broker.recorded() {
		assert.NotEqual(t, "delete", call.operation)
	}
}

func TestCacheRemovalRestartRetriesDeselectedCopy(t *testing.T) {
	// A fresh controller has no removal memory and a fresh broker table. The
	// durable Ready row, absent from spec, is enough to reconstruct the intent.
	obj, content := cacheReadyFixture()
	obj.Spec.Snapshots = nil
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	root, err := artifact.ResolveContentRoot(h.broker.basePath, "content-uid")
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(root, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(root, "partial"), nil, 0o600))
	h.broker.delete = func(context.Context, string) error { return os.RemoveAll(root) }
	h.start()
	h.call("delete")
	h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool { return len(o.Status.Snapshots) == 0 })
	require.NoDirExists(t, root)
	// Recovery uses the tracked UID, not a scan of unrelated local directories.
	assert.NotNil(t, h.controller.RestoreAccess())
}

func TestCacheRemovalFreesCapacityWithoutRetryingMissingCopy(t *testing.T) {
	obj, content := cacheReadyFixture()
	limit := resource.MustParse("1Mi")
	obj.Status.MaxSize = &limit
	obj.Spec.Snapshots = append(obj.Spec.Snapshots, snapshotv1alpha1.NodeCacheSnapshot{Namespace: "work", Name: "other", ContentName: "other", ContentUID: "other", ArtifactUID: "other", Policies: []string{"policy"}})
	obj.Status.Snapshots = append(obj.Status.Snapshots, snapshotv1alpha1.NodeCacheSnapshotStatus{ContentUID: "other", State: snapshotv1alpha1.NodeCacheCopyFailed, Reason: snapshotv1alpha1.NodeCacheCopySizeLimit})
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	h.start()
	h.call("clean")
	h.restoreMiss("this node holds no copy")
	missing := h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool {
		// A new grant is required to fill the other copy.
		r, other := cacheRow(o, "content-uid"), cacheRow(o, "other")
		return r != nil && r.Reason == snapshotv1alpha1.NodeCacheCopyMissing &&
			other == nil
	})
	assert.Zero(t, missing.Status.Used.Value())
}

func TestCacheBusyRemovalsShareOneRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheReadyFixture()
		obj.Spec.Snapshots = nil
		for _, uid := range []string{"z", "a"} {
			row := *obj.Status.Snapshots[0].DeepCopy()
			row.ContentUID, row.ArtifactUID = uid, uid
			obj.Status.Snapshots = append(obj.Status.Snapshots, row)
		}
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		h.start()
		h.call("clean")
		synctest.Wait()
		for _, uid := range []string{"a", "content-uid", "z"} {
			require.Equal(t, uid, h.call("delete").uid)
		}
		require.Empty(t, h.broker.calls)
		h.tick(30 * time.Second)
		synctest.Wait()
		require.Empty(t, h.broker.calls)
		h.clock.Step(30 * time.Second)
		synctest.Wait()
		for _, uid := range []string{"a", "content-uid", "z"} {
			require.Equal(t, uid, h.call("delete").uid)
		}
		require.Empty(t, h.broker.calls)
	})
}

func TestCacheRemovalRetriesOtherUIDWhileReaderIsBusy(t *testing.T) {
	obj, content := cacheReadyFixture()
	obj.Spec.Snapshots = nil
	other := obj.Status.Snapshots[0]
	other.ContentUID = "other"
	other.ArtifactUID = "other"
	obj.Status.Snapshots = append(obj.Status.Snapshots, other)
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	h.broker.delete = func(_ context.Context, uid string) error {
		if uid == "content-uid" {
			return errCacheCopyInUse
		}
		return nil
	}
	h.start()
	first := h.call("delete")
	second := h.call("delete")
	assert.Equal(t, "content-uid", first.uid)
	assert.Equal(t, "other", second.uid)
	status := h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool { return cacheRow(o, "other") == nil })
	assert.NotNil(t, cacheRow(status, "content-uid"))
	assert.Equal(t, int64(10), status.Status.Used.Value())
}

func TestCacheRemovalKeepsSelectedReadyCopyAfterHistoryIsLost(t *testing.T) {
	// With A/B's current contract, these inputs also describe a healthy copy.
	// They cannot prove an earlier removal after reselection and restart.
	obj, content := cacheReadyFixture()
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	writeManagedCopy(t, h.broker.basePath, "content-uid", "content-uid", "main")
	h.start()
	h.call("clean")
	h.restoreMiss("")
	hit, miss := localcopy.ForRestore(logr.Discard(), "pod-key", h.broker.basePath, "content-uid", "content-uid", "main", h.controller.RestoreAccess())
	require.NotNil(t, hit)
	assert.Empty(t, miss)
	for _, call := range h.broker.recorded() {
		assert.NotEqual(t, "delete", call.operation)
	}
}

func TestCacheRemovalRetainsUnverifiableInterruptedTree(t *testing.T) {
	obj, content := cacheFixture(false)
	pending := cachePending(obj.Spec.Snapshots[0], nil)
	pending.State = snapshotv1alpha1.NodeCacheCopyFilling
	pending.ArtifactUID = pending.ContentUID
	obj.Spec.Snapshots = nil
	other := *pending.DeepCopy()
	other.ContentUID = "other"
	other.ArtifactUID = "other"
	other.State = snapshotv1alpha1.NodeCacheCopyReady
	other.Size = resource.NewQuantity(10, resource.BinarySI)
	obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{*pending, other}
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	root, err := artifact.ResolveContentRoot(h.broker.basePath, "content-uid")
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(root, 0o700))
	sentinel := filepath.Join(root, "unverified")
	require.NoError(t, os.WriteFile(sentinel, []byte("keep"), 0o600))
	h.broker.delete = func(_ context.Context, uid string) error {
		if uid != "other" {
			return errors.New("unverified UID must not be deleted")
		}
		return nil
	}
	h.start()
	call := h.call("delete")
	assert.Equal(t, "other", call.uid)
	h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool { return cacheRow(o, "other") == nil })
	h.stop()
	for _, call := range h.broker.recorded() {
		if call.operation == "delete" {
			assert.Equal(t, "other", call.uid)
		}
	}
	require.FileExists(t, sentinel)
}

func TestCacheRemovalAllowsNewFillAfterSizeLimit(t *testing.T) {
	for _, mode := range []string{"retained grant", "new grant"} {
		t.Run(mode, func(t *testing.T) {
			obj, content := cacheFixture(true)
			old := snapshotv1alpha1.NodeCacheSnapshot{Namespace: "work", Name: "old", ContentName: "old", ContentUID: "old", ArtifactUID: "old", Policies: []string{"policy"}}
			obj.Spec.Snapshots = append(obj.Spec.Snapshots, old)
			limit := resource.MustParse("1Mi")
			obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{{
				ContentUID: old.ContentUID, State: snapshotv1alpha1.NodeCacheCopyReady, Size: &limit,
			}}
			h := newCacheHarness(t, obj, content, interceptor.Funcs{})
			h.controller.maxSize = limit

			h.broker.delete = func(context.Context, string) error { return nil }
			h.start()
			refused := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyFailed))
			row := cacheRow(refused, "content-uid")
			require.Equal(t, snapshotv1alpha1.NodeCacheCopySizeLimit, row.Reason)
			require.Zero(t, row.Attempts)
			h.event("CopyFailed")

			h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) {
				o.Spec.Snapshots = o.Spec.Snapshots[:1]
				if mode == "new grant" {
					withdrawCacheGrant(o)
				}
			})
			h.event("CopyRemoved")
			h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool { return cacheRow(o, "content-uid") == nil })
			h.grant(0)
			ready := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
			require.Equal(t, ready.Spec.Source.GrantUID, ready.Status.LastGrantUID)
			h.stop()
			assert.Zero(t, cacheRow(ready, "content-uid").Attempts)
			assert.Positive(t, ready.Status.Used.Value())
			assert.Equal(t, []string{"clean", "delete", "stage", "commit"}, cacheOperations(h.broker))
			require.Empty(t, h.broker.inspected())
		})
	}
}

func TestCacheRemovalFreedRoomSupersedesInFlightSizeRefusal(t *testing.T) {
	obj, content := cacheFixture(true)
	obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{{ContentUID: "old", State: snapshotv1alpha1.NodeCacheCopyReady, Size: resource.NewQuantity(10, resource.BinarySI)}}
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	stageStarted := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })
	var stages atomic.Int32
	h.broker.stage = func(ctx context.Context, _ FillRequest) (uint64, error) {
		if stages.Add(1) == 1 {
			close(stageStarted)
			select {
			case <-release:
				return 0, errCacheSizeLimit
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		}
		return 10, nil
	}
	h.broker.delete = func(ctx context.Context, _ string) error {
		select {
		case <-stageStarted:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	h.start()
	h.call("stage")
	h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool { return cacheRow(o, "old") == nil })
	once.Do(func() { close(release) })
	h.call("abort")
	h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyPending))
	h.grant(0)
	h.call("stage")
	h.call("commit")
	ready := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
	assert.Zero(t, cacheRow(ready, "content-uid").Attempts)
	assert.Equal(t, int64(10), ready.Status.Used.Value())
}

func TestCacheRemovalWorkerRefusesIncompleteLiveState(t *testing.T) {
	for _, mode := range []string{"read error", "not found", "terminating", "replacement"} {
		t.Run(mode, func(t *testing.T) {
			obj, content := cacheReadyFixture()
			obj.Spec.Snapshots = nil
			obj.Status.Snapshots[0].State = snapshotv1alpha1.NodeCacheCopyRemoving
			var armed atomic.Bool
			var reads atomic.Int32
			settled := make(chan struct{})
			release := make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			defer unblock()
			var h *cacheHarness
			h = newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
				err := cl.Get(ctx, key, result, opts...)
				cache, ok := result.(*snapshotv1alpha1.SnapshotNodeCache)
				if err != nil || !ok || !armed.Load() || ctx == h.queryContext {
					return err
				}
				// Fake time is frozen and the informer initially contains no object.
				// After Clean, read 1 belongs to the owner; read 2 is the
				// removal worker's final live authorization check.
				switch reads.Add(1) {
				case 2:
					switch mode {
					case "read error":
						return errors.New("API unavailable")
					case "not found":
						return apierrors.NewNotFound(schema.GroupResource{Group: "nvidia.com", Resource: "snapshotnodecaches"}, key.Name)
					case "terminating":
						stamp := metav1.NewTime(h.clock.Now())
						cache.DeletionTimestamp = &stamp
					case "replacement":
						// Keep the matching row: only the UID guard can refuse this.
						cache.UID = "replacement"
					}
				case 3:
					// The next owner read starts after acceptRemoval consumed the
					// worker result. Hold it while the test snapshots settled state.
					close(settled)
					select {
					case <-release:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				return nil
			}})
			h.broker.clean = func(context.Context) error { armed.Store(true); return nil }
			h.broker.delete = func(context.Context, string) error { return nil }
			gvr := snapshotv1alpha1.GroupVersion.WithResource("snapshotnodecaches")
			require.NoError(t, h.dynamic.Resource(gvr).Delete(context.Background(), obj.Name, metav1.DeleteOptions{}))
			h.start()
			// Do not notify, advance time or query the harness before this barrier.
			select {
			case <-settled:
			case <-time.After(10 * time.Second):
				unblock()
				t.Fatal("removal worker result was not consumed")
			}
			history := h.broker.recorded()
			stored := &snapshotv1alpha1.SnapshotNodeCache{}
			readErr := h.client.Get(h.queryContext, client.ObjectKey{Name: obj.Name}, stored)
			eventCount := len(h.events)
			// Release held work before every assertion that can stop the test.
			unblock()
			require.NoError(t, readErr)
			var operations []string
			for _, call := range history {
				operations = append(operations, call.operation)
			}
			require.Equal(t, []string{"clean"}, operations)
			assert.True(t, cacheRowsEqual(cacheRow(obj, "content-uid"), cacheRow(stored, "content-uid")))
			require.NotNil(t, stored.Status.Used)
			assert.Equal(t, int64(10), stored.Status.Used.Value())
			assert.Zero(t, eventCount, "refused removal must emit no CopyRemoved")
			h.retryCall("delete")
			cleared := h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool { return cacheRow(o, "content-uid") == nil })
			assert.True(t, cleared.Status.Used.IsZero())
			select {
			case event := <-h.events:
				assert.Equal(t, "CopyRemoved", event.Reason)
			case <-time.After(10 * time.Second):
				t.Fatal("healthy retry did not emit CopyRemoved")
			}
			h.stop()
			history = h.broker.recorded()
			require.Len(t, history, 2)
			assert.Equal(t, "clean", history[0].operation)
			assert.Equal(t, "delete", history[1].operation)
			assert.Equal(t, "content-uid", history[1].uid)
			assert.Empty(t, h.events)
		})
	}
}

func waitCacheDecision(t *testing.T, h *cacheHarness, accept func(localcopy.Decision) bool) localcopy.Decision {
	t.Helper()
	deadline := time.NewTimer(10 * time.Second)
	defer deadline.Stop()
	for {
		decision := h.controller.RestoreAccess().Lookup("content-uid")
		if accept(decision) {
			return decision
		}
		h.controller.wakeController()
		// A GET completion precedes the owner's view update. Keep an observable
		// API read available until the requested object identity is published.
		_ = h.client.Get(context.Background(), client.ObjectKey{Name: "node-a"}, &snapshotv1alpha1.SnapshotNodeCache{})
		select {
		case <-h.progress:
		case <-h.patches:
		case <-deadline.C:
			t.Fatal("cache decision did not settle")
		}
	}
}

func TestCacheRemovalDuringObjectReplacement(t *testing.T) {
	for _, grant := range []bool{false, true} {
		for _, gap := range []bool{false, true} {
			for _, outcome := range []string{"success", "busy", "unknown"} {
				t.Run(fmt.Sprintf("grant-%t/gap-%t/%s", grant, gap, outcome), func(t *testing.T) {
					obj, content := cacheReadyFixture()
					selected := obj.Spec.Snapshots[0]
					obj.Spec.Snapshots = nil

					h := newCacheHarness(t, obj, content, interceptor.Funcs{})
					writeManagedCopy(t, h.broker.basePath, "content-uid", "content-uid", "main")
					root, err := artifact.ResolveContentRoot(h.broker.basePath, "content-uid")
					require.NoError(t, err)
					entered := make(chan struct{})
					release := make(chan struct{})
					var once sync.Once
					unblock := func() { once.Do(func() { close(release) }) }
					defer unblock()
					h.broker.delete = func(ctx context.Context, _ string) error {
						close(entered)
						// Keep the RPC outstanding until the test selects its outcome.
						select {
						case <-release:
						case <-ctx.Done():
							return ctx.Err()
						}
						if outcome == "busy" {
							return errCacheCopyInUse
						}
						if err := os.RemoveAll(root); err != nil {
							return err
						}
						if outcome == "unknown" {
							return errors.New("delete reply lost")
						}
						return nil
					}
					h.broker.reset = func(context.Context) error { return os.RemoveAll(filepath.Join(h.broker.basePath, "artifacts")) }
					h.start()
					select {
					case <-entered:
					case <-time.After(10 * time.Second):
						t.Fatal("Delete did not enter")
					}
					require.NoError(t, h.client.Delete(context.Background(), obj))
					if gap {
						h.controller.wakeController()
						decision := waitCacheDecision(t, h, func(d localcopy.Decision) bool { return d.CacheUID == "" })
						assert.False(t, decision.Ready)
						copy, miss := localcopy.ForRestore(logr.Discard(), "pod", h.broker.basePath, "content-uid", "content-uid", "main", h.controller.RestoreAccess())
						assert.Nil(t, copy)
						assert.Equal(t, "this node holds no copy", miss)
					}
					replacement := obj.DeepCopy()
					replacement.ResourceVersion = ""
					replacement.UID = "replacement"
					replacement.Status = snapshotv1alpha1.SnapshotNodeCacheStatus{}
					replacement.Spec.Snapshots = []snapshotv1alpha1.NodeCacheSnapshot{selected}
					if grant {
						grantCacheCopy(replacement, 0)
					}
					other := content.DeepCopy()
					other.Name = "other"
					other.UID = "other"
					other.ResourceVersion = ""
					require.NoError(t, h.client.Create(context.Background(), other))
					writeManagedCopy(t, h.broker.basePath, "other", "other", "main")
					replacement.Spec.Snapshots = append(replacement.Spec.Snapshots, snapshotv1alpha1.NodeCacheSnapshot{Namespace: "work", Name: "other", ContentName: "other", ContentUID: "other", ArtifactUID: "other", Policies: []string{"policy"}})
					require.NoError(t, h.client.Create(context.Background(), replacement))
					h.controller.wakeController()
					waitCacheDecision(t, h, func(d localcopy.Decision) bool { return d.CacheUID == "replacement" })
					{
						decision := h.controller.RestoreAccess().Lookup("content-uid")
						assert.False(t, decision.Removing)
						assert.Empty(t, decision.ArtifactUID)
						assert.False(t, decision.Ready)
						copy, miss := localcopy.ForRestore(logr.Discard(), "pod", h.broker.basePath, "content-uid", "content-uid", "main", h.controller.RestoreAccess())
						assert.Nil(t, copy)
						assert.Equal(t, "this node holds no copy", miss)
						stored := &snapshotv1alpha1.SnapshotNodeCache{}
						require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: obj.Name}, stored))
						assert.Nil(t, cacheRow(stored, "content-uid"))
						for _, call := range h.broker.recorded() {
							assert.NotEqual(t, "stage", call.operation)
							assert.NotEqual(t, "commit", call.operation)
						}
					}
					unblock()
					if !grant {
						h.grant(0)
					}
					h.call("reset")
					{
						h.call("stage")
						h.call("commit")
						h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool {
							r := cacheRow(o, "content-uid")
							return r != nil && r.State == snapshotv1alpha1.NodeCacheCopyReady
						})
					}
					h.grant(1)
					h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool {
						r := cacheRow(o, "other")
						return r != nil && r.State == snapshotv1alpha1.NodeCacheCopyReady
					})
					h.stop()
					for len(h.events) > 0 {
						event := <-h.events
						assert.NotEqual(t, "CopyRemoved", event.Reason, "old work must not mutate the replacement's status or events")
					}
				})
			}
		}
	}
}

func TestCacheRemovalPublishesWithdrawalBeforeDelete(t *testing.T) {
	obj, content := cacheReadyFixture()
	var armed atomic.Bool
	var reads atomic.Int32
	var held atomic.Bool
	patchEntered := make(chan struct{})
	patchRelease := make(chan struct{})
	deleteRelease := make(chan struct{})
	var patchOnce, deleteOnce sync.Once
	releasePatch := func() { patchOnce.Do(func() { close(patchRelease) }) }
	releaseDelete := func() { deleteOnce.Do(func() { close(deleteRelease) }) }
	defer releasePatch()
	defer releaseDelete()
	type observation struct {
		decision localcopy.Decision
		copy     *localcopy.Copy
		miss     string
	}
	deletion := make(chan observation, 1)
	var h *cacheHarness
	h = newCacheHarness(t, obj, content, interceptor.Funcs{
		Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
			err := cl.Get(ctx, key, result, opts...)
			live, ok := result.(*snapshotv1alpha1.SnapshotNodeCache)
			if err != nil || !ok || ctx == h.queryContext || !armed.Load() {
				return err
			}
			if reads.Add(1) == 1 {
				// The owner accepts the withdrawal before refreshing status.
				live.Spec.Snapshots = []snapshotv1alpha1.NodeCacheSnapshot{{Namespace: "work", Name: "other", ContentUID: "other", ArtifactUID: "other", ContentName: "other", Policies: []string{"policy"}}}
				if err := cl.Update(ctx, live); err != nil {
					return err
				}
				stamp := metav1.NewTime(h.clock.Now().Add(-time.Hour))
				live.Status.UpdatedAt = &stamp
				if err := cl.Status().Update(ctx, live); err != nil {
					return err
				}
				return cl.Get(ctx, key, result, opts...)
			}
			return nil
		},
		SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, object client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			if armed.Load() && reads.Load() >= 1 && held.CompareAndSwap(false, true) {
				close(patchEntered)
				select {
				case <-patchRelease:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return cl.SubResource(sub).Patch(ctx, object, patch, opts...)
		},
	})
	otherContent := content.DeepCopy()
	otherContent.Name, otherContent.UID, otherContent.ResourceVersion = "other", "other", ""
	require.NoError(t, h.client.Create(context.Background(), otherContent))
	writeManagedCopy(t, h.broker.basePath, "content-uid", "content-uid", "main")
	root, err := artifact.ResolveContentRoot(h.broker.basePath, "content-uid")
	require.NoError(t, err)
	h.broker.clean = func(context.Context) error { armed.Store(true); return nil }
	h.broker.delete = func(ctx context.Context, _ string) error {
		access := h.controller.RestoreAccess()
		decision := access.Lookup("content-uid")
		copy, miss := localcopy.ForRestore(logr.Discard(), "pod", h.broker.basePath, "content-uid", "content-uid", "main", access)
		deletion <- observation{decision: decision, copy: copy, miss: miss}
		select {
		case <-deleteRelease:
			return os.RemoveAll(root)
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	gvr := snapshotv1alpha1.GroupVersion.WithResource("snapshotnodecaches")
	require.NoError(t, h.dynamic.Resource(gvr).Delete(context.Background(), obj.Name, metav1.DeleteOptions{}))
	h.start()
	select {
	case <-patchEntered:
	case <-time.After(10 * time.Second):
		releasePatch()
		releaseDelete()
		t.Fatal("refresh heartbeat patch was not reached")
	}
	patchDecision := h.controller.RestoreAccess().Lookup("content-uid")
	patchCopy, patchMiss := localcopy.ForRestore(logr.Discard(), "pod", h.broker.basePath, "content-uid", "content-uid", "main", h.controller.RestoreAccess())
	before := &snapshotv1alpha1.SnapshotNodeCache{}
	beforeErr := h.client.Get(h.queryContext, client.ObjectKey{Name: obj.Name}, before)
	initialHistory := cacheOperations(h.broker)
	releasePatch()
	var observed observation
	select {
	case observed = <-deletion:
	case <-time.After(10 * time.Second):
		releaseDelete()
		t.Fatal("Delete did not observe the withdrawal")
	}
	during := &snapshotv1alpha1.SnapshotNodeCache{}
	duringErr := h.client.Get(h.queryContext, client.ObjectKey{Name: obj.Name}, during)
	releaseDelete()
	// Held work is released before assertions can stop the test.
	require.NoError(t, beforeErr)
	require.NoError(t, duringErr)
	assert.True(t, patchDecision.Removing)
	assert.Nil(t, patchCopy)
	assert.Equal(t, "the copy on this node is being removed", patchMiss)
	assert.Equal(t, []string{"clean"}, initialHistory)
	assert.Equal(t, int64(10), before.Status.Used.Value())
	assert.True(t, observed.decision.Removing)
	assert.Nil(t, observed.copy)
	assert.Equal(t, "the copy on this node is being removed", observed.miss)
	assert.Equal(t, int64(10), during.Status.Used.Value())
	assert.Equal(t, snapshotv1alpha1.NodeCacheCopyRemoving, cacheRow(during, "content-uid").State)
	cleared := h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool { return cacheRow(o, "content-uid") == nil })
	assert.True(t, cleared.Status.Used.IsZero())
	h.event("CopyRemoved")
	h.stop()
	assert.Equal(t, []string{"clean", "delete"}, cacheOperations(h.broker))
	events, err := h.controller.events.CoreV1().Events("default").List(context.Background(), metav1.ListOptions{})
	require.NoError(t, err)
	require.Len(t, events.Items, 1)
	assert.Equal(t, "CopyRemoved", events.Items[0].Reason)
}

func TestCacheRemovalPublishesWithdrawalSeenByStatusWrite(t *testing.T) {
	obj, content := cacheReadyFixture()
	other := *obj.Spec.Snapshots[0].DeepCopy()
	other.ContentUID, other.ContentName, other.Name, other.ArtifactUID = "other", "other", "other", "other"
	obj.Spec.Snapshots = append(obj.Spec.Snapshots, other)
	grantCacheCopy(obj, 1)
	var armed atomic.Bool
	var reads atomic.Int32
	var held atomic.Bool
	patchEntered := make(chan struct{})
	patchRelease := make(chan struct{})
	deleteRelease := make(chan struct{})
	var patchOnce, deleteOnce sync.Once
	releasePatch := func() { patchOnce.Do(func() { close(patchRelease) }) }
	releaseDelete := func() { deleteOnce.Do(func() { close(deleteRelease) }) }
	deletion := make(chan string, 4)
	var h *cacheHarness
	h = newCacheHarness(t, obj, content, interceptor.Funcs{
		Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
			err := cl.Get(ctx, key, result, opts...)
			live, ok := result.(*snapshotv1alpha1.SnapshotNodeCache)
			if err != nil || !ok || ctx == h.queryContext || !armed.Load() {
				return err
			}
			number := reads.Add(1)
			// Withdraw the first selection on the read after cleanup.
			if number == 1 {
				live.Spec.Snapshots = []snapshotv1alpha1.NodeCacheSnapshot{other}
				if err := cl.Update(ctx, live); err != nil {
					return err
				}
				return cl.Get(ctx, key, result, opts...)
			}
			return nil
		},
		SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, object client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			if armed.Load() && reads.Load() >= 1 && held.CompareAndSwap(false, true) {
				close(patchEntered)
				select {
				case <-patchRelease:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return cl.SubResource(sub).Patch(ctx, object, patch, opts...)
		},
	})
	otherContent := content.DeepCopy()
	otherContent.Name, otherContent.UID = "other", "other"
	otherContent.ResourceVersion = ""
	require.NoError(t, h.client.Create(context.Background(), otherContent))
	writeManagedCopy(t, h.broker.basePath, "content-uid", "content-uid", "main")

	root, err := artifact.ResolveContentRoot(h.broker.basePath, "content-uid")
	require.NoError(t, err)
	h.broker.clean = func(context.Context) error { armed.Store(true); return nil }
	h.broker.delete = func(ctx context.Context, uid string) error {
		deletion <- uid
		select {
		case <-deleteRelease:
			return os.RemoveAll(root)
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	// Prevent the informer's initial event from adding a read to the sequence.
	gvr := snapshotv1alpha1.GroupVersion.WithResource("snapshotnodecaches")
	require.NoError(t, h.dynamic.Resource(gvr).Delete(context.Background(), obj.Name, metav1.DeleteOptions{}))
	h.start()
	// These cleanups run before the harness stops and joins its workers.
	t.Cleanup(func() { releasePatch(); releaseDelete() })
	select {
	case <-patchEntered:
	case <-time.After(10 * time.Second):
		t.Fatal("withdrawal status patch was not reached")
	}
	decision := h.controller.RestoreAccess().Lookup("content-uid")
	copy, miss := localcopy.ForRestore(logr.Discard(), "pod", h.broker.basePath, "content-uid", "content-uid", "main", h.controller.RestoreAccess())
	require.True(t, decision.Removing, "persistChange must publish the withdrawal before its patch finishes")
	assert.Nil(t, copy)
	assert.Equal(t, "the copy on this node is being removed", miss)
	assert.NotContains(t, cacheOperations(h.broker), "delete")
	releasePatch()
	select {
	case uid := <-deletion:
		require.Equal(t, "content-uid", uid)
	case <-time.After(10 * time.Second):
		t.Fatal("withdrawn copy was not deleted")
	}
	releaseDelete()
	h.status(func(obj *snapshotv1alpha1.SnapshotNodeCache) bool {
		row := cacheRow(obj, "other")
		return cacheRow(obj, "content-uid") == nil && row != nil && row.State == snapshotv1alpha1.NodeCacheCopyReady
	})
	var reasons []string
	for range 2 {
		select {
		case event := <-h.events:
			reasons = append(reasons, event.Reason)
		case <-time.After(10 * time.Second):
			t.Fatalf("missing event after withdrawal, got %v", reasons)
		}
	}
	h.stop()
	assert.ElementsMatch(t, []string{"clean", "delete", "stage", "commit"}, cacheOperations(h.broker))
	assert.ElementsMatch(t, []string{eventCopyReady, eventCopyRemoved}, reasons)
}

func TestCacheRemovalUsesLocalUIDWithoutContent(t *testing.T) {
	for _, restart := range []bool{false, true} {
		for _, sourceUID := range []string{"source-uid", ""} {
			t.Run(fmt.Sprintf("restart=%t/uid=%s", restart, sourceUID), func(t *testing.T) {
				obj, _ := cacheReadyFixture()
				obj.Status.Snapshots[0].ArtifactUID = sourceUID
				if restart {
					first := newCacheHarness(t, obj, nil, interceptor.Funcs{})
					first.start()
					obj = first.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool { return o.Status.UpdatedAt != nil })
					first.stop()
				}
				obj.Spec.Snapshots = nil
				h := newCacheHarness(t, obj, nil, interceptor.Funcs{})
				h.broker.delete = func(context.Context, string) error { return nil }
				h.start()
				call := h.call("delete")
				assert.Equal(t, "content-uid", call.uid)
				h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool { return len(o.Status.Snapshots) == 0 })
			})
		}
	}
}

func TestCacheRemovalHeartbeatRequiresAnotherGrant(t *testing.T) {
	for _, granted := range []bool{false, true} {
		t.Run(fmt.Sprint(granted), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				obj, content := cacheReadyFixture()
				obj.Status.Snapshots[0].State = snapshotv1alpha1.NodeCacheCopyRemoving
				if granted {
					other := &obj.Spec.Snapshots[0]
					other.ContentUID, other.ContentName, other.Name, other.ArtifactUID = "other", "other", "other", "other"
					grantCacheCopy(obj, 0)
				} else {
					obj.Spec.Snapshots = nil
				}
				h := newCacheHarness(t, obj, content, interceptor.Funcs{})
				// A blocked removal does not suppress heartbeats after startup is ready.
				h.broker.delete = func(ctx context.Context, _ string) error { <-ctx.Done(); return ctx.Err() }
				if granted {
					other := content.DeepCopy()
					other.Name = "other"
					other.UID = "other"
					other.ResourceVersion = ""
					require.NoError(t, h.client.Create(h.queryContext, other))
				}
				h.broker.stage = func(ctx context.Context, _ FillRequest) (uint64, error) { <-ctx.Done(); return 0, ctx.Err() }
				h.start()
				h.call("delete")
				synctest.Wait()
				for len(h.patches) > 0 {
					<-h.patches
				}
				h.clock.Step(time.Minute)
				synctest.Wait()
				if !granted {
					require.Empty(t, h.patches)
					return
				}
				require.Len(t, h.patches, 1)
				heartbeat := <-h.patches
				require.True(t, heartbeat.Status.UpdatedAt.Time.Equal(h.clock.Now()))
				require.True(t, cacheHasState(snapshotv1alpha1.NodeCacheCopyRemoving)(heartbeat))
				require.EqualValues(t, 10, heartbeat.Status.Used.Value())
			})
		})
	}
}
