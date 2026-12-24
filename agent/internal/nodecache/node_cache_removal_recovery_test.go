// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ai-dynamo/snapshot/agent/internal/localcopy"
	"github.com/ai-dynamo/snapshot/agent/internal/localcopy/testutil"
	"github.com/go-logr/logr"

	"github.com/ai-dynamo/snapshot/agent/pkg/artifact"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ktypes "k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

// This selected but invalid tree requests metadata only after the earlier
// missing-copy worker releases the one disk slot. It does not add Ready bytes.
func addMissingCheckBarrier(t *testing.T, h *cacheHarness, name string) {
	t.Helper()
	_, content := cacheFixture(false)
	content.Name = name
	content.UID = ktypes.UID(name)
	require.NoError(t, h.client.Create(context.Background(), content))
	writeManagedCopy(t, h.controller.basePath, name, "", "main")
	h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) {
		o.Spec.Snapshots = append(o.Spec.Snapshots, snapshotv1alpha1.NodeCacheSnapshot{Namespace: "work", Name: name, ContentUID: name, ArtifactUID: name, ContentName: name, Policies: []string{"policy"}})
	})
}
func waitMissingCheckBarrier(t *testing.T, reads <-chan string, name string) {
	t.Helper()
	timeout := time.NewTimer(10 * time.Second)
	defer timeout.Stop()
	for {
		select {
		case got := <-reads:
			if got == name {
				return
			}
		case <-timeout.C:
			t.Fatal("queued missing-copy check did not settle before the next disk worker")
			return
		}
	}
}

func TestCacheMissingPatchFailureRechecksReappearingCopy(t *testing.T) {
	obj, content := cacheReadyFixture()
	failed := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })
	reads := make(chan string, 8)
	var first atomic.Bool
	h := newCacheHarness(t, obj, content, interceptor.Funcs{
		Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
			if _, ok := result.(*snapshotv1alpha1.PodSnapshotContent); ok && strings.HasPrefix(key.Name, "barrier-") {
				reads <- key.Name
			}
			return cl.Get(ctx, key, result, opts...)
		},
		SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, result client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			row := cacheRow(result.(*snapshotv1alpha1.SnapshotNodeCache), "content-uid")
			if row != nil && row.Reason == snapshotv1alpha1.NodeCacheCopyMissing && !first.Swap(true) {
				close(failed)
				select {
				case <-release:
					return errors.New("write failed before apply")
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return cl.SubResource(sub).Patch(ctx, result, patch, opts...)
		},
	})
	h.start()
	h.call("clean")
	h.restoreMiss("this node holds no copy")
	select {
	case <-failed:
	case <-time.After(10 * time.Second):
		t.Fatal("Missing patch was not attempted")
	}
	writeManagedCopy(t, h.controller.basePath, "content-uid", "content-uid", "main")
	addMissingCheckBarrier(t, h, "barrier-one")
	once.Do(func() { close(release) })
	waitMissingCheckBarrier(t, reads, "barrier-one")
	h.tick(5 * time.Second)
	addMissingCheckBarrier(t, h, "barrier-two")
	waitMissingCheckBarrier(t, reads, "barrier-two")
	current := &snapshotv1alpha1.SnapshotNodeCache{}
	require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: "node-a"}, current))
	assert.Equal(t, snapshotv1alpha1.NodeCacheCopyReady, cacheRow(current, "content-uid").State)
	assert.Equal(t, int64(10), current.Status.Used.Value())
	for {
		select {
		case event := <-h.events:
			assert.NotEqual(t, "CopyMissing", event.Reason)
		default:
			return
		}
	}
}

func TestCacheMissingAppliedPatchLostReplyEmitsOnce(t *testing.T) {
	obj, content := cacheReadyFixture()
	var lost atomic.Bool
	h := newCacheHarness(t, obj, content, interceptor.Funcs{SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, result client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
		err := cl.SubResource(sub).Patch(ctx, result, patch, opts...)
		if err != nil {
			return err
		}
		if row := cacheRow(result.(*snapshotv1alpha1.SnapshotNodeCache), "content-uid"); row != nil && row.Reason == snapshotv1alpha1.NodeCacheCopyMissing && !lost.Swap(true) {
			return errors.New("reply lost after apply")
		}
		return nil
	}})
	h.start()
	h.call("clean")
	h.restoreMiss("this node holds no copy")
	h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyFailed))
	// The controller reports the change on the read that follows the lost reply.
	h.tick(time.Second)
	h.event("CopyMissing")
	h.stop()
	events, err := h.controller.events.CoreV1().Events("default").List(context.Background(), metav1.ListOptions{})
	require.NoError(t, err)
	require.Len(t, events.Items, 1)
	assert.Equal(t, "CopyMissing", events.Items[0].Reason)
	assert.Equal(t, []string{"clean"}, cacheOperations(h.broker))
}

func TestCacheRemovalRecoversWithdrawnPendingPublication(t *testing.T) {
	obj, _ := cacheFixture(false)
	row := cachePending(obj.Spec.Snapshots[0], nil)
	row.State = snapshotv1alpha1.NodeCacheCopyFilling
	row.ArtifactUID = row.ContentUID
	obj.Spec.Snapshots = nil
	obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{*row}
	h := newCacheHarness(t, obj, nil, interceptor.Funcs{})
	root, err := artifact.ResolveContentRoot(h.controller.basePath, "content-uid")
	require.NoError(t, err)
	writeManagedCopy(t, h.controller.basePath, "content-uid", "content-uid", "main")
	sentinel := testutil.WriteNodeCacheCopy(t, h.controller.basePath, "manual", "manual", "main")
	excluded := make(chan string, 1)
	h.broker.delete = func(context.Context, string, string) error {
		_, miss := localcopy.ForRestore(logr.Discard(), "pod-key", h.controller.basePath, "content-uid", "content-uid", "main", h.controller.RestoreAccess())
		excluded <- miss
		return os.RemoveAll(root)
	}
	h.start()
	h.call("delete")
	select {
	case miss := <-excluded:
		assert.Equal(t, "the copy on this node is being removed", miss)
	case <-time.After(10 * time.Second):
		t.Fatal("Delete did not check restore exclusion")
	}
	removed := h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool { return len(o.Status.Snapshots) == 0 })
	assert.Zero(t, removed.Status.Used.Value())
	require.NoDirExists(t, root)
	require.DirExists(t, sentinel)
	h.event("CopyRemoved")
	assert.Equal(t, []string{"clean", "delete"}, cacheOperations(h.broker))
	h.restoreMiss("this node holds no copy")
}

func TestCacheRemovalDanglingContainerLinkIsNotMissing(t *testing.T) {
	obj, content := cacheReadyFixture()
	reads := make(chan string, 8)
	h := newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
		if _, ok := result.(*snapshotv1alpha1.PodSnapshotContent); ok && strings.HasPrefix(key.Name, "barrier-") {
			reads <- key.Name
		}
		return cl.Get(ctx, key, result, opts...)
	}})
	path := writeManagedCopy(t, h.controller.basePath, "content-uid", "", "main")
	require.NoError(t, os.Remove(path))
	require.NoError(t, os.Symlink(filepath.Join(t.TempDir(), "absent"), path))
	h.start()
	h.call("clean")
	_, _ = localcopy.ForRestore(logr.Discard(), "pod-key", h.controller.basePath, "content-uid", "content-uid", "main", h.controller.RestoreAccess())
	addMissingCheckBarrier(t, h, "barrier-link")
	waitMissingCheckBarrier(t, reads, "barrier-link")
	current := &snapshotv1alpha1.SnapshotNodeCache{}
	require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: "node-a"}, current))
	assert.Equal(t, snapshotv1alpha1.NodeCacheCopyReady, cacheRow(current, "content-uid").State)
	assert.Equal(t, int64(10), current.Status.Used.Value())
}

func TestCachePendingRemovalKeepsProofAcrossRetriesAndReselection(t *testing.T) {
	for _, fault := range []string{"busy", "partial lost reply"} {
		t.Run(fault, func(t *testing.T) {
			obj, _ := cacheFixture(false)
			selected := obj.Spec.Snapshots[0]
			row := cachePending(selected, nil)
			row.State = snapshotv1alpha1.NodeCacheCopyFilling
			row.ArtifactUID = row.ContentUID
			obj.Spec.Snapshots = nil
			obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{*row}
			h := newCacheHarness(t, obj, nil, interceptor.Funcs{})
			path := writeManagedCopy(t, h.controller.basePath, "content-uid", "content-uid", "main")
			root, err := artifact.ResolveContentRoot(h.controller.basePath, "content-uid")
			require.NoError(t, err)
			var calls atomic.Int32
			h.broker.delete = func(context.Context, string, string) error {
				if calls.Add(1) == 1 {
					if fault == "busy" {
						return errCacheCopyInUse
					}
					if err := os.Remove(filepath.Join(path, "manifest.yaml")); err != nil {
						return err
					}
					return errors.New("partial removal reply lost")
				}
				return os.RemoveAll(root)
			}
			h.start()
			h.call("delete")
			h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) {
				o.Spec.Snapshots = []snapshotv1alpha1.NodeCacheSnapshot{selected}
			})
			h.restoreMiss("the copy on this node is being removed")
			current := &snapshotv1alpha1.SnapshotNodeCache{}
			require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: "node-a"}, current))
			require.NotNil(t, cacheRow(current, "content-uid"))
			assert.Equal(t, snapshotv1alpha1.NodeCacheCopyRemoving, cacheRow(current, "content-uid").State)
			h.retryCall("delete")
			h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool { return cacheRow(o, "content-uid") == nil })
			h.event("CopyRemoved")
			assert.Equal(t, int32(2), calls.Load())
			assert.Equal(t, []string{"clean", "delete", "delete"}, cacheOperations(h.broker))
			require.NoDirExists(t, root)
		})
	}
}

func TestCachePendingRemovalRejectsUnsafeOrUnrelatedTrees(t *testing.T) {
	for _, kind := range []string{"manual", "empty", "no manifest", "wrong UID", "unexpected root file", "payload symlink", "container symlink", "dangling root"} {
		t.Run(kind, func(t *testing.T) {
			obj, _ := cacheFixture(false)
			row := cachePending(obj.Spec.Snapshots[0], nil)
			row.State = snapshotv1alpha1.NodeCacheCopyFilling
			row.ArtifactUID = row.ContentUID
			obj.Spec.Snapshots = nil
			other := *row.DeepCopy()
			other.ContentUID = "other"
			other.ArtifactUID = "other"
			other.State = snapshotv1alpha1.NodeCacheCopyReady
			other.Size = resource.NewQuantity(1, resource.BinarySI)
			obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{*row, other}
			reads := make(chan string, 8)
			h := newCacheHarness(t, obj, nil, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
				if _, ok := result.(*snapshotv1alpha1.PodSnapshotContent); ok && strings.HasPrefix(key.Name, "barrier-") {
					reads <- key.Name
				}
				return cl.Get(ctx, key, result, opts...)
			}})
			uid := "content-uid"
			if kind == "wrong UID" {
				uid = "different"
			}
			path := writeManagedCopy(t, h.controller.basePath, "content-uid", uid, "main")
			root, err := artifact.ResolveContentRoot(h.controller.basePath, "content-uid")
			require.NoError(t, err)
			switch kind {
			case "manual":
				require.NoError(t, os.Remove(filepath.Join(root, ".snapshot-managed")))
			case "empty":
				require.NoError(t, os.RemoveAll(filepath.Join(root, "containers")))
			case "no manifest":
				require.NoError(t, os.Remove(filepath.Join(path, "manifest.yaml")))
			case "unexpected root file":
				require.NoError(t, os.WriteFile(filepath.Join(root, "unrelated"), nil, 0o600))
			case "payload symlink":
				require.NoError(t, os.Symlink(t.TempDir(), filepath.Join(path, "unsafe")))
			case "container symlink":
				require.NoError(t, os.RemoveAll(path))
				require.NoError(t, os.Symlink(t.TempDir(), path))
			case "dangling root":
				require.NoError(t, os.RemoveAll(root))
				require.NoError(t, os.Symlink(filepath.Join(t.TempDir(), "absent"), root))
			}
			sibling := testutil.WriteNodeCacheCopy(t, h.controller.basePath, "manual", "manual", "main")
			h.broker.delete = func(_ context.Context, _, uid string) error {
				if uid != "other" {
					return errors.New("unsafe target must survive")
				}
				return nil
			}
			h.start()
			call := h.call("delete")
			assert.Equal(t, "other", call.uid)
			h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool { return cacheRow(o, "other") == nil })
			addMissingCheckBarrier(t, h, "barrier-invalid")
			waitMissingCheckBarrier(t, reads, "barrier-invalid")
			h.stop()
			require.DirExists(t, sibling)
			_, err = os.Lstat(root)
			require.NoError(t, err)
			for _, call := range h.broker.recorded() {
				if call.operation == "delete" {
					assert.Equal(t, "other", call.uid)
				}
				assert.NotEqual(t, "stage", call.operation)
			}
		})
	}
}

func TestCacheUncertainCommitDoesNotBlockOtherRemoval(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("requires an unprivileged user to model unreadable directories")
	}
	obj, content := cacheFixture(true)
	selected := *obj.Spec.Snapshots[0].DeepCopy()
	selected.ContentUID = "old"
	selected.ArtifactUID = "old"
	selected.ContentName = "old"
	obj.Spec.Snapshots = append(obj.Spec.Snapshots, selected)
	obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{{ContentUID: "old", State: snapshotv1alpha1.NodeCacheCopyReady, Size: resource.NewQuantity(1, resource.BinarySI)}}
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	// Restore permissions before controller cleanup even if an assertion fails.
	defer func() { require.NoError(t, os.Chmod(h.controller.basePath, 0o700)) }()
	h.broker.commit = func(context.Context, string) error {
		if err := os.Chmod(h.controller.basePath, 0); err != nil {
			return err
		}
		return errors.New("Commit reply lost")
	}
	h.broker.delete = func(context.Context, string, string) error { return nil }
	h.start()
	h.call("abort")
	h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) { o.Spec.Snapshots = o.Spec.Snapshots[:1] })
	h.call("delete")
	cleaned := h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool { return cacheRow(o, "old") == nil })
	row := cacheRow(cleaned, "content-uid")
	require.NotNil(t, row)
	assert.Zero(t, row.Attempts)
	assert.Equal(t, snapshotv1alpha1.NodeCacheCopyFilling, row.State)
	var stages int
	for _, call := range h.broker.recorded() {
		if call.operation == "stage" {
			stages++
		}
	}
	assert.Equal(t, 1, stages)
	require.NoError(t, os.Chmod(h.controller.basePath, 0o700))
	h.tick(5 * time.Second)
	h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool {
		r := cacheRow(o, "content-uid")
		return r != nil && r.Attempts == 1 && r.LastFailureTime != nil
	})
}

func TestCacheReadyRemovalRestartsWhileReaderStaysBusy(t *testing.T) {
	obj, content := cacheReadyFixture()
	obj.Spec.Snapshots = nil
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	writeManagedCopy(t, h.controller.basePath, "content-uid", "content-uid", "main")
	root, err := artifact.ResolveContentRoot(h.controller.basePath, "content-uid")
	require.NoError(t, err)
	h.start()
	h.call("delete")
	h.restoreMiss("the copy on this node is being removed")
	// The confirmed Removing row survives reselection without process-local approval.
	restarted := restartCacheHarness(t, h)
	var busy atomic.Bool
	busy.Store(true)
	restarted.broker.delete = func(context.Context, string, string) error {
		if busy.Load() {
			return errCacheCopyInUse
		}
		return os.RemoveAll(root)
	}
	restarted.start()
	restarted.call("delete")
	restarted.restoreMiss("the copy on this node is being removed")
	stored := &snapshotv1alpha1.SnapshotNodeCache{}
	require.NoError(t, restarted.client.Get(restarted.queryContext, client.ObjectKey{Name: "node-a"}, stored))
	assert.Empty(t, stored.Spec.Snapshots)
	assert.Equal(t, int64(10), stored.Status.Used.Value())
	busy.Store(false)
	restarted.retryCall("delete")
	restarted.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool { return len(o.Status.Snapshots) == 0 })
	restarted.event("CopyRemoved")
	assert.Equal(t, []string{"clean", "delete", "delete"}, cacheOperations(restarted.broker))
	require.NoDirExists(t, root)
}

func TestCachePendingRemovalSecondRestartRetainsLostIdentityEvidence(t *testing.T) {
	obj, _ := cacheFixture(false)
	row := cachePending(obj.Spec.Snapshots[0], nil)
	row.State = snapshotv1alpha1.NodeCacheCopyFilling
	row.ArtifactUID = row.ContentUID
	obj.Spec.Snapshots = nil
	obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{*row}
	reads := make(chan string, 8)
	h := newCacheHarness(t, obj, nil, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
		if _, ok := result.(*snapshotv1alpha1.PodSnapshotContent); ok && strings.HasPrefix(key.Name, "barrier-") {
			reads <- key.Name
		}
		return cl.Get(ctx, key, result, opts...)
	}})
	path := writeManagedCopy(t, h.controller.basePath, "content-uid", "content-uid", "main")
	removedManifest := make(chan struct{})
	h.broker.delete = func(context.Context, string, string) error {
		if err := os.Remove(filepath.Join(path, "manifest.yaml")); err != nil {
			return err
		}
		close(removedManifest)
		return errors.New("partial cleanup failed")
	}
	h.start()
	select {
	case <-removedManifest:
	case <-time.After(10 * time.Second):
		t.Fatal("partial removal did not run")
	}
	restarted := restartCacheHarness(t, h)
	restarted.start()
	restarted.call("clean")
	addMissingCheckBarrier(t, restarted, "barrier-restart")
	waitMissingCheckBarrier(t, reads, "barrier-restart")
	restarted.stop()
	stored := &snapshotv1alpha1.SnapshotNodeCache{}
	require.NoError(t, restarted.client.Get(restarted.queryContext, client.ObjectKey{Name: "node-a"}, stored))
	require.NotNil(t, cacheRow(stored, "content-uid"))
	assert.Equal(t, snapshotv1alpha1.NodeCacheCopyRemoving, cacheRow(stored, "content-uid").State)
	assert.Equal(t, []string{"clean", "delete"}, cacheOperations(restarted.broker))
	require.DirExists(t, path)
}

func TestCacheWithdrawnPendingHoldSurvivesReaderBusyRestart(t *testing.T) {
	for _, present := range []bool{false, true} {
		t.Run(fmt.Sprintf("tree-%t", present), func(t *testing.T) {
			obj, content := cacheFixture(false)
			selected := obj.Spec.Snapshots[0]
			row := cachePending(selected, nil)
			row.State = snapshotv1alpha1.NodeCacheCopyFilling
			row.ArtifactUID = row.ContentUID
			row.Attempts = 2
			obj.Spec.Snapshots = nil
			obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{*row}
			reads := make(chan string, 8)
			h := newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
				if _, ok := result.(*snapshotv1alpha1.PodSnapshotContent); ok && strings.HasPrefix(key.Name, "barrier-") {
					reads <- key.Name
				}
				return cl.Get(ctx, key, result, opts...)
			}})
			root, err := artifact.ResolveContentRoot(h.controller.basePath, "content-uid")
			require.NoError(t, err)
			if present {
				writeManagedCopy(t, h.controller.basePath, "content-uid", "content-uid", "main")
			}
			h.start()
			active := h
			if present {
				h.call("delete")
				h.restoreMiss("the copy on this node is being removed")
				active = restartCacheHarness(t, h)
				busy := make(chan struct{}, 1)
				var allow atomic.Bool
				active.broker.delete = func(context.Context, string, string) error {
					if !allow.Load() {
						select {
						case busy <- struct{}{}:
						default:
						}
						return errCacheCopyInUse
					}
					return os.RemoveAll(root)
				}
				active.start()
				active.call("delete")
				select {
				case <-busy:
				case <-time.After(10 * time.Second):
					t.Fatal("reader-busy result was not returned after restart")
				}
				active.restoreMiss("the copy on this node is being removed")
				held := &snapshotv1alpha1.SnapshotNodeCache{}
				require.NoError(t, active.client.Get(active.queryContext, client.ObjectKey{Name: "node-a"}, held))
				assert.Empty(t, held.Spec.Snapshots)
				require.NotNil(t, cacheRow(held, "content-uid"))
				assert.Equal(t, snapshotv1alpha1.NodeCacheCopyRemoving, cacheRow(held, "content-uid").State)
				assert.Zero(t, cacheRow(held, "content-uid").Attempts, "verified publication settled the failed fill history")
				for _, call := range active.broker.recorded() {
					assert.NotEqual(t, "stage", call.operation)
				}
				allow.Store(true)
				active.retryCall("delete")
			}
			active.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool { return cacheRow(o, "content-uid") == nil })
			if present {
				active.event("CopyRemoved")
			} else {
				for _, call := range active.broker.recorded() {
					assert.NotEqual(t, "delete", call.operation)
				}
			}
			active.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) {
				o.Spec.Snapshots = []snapshotv1alpha1.NodeCacheSnapshot{selected}
			})
			addMissingCheckBarrier(t, active, "barrier-held-clear")
			waitMissingCheckBarrier(t, reads, "barrier-held-clear")
			for _, call := range active.broker.recorded() {
				assert.NotEqual(t, "stage", call.operation)
			}
			active.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) {
				grantCacheCopy(o, 0)
			})
			active.call("stage")
			active.call("commit")
			ready := active.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
			assert.Zero(t, cacheRow(ready, "content-uid").Attempts)
			var stages int
			for _, call := range active.broker.recorded() {
				if call.operation == "stage" {
					stages++
				}
			}
			assert.Equal(t, 1, stages)
		})
	}
}

func TestCacheUnreadablePublicationCompletesRemoval(t *testing.T) {
	for _, kind := range []string{"manifest", "container", "walk"} {
		for _, deleted := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/deleted-%t", kind, deleted), func(t *testing.T) {
				h, restore := unreadableCachePublication(t, kind, deleted)
				root, err := artifact.ResolveContentRoot(h.controller.basePath, "content-uid")
				require.NoError(t, err)
				busy := make(chan struct{}, 1)
				var allow atomic.Bool
				h.broker.delete = func(_ context.Context, _, uid string) error {
					if uid != "content-uid" {
						return fmt.Errorf("unexpected removal UID %s", uid)
					}
					if !allow.Load() {
						select {
						case busy <- struct{}{}:
						default:
						}
						return errCacheCopyInUse
					}
					return os.RemoveAll(root)
				}
				restore()
				h.tick(5 * time.Second)
				ready := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyRemoving))
				assert.Positive(t, ready.Status.Used.Value())
				select {
				case <-busy:
				case <-time.After(10 * time.Second):
					t.Fatal("recovered publication did not reach busy deletion")
				}
				h.call("delete")
				h.restoreMiss("the copy on this node is being removed")
				held := &snapshotv1alpha1.SnapshotNodeCache{}
				require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: "node-a"}, held))
				require.NotNil(t, cacheRow(held, "content-uid"))
				assert.Equal(t, snapshotv1alpha1.NodeCacheCopyRemoving, cacheRow(held, "content-uid").State)
				assert.Zero(t, held.Status.Used.Cmp(*ready.Status.Used))
				allow.Store(true)
				h.retryCall("delete")
				cleared := h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool { return cacheRow(o, "content-uid") == nil })
				assert.True(t, cleared.Status.Used.IsZero())
				require.NoDirExists(t, root)
				removedEvents := 0
				deadline := time.NewTimer(10 * time.Second)
				defer deadline.Stop()
				for removedEvents == 0 {
					select {
					case event := <-h.events:
						assert.NotEqual(t, "CopyFailed", event.Reason)
						if event.Reason == "CopyRemoved" {
							removedEvents++
						}
					case <-deadline.C:
						t.Fatal("CopyRemoved did not arrive")
					}
				}
				h.stop()
				var fillOperations []string
				for _, call := range h.broker.recorded() {
					if call.operation != "delete" {
						fillOperations = append(fillOperations, call.operation)
					}
				}
				assert.Equal(t, []string{"clean", "stage", "commit", "abort"}, fillOperations)
				for len(h.events) > 0 {
					event := <-h.events
					assert.NotEqual(t, "CopyFailed", event.Reason)
					assert.NotEqual(t, "CopyRemoved", event.Reason, "removal must be reported once")
				}
			})
		}
	}
}

// Unlike an unverifiable published tree, the private rename is evidence of an
// authorized removal, even after cleanup has already removed its manifest.
func TestCacheRemovalSecondRestartResumesDetachedCopy(t *testing.T) {
	for _, ready := range []bool{false, true} {
		t.Run(fmt.Sprintf("ready-%t", ready), func(t *testing.T) {
			obj, content := cacheReadyFixture()
			if !ready {
				obj.Status.Snapshots[0] = *cachePending(obj.Spec.Snapshots[0], nil)
				obj.Status.Snapshots[0].State = snapshotv1alpha1.NodeCacheCopyFilling
				obj.Status.Snapshots[0].ArtifactUID = "content-uid"
			}
			obj.Spec.Snapshots = nil
			h := newCacheHarness(t, obj, content, interceptor.Funcs{})
			published := writeManagedCopy(t, h.controller.basePath, "content-uid", "content-uid", "main")
			root, err := artifact.ResolveContentRoot(h.controller.basePath, "content-uid")
			require.NoError(t, err)
			detached := filepath.Join(h.controller.basePath, ".delete", "content-uid")
			failed := make(chan struct{})
			h.broker.delete = func(context.Context, string, string) error {
				if err := os.MkdirAll(filepath.Dir(detached), 0o700); err != nil {
					return err
				}
				if err := os.Rename(root, detached); err != nil {
					return err
				}
				if err := os.Remove(filepath.Join(detached, "containers", "main", "manifest.yaml")); err != nil {
					return err
				}
				close(failed)
				return errors.New("cleanup interrupted after rename")
			}
			h.start()
			select {
			case <-failed:
			case <-time.After(10 * time.Second):
				t.Fatal("rename did not run")
			}
			restarted := restartCacheHarness(t, h)
			stored := &snapshotv1alpha1.SnapshotNodeCache{}
			require.NoError(t, restarted.client.Get(restarted.queryContext, client.ObjectKey{Name: "node-a"}, stored))
			require.NotNil(t, cacheRow(stored, "content-uid"))
			if ready {
				assert.Equal(t, int64(10), stored.Status.Used.Value())
			}
			require.NoDirExists(t, published)
			var deleted atomic.Int32
			restarted.broker.delete = func(context.Context, string, string) error {
				deleted.Add(1)
				return os.RemoveAll(detached)
			}
			restarted.start()
			restarted.call("clean")
			restarted.call("delete")
			cleared := restarted.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool { return cacheRow(o, "content-uid") == nil })
			assert.Zero(t, cleared.Status.Used.Value())
			restarted.event("CopyRemoved")
			assert.Equal(t, int32(1), deleted.Load())
			require.NoDirExists(t, detached)
		})
	}
}

func TestCacheWithdrawnPendingRejectsUnsafeDetachedPaths(t *testing.T) {
	for _, kind := range []string{"parent symlink", "uid symlink", "both trees", "uid regular file"} {
		t.Run(kind, func(t *testing.T) {
			obj, _ := cacheFixture(false)
			row := cachePending(obj.Spec.Snapshots[0], nil)
			row.State = snapshotv1alpha1.NodeCacheCopyFilling
			row.ArtifactUID = row.ContentUID
			obj.Spec.Snapshots = nil
			obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{*row}
			reads := make(chan string, 8)
			h := newCacheHarness(t, obj, nil, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
				if _, ok := result.(*snapshotv1alpha1.PodSnapshotContent); ok && strings.HasPrefix(key.Name, "barrier-") {
					reads <- key.Name
				}
				return cl.Get(ctx, key, result, opts...)
			}})
			outside := t.TempDir()
			require.NoError(t, os.WriteFile(filepath.Join(outside, "keep"), []byte("safe"), 0o600))
			path := filepath.Join(h.controller.basePath, ".delete")
			if kind != "parent symlink" {
				require.NoError(t, os.Mkdir(path, 0o700))
				path = filepath.Join(path, "content-uid")
			}
			switch kind {
			case "both trees":
				require.NoError(t, os.Mkdir(path, 0o700))
				writeManagedCopy(t, h.controller.basePath, "content-uid", "content-uid", "main")
			case "uid regular file":
				require.NoError(t, os.WriteFile(path, nil, 0o600))
			default:
				require.NoError(t, os.Symlink(outside, path))
			}
			// The controller's public loop must retain the row and avoid Delete.
			h.start()
			h.call("clean")
			addMissingCheckBarrier(t, h, "barrier-unsafe-delete")
			waitMissingCheckBarrier(t, reads, "barrier-unsafe-delete")
			h.stop()
			stored := &snapshotv1alpha1.SnapshotNodeCache{}
			require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: "node-a"}, stored))
			require.NotNil(t, cacheRow(stored, "content-uid"))
			assert.Equal(t, []string{"clean"}, cacheOperations(h.broker))
			require.FileExists(t, filepath.Join(outside, "keep"))
		})
	}
}

func TestCacheDetachedRemovalObjectReplacementPreservesNewCopy(t *testing.T) {
	obj, content := cacheReadyFixture()
	selected := obj.Spec.Snapshots[0]
	obj.Spec.Snapshots = nil
	reads := make(chan string, 8)
	h := newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
		if _, ok := result.(*snapshotv1alpha1.PodSnapshotContent); ok && strings.HasPrefix(key.Name, "barrier-") {
			reads <- key.Name
		}
		return cl.Get(ctx, key, result, opts...)
	}})
	writeManagedCopy(t, h.controller.basePath, "content-uid", "content-uid", "main")
	root, err := artifact.ResolveContentRoot(h.controller.basePath, "content-uid")
	require.NoError(t, err)
	detached := filepath.Join(h.controller.basePath, ".delete", "content-uid")
	var deletes atomic.Int32
	h.broker.delete = func(context.Context, string, string) error {
		if deletes.Add(1) == 1 {
			if err := os.MkdirAll(filepath.Dir(detached), 0o700); err != nil {
				return err
			}
			if err := os.Rename(root, detached); err != nil {
				return err
			}
		}
		return errors.New("detached cleanup still pending")
	}
	h.start()
	h.call("delete")
	addMissingCheckBarrier(t, h, "barrier-detached-result")
	waitMissingCheckBarrier(t, reads, "barrier-detached-result")
	current := &snapshotv1alpha1.SnapshotNodeCache{}
	require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: obj.Name}, current))
	require.NoError(t, h.client.Delete(h.queryContext, current))
	current.ResourceVersion = ""
	current.UID = "replacement"
	current.Status = snapshotv1alpha1.SnapshotNodeCacheStatus{}
	current.Spec.Snapshots = []snapshotv1alpha1.NodeCacheSnapshot{selected}
	require.NoError(t, h.client.Create(h.queryContext, current))
	newCopy := writeManagedCopy(t, h.controller.basePath, "content-uid", "content-uid", "main")
	manual := testutil.WriteNodeCacheCopy(t, h.controller.basePath, "manual", "manual", "main")
	h.controller.notify()
	waitCacheDecision(t, h, func(d localcopy.Decision) bool { return d.CacheUID == "replacement" && !d.Ready })
	addMissingCheckBarrier(t, h, "barrier-replacement-held")
	waitMissingCheckBarrier(t, reads, "barrier-replacement-held")
	before := deletes.Load()
	h.tick(cacheProbeRetryInterval)
	addMissingCheckBarrier(t, h, "barrier-detached-held")
	waitMissingCheckBarrier(t, reads, "barrier-detached-held")
	assert.False(t, h.controller.RestoreAccess().Lookup("content-uid").Ready)
	assert.Equal(t, before, deletes.Load(), "old work cannot send Delete under new object authority")
	// Model the broker's detached-only recovery, with a published replacement
	// present. The agent must permit that replacement after cleanup is known.
	require.NoError(t, os.RemoveAll(detached))
	h.tick(cacheProbeRetryInterval)
	waitCacheDecision(t, h, func(d localcopy.Decision) bool { return d.CacheUID == "replacement" && !d.Removing })
	h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool {
		r := cacheRow(o, "content-uid")
		return r != nil && r.State == snapshotv1alpha1.NodeCacheCopyReady
	})
	h.stop()
	require.DirExists(t, newCopy)
	require.DirExists(t, manual)
	assert.Equal(t, before, deletes.Load())
	for len(h.events) > 0 {
		assert.NotEqual(t, "CopyRemoved", (<-h.events).Reason)
	}
}

func TestCacheStatusReadStopsOldObjectReconciliation(t *testing.T) {
	for _, deleting := range []bool{true, false} {
		t.Run(fmt.Sprintf("deleting-%t", deleting), func(t *testing.T) {
			obj, content := cacheFixture(true)
			if deleting {
				obj.Finalizers = []string{"test.example/hold"}
			}
			var arm, changed atomic.Bool
			observed := make(chan struct{}, 1)
			authorityChanged := make(chan struct{})
			replacement := obj.DeepCopy()
			replacement.UID = "replacement-cache"
			replacement.ResourceVersion = ""
			replacement.Finalizers = nil
			h := newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
				err := cl.Get(ctx, key, result, opts...)
				live, ok := result.(*snapshotv1alpha1.SnapshotNodeCache)
				if err != nil || !ok {
					return err
				}
				if !live.DeletionTimestamp.IsZero() {
					select {
					case observed <- struct{}{}:
					default:
					}
				}
				if arm.Load() && changed.CompareAndSwap(false, true) {
					if err := cl.Delete(ctx, live.DeepCopy()); err != nil {
						return err
					}
					if !deleting {
						err := cl.Create(ctx, replacement.DeepCopy())
						close(authorityChanged)
						return err
					}
					close(authorityChanged)
				}
				return nil
			}})
			var stages atomic.Int32
			h.broker.stage = func(context.Context, FillRequest) (uint64, error) {
				if stages.Add(1) == 1 {
					arm.Store(true)
					return 0, errCacheUnavailable
				}
				return 10, nil
			}
			h.start()
			select {
			case <-authorityChanged:
			case <-time.After(10 * time.Second):
				t.Fatal("authority did not change")
			}
			if deleting {
				h.tick(time.Second)
			}
			if deleting {
				select {
				case <-observed:
				case <-time.After(5 * time.Second):
					t.Fatal("controller did not observe the terminating cache")
				}
				live := &snapshotv1alpha1.SnapshotNodeCache{}
				require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: obj.Name}, live))
				live.Finalizers = nil
				require.NoError(t, h.client.Update(context.Background(), live))
				require.NoError(t, h.client.Create(context.Background(), replacement.DeepCopy()))
				h.controller.notify()
			}
			ready := h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool {
				return o.UID == replacement.UID && cacheHasState(snapshotv1alpha1.NodeCacheCopyReady)(o)
			})
			require.Zero(t, cacheRow(ready, "content-uid").Attempts)
			require.Equal(t, int32(2), stages.Load())
			require.NotContains(t, cacheOperations(h.broker), "delete")
		})
	}
}

func TestCacheMissingProbeUsesAcceptedObject(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheReadyFixture()
		var h *cacheHarness
		var gets, getsAtMissing atomic.Int64
		h = newCacheHarness(t, obj, content, interceptor.Funcs{
			Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
				if _, ok := result.(*snapshotv1alpha1.SnapshotNodeCache); ok && ctx != h.queryContext {
					gets.Add(1)
				}
				return cl.Get(ctx, key, result, opts...)
			},
			SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, result client.Object, p client.Patch, opts ...client.SubResourcePatchOption) error {
				if row := cacheRow(result.(*snapshotv1alpha1.SnapshotNodeCache), "content-uid"); row != nil && row.Reason == snapshotv1alpha1.NodeCacheCopyMissing {
					getsAtMissing.Store(gets.Load())
				}
				return cl.SubResource(sub).Patch(ctx, result, p, opts...)
			},
		})
		h.start()
		h.call("clean")
		synctest.Wait()
		before := gets.Load()
		access := h.controller.RestoreAccess()
		access.ReportMissing(access.Lookup("content-uid"), "main")
		synctest.Wait()
		require.EqualValues(t, 2, getsAtMissing.Load()-before, "the report and worker result each wake the owner; the disk probe needs no extra cache GET")
		live := &snapshotv1alpha1.SnapshotNodeCache{}
		require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: obj.Name}, live))
		require.Equal(t, snapshotv1alpha1.NodeCacheCopyMissing, cacheRow(live, "content-uid").Reason)
		require.Equal(t, "content-uid", cacheRow(live, "content-uid").ArtifactUID)
		require.True(t, live.Status.Used.IsZero())
		h.event("CopyMissing")
		require.Empty(t, h.events)
	})
}

func TestCachePendingRemovalRowsUseSeparateStatusPasses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheReadyFixture()
		obj.Spec.Snapshots = nil
		for _, uid := range []string{"second", "third"} {
			row := obj.Status.Snapshots[0]
			row.ContentUID = uid
			row.ArtifactUID = uid
			obj.Status.Snapshots = append(obj.Status.Snapshots, row)
		}
		var h *cacheHarness
		var patchesSinceRead atomic.Int64
		var repeated atomic.Bool
		h = newCacheHarness(t, obj, content, interceptor.Funcs{
			Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
				if _, ok := result.(*snapshotv1alpha1.SnapshotNodeCache); ok && ctx != h.queryContext {
					patchesSinceRead.Store(0)
				}
				return cl.Get(ctx, key, result, opts...)
			},
			SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, result client.Object, p client.Patch, opts ...client.SubResourcePatchOption) error {
				if patchesSinceRead.Add(1) > 1 {
					repeated.Store(true)
				}
				return cl.SubResource(sub).Patch(ctx, result, p, opts...)
			},
		})
		h.broker.delete = func(ctx context.Context, _, _ string) error { <-ctx.Done(); return ctx.Err() }
		h.start()
		h.call("delete")
		synctest.Wait()
		live := &snapshotv1alpha1.SnapshotNodeCache{}
		require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: obj.Name}, live))
		require.Len(t, live.Status.Snapshots, 3)
		for _, row := range live.Status.Snapshots {
			require.Equal(t, snapshotv1alpha1.NodeCacheCopyRemoving, row.State)
		}
		require.False(t, repeated.Load(), "each normal pass must end after one patch")
		require.EqualValues(t, 30, live.Status.Used.Value())
	})
}
