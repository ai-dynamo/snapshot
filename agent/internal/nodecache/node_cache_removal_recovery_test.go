// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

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
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestCacheRemovalRecoversWithdrawnPendingPublication(t *testing.T) {
	obj, _ := cacheFixture(false)
	row := cachePending(obj.Spec.Snapshots[0], nil)
	row.State = snapshotv1alpha1.NodeCacheCopyFilling
	row.ArtifactUID = row.ContentUID
	obj.Spec.Snapshots = nil
	obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{*row}
	h := newCacheHarness(t, obj, nil, interceptor.Funcs{})
	root, err := artifact.ResolveContentRoot(h.broker.basePath, "content-uid")
	require.NoError(t, err)
	writeManagedCopy(t, h.broker.basePath, "content-uid", "content-uid", "main")
	sentinel := testutil.WriteNodeCacheCopy(t, h.broker.basePath, "manual", "manual", "main")
	excluded := make(chan string, 1)
	h.broker.delete = func(context.Context, string) error {
		_, miss := localcopy.ForRestore(logr.Discard(), "pod-key", h.broker.basePath, "content-uid", "content-uid", "main", h.controller.RestoreAccess())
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
			path := writeManagedCopy(t, h.broker.basePath, "content-uid", "content-uid", "main")
			root, err := artifact.ResolveContentRoot(h.broker.basePath, "content-uid")
			require.NoError(t, err)
			var calls atomic.Int32
			h.broker.delete = func(context.Context, string) error {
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

			h.event("CopyRemoved")
			pending := h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool { return cacheRow(o, "content-uid") == nil })
			assert.True(t, pending.Status.Used.IsZero())
			assert.Equal(t, int32(2), calls.Load())
			assert.Equal(t, []string{"clean", "delete", "delete"}, cacheOperations(h.broker))
			require.NoDirExists(t, root)
		})
	}
}

func TestCachePendingRemovalRejectsUnsafeOrUnrelatedTrees(t *testing.T) {
	for _, kind := range []string{"manual", "empty", "unexpected root file", "payload symlink", "container symlink", "dangling root"} {
		t.Run(kind, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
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

				h := newCacheHarness(t, obj, nil, interceptor.Funcs{})
				path := writeManagedCopy(t, h.broker.basePath, "content-uid", "content-uid", "main")
				root, err := artifact.ResolveContentRoot(h.broker.basePath, "content-uid")
				require.NoError(t, err)
				switch kind {
				case "manual":
					require.NoError(t, os.Remove(filepath.Join(root, ".snapshot-managed")))
				case "empty":
					require.NoError(t, os.RemoveAll(filepath.Join(root, "containers")))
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
				sibling := testutil.WriteNodeCacheCopy(t, h.broker.basePath, "manual", "manual", "main")
				h.broker.delete = func(_ context.Context, uid string) error {
					if uid != "other" {
						return errors.New("unsafe target must survive")
					}
					return nil
				}
				h.start()
				call := h.call("delete")
				assert.Equal(t, "other", call.uid)
				h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool { return cacheRow(o, "other") == nil })
				synctest.Wait()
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
		})
	}
}

func TestCacheUncertainCommitDoesNotBlockOtherRemoval(t *testing.T) {
	obj, content := cacheFixture(true)
	selected := *obj.Spec.Snapshots[0].DeepCopy()
	selected.ContentUID = "old"
	selected.ArtifactUID = "old"
	selected.ContentName = "old"
	obj.Spec.Snapshots = append(obj.Spec.Snapshots, selected)
	obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{{ContentUID: "old", State: snapshotv1alpha1.NodeCacheCopyReady, Size: resource.NewQuantity(1, resource.BinarySI)}}
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	var uncertain atomic.Bool
	h.broker.inspect = func(_ context.Context, uid string) (CopyStatus, error) {
		if uncertain.Load() {
			return CopyStatus{}, errInspectionDenied
		}
		return h.broker.fixture(uid)
	}
	h.broker.commit = func(context.Context, string) error {
		uncertain.Store(true)
		return errors.New("Commit reply lost")
	}
	h.broker.delete = func(context.Context, string) error { return nil }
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
	uncertain.Store(false)
	h.tick(time.Minute)
	h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool {
		r := cacheRow(o, "content-uid")
		return r != nil && r.Attempts == 1 && r.LastFailureTime != nil
	})
}

func TestCacheReadyRemovalRestartsWhileReaderStaysBusy(t *testing.T) {
	obj, content := cacheReadyFixture()
	obj.Spec.Snapshots = nil
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	writeManagedCopy(t, h.broker.basePath, "content-uid", "content-uid", "main")
	root, err := artifact.ResolveContentRoot(h.broker.basePath, "content-uid")
	require.NoError(t, err)
	h.start()
	h.call("delete")
	h.restoreMiss("the copy on this node is being removed")
	// The confirmed Removing row survives reselection without process-local approval.
	restarted := restartCacheHarness(t, h)
	refused := make(chan struct{}, 1)
	var busy atomic.Bool
	busy.Store(true)
	restarted.broker.delete = func(context.Context, string) error {
		if busy.Load() {
			select {
			case refused <- struct{}{}:
			default:
			}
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
	select {
	case <-refused:
	case <-time.After(10 * time.Second):
		t.Fatal("expected a busy reader refusal")
	}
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
	h := newCacheHarness(t, obj, nil, interceptor.Funcs{})
	path := writeManagedCopy(t, h.broker.basePath, "content-uid", "content-uid", "main")
	removedManifest := make(chan struct{})
	h.broker.delete = func(context.Context, string) error {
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
	restarted.call("delete")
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
			synctest.Test(t, func(t *testing.T) {
				obj, content := cacheFixture(false)
				selected := obj.Spec.Snapshots[0]
				row := cachePending(selected, nil)
				row.State = snapshotv1alpha1.NodeCacheCopyFilling
				row.ArtifactUID = row.ContentUID
				row.Attempts = 2
				obj.Spec.Snapshots = nil
				obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{*row}

				h := newCacheHarness(t, obj, content, interceptor.Funcs{})
				root, err := artifact.ResolveContentRoot(h.broker.basePath, "content-uid")
				require.NoError(t, err)
				if present {
					writeManagedCopy(t, h.broker.basePath, "content-uid", "content-uid", "main")
				}
				h.start()
				active := h
				if present {
					h.call("delete")
					h.restoreMiss("the copy on this node is being removed")
					active = restartCacheHarness(t, h)
					busy := make(chan struct{}, 1)
					var allow atomic.Bool
					active.broker.delete = func(context.Context, string) error {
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
				synctest.Wait()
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
		})
	}
}

func TestCacheUnreadablePublicationCompletesRemoval(t *testing.T) {
	for _, kind := range []string{"manifest", "container", "walk"} {
		for _, deleted := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/deleted-%t", kind, deleted), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					h, restore := unreadableCachePublication(t, kind, deleted)
					root, err := artifact.ResolveContentRoot(h.broker.basePath, "content-uid")
					require.NoError(t, err)
					busy := make(chan struct{}, 1)
					var allow atomic.Bool
					h.broker.delete = func(_ context.Context, uid string) error {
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
					h.tick(time.Minute)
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
			published := writeManagedCopy(t, h.broker.basePath, "content-uid", "content-uid", "main")
			root, err := artifact.ResolveContentRoot(h.broker.basePath, "content-uid")
			require.NoError(t, err)
			detached := filepath.Join(h.broker.basePath, ".delete", "content-uid")
			failed := make(chan struct{})
			h.broker.delete = func(context.Context, string) error {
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
			restarted.broker.delete = func(context.Context, string) error {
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
			synctest.Test(t, func(t *testing.T) {
				obj, _ := cacheFixture(false)
				row := cachePending(obj.Spec.Snapshots[0], nil)
				row.State = snapshotv1alpha1.NodeCacheCopyFilling
				row.ArtifactUID = row.ContentUID
				obj.Spec.Snapshots = nil
				obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{*row}

				h := newCacheHarness(t, obj, nil, interceptor.Funcs{})
				outside := t.TempDir()
				require.NoError(t, os.WriteFile(filepath.Join(outside, "keep"), []byte("safe"), 0o600))
				path := filepath.Join(h.broker.basePath, ".delete")
				if kind != "parent symlink" {
					require.NoError(t, os.Mkdir(path, 0o700))
					path = filepath.Join(path, "content-uid")
				}
				switch kind {
				case "both trees":
					require.NoError(t, os.Mkdir(path, 0o700))
					writeManagedCopy(t, h.broker.basePath, "content-uid", "content-uid", "main")
				case "uid regular file":
					require.NoError(t, os.WriteFile(path, nil, 0o600))
				default:
					require.NoError(t, os.Symlink(outside, path))
				}
				// The controller's public loop must retain the row and avoid Delete.
				h.start()
				h.call("clean")
				synctest.Wait()
				h.stop()
				stored := &snapshotv1alpha1.SnapshotNodeCache{}
				require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: "node-a"}, stored))
				require.NotNil(t, cacheRow(stored, "content-uid"))
				if kind == "both trees" {
					require.DirExists(t, filepath.Join(h.broker.basePath, "artifacts", "content-uid"))
					require.DirExists(t, path)
				}
				assert.Equal(t, []string{"clean"}, cacheOperations(h.broker))
				require.FileExists(t, filepath.Join(outside, "keep"))
			})
		})
	}
}

func TestCacheReplacementResetsDetachedAndPublishedCopies(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheReadyFixture()
		selected := obj.Spec.Snapshots[0]
		obj.Spec.Snapshots = nil
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		writeManagedCopy(t, h.broker.basePath, "content-uid", "content-uid", "main")
		root, err := artifact.ResolveContentRoot(h.broker.basePath, "content-uid")
		require.NoError(t, err)
		detached := filepath.Join(h.broker.basePath, ".delete", "content-uid")
		var deletes atomic.Int32
		h.broker.delete = func(context.Context, string) error {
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
		h.broker.reset = func(context.Context) error {
			if err := os.RemoveAll(detached); err != nil {
				return err
			}
			return os.RemoveAll(filepath.Join(h.broker.basePath, "artifacts"))
		}
		h.start()
		h.call("delete")
		synctest.Wait()
		current := &snapshotv1alpha1.SnapshotNodeCache{}
		require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: obj.Name}, current))
		require.NoError(t, h.client.Delete(h.queryContext, current))
		current.ResourceVersion = ""
		current.UID = "replacement"
		current.Status = snapshotv1alpha1.SnapshotNodeCacheStatus{}
		current.Spec.Snapshots = []snapshotv1alpha1.NodeCacheSnapshot{selected}
		grantCacheCopy(current, 0)
		require.NoError(t, h.client.Create(h.queryContext, current))
		newCopy := writeManagedCopy(t, h.broker.basePath, "content-uid", "content-uid", "main")
		manual := testutil.WriteNodeCacheCopy(t, h.broker.basePath, "manual", "manual", "main")
		h.controller.wakeController()
		h.call("reset")
		before := deletes.Load()
		h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool {
			r := cacheRow(o, "content-uid")
			return r != nil && r.State == snapshotv1alpha1.NodeCacheCopyReady
		})
		h.stop()
		require.NoDirExists(t, newCopy)
		require.NoDirExists(t, manual)
		assert.Equal(t, before, deletes.Load())
		for len(h.events) > 0 {
			assert.NotEqual(t, "CopyRemoved", (<-h.events).Reason)
		}
	})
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
				h.controller.wakeController()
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
		h.broker.delete = func(ctx context.Context, _ string) error { <-ctx.Done(); return ctx.Err() }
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

func withdrawnMissingCopies(uids ...string) (*snapshotv1alpha1.SnapshotNodeCache, *snapshotv1alpha1.PodSnapshotContent) {
	obj, content := cacheReadyFixture()
	for _, uid := range uids {
		s := obj.Spec.Snapshots[0]
		s.ContentUID, s.ArtifactUID = uid, uid
		row := readyRow(*cachePending(s, nil), uid, 10)
		markCopyMissing(&row)
		obj.Status.Snapshots = append(obj.Status.Snapshots, row)
	}
	return obj, content
}

func holdCacheInspection(h *cacheHarness, heldUID string, err error) chan struct{} {
	release := make(chan struct{})
	h.broker.inspect = func(ctx context.Context, uid string) (CopyStatus, error) {
		if uid != heldUID {
			return CopyStatus{State: CopyAbsent}, nil
		}
		select {
		case <-release:
			return CopyStatus{State: CopyAbsent}, err
		case <-ctx.Done():
			return CopyStatus{}, ctx.Err()
		}
	}
	return release
}

func TestCacheInspectionSkipsReselectedCopy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := withdrawnMissingCopies("first", "second")
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		release := holdCacheInspection(h, "first", nil)
		h.start()
		h.call("clean")
		synctest.Wait()
		started := h.broker.inspected()
		h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) {
			s := o.Spec.Snapshots[0]
			s.ContentUID, s.ArtifactUID = "second", "second"
			o.Spec.Snapshots = append(o.Spec.Snapshots, s)
		})
		synctest.Wait()
		close(release)
		synctest.Wait()
		require.Equal(t, []string{"first"}, started)
		require.Equal(t, started, h.broker.inspected())
		require.Equal(t, []string{"clean"}, cacheOperations(h.broker))
		live := readNodeCache(t, h)
		require.Nil(t, cacheRow(live, "first"))
		second := cacheRow(live, "second")
		require.NotNil(t, second)
		require.Equal(t, snapshotv1alpha1.NodeCacheCopyMissing, second.Reason)
	})
}

func TestCacheInspectionPersistsEachResultBeforeNextCheck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := withdrawnMissingCopies("first", "second")
		var conflicted atomic.Bool
		h := newCacheHarness(t, obj, content, interceptor.Funcs{
			SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, o client.Object, p client.Patch, opts ...client.SubResourcePatchOption) error {
				if cacheRow(o.(*snapshotv1alpha1.SnapshotNodeCache), "first") == nil && !conflicted.Swap(true) {
					return apierrors.NewConflict(snapshotv1alpha1.GroupVersion.WithResource("snapshotnodecaches").GroupResource(), obj.Name, errors.New("stale version"))
				}
				return cl.SubResource(sub).Patch(ctx, o, p, opts...)
			},
		})
		release := holdCacheInspection(h, "second", nil)
		h.start()
		h.call("clean")
		synctest.Wait()
		h.tick(cacheRetryInterval)
		synctest.Wait()
		duringSecond := readNodeCache(t, h)
		close(release)
		synctest.Wait()
		require.True(t, conflicted.Load())
		require.Equal(t, []string{"first", "first", "second"}, h.broker.inspected())
		require.Nil(t, cacheRow(duringSecond, "first"))
		require.NotNil(t, cacheRow(duringSecond, "second"))
		require.Nil(t, cacheRow(readNodeCache(t, h), "second"))
	})
}

func TestCacheLateInspectionErrorDoesNotDeferNewWithdrawal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := withdrawnMissingCopies("first")
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		release := holdCacheInspection(h, "first", context.DeadlineExceeded)
		h.start()
		h.call("clean")
		synctest.Wait()
		// Reselect without a watch notification. Completion must use the live object.
		live := readNodeCache(t, h)
		s := live.Spec.Snapshots[0]
		s.ContentUID, s.ArtifactUID = "first", "first"
		live.Spec.Snapshots = append(live.Spec.Snapshots, s)
		err := h.client.Update(h.queryContext, live)
		close(release)
		require.NoError(t, err)
		synctest.Wait()
		require.Equal(t, []string{"first"}, h.broker.inspected())
		h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) {
			o.Spec.Snapshots = o.Spec.Snapshots[:1]
		})
		synctest.Wait()
		require.Equal(t, []string{"first", "first"}, h.broker.inspected())
		first := cacheRow(readNodeCache(t, h), "first")
		require.NotNil(t, first)
		require.Equal(t, snapshotv1alpha1.NodeCacheCopyMissing, first.Reason)
	})
}

func TestCacheSlowWithdrawnMissingCopiesYieldToRemoval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := withdrawnMissingCopies("first", "second", "absent")
		remove := obj.Status.Snapshots[0]
		remove.ContentUID, remove.ArtifactUID = "remove", "remove"
		obj.Status.Snapshots = append(obj.Status.Snapshots, remove)
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		var checks, atDelete atomic.Int32
		h.broker.inspect = func(_ context.Context, uid string) (CopyStatus, error) {
			if uid == "absent" {
				return CopyStatus{State: CopyAbsent}, nil
			}
			if uid == "first" || uid == "second" {
				if checks.Add(1) <= 6 {
					h.clock.Step(cacheBrokerCallTimeout)
				}
				return CopyStatus{}, context.DeadlineExceeded
			}
			return CopyStatus{}, errors.New("unexpected inspection")
		}
		h.broker.delete = func(context.Context, string) error {
			atDelete.CompareAndSwap(0, checks.Load())
			return errCacheCopyInUse
		}
		h.start()
		h.call("clean")
		synctest.Wait()
		require.EqualValues(t, 2, atDelete.Load())
		require.Equal(t, atDelete.Load(), checks.Load())
		require.Nil(t, cacheRow(readNodeCache(t, h), "absent"))
		require.Equal(t, []string{"clean", "delete"}, cacheOperations(h.broker))
		h.clock.Step(time.Minute)
		synctest.Wait()
		require.Greater(t, checks.Load(), atDelete.Load())
		live := readNodeCache(t, h)
		require.Equal(t, snapshotv1alpha1.NodeCacheCopyRemoving, cacheRow(live, "remove").State)
		for _, uid := range []string{"first", "second"} {
			require.Equal(t, snapshotv1alpha1.NodeCacheCopyMissing, cacheRow(live, uid).Reason)
		}
	})
}
