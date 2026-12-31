// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestCacheWithdrawnExhaustedCopyRequiresOwnershipAndConfirmation(t *testing.T) {
	for _, scenario := range []string{"manual replacement", "reselection", "status conflict"} {
		t.Run(scenario, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				obj, content := cacheReadyFixture()
				selected := obj.Spec.Snapshots[0]
				obj.Spec.Snapshots = nil
				row := &obj.Status.Snapshots[0]
				row.State, row.Reason, row.Size = snapshotv1alpha1.NodeCacheCopyFailed, snapshotv1alpha1.NodeCacheCopyRetriesExhausted, nil
				row.Attempts = snapshotv1alpha1.NodeCacheMaxAttempts
				row.ArtifactUID = ""
				var refused atomic.Bool
				h := newCacheHarness(t, obj, content, interceptor.Funcs{SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, dst client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
					next := dst.(*snapshotv1alpha1.SnapshotNodeCache)
					if scenario == "status conflict" && cacheHasState(snapshotv1alpha1.NodeCacheCopyRemoving)(next) && !refused.Swap(true) {
						return apierrors.NewConflict(schema.GroupResource{Group: snapshotv1alpha1.GroupVersion.Group, Resource: "snapshotnodecaches"}, obj.Name, errors.New("status changed"))
					}
					return cl.SubResource(sub).Patch(ctx, dst, patch, opts...)
				}})
				path := writeManagedCopy(t, h.broker.basePath, "content-uid", "content-uid", "main")
				if scenario == "manual replacement" {
					require.NoError(t, os.Remove(filepath.Join(path, "..", "..", ".snapshot-managed")))
				}
				releaseInspect := make(chan struct{})
				if scenario == "reselection" {
					h.broker.inspect = func(ctx context.Context, uid string) (CopyStatus, error) {
						select {
						case <-releaseInspect:
							return h.broker.fixture(uid)
						case <-ctx.Done():
							return CopyStatus{}, ctx.Err()
						}
					}
				}
				h.broker.delete = func(context.Context, string) error { return nil }
				h.start()
				h.call("clean")
				synctest.Wait()
				if scenario == "reselection" {
					h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) {
						o.Spec.Snapshots = []snapshotv1alpha1.NodeCacheSnapshot{selected}
					})
					synctest.Wait()
				}
				close(releaseInspect)
				synctest.Wait()
				require.Equal(t, []string{"clean"}, cacheOperations(h.broker))
				live := readNodeCache(t, h)
				switch scenario {
				case "manual replacement":
					require.Equal(t, []string{"content-uid"}, h.broker.inspected())
					require.Empty(t, live.Status.Snapshots)
					require.DirExists(t, path)
				case "reselection":
					require.Equal(t, []string{"content-uid"}, h.broker.inspected())
					require.True(t, cacheHasState(snapshotv1alpha1.NodeCacheCopyFailed)(live))
					require.Empty(t, cacheRow(live, "content-uid").ArtifactUID)
				case "status conflict":
					require.True(t, refused.Load())
					require.True(t, cacheHasState(snapshotv1alpha1.NodeCacheCopyFailed)(live))
					h.tick(time.Minute)
					synctest.Wait()
					require.Equal(t, []string{"clean", "delete"}, cacheOperations(h.broker))
					require.Empty(t, readNodeCache(t, h).Status.Snapshots)
				}
			})
		})
	}
}

func TestCacheFailedAbortPausesWorkUntilCleanup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(true)
		existing := obj.Spec.Snapshots[0]
		existing.ContentUID, existing.ContentName, existing.ArtifactUID = "existing", "existing", "existing"
		obj.Spec.Snapshots = append(obj.Spec.Snapshots, existing)
		obj.Status.Snapshots = append(obj.Status.Snapshots, readyRow(*cachePending(existing, nil), existing.ArtifactUID, 10))
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		h.broker.delete = func(context.Context, string) error { return nil }
		var unresolved bool
		h.broker.stage = func(context.Context, FillRequest) (uint64, error) { unresolved = true; return 0, errCacheUnavailable }
		h.broker.abort = func(context.Context) error { return errCacheUnavailable }
		h.broker.clean = func(context.Context) error {
			if unresolved {
				return errCacheUnavailable
			}
			return nil
		}

		h.start()
		h.call("clean")
		synctest.Wait()
		require.Equal(t, []string{"clean", "stage", "abort", "clean"}, cacheOperations(h.broker))
		require.True(t, h.controller.RestoreAccess().Lookup("existing").Ready)
		other := content.DeepCopy()
		other.Name, other.UID, other.ResourceVersion = "other", "other", ""
		other.Spec.Source = nil
		other.Status.Storage.Artifacts[0].ArtifactHandle = "artifacts/content-uid/containers/main"
		require.NoError(t, h.client.Create(t.Context(), other))

		h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) {
			s := o.Spec.Snapshots[0]
			s.ContentName, s.ContentUID = "other", "other"
			o.Spec.Snapshots[1] = s
		})
		synctest.Wait()
		before := readNodeCache(t, h)
		require.Nil(t, cacheRow(before, "other"))
		require.False(t, h.controller.RestoreAccess().Lookup("existing").Ready)
		require.True(t, cacheHasState(snapshotv1alpha1.NodeCacheCopyFilling)(before))
		require.Zero(t, cacheRow(before, "content-uid").Attempts)
		h.tick(time.Minute)
		synctest.Wait()
		require.Equal(t, []string{"clean", "stage", "abort", "clean", "clean"}, cacheOperations(h.broker))
		require.Empty(t, h.broker.inspected())
		during := readNodeCache(t, h)
		require.True(t, during.Status.UpdatedAt.After(before.Status.UpdatedAt.Time))
		unresolved = false
		h.broker.stage = nil
		h.tick(time.Minute)
		synctest.Wait()
		live := readNodeCache(t, h)
		row := cacheRow(live, "content-uid")
		require.Equal(t, snapshotv1alpha1.NodeCacheCopyPending, row.State)
		require.EqualValues(t, 1, row.Attempts)
		require.True(t, row.LastFailureTime.Time.Equal(before.Status.UpdatedAt.Time))
		require.Nil(t, cacheRow(live, "other"))
		require.Nil(t, cacheRow(live, "existing"))
		h.grant(1)
		synctest.Wait()
		require.Equal(t, snapshotv1alpha1.NodeCacheCopyReady, cacheRow(readNodeCache(t, h), "other").State)
		require.Equal(t, []string{"clean", "stage", "abort", "clean", "clean", "clean", "delete", "stage", "commit"}, cacheOperations(h.broker))
	})
}
