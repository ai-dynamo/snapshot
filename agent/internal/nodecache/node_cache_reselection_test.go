// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ai-dynamo/snapshot/agent/internal/localcopy"
	"github.com/ai-dynamo/snapshot/agent/pkg/artifact"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestCacheRemovalReselectionBeforeConfirmationKeepsReady(t *testing.T) {
	obj, content := cacheReadyFixture()
	selected := obj.Spec.Snapshots[0]
	obj.Spec.Snapshots = nil
	entered, release := make(chan struct{}), make(chan struct{})
	var once, held sync.Once
	defer once.Do(func() { close(release) })
	h := newCacheHarness(t, obj, content, interceptor.Funcs{SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, o client.Object, p client.Patch, opts ...client.SubResourcePatchOption) error {
		row := cacheRow(o.(*snapshotv1alpha1.SnapshotNodeCache), "content-uid")
		if row != nil && row.State == snapshotv1alpha1.NodeCacheCopyRemoving {
			held.Do(func() { close(entered) })
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return cl.SubResource(sub).Patch(ctx, o, p, opts...)
	}})
	writeManagedCopy(t, h.controller.basePath, "content-uid", "content-uid", "main")
	h.start()
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("Removing patch was not proposed")
	}
	h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) {
		o.Spec.Snapshots = []snapshotv1alpha1.NodeCacheSnapshot{selected}
	})
	before := &snapshotv1alpha1.SnapshotNodeCache{}
	require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: obj.Name}, before))
	assert.Equal(t, snapshotv1alpha1.NodeCacheCopyReady, cacheRow(before, "content-uid").State)
	assert.Equal(t, []string{"clean"}, cacheOperations(h.broker))
	once.Do(func() { close(release) })
	waitCacheDecision(t, h, func(d localcopy.Decision) bool { return d.Ready && d.Selected && !d.Removing })
	h.tick(time.Minute)
	h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
	h.stop()
	assert.Equal(t, []string{"clean"}, cacheOperations(h.broker))
}

func TestCacheRemovalConfirmationSurvivesLostReplyRestartAndReselection(t *testing.T) {
	obj, content := cacheReadyFixture()
	selected := obj.Spec.Snapshots[0]
	obj.Spec.Snapshots = nil
	var lost atomic.Bool
	h := newCacheHarness(t, obj, content, interceptor.Funcs{SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, o client.Object, p client.Patch, opts ...client.SubResourcePatchOption) error {
		err := cl.SubResource(sub).Patch(ctx, o, p, opts...)
		row := cacheRow(o.(*snapshotv1alpha1.SnapshotNodeCache), "content-uid")
		if err == nil && row != nil && row.State == snapshotv1alpha1.NodeCacheCopyRemoving && !lost.Swap(true) {
			return errors.New("Removing reply lost")
		}
		return err
	}})
	writeManagedCopy(t, h.controller.basePath, "content-uid", "content-uid", "main")
	observed := make(chan *snapshotv1alpha1.SnapshotNodeCache, 1)
	h.broker.delete = func(ctx context.Context, _, _ string) error {
		live := &snapshotv1alpha1.SnapshotNodeCache{}
		if err := h.client.Get(ctx, client.ObjectKey{Name: obj.Name}, live); err != nil {
			return err
		}
		select {
		case observed <- live:
		default:
		}
		return errCacheCopyInUse
	}
	h.start()
	h.call("delete")
	var during *snapshotv1alpha1.SnapshotNodeCache
	select {
	case during = <-observed:
	case <-time.After(10 * time.Second):
		t.Fatal("Delete observation missing")
	}
	assert.True(t, lost.Load())
	assert.Equal(t, snapshotv1alpha1.NodeCacheCopyRemoving, cacheRow(during, "content-uid").State)
	assert.Equal(t, int64(10), during.Status.Used.Value())
	assert.Equal(t, "content-uid", cacheRow(during, "content-uid").ArtifactUID)
	h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) {
		o.Spec.Snapshots = []snapshotv1alpha1.NodeCacheSnapshot{selected}
	})
	h.stop()
	restarted := restartCacheHarness(t, h)
	gate, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })
	restarted.broker.delete = func(ctx context.Context, _, _ string) error {
		close(gate)
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	restarted.start()
	select {
	case <-gate:
	case <-time.After(10 * time.Second):
		t.Fatal("selected Removing did not resume")
	}
	decision := restarted.controller.RestoreAccess().Lookup("content-uid")
	assert.True(t, decision.Removing)
	assert.False(t, decision.Ready)
	stored := &snapshotv1alpha1.SnapshotNodeCache{}
	require.NoError(t, restarted.client.Get(restarted.queryContext, client.ObjectKey{Name: obj.Name}, stored))
	assert.Equal(t, int64(10), stored.Status.Used.Value())
	once.Do(func() { close(release) })
	restarted.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool { return cacheRow(o, "content-uid") == nil })
	restarted.stop()
	assert.Equal(t, []string{"clean", "delete"}, cacheOperations(restarted.broker))
}

func TestCacheRemovalPreservesSelectedImportWithoutRow(t *testing.T) {
	obj, content := cacheReadyFixture()
	obj.Spec.Snapshots[0].ContentUID = "import-uid"
	obj.Spec.Snapshots[0].ContentName = "imported"
	content.Name, content.UID = "imported", "import-uid"
	content.Spec.Source = nil
	content.Status.Storage.Artifacts[0].ArtifactHandle = "artifacts/physical-uid/containers/main"
	obj.Spec.Snapshots[0].ArtifactUID = "physical-uid"
	obj.Status.Snapshots[0].ArtifactUID = "physical-uid"
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	path := writeManagedCopy(t, h.controller.basePath, "physical-uid", "physical-uid", "main")
	h.start()
	h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool { return cacheRow(o, "content-uid") == nil })
	h.event(eventCopyRemoved)
	h.stop()
	require.DirExists(t, path)
	assert.Equal(t, []string{"clean"}, cacheOperations(h.broker))
}

func TestCacheImportedManagedRestoreAndMissingUseSeparateIdentities(t *testing.T) {
	obj, content := cacheReadyFixture()
	content.Spec.Source = nil
	content.Status.Storage.Artifacts[0].ArtifactHandle = "artifacts/physical-uid/containers/main"
	obj.Spec.Snapshots[0].ArtifactUID = "physical-uid"
	obj.Status.Snapshots[0].ArtifactUID = "physical-uid"
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	path := writeManagedCopy(t, h.controller.basePath, "physical-uid", "physical-uid", "main")
	h.start()
	h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
	waitCacheDecision(t, h, func(d localcopy.Decision) bool { return d.Ready })
	copy, miss := localcopy.ForRestore(logr.Discard(), "pod", h.controller.basePath, "content-uid", "physical-uid", "main", h.controller.RestoreAccess())
	require.NotNil(t, copy)
	assert.Empty(t, miss)
	assert.Equal(t, path, copy.Path)
	wrong, reason := localcopy.ForRestore(logr.Discard(), "pod", h.controller.basePath, "content-uid", "other-uid", "main", h.controller.RestoreAccess())
	assert.Nil(t, wrong)
	assert.NotEmpty(t, reason)
	root, err := artifact.ResolveContentRoot(h.controller.basePath, "physical-uid")
	require.NoError(t, err)
	require.NoError(t, os.RemoveAll(root))
	copy, miss = localcopy.ForRestore(logr.Discard(), "pod", h.controller.basePath, "content-uid", "physical-uid", "main", h.controller.RestoreAccess())
	assert.Nil(t, copy)
	assert.NotEmpty(t, miss)
	failed := h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool {
		r := cacheRow(o, "content-uid")
		return r != nil && r.Reason == snapshotv1alpha1.NodeCacheCopyMissing
	})
	assert.Nil(t, cacheRow(failed, "physical-uid"))
	assert.Equal(t, "physical-uid", cacheRow(failed, "content-uid").ArtifactUID)
	h.event(eventCopyMissing)
}
