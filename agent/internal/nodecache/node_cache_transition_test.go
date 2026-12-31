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
	"testing"
	"testing/synctest"
	"time"

	"github.com/ai-dynamo/snapshot/agent/internal/localcopy"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestCachePlainPendingNeverChargesAnInterruption(t *testing.T) {
	for _, oldTimestamp := range []bool{false, true} {
		t.Run(fmt.Sprint(oldTimestamp), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				obj, content := cacheFixture(false)
				row := cachePending(obj.Spec.Snapshots[0], nil)
				if oldTimestamp {
					stamp := metav1.NewTime(time.Date(2026, 12, 15, 9, 0, 0, 0, time.UTC))
					row.LastTransitionTime = &stamp
				}
				obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{*row}
				h := newCacheHarness(t, obj, content, interceptor.Funcs{})
				h.start()
				h.call("clean")
				synctest.Wait()
				for len(h.patches) > 0 {
					<-h.patches
				}
				h.clock.Step(2 * time.Minute)
				synctest.Wait()
				require.Empty(t, h.patches)
				stored := &snapshotv1alpha1.SnapshotNodeCache{}
				require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: obj.Name}, stored))
				current := cacheRow(stored, "content-uid")
				require.NotNil(t, current)
				assert.Equal(t, snapshotv1alpha1.NodeCacheCopyPending, current.State)
				assert.Zero(t, current.Attempts)
				assert.Nil(t, current.LastFailureTime)
				if oldTimestamp {
					require.NotNil(t, current.LastTransitionTime)
					assert.True(t, row.LastTransitionTime.Equal(current.LastTransitionTime))
				} else {
					assert.Nil(t, current.LastTransitionTime)
				}
				assert.Equal(t, []string{"clean"}, cacheOperations(h.broker))
				assert.Empty(t, h.events)
			})
		})
	}
}

func TestCacheFillingConfirmationPrecedesTimeoutAndStage(t *testing.T) {
	obj, content := cacheFixture(true)
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })
	var patchOnce sync.Once
	h := newCacheHarness(t, obj, content, interceptor.Funcs{SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, result client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
		row := cacheRow(result.(*snapshotv1alpha1.SnapshotNodeCache), "content-uid")
		if row != nil && row.State == snapshotv1alpha1.NodeCacheCopyFilling {
			patchOnce.Do(func() { close(entered) })
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return cl.SubResource(sub).Patch(ctx, result, patch, opts...)
	}})
	h.controller.attemptTimeout = time.Second
	requests := make(chan FillRequest, 1)
	h.broker.stage = func(ctx context.Context, r FillRequest) (uint64, error) {
		live := &snapshotv1alpha1.SnapshotNodeCache{}
		if err := h.client.Get(ctx, client.ObjectKey{Name: obj.Name}, live); err != nil {
			return 0, err
		}
		row := cacheRow(live, "content-uid")
		if row == nil || row.State != snapshotv1alpha1.NodeCacheCopyFilling || row.ArtifactUID != "content-uid" {
			return 0, errors.New("Stage preceded its durable identity")
		}
		requests <- r
		return 10, nil
	}
	proposedAt := h.clock.Now()
	h.start()
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("Filling patch did not start")
	}
	h.clock.Step(3 * time.Second)
	assert.Equal(t, []string{"clean"}, cacheOperations(h.broker))
	once.Do(func() { close(release) })
	select {
	case request := <-requests:
		assert.Equal(t, time.Second, request.Lifetime)
	case <-time.After(10 * time.Second):
		t.Fatal("confirmed fill did not launch")
	}
	ready := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
	row := cacheRow(ready, "content-uid")
	require.NotNil(t, row.LastTransitionTime)
	assert.True(t, row.LastTransitionTime.Time.Equal(h.clock.Now()))
	assert.True(t, row.LastTransitionTime.After(proposedAt))
	assert.Nil(t, row.LastFailureTime)
}

func TestCacheImportedPublicationRecoveryUsesLocalContentUID(t *testing.T) {
	obj, content := cacheFixture(true)
	content.Spec.Source = nil
	content.Status.Storage.Artifacts[0].ArtifactHandle = "artifacts/physical-uid/containers/main"
	obj.Spec.Snapshots[0].ArtifactUID = "physical-uid"
	blocked := make(chan struct{}, 1)
	h := newCacheHarness(t, obj, content, interceptor.Funcs{SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, result client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
		row := cacheRow(result.(*snapshotv1alpha1.SnapshotNodeCache), "content-uid")
		if row != nil && row.State == snapshotv1alpha1.NodeCacheCopyReady {
			select {
			case blocked <- struct{}{}:
			default:
			}
			return errors.New("Ready write unavailable")
		}
		return cl.SubResource(sub).Patch(ctx, result, patch, opts...)
	}})
	publication, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })
	h.broker.commit = func(context.Context, string) error { close(publication); <-release; return nil }
	h.start()
	select {
	case <-publication:
	case <-time.After(10 * time.Second):
		t.Fatal("Commit did not begin")
	}
	live := &snapshotv1alpha1.SnapshotNodeCache{}
	require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: obj.Name}, live))
	require.Equal(t, snapshotv1alpha1.NodeCacheCopyFilling, cacheRow(live, "content-uid").State)
	require.Equal(t, "physical-uid", cacheRow(live, "content-uid").ArtifactUID)
	stage := h.call("stage")
	assert.Equal(t, "physical-uid", stage.request.ArtifactUID)
	assert.Equal(t, "content-uid", stage.request.ContentUID)
	writeManagedCopy(t, h.broker.basePath, "content-uid", "physical-uid", "main")
	unrelated := filepath.Join(h.broker.basePath, "artifacts", "physical-uid")
	require.NoError(t, os.MkdirAll(unrelated, 0700))
	require.NoError(t, os.WriteFile(filepath.Join(unrelated, "unrelated"), []byte("leave in place"), 0600))
	once.Do(func() { close(release) })
	select {
	case <-blocked:
	case <-time.After(10 * time.Second):
		t.Fatal("Ready write was not attempted")
	}
	h.stop()
	require.NoError(t, h.client.Delete(t.Context(), content))
	require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: obj.Name}, live))
	withdrawCacheGrant(live)
	live.Spec.Snapshots = nil
	recovered := make(chan *snapshotv1alpha1.SnapshotNodeCache, 1)
	next := newCacheHarness(t, live, nil, interceptor.Funcs{SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, result client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
		err := cl.SubResource(sub).Patch(ctx, result, patch, opts...)
		row := cacheRow(result.(*snapshotv1alpha1.SnapshotNodeCache), "content-uid")
		if err == nil && row != nil && row.State == snapshotv1alpha1.NodeCacheCopyReady {
			select {
			case recovered <- result.(*snapshotv1alpha1.SnapshotNodeCache).DeepCopy():
			default:
			}
		}
		return err
	}})
	next.broker.basePath = h.broker.basePath
	next.broker.delete = func(_ context.Context, uid string) error {
		if uid != "content-uid" {
			return errors.New("refusing to delete another physical identity")
		}
		return os.RemoveAll(filepath.Join(next.broker.basePath, "artifacts", "content-uid"))
	}
	next.start()
	select {
	case ready := <-recovered:
		assert.Equal(t, "physical-uid", cacheRow(ready, "content-uid").ArtifactUID)
		assert.Positive(t, ready.Status.Used.Value())
	case <-time.After(10 * time.Second):
		t.Fatal("durable imported publication was not recovered")
	}
	assert.Equal(t, "content-uid", next.call("delete").uid)
	removed := next.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool { return cacheRow(o, "content-uid") == nil })
	assert.True(t, removed.Status.Used.IsZero())
	require.NoDirExists(t, filepath.Join(next.broker.basePath, "artifacts", "content-uid"))
	assert.NotContains(t, cacheOperations(next.broker), "stage")
	data, err := os.ReadFile(filepath.Join(unrelated, "unrelated"))
	require.NoError(t, err)
	assert.Equal(t, "leave in place", string(data))
}

func TestCacheImportCannotStageBeforeIdentityWrite(t *testing.T) {
	obj, content := cacheFixture(true)
	content.Spec.Source = nil
	content.Status.Storage.Artifacts[0].ArtifactHandle = "artifacts/physical-uid/containers/main"
	obj.Spec.Snapshots[0].ArtifactUID = "physical-uid"
	attempted := make(chan struct{}, 1)
	h := newCacheHarness(t, obj, content, interceptor.Funcs{SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, result client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
		row := cacheRow(result.(*snapshotv1alpha1.SnapshotNodeCache), "content-uid")
		if row != nil && row.State == snapshotv1alpha1.NodeCacheCopyFilling {
			select {
			case attempted <- struct{}{}:
			default:
			}
			return errors.New("identity write unavailable")
		}
		return cl.SubResource(sub).Patch(ctx, result, patch, opts...)
	}})
	h.start()
	select {
	case <-attempted:
	case <-time.After(10 * time.Second):
		t.Fatal("identity write was not proposed")
	}
	h.stop()
	assert.Equal(t, []string{"clean"}, cacheOperations(h.broker))
	_, err := os.Stat(filepath.Join(h.broker.basePath, "artifacts", "content-uid"))
	assert.True(t, os.IsNotExist(err))
}

func TestCacheTransitionTimeSurvivesAliasAndHeartbeat(t *testing.T) {
	obj, content := cacheFixture(true)
	prior := cachePending(obj.Spec.Snapshots[0], nil)
	prior.Attempts = 1
	stamp := metav1.NewTime(time.Date(2026, 12, 15, 9, 0, 0, 0, time.UTC))
	prior.LastFailureTime = &stamp
	obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{*prior}
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	h.clock.SetTime(h.clock.Now().Add(500 * time.Millisecond))
	release := make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })
	h.broker.stage = func(ctx context.Context, _ FillRequest) (uint64, error) {
		select {
		case <-release:
			return 0, errCacheDiskFull
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	h.start()
	h.call("stage")
	filling := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyFilling))
	first := cacheRow(filling, "content-uid")
	require.NotNil(t, first.LastTransitionTime)
	assert.Zero(t, first.LastTransitionTime.Nanosecond())
	assert.EqualValues(t, 1, first.Attempts)
	assert.True(t, stamp.Equal(first.LastFailureTime))
	h.tick(20 * time.Second)
	h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) { o.Spec.Snapshots[0].Name = "alias" })
	alias := h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool {
		r := cacheRow(o, "content-uid")
		return r != nil && r.Name == "alias"
	})
	assert.True(t, first.LastTransitionTime.Equal(cacheRow(alias, "content-uid").LastTransitionTime))
	h.tick(time.Minute)
	heartbeat := h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool {
		return o.Status.UpdatedAt != nil && o.Status.UpdatedAt.Time.Equal(h.clock.Now().Truncate(time.Second))
	})
	assert.True(t, first.LastTransitionTime.Equal(cacheRow(heartbeat, "content-uid").LastTransitionTime))
	once.Do(func() { close(release) })
	failed := h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool {
		r := cacheRow(o, "content-uid")
		return r != nil && r.State == snapshotv1alpha1.NodeCacheCopyPending && r.Attempts == 2
	})
	row := cacheRow(failed, "content-uid")
	assert.True(t, row.LastTransitionTime.Equal(row.LastFailureTime))
	assert.True(t, row.LastTransitionTime.After(first.LastTransitionTime.Time))
	assert.Empty(t, row.Reason)
}

func TestCacheImportDefersManifestValidationToRestore(t *testing.T) {
	obj, content := cacheFixture(true)
	content.Spec.Source = nil
	content.Status.Storage.Artifacts[0].ArtifactHandle = "artifacts/physical-uid/containers/main"
	obj.Spec.Snapshots[0].ArtifactUID = "physical-uid"
	obj.Spec.Source = nil
	row := cachePending(obj.Spec.Snapshots[0], nil)
	row.State, row.ArtifactUID = snapshotv1alpha1.NodeCacheCopyFilling, obj.Spec.Snapshots[0].ArtifactUID
	obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{*row}
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	path := writeManagedCopy(t, h.broker.basePath, "content-uid", "other-owner", "main")
	h.start()
	ready := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
	assert.Positive(t, ready.Status.Used.Value())
	assert.Equal(t, []string{"clean"}, cacheOperations(h.broker))
	assert.DirExists(t, path)
	waitCacheDecision(t, h, func(d localcopy.Decision) bool { return d.Ready })
	copy, miss := localcopy.ForRestore(logr.Discard(), "pod-key", h.broker.basePath, "content-uid", "physical-uid", "main", h.controller.RestoreAccess())
	assert.Nil(t, copy)
	assert.Equal(t, "the copy on this node belongs to another checkpoint", miss)
}

func TestCacheImportsRejectInvalidIdentity(t *testing.T) {
	for _, kind := range []string{"missing publication", "duplicate publication", "container mismatch", "unsafe UID", "oversized UID"} {
		t.Run(kind, func(t *testing.T) {
			obj, content := cacheFixture(true)
			content.Spec.Source = nil
			content.Status.Storage.Artifacts[0].ArtifactHandle = "artifacts/physical-uid/containers/main"
			obj.Spec.Snapshots[0].ArtifactUID = "physical-uid"
			switch kind {
			case "missing publication":
				content.Status.Storage.Artifacts = nil
			case "duplicate publication":
				content.Status.Storage.Artifacts = append(content.Status.Storage.Artifacts, content.Status.Storage.Artifacts[0])
			case "container mismatch":
				content.Status.Storage.Artifacts[0].ArtifactHandle = "artifacts/physical-uid/containers/other"
			case "unsafe UID":
				content.Status.Storage.Artifacts[0].ArtifactHandle = "artifacts/../containers/main"
			case "oversized UID":
				content.Status.Storage.Artifacts[0].ArtifactHandle = "artifacts/" + strings.Repeat("a", 257) + "/containers/main"
			}
			h := newCacheHarness(t, obj, content, interceptor.Funcs{})
			h.start()
			failed := h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool {
				r := cacheRow(o, "content-uid")
				return r != nil && r.Attempts == 1
			})
			assert.Equal(t, snapshotv1alpha1.NodeCacheCopyPending, cacheRow(failed, "content-uid").State)
			assert.Equal(t, []string{"clean"}, cacheOperations(h.broker))
		})
	}
}
