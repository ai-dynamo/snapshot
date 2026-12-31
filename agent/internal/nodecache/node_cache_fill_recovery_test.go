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

	"github.com/ai-dynamo/snapshot/agent/internal/nsmount"

	"github.com/ai-dynamo/snapshot/agent/internal/types"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestCacheConfirmedStartWithdrawalRestoresHistory(t *testing.T) {
	for _, previousFailure := range []bool{false, true} {
		t.Run(fmt.Sprint(previousFailure), func(t *testing.T) {
			obj, content := cacheFixture(true)
			var previous *snapshotv1alpha1.NodeCacheSnapshotStatus
			if previousFailure {
				previous = cachePending(obj.Spec.Snapshots[0], nil)
				previous.Attempts = 1
				stamp := metav1.NewTime(time.Date(2026, 12, 15, 9, 0, 0, 0, time.UTC))
				previous.LastFailureTime = &stamp
				previous.Message = "previous disk failure"
				obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{*previous}
			}
			observed := make(chan struct{}, 1)
			var revoked atomic.Bool
			h := newCacheHarness(t, obj, content, interceptor.Funcs{SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, result client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
				err := cl.SubResource(sub).Patch(ctx, result, patch, opts...)
				if err != nil {
					return err
				}
				row := cacheRow(result.(*snapshotv1alpha1.SnapshotNodeCache), "content-uid")
				if row != nil && row.State == snapshotv1alpha1.NodeCacheCopyFilling && !revoked.Swap(true) {
					live := &snapshotv1alpha1.SnapshotNodeCache{}
					if err := cl.Get(ctx, client.ObjectKey{Name: "node-a"}, live); err != nil {
						return err
					}
					withdrawCacheGrant(live)
					if err := cl.Update(ctx, live); err != nil {
						return err
					}
					observed <- struct{}{}
					return errors.New("start reply lost")
				}
				return nil
			}})
			h.start()
			select {
			case <-observed:
			case <-time.After(10 * time.Second):
				t.Fatal("start not persisted")
			}
			settled := h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool {
				row := cacheRow(o, "content-uid")
				return o.Spec.Source == nil && row != nil && row.State == snapshotv1alpha1.NodeCacheCopyPending
			})
			row := cacheRow(settled, "content-uid")
			if previous == nil {
				assert.Zero(t, row.Attempts)
				assert.Nil(t, row.LastFailureTime)
			} else {
				assert.Equal(t, previous.Attempts, row.Attempts)
				assert.True(t, previous.LastFailureTime.Equal(row.LastFailureTime))
				assert.Equal(t, previous.Message, row.Message)
			}
			assert.NotNil(t, row.LastTransitionTime)
			assert.Equal(t, []string{"clean"}, cacheOperations(h.broker))
			h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) {
				grantCacheCopy(o, 0)
			})
			h.call("stage")
			h.call("commit")
			h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
			assert.Equal(t, []string{"clean", "stage", "commit"}, cacheOperations(h.broker))
		})
	}
}

func TestCacheLostCommitRecoversWithoutSourceMetadata(t *testing.T) {
	obj, content := cacheFixture(true)
	content.Spec.Source.PodRef.Containers = []string{"main", "second"}
	content.Status.Storage.Artifacts = append(content.Status.Storage.Artifacts, snapshotv1alpha1.PublishedContainerArtifact{ContainerName: "second", ArtifactHandle: "other-opaque"})
	var contentReads atomic.Int32
	h := newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
		if _, ok := result.(*snapshotv1alpha1.PodSnapshotContent); ok {
			contentReads.Add(1)
		}
		return cl.Get(ctx, key, result, opts...)
	}})
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })
	h.broker.commit = func(context.Context, string) error {
		close(entered)
		<-release
		for _, container := range []string{"main", "second"} {
			path, err := nsmount.ResolveArtifactPath(h.broker.basePath, "content-uid", container)
			if err != nil {
				return err
			}
			if err = os.MkdirAll(path, 0o700); err != nil {
				return err
			}
			if err = markManagedCopy(path); err != nil {
				return err
			}
			if err = types.WriteManifest(path, &types.CheckpointManifest{Artifact: types.ArtifactManifest{ContentUID: "content-uid", ContainerName: container}}); err != nil {
				return err
			}
		}
		return errors.New("commit response lost")
	}
	var allowDelete atomic.Bool
	busyReader := make(chan struct{}, 1)
	h.broker.delete = func(context.Context, string) error {
		if !allowDelete.Load() {
			select {
			case busyReader <- struct{}{}:
			default:
			}
			return errCacheCopyInUse
		}
		return nil
	}
	h.start()
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("Commit did not start")
	}
	require.NoError(t, h.client.Delete(context.Background(), content))
	h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) { withdrawCacheGrant(o); o.Spec.Snapshots = nil })
	once.Do(func() { close(release) })
	h.event(eventCopyReady)
	h.call("delete")
	ready := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyRemoving))
	assert.Positive(t, ready.Status.Used.Value())
	assert.Equal(t, int32(1), contentReads.Load())
	var operations []string
	for _, call := range h.broker.recorded() {
		if call.operation != "delete" {
			operations = append(operations, call.operation)
		}
	}
	assert.Equal(t, []string{"clean", "stage", "commit", "abort"}, operations)
	h.restoreMiss("the copy on this node is being removed")
	select {
	case <-busyReader:
	case <-time.After(10 * time.Second):
		t.Fatal("Delete did not observe the busy reader")
	}
	allowDelete.Store(true)
	h.retryCall("delete")
	h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool { return cacheRow(o, "content-uid") == nil })
	h.event("CopyRemoved")
}

func TestCacheLostCommitTrustsPublishedDirectory(t *testing.T) {
	obj, content := cacheFixture(true)
	content.Spec.Source.PodRef.Containers = []string{"main", "second"}
	content.Status.Storage.Artifacts = append(content.Status.Storage.Artifacts, snapshotv1alpha1.PublishedContainerArtifact{ContainerName: "second", ArtifactHandle: "second-handle"})
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	sourceDeleted := make(chan error, 1)
	h.broker.commit = func(context.Context, string) error {
		path, err := nsmount.ResolveArtifactPath(h.broker.basePath, "content-uid", "main")
		if err != nil {
			return err
		}
		if err = os.MkdirAll(path, 0o700); err != nil {
			return err
		}
		if err = types.WriteManifest(path, &types.CheckpointManifest{Artifact: types.ArtifactManifest{ContentUID: "content-uid", ContainerName: "main"}}); err != nil {
			return err
		}
		if err = markManagedCopy(path); err != nil {
			return err
		}
		// The source can disappear before the controller receives the result.
		sourceDeleted <- h.client.Delete(h.queryContext, content)
		return errors.New("reply lost")
	}
	h.start()
	h.call("abort")
	select {
	case err := <-sourceDeleted:
		require.NoError(t, err)
	default:
		t.Fatal("Commit did not publish the copy")
	}
	ready := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
	assert.Positive(t, ready.Status.Used.Value())
	assert.Zero(t, cacheRow(ready, "content-uid").Attempts)
	assert.Equal(t, []string{"clean", "stage", "commit", "abort"}, cacheOperations(h.broker))
}

func unreadableCachePublication(t *testing.T, kind string, deleteSource bool) (*cacheHarness, func()) {
	t.Helper()
	obj, content := cacheFixture(true)
	previous := cachePending(obj.Spec.Snapshots[0], nil)
	previous.Attempts = 1
	stamp := metav1.NewTime(time.Date(2026, 12, 15, 9, 0, 0, 0, time.UTC))
	previous.LastFailureTime = &stamp
	obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{*previous}
	content.Spec.Source.PodRef.Containers = []string{"main", "second"}
	content.Status.Storage.Artifacts = append(content.Status.Storage.Artifacts, snapshotv1alpha1.PublishedContainerArtifact{ContainerName: "second", ArtifactHandle: "second-handle"})

	var reads atomic.Int32
	h := newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
		if _, ok := result.(*snapshotv1alpha1.PodSnapshotContent); ok {
			reads.Add(1)
		}
		return cl.Get(ctx, key, result, opts...)
	}})
	var denied atomic.Bool
	h.broker.inspect = func(_ context.Context, uid string) (CopyStatus, error) {
		if uid == "content-uid" && denied.Load() {
			if kind == "walk" {
				return CopyStatus{}, errCacheStorageRead
			}
			return CopyStatus{}, errInspectionDenied
		}
		return h.broker.fixture(uid)
	}
	entered := make(chan struct{})
	cancelled := make(chan struct{})
	h.broker.commit = func(ctx context.Context, _ string) error {
		close(entered)
		<-ctx.Done()
		close(cancelled)
		return errors.New("Commit published and lost its reply")
	}
	h.start()
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("Commit did not start")
	}
	started := &snapshotv1alpha1.SnapshotNodeCache{}
	require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: "node-a"}, started))
	before := cacheRow(started, "content-uid").DeepCopy()
	writeManagedCopy(t, h.broker.basePath, "content-uid", "content-uid", "main")
	writeManagedCopy(t, h.broker.basePath, "content-uid", "content-uid", "second")
	denied.Store(true)
	restore := func() { denied.Store(false) }
	if deleteSource {
		require.NoError(t, h.client.Delete(context.Background(), content))
	}
	h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) { withdrawCacheGrant(o); o.Spec.Snapshots = nil })
	select {
	case <-cancelled:
	case <-time.After(10 * time.Second):
		t.Fatal("withdrawal did not cancel Commit")
	}
	h.call("abort")
	synctest.Wait()
	unresolved := &snapshotv1alpha1.SnapshotNodeCache{}
	require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: "node-a"}, unresolved))
	require.True(t, cacheRowsEqual(before, cacheRow(unresolved, "content-uid")), "an unreadable publication lost its durable start")
	assert.True(t, previous.LastFailureTime.Equal(cacheRow(unresolved, "content-uid").LastFailureTime))
	assert.Equal(t, int32(1), cacheRow(unresolved, "content-uid").Attempts)
	assert.Equal(t, int32(1), reads.Load(), "one fill validation; recovery reuses its identity")
	assert.Equal(t, []string{"clean", "stage", "commit", "abort"}, cacheOperations(h.broker))
	return h, restore
}

func TestCacheUnreadablePublicationRetainsOwnership(t *testing.T) {
	for _, kind := range []string{"manifest", "container", "walk"} {
		for _, deleted := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/deleted-%t", kind, deleted), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					h, restore := unreadableCachePublication(t, kind, deleted)
					restore()
					h.tick(time.Minute)
					h.event(eventCopyReady)
					ready := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyRemoving))
					assert.Positive(t, ready.Status.Used.Value())
					assert.Zero(t, cacheRow(ready, "content-uid").Attempts)
					var fillOperations []string
					for _, call := range h.broker.recorded() {
						if call.operation != "delete" {
							fillOperations = append(fillOperations, call.operation)
						}
					}
					assert.Equal(t, []string{"clean", "stage", "commit", "abort"}, fillOperations)
				})
			})
		}
	}
}

func TestCacheStageErrorsAbortWithoutAnotherInspection(t *testing.T) {
	for _, cause := range []error{errCacheUnavailable, errCacheStorageRead, errCacheLegacy, errCacheCopyExists} {
		t.Run(cause.Error(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				obj, content := cacheFixture(true)
				h := newCacheHarness(t, obj, content, interceptor.Funcs{})
				var checksAtStage int
				h.broker.stage = func(context.Context, FillRequest) (uint64, error) {
					checksAtStage = len(h.broker.inspected())
					return 0, cause
				}
				h.start()
				h.call("abort")
				synctest.Wait()
				row := cacheRow(readNodeCache(t, h), "content-uid")
				require.NotNil(t, row)
				require.Equal(t, snapshotv1alpha1.NodeCacheCopyPending, row.State)
				require.EqualValues(t, 1, row.Attempts)
				require.Equal(t, cause.Error(), row.Message)
				require.Zero(t, checksAtStage)
				require.Empty(t, h.broker.inspected())
				require.Equal(t, []string{"clean", "stage", "abort"}, cacheOperations(h.broker))
			})
		})
	}
}

func TestCacheKeptCancellationDoesNotChangeANewerFill(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(true)
		var outage, armed, fired atomic.Bool
		var stages atomic.Int32
		releaseA, releaseB := make(chan struct{}), make(chan struct{})
		var onceA, onceB sync.Once
		patchStatus := func(ctx context.Context, cl client.Client, sub string, o client.Object,
			patch client.Patch, opts ...client.SubResourcePatchOption,
		) error {
			if outage.Load() {
				return errors.New("api unavailable")
			}
			if err := cl.SubResource(sub).Patch(ctx, o, patch, opts...); err != nil {
				return err
			}
			row := cacheRow(o.(*snapshotv1alpha1.SnapshotNodeCache), "content-uid")
			// Lose the first committed Filling reply after the outage.
			if armed.Load() && row != nil && row.State == snapshotv1alpha1.NodeCacheCopyFilling &&
				!fired.Swap(true) {
				return errors.New("reply lost")
			}
			return nil
		}
		h := newCacheHarness(t, obj, content, interceptor.Funcs{SubResourcePatch: patchStatus})
		h.broker.stage = func(ctx context.Context, _ FillRequest) (uint64, error) {
			switch stages.Add(1) {
			case 1:
				<-releaseA
				return 0, context.Cause(ctx)
			case 2:
				<-releaseB
			}
			return 10, nil
		}
		h.start()
		t.Cleanup(func() {
			onceA.Do(func() { close(releaseA) })
			onceB.Do(func() { close(releaseB) })
		})

		h.call("stage") // fill A is in Stage
		synctest.Wait()

		// Withdraw the grant, which cancels A, then grant the same copy again.
		h.edit(withdrawCacheGrant)
		synctest.Wait()
		h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) { grantCacheCopy(o, 0) })
		synctest.Wait()

		// Advance time while A is still running.
		outage.Store(true)
		h.clock.Step(2 * time.Minute)
		synctest.Wait()
		outage.Store(false)
		armed.Store(true)

		// A ends as cancelled. The next pass applies it and admits B.
		onceA.Do(func() { close(releaseA) })
		synctest.Wait()
		require.True(t, fired.Load(), "the write that applied A and admitted B did not lose its reply")

		// Retry after the lost reply.
		h.clock.Step(time.Second)
		synctest.Wait()
		// B's claim was persisted but Stage never started. Only a new grant can run.
		require.EqualValues(t, 1, stages.Load())
		live := readNodeCache(t, h)
		require.Equal(t, live.Spec.Source.GrantUID, live.Status.LastGrantUID)
		require.True(t, cacheHasState(snapshotv1alpha1.NodeCacheCopyPending)(live))
		h.grant(0)
		synctest.Wait()
		require.EqualValues(t, 2, stages.Load())
		during := cacheRow(readNodeCache(t, h), "content-uid")
		require.NotNil(t, during)
		assert.Equal(t, snapshotv1alpha1.NodeCacheCopyFilling, during.State, "fill B runs under a row that is not Filling")

		onceB.Do(func() { close(releaseB) })
		synctest.Wait()
		for range 5 {
			h.clock.Step(time.Second)
			synctest.Wait()
		}
		final := cacheRow(readNodeCache(t, h), "content-uid")
		require.NotNil(t, final)
		assert.Equal(t, snapshotv1alpha1.NodeCacheCopyReady, final.State)
		assert.EqualValues(t, 2, stages.Load(), "the published copy was downloaded again")
	})
}

func TestCacheWithdrawalSurvivesLostStartReplyAndFailedCancellationWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(true)
		var lostStart, failedCancellation atomic.Bool
		started := make(chan struct{})
		patchStatus := func(ctx context.Context, cl client.Client, sub string, o client.Object,
			patch client.Patch, opts ...client.SubResourcePatchOption,
		) error {
			row := cacheRow(o.(*snapshotv1alpha1.SnapshotNodeCache), "content-uid")
			if lostStart.Load() && row != nil && row.State == snapshotv1alpha1.NodeCacheCopyPending && !failedCancellation.Swap(true) {
				return errors.New("cancellation write failed")
			}
			if err := cl.SubResource(sub).Patch(ctx, o, patch, opts...); err != nil {
				return err
			}
			if row != nil && row.State == snapshotv1alpha1.NodeCacheCopyFilling && !lostStart.Swap(true) {
				close(started)
				return errors.New("start reply lost")
			}
			return nil
		}
		h := newCacheHarness(t, obj, content, interceptor.Funcs{SubResourcePatch: patchStatus})
		h.start()
		select {
		case <-started:
		case <-time.After(10 * time.Second):
			t.Fatal("start not persisted")
		}
		synctest.Wait()
		h.edit(withdrawCacheGrant)
		synctest.Wait()
		require.True(t, failedCancellation.Load())
		h.clock.Step(cacheRetryInterval)
		synctest.Wait()
		row := cacheRow(readNodeCache(t, h), "content-uid")
		require.NotNil(t, row)
		assert.Equal(t, snapshotv1alpha1.NodeCacheCopyPending, row.State)
		assert.Zero(t, row.Attempts)
		assert.NotContains(t, cacheOperations(h.broker), "stage")
	})
}

func TestCacheDelayedInspectionKeepsCommitFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(true)
		pending := cachePending(obj.Spec.Snapshots[0], nil)
		pending.Attempts = 1
		obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{*pending}
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		h.broker.commit = func(context.Context, string) error { return context.DeadlineExceeded }
		var available atomic.Bool
		h.broker.inspect = func(context.Context, string) (CopyStatus, error) {
			if !available.Load() {
				return CopyStatus{}, errCacheUnavailable
			}
			return CopyStatus{State: CopyAbsent}, nil
		}
		h.start()
		failed := h.call("commit").at
		synctest.Wait()
		require.Equal(t, []string{"content-uid"}, h.broker.inspected())
		require.True(t, cacheHasState(snapshotv1alpha1.NodeCacheCopyFilling)(readNodeCache(t, h)))

		available.Store(true)
		h.tick(time.Minute)
		synctest.Wait()
		row := cacheRow(readNodeCache(t, h), "content-uid")
		require.NotNil(t, row)
		require.EqualValues(t, 2, row.Attempts)
		require.Equal(t, context.DeadlineExceeded.Error(), row.Message)
		require.NotNil(t, row.LastFailureTime)
		require.True(t, row.LastFailureTime.Time.Equal(failed))
		require.Equal(t, []string{"clean", "stage", "commit", "abort"}, cacheOperations(h.broker))
	})
}

func TestCacheFailedFillKeepsItsFailureTimeAfterAFailedWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(true)
		var allow atomic.Bool
		var rejected atomic.Bool
		h := newCacheHarness(t, obj, content, interceptor.Funcs{
			SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, result client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
				row := cacheRow(result.(*snapshotv1alpha1.SnapshotNodeCache), "content-uid")
				if row != nil && row.Attempts > 0 && !allow.Load() {
					rejected.Store(true)
					return context.DeadlineExceeded
				}
				return cl.SubResource(sub).Patch(ctx, result, patch, opts...)
			},
		})
		h.broker.stage = func(context.Context, FillRequest) (uint64, error) { return 0, errCacheDiskFull }
		h.start()
		failed := h.call("stage").at
		synctest.Wait()
		require.True(t, rejected.Load())
		allow.Store(true)
		h.tick(30 * time.Second)
		synctest.Wait()
		row := cacheRow(readNodeCache(t, h), "content-uid")
		require.EqualValues(t, 1, row.Attempts)
		require.NotNil(t, row.LastFailureTime)
		require.True(t, row.LastFailureTime.Time.Equal(failed))
		h.tick(29 * time.Second)
		synctest.Wait()
		require.Equal(t, []string{"clean", "stage", "abort"}, cacheOperations(h.broker))
		h.clock.Step(time.Second)
		h.grant(0)
		synctest.Wait()
		require.EqualValues(t, 2, cacheRow(readNodeCache(t, h), "content-uid").Attempts)
	})
}

func TestCacheWithdrawalDuringUncertainCommit(t *testing.T) {
	for _, tc := range []struct {
		name                           string
		abortFails, published, replace bool
	}{
		{"lost abort", true, false, false},
		{"inconclusive inspection", false, false, false},
		{"published", false, true, false},
		{"replacement", false, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				obj, content := cacheFixture(true)
				pending := cachePending(obj.Spec.Snapshots[0], nil)
				pending.Attempts = 2
				stamp := metav1.NewTime(time.Date(2026, 12, 15, 9, 0, 0, 0, time.UTC))
				pending.LastFailureTime = &stamp
				obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{*pending}
				var reject atomic.Bool
				h := newCacheHarness(t, obj, content, interceptor.Funcs{
					SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, result client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
						if reject.Load() {
							return context.DeadlineExceeded
						}
						return cl.SubResource(sub).Patch(ctx, result, patch, opts...)
					},
				})
				h.broker.commit = func(ctx context.Context, _ string) error { <-ctx.Done(); return ctx.Err() }
				if tc.abortFails {
					h.broker.abort = func(context.Context) error { return errors.New("lost abort reply") }
				}
				var resolved atomic.Bool
				h.broker.inspect = func(context.Context, string) (CopyStatus, error) {
					if !resolved.Load() {
						return CopyStatus{}, errCacheUnavailable
					}
					if tc.published {
						return CopyStatus{State: CopyPresent, Size: 17}, nil
					}
					return CopyStatus{State: CopyAbsent}, nil
				}
				h.start()
				h.call("commit")
				h.edit(withdrawCacheGrant)
				synctest.Wait()
				h.tick(time.Minute)
				synctest.Wait()
				require.True(t, cacheHasState(snapshotv1alpha1.NodeCacheCopyFilling)(readNodeCache(t, h)))
				if tc.replace {
					replacement := readNodeCache(t, h)
					require.NoError(t, h.client.Delete(h.queryContext, replacement))
					replacement.UID = "replacement"
					replacement.ResourceVersion = ""
					resolved.Store(true)
					require.NoError(t, h.client.Create(h.queryContext, replacement))
					h.controller.wakeController()
					synctest.Wait()
					require.Equal(t, snapshotv1alpha1.NodeCacheCopyRetriesExhausted, cacheRow(readNodeCache(t, h), "content-uid").Reason)
					return
				}
				reject.Store(true)
				resolved.Store(true)
				h.tick(time.Minute)
				synctest.Wait()
				require.True(t, cacheHasState(snapshotv1alpha1.NodeCacheCopyFilling)(readNodeCache(t, h)))
				reject.Store(false)
				h.tick(cacheRetryInterval)
				synctest.Wait()
				row := cacheRow(readNodeCache(t, h), "content-uid")
				require.NotNil(t, row)
				if tc.published {
					require.Equal(t, snapshotv1alpha1.NodeCacheCopyReady, row.State)
					require.EqualValues(t, 17, row.Size.Value())
					return
				}
				require.Equal(t, snapshotv1alpha1.NodeCacheCopyPending, row.State)
				require.EqualValues(t, 2, row.Attempts)
				require.True(t, row.LastFailureTime.Time.Equal(stamp.Time))

				// A later interruption of the same copy still counts.
				if tc.abortFails {
					h.broker.commit = func(context.Context, string) error { return context.DeadlineExceeded }
					h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) { grantCacheCopy(o, 0) })
					synctest.Wait()
					require.Equal(t, snapshotv1alpha1.NodeCacheCopyRetriesExhausted, cacheRow(readNodeCache(t, h), "content-uid").Reason)
				}
			})
		})
	}
}

func TestNodeCacheRecoveryOverLimitAndUnsafeTrees(t *testing.T) {
	for _, kind := range []string{"complete", "mismatched manifest", "symlink"} {
		t.Run(kind, func(t *testing.T) {
			obj, content := cacheFixture(true)
			obj.Spec.Source = nil
			row := cachePending(obj.Spec.Snapshots[0], nil)
			row.State, row.ArtifactUID = snapshotv1alpha1.NodeCacheCopyFilling, obj.Spec.Snapshots[0].ArtifactUID
			obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{*row}
			h := newCacheHarness(t, obj, content, interceptor.Funcs{})
			h.controller.maxSize = resource.MustParse("1")
			uid := "content-uid"
			if kind == "mismatched manifest" {
				uid = "different"
			}
			path := writeManagedCopy(t, h.broker.basePath, "content-uid", uid, "main")
			require.NoError(t, os.WriteFile(filepath.Join(path, "payload"), []byte("payload"), 0o600))
			if kind == "symlink" {
				require.NoError(t, os.Symlink(t.TempDir(), filepath.Join(path, "unsafe")))
			}
			h.broker.storeUnavailable = true
			h.start()
			h.call("clean")
			// Restore validates the manifest after recovery.
			if kind != "symlink" {
				ready := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
				assert.Greater(t, ready.Status.Used.Value(), int64(1))
				assert.Equal(t, "content-uid", cacheRow(ready, "content-uid").ArtifactUID)
			} else {
				status := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyPending))
				assert.EqualValues(t, 1, cacheRow(status, "content-uid").Attempts)
				assert.True(t, status.Status.Used.IsZero())
				assert.FileExists(t, filepath.Join(path, "payload"))
			}
		})
	}
}

func TestNodeCacheLostStartAndReadyResponses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(true)

		lost := make(map[snapshotv1alpha1.NodeCacheCopyState]bool)
		h := newCacheHarness(t, obj, content, interceptor.Funcs{SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			err := cl.SubResource(sub).Patch(ctx, obj, patch, opts...)
			if err != nil {
				return err
			}
			cache := obj.(*snapshotv1alpha1.SnapshotNodeCache)
			if len(cache.Status.Snapshots) == 0 {
				return nil
			}
			state := cache.Status.Snapshots[0].State

			if !lost[state] {
				lost[state] = true
				return errors.New("reply lost")
			}
			return nil
		}})
		h.start()
		h.call("clean")
		synctest.Wait()
		require.True(t, lost[snapshotv1alpha1.NodeCacheCopyFilling])
		// Lose the cancellation reply as well. Neither write may start Stage.
		for range 2 {
			h.clock.Step(time.Second)
			synctest.Wait()
		}
		live := readNodeCache(t, h)
		require.True(t, cacheHasState(snapshotv1alpha1.NodeCacheCopyPending)(live))
		require.Zero(t, cacheRow(live, "content-uid").Attempts)
		require.Equal(t, obj.Spec.Source.GrantUID, live.Status.LastGrantUID)
		require.Equal(t, []string{"clean"}, cacheOperations(h.broker))
		h.grant(0)
		synctest.Wait()
		require.True(t, lost[snapshotv1alpha1.NodeCacheCopyReady])
		ready := readNodeCache(t, h)
		require.True(t, cacheHasState(snapshotv1alpha1.NodeCacheCopyReady)(ready))
		started := cacheRow(ready, "content-uid").LastTransitionTime.DeepCopy()
		require.NotNil(t, started)
		// Read back the accepted Ready patch on the retry deadline.
		h.clock.Step(time.Second)
		synctest.Wait()
		h.event(eventCopyReady)
		ready = readNodeCache(t, h)
		require.Equal(t, started, cacheRow(ready, "content-uid").LastTransitionTime)
		row := cacheRow(ready, "content-uid")
		require.NotNil(t, row.LastTransitionTime)
		assert.Empty(t, h.events)
		assert.Equal(t, []string{"clean", "stage", "commit"}, cacheOperations(h.broker))
	})
}

func TestNodeCacheRestartInterruptedAttempt(t *testing.T) {
	for _, complete := range []bool{false, true} {
		t.Run(map[bool]string{false: "absent", true: "already published"}[complete], func(t *testing.T) {
			obj, content := cacheFixture(true)
			row := cachePending(obj.Spec.Snapshots[0], nil)
			row.State = snapshotv1alpha1.NodeCacheCopyFilling
			row.ArtifactUID = "content-uid"
			row.Attempts = 2
			obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{*row}
			h := newCacheHarness(t, obj, content, interceptor.Funcs{})
			if complete {
				writeManagedCopy(t, h.broker.basePath, "content-uid", "content-uid", "main")
			}
			h.start()
			h.call("clean")
			state := snapshotv1alpha1.NodeCacheCopyFailed
			if complete {
				state = snapshotv1alpha1.NodeCacheCopyReady
			}
			status := h.status(cacheHasState(state))
			r := cacheRow(status, "content-uid")
			if complete {
				assert.Equal(t, "content-uid", r.ArtifactUID)
				assert.Zero(t, r.Attempts)
			} else {
				assert.Empty(t, r.ArtifactUID)
				assert.Equal(t, int32(3), r.Attempts)
				assert.Equal(t, snapshotv1alpha1.NodeCacheCopyRetriesExhausted, r.Reason)
			}
		})
	}
}

func TestNodeCacheLostCommitReplyVerifiesPublishedTree(t *testing.T) {
	obj, content := cacheFixture(true)
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	h.broker.commit = func(context.Context, string) error {
		path, err := nsmount.ResolveArtifactPath(h.broker.basePath, "content-uid", "main")
		if err != nil {
			return err
		}
		if err = os.MkdirAll(path, 0o700); err != nil {
			return err
		}
		if err = types.WriteManifest(path, &types.CheckpointManifest{Artifact: types.ArtifactManifest{ContentUID: "content-uid", ContainerName: "main"}}); err != nil {
			return err
		}
		if err = markManagedCopy(path); err != nil {
			return err
		}
		return errors.New("commit reply lost")
	}
	h.start()
	h.call("stage")
	h.call("commit")
	h.call("abort")
	ready := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
	assert.Positive(t, ready.Status.Used.Value())
	assert.Zero(t, cacheRow(ready, "content-uid").Attempts)
	assert.Equal(t, "content-uid", cacheRow(ready, "content-uid").ArtifactUID)
}

func TestNodeCachePublicationAfterWithdrawalRetainsOwnership(t *testing.T) {
	obj, content := cacheFixture(true)
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	release := make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })
	h.broker.commit = func(context.Context, string) error { <-release; return nil }
	removed := make(chan struct{})
	var finish sync.Once
	defer finish.Do(func() { close(removed) })
	h.broker.delete = func(ctx context.Context, _ string) error {
		select {
		case <-removed:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	h.start()
	h.call("commit")
	h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) { withdrawCacheGrant(o); o.Spec.Snapshots = nil })
	once.Do(func() { close(release) })
	assert.Equal(t, "content-uid", h.call("delete").uid)
	ready := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyRemoving))
	assert.Empty(t, ready.Spec.Snapshots)
	assert.Equal(t, int64(10), ready.Status.Used.Value())
	finish.Do(func() { close(removed) })
	cleaned := h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool {
		return len(o.Status.Snapshots) == 0
	})
	assert.True(t, cleaned.Status.Used.IsZero())
}

func TestNodeCacheConflictLeavesExistingPublicationUnclaimed(t *testing.T) {
	obj, content := cacheFixture(true)
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	h.broker.stage = func(context.Context, FillRequest) (uint64, error) {
		path, err := nsmount.ResolveArtifactPath(h.broker.basePath, "content-uid", "main")
		if err != nil {
			return 0, err
		}
		if err = os.MkdirAll(path, 0o700); err != nil {
			return 0, err
		}
		if err = types.WriteManifest(path, &types.CheckpointManifest{Artifact: types.ArtifactManifest{ContentUID: "content-uid", ContainerName: "main"}}); err != nil {
			return 0, err
		}
		if err = markManagedCopy(path); err != nil {
			return 0, err
		}
		return 0, errCacheCopyExists
	}
	h.start()
	h.call("abort")
	live := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyPending))
	require.EqualValues(t, 1, cacheRow(live, "content-uid").Attempts)
	require.Empty(t, h.broker.inspected())
	h.event(eventCopyFailed)
	h.stop()
	assert.Empty(t, h.events)
}
