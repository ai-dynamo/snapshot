// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ai-dynamo/snapshot/agent/internal/nsmount"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	kubefake "k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func cacheOperations(b *fakeCacheBroker) []string {
	var result []string
	for _, call := range b.recorded() {
		result = append(result, call.operation)
	}
	return result
}

func TestCacheInspectionFailureDoesNotStarveGrantedUID(t *testing.T) {
	for _, kind := range []string{"dangling root", "transient metadata"} {
		t.Run(kind, func(t *testing.T) {
			obj, content := cacheFixture(true)
			bad := *obj.Spec.Snapshots[0].DeepCopy()
			bad.ContentUID = "bad"
			bad.ContentName = "bad"
			bad.Source = nil
			obj.Spec.Snapshots = append([]snapshotv1alpha1.NodeCacheSnapshot{bad}, obj.Spec.Snapshots...)
			var allow atomic.Bool
			var badReads, cacheReads atomic.Int32
			runaway := make(chan struct{}, 1)
			h := newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
				if _, ok := result.(*snapshotv1alpha1.SnapshotNodeCache); ok && cacheReads.Add(1) == 100 {
					runaway <- struct{}{}
				}
				if _, ok := result.(*snapshotv1alpha1.PodSnapshotContent); ok && key.Name == "bad" {
					badReads.Add(1)
					if !allow.Load() {
						return errors.New("metadata temporarily unavailable")
					}
				}
				return cl.Get(ctx, key, result, opts...)
			}})
			if kind == "dangling root" {
				root := filepath.Join(h.controller.basePath, "artifacts", "bad")
				require.NoError(t, os.MkdirAll(filepath.Dir(root), 0o700))
				require.NoError(t, os.Symlink(filepath.Join(t.TempDir(), "missing"), root))
			} else {
				writeNodeCacheCopy(t, h.controller.basePath, "bad", "bad")
				other := content.DeepCopy()
				other.Name = "bad"
				other.UID = "bad"
				other.ResourceVersion = ""
				require.NoError(t, h.client.Create(context.Background(), other))
			}
			staged := make(chan cacheFillRequest, 1)
			h.broker.stage = func(_ context.Context, r cacheFillRequest) (uint64, error) { staged <- r; return 10, nil }
			h.start()
			select {
			case request := <-staged:
				assert.Equal(t, "content-uid", request.contentUID)
			case <-runaway:
				t.Fatal("inspection loop starved the granted copy with frozen time")
			case <-time.After(10 * time.Second):
				t.Fatal("granted copy did not reach Stage")
			}
			ready := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
			assert.Equal(t, int64(10), ready.Status.Used.Value())
			assert.Equal(t, []string{"clean", "stage", "commit"}, cacheOperations(h.broker))
			if kind == "transient metadata" {
				assert.Equal(t, int32(1), badReads.Load())
				allow.Store(true)
				h.tick(5 * time.Second)
				adopted := h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool {
					r := cacheRow(o, "bad")
					return r != nil && r.State == snapshotv1alpha1.NodeCacheCopyReady
				})
				assert.Greater(t, adopted.Status.Used.Value(), int64(10))
				assert.Equal(t, int32(2), badReads.Load())
			}
		})
	}
}

func TestCacheDecimalQuantityProvidesExactAllowance(t *testing.T) {
	for _, limit := range []string{"1.5Gi", "1536Mi"} {
		for _, used := range []int64{0, 10} {
			t.Run(fmt.Sprintf("%s/used-%d", limit, used), func(t *testing.T) {
				obj, content := cacheFixture(true)
				if used > 0 {
					obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{{ContentUID: "old", State: snapshotv1alpha1.NodeCacheCopyReady, Size: resource.NewQuantity(used, resource.BinarySI)}}
				}
				refused := make(chan struct{}, 1)
				h := newCacheHarness(t, obj, content, interceptor.Funcs{SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
					err := cl.SubResource(sub).Patch(ctx, obj, patch, opts...)
					if row := cacheRow(obj.(*snapshotv1alpha1.SnapshotNodeCache), "content-uid"); row != nil && row.Reason == snapshotv1alpha1.NodeCacheCopySizeLimit {
						select {
						case refused <- struct{}{}:
						default:
						}
					}
					return err
				}})
				h.controller.maxSize = resource.MustParse(limit)
				staged := make(chan cacheFillRequest, 1)
				h.broker.stage = func(_ context.Context, r cacheFillRequest) (uint64, error) { staged <- r; return 10, nil }
				h.start()
				select {
				case request := <-staged:
					assert.Equal(t, uint64(1610612736-used), request.freeBytes)
				case <-refused:
					t.Fatal("exact decimal bytes were rejected as SizeLimit")
				case <-time.After(10 * time.Second):
					t.Fatal("Stage did not run")
				}
				h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
			})
		}
	}
}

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
				if row != nil && row.State == snapshotv1alpha1.NodeCacheCopyPending && row.LastFailureTime == nil && !revoked.Swap(true) {
					live := &snapshotv1alpha1.SnapshotNodeCache{}
					if err := cl.Get(ctx, client.ObjectKey{Name: "node-a"}, live); err != nil {
						return err
					}
					live.Spec.Snapshots[0].Source = nil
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
				return o.Spec.Snapshots[0].Source == nil && cacheRowsEqual(cacheRow(o, "content-uid"), previous)
			})
			assert.True(t, cacheRowsEqual(cacheRow(settled, "content-uid"), previous))
			assert.Equal(t, []string{"clean"}, cacheOperations(h.broker))
			h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) {
				o.Spec.Snapshots[0].Source = &snapshotv1alpha1.NodeCacheSource{From: snapshotv1alpha1.NodeCacheSourceFromStore}
			})
			h.call("stage")
			h.call("commit")
			h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
			assert.Equal(t, []string{"clean", "stage", "commit"}, cacheOperations(h.broker))
		})
	}
}

func TestCacheAttemptDeadlineStartsAfterStatusWrite(t *testing.T) {
	for _, delayAt := range []string{"start patch", "content GET"} {
		t.Run(delayAt, func(t *testing.T) {
			obj, content := cacheFixture(true)
			var h *cacheHarness
			var delayed atomic.Bool
			h = newCacheHarness(t, obj, content, interceptor.Funcs{
				SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, result client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
					row := cacheRow(result.(*snapshotv1alpha1.SnapshotNodeCache), "content-uid")
					if delayAt == "start patch" && row != nil && row.State == snapshotv1alpha1.NodeCacheCopyPending && !delayed.Swap(true) {
						h.clock.Step(3 * time.Second)
					}
					return cl.SubResource(sub).Patch(ctx, result, patch, opts...)
				},
				Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
					if _, ok := result.(*snapshotv1alpha1.PodSnapshotContent); ok && delayAt == "content GET" && !delayed.Swap(true) {
						h.clock.Step(3 * time.Second)
					}
					return cl.Get(ctx, key, result, opts...)
				},
			})
			h.controller.attemptTimeout = 10 * time.Second
			requests := make(chan cacheFillRequest, 1)
			h.broker.stage = func(_ context.Context, r cacheFillRequest) (uint64, error) { requests <- r; return 10, nil }
			h.start()
			select {
			case request := <-requests:
				want := 10 * time.Second
				if delayAt == "content GET" {
					want = 7 * time.Second
				}
				assert.Equal(t, want, request.lifetime)
			case <-time.After(10 * time.Second):
				t.Fatal("Stage did not run")
			}
			h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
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
			path, err := nsmount.ResolveArtifactPath(h.controller.basePath, "content-uid", container)
			if err != nil {
				return err
			}
			if err = os.MkdirAll(path, 0o700); err != nil {
				return err
			}
			if err = types.WriteManifest(path, &types.CheckpointManifest{Artifact: types.ArtifactManifest{ContentUID: "content-uid", ContainerName: container}}); err != nil {
				return err
			}
		}
		return errors.New("commit response lost")
	}
	h.start()
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("Commit did not start")
	}
	require.NoError(t, h.client.Delete(context.Background(), content))
	h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) { o.Spec.Snapshots = nil })
	once.Do(func() { close(release) })
	ready := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
	assert.Positive(t, ready.Status.Used.Value())
	assert.Equal(t, int32(1), contentReads.Load())
	assert.Equal(t, []string{"clean", "stage", "commit", "abort"}, cacheOperations(h.broker))
}

func TestCacheInvalidByteAccountingDoesNotRefuseCapacity(t *testing.T) {
	for _, tc := range []struct{ name, limit, size string }{
		{"fractional limit", "0.1", ""}, {"overflow limit", "9223372036854775808", ""},
		{"negative limit", "-1", ""}, {"fractional Ready", "1Mi", "0.1"}, {"overflow Ready", "1Mi", "9223372036854775808"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			obj, content := cacheFixture(true)
			if tc.size != "" {
				q := resource.MustParse(tc.size)
				obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{{ContentUID: "old", State: snapshotv1alpha1.NodeCacheCopyReady, Size: &q}}
			}
			h := newCacheHarness(t, obj, content, interceptor.Funcs{})
			h.controller.maxSize = resource.MustParse(tc.limit)
			h.start()
			for range 3 {
				h.controller.notify()
				select {
				case <-h.progress:
				case <-time.After(10 * time.Second):
					t.Fatal("accounting read did not finish")
				}
			}
			h.stop()
			for _, call := range h.broker.recorded() {
				assert.NotEqual(t, "stage", call.operation)
			}
			live := &snapshotv1alpha1.SnapshotNodeCache{}
			require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: "node-a"}, live))
			assert.Nil(t, cacheRow(live, "content-uid"), "invalid accounting must not become a SizeLimit refusal")
			if tc.size == "" {
				assert.Nil(t, live.Status.MaxSize, "invalid limit must not be published")
			} else {
				assert.Nil(t, live.Status.Used, "invalid Ready size must not enter accounting")
			}
		})
	}
}

func TestCacheInterruptedCauseIsPreserved(t *testing.T) {
	obj, content := cacheFixture(true)
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	h.broker.stage = func(context.Context, cacheFillRequest) (uint64, error) {
		return 0, fmt.Errorf("peer stopped: %w", errCacheInterrupted)
	}
	h.start()
	h.call("abort")
	row := h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool {
		r := cacheRow(o, "content-uid")
		return r != nil && r.LastFailureTime != nil
	}).Status.Snapshots[0]
	assert.Equal(t, errCacheInterrupted.Error(), row.Message)
}

func TestCacheSafeCausesAndEventFailure(t *testing.T) {
	for _, tc := range []struct {
		name  string
		cause error
		safe  string
	}{
		{"disk full", fmt.Errorf("backend URL credentials: %w", errCacheDiskFull), "not enough local disk space"},
		{"storage read", fmt.Errorf("backend URL credentials: %w", errCacheStorageRead), "snapshot storage read failed"},
		{"unavailable", errCacheUnavailable, "copy transfer unavailable"},
		{"timeout", context.DeadlineExceeded, context.DeadlineExceeded.Error()},
		{"unknown", errors.New("https://sensitive.invalid?token=private"), "copy transfer unavailable"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			obj, content := cacheFixture(true)
			h := newCacheHarness(t, obj, content, interceptor.Funcs{})
			h.broker.stage = func(context.Context, cacheFillRequest) (uint64, error) { return 0, tc.cause }
			h.start()
			h.call("abort")
			failed := h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool {
				r := cacheRow(o, "content-uid")
				return r != nil && r.LastFailureTime != nil
			})
			row := cacheRow(failed, "content-uid")
			assert.Equal(t, tc.safe, row.Message)
			assert.Equal(t, int32(1), row.Attempts)
			select {
			case event := <-h.events:
				assert.Equal(t, "CopyFailed", event.Reason)
				assert.Equal(t, "Warning", event.Type)
				assert.Contains(t, event.Message, "attempt 1")
				assert.Contains(t, event.Message, tc.safe)
				assert.Contains(t, event.Message, "work/snapshot")
				assert.Contains(t, event.Message, "content-uid")
				assert.NotContains(t, event.Message, "private")
				assert.Equal(t, "default", event.Namespace)
				assert.Empty(t, event.InvolvedObject.Namespace)
			case <-time.After(10 * time.Second):
				t.Fatal("CopyFailed event missing")
			}
			assert.Equal(t, []string{"clean", "stage", "abort"}, cacheOperations(h.broker))
		})
	}
}

func restartCacheHarness(t *testing.T, old *cacheHarness) *cacheHarness {
	t.Helper()
	old.stop()
	obj := &snapshotv1alpha1.SnapshotNodeCache{}
	require.NoError(t, old.client.Get(old.queryContext, client.ObjectKey{Name: "node-a"}, obj))
	h := newCacheHarness(t, obj, nil, interceptor.Funcs{})
	h.client = old.client
	h.controller.client = old.client
	h.controller.basePath = old.controller.basePath
	h.queryContext = old.queryContext
	h.progress = old.progress
	h.patches = old.patches
	h.clock.SetTime(old.clock.Now())
	return h
}

func TestCacheRetriesUseFailureTimesAtBothBoundaries(t *testing.T) {
	obj, content := cacheFixture(true)
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	h.broker.stage = func(context.Context, cacheFillRequest) (uint64, error) { return 0, errCacheDiskFull }
	h.start()
	for attempt := int32(1); attempt <= 3; attempt++ {
		h.call("stage")
		h.call("abort")
		failed := h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool {
			r := cacheRow(o, "content-uid")
			return r != nil && r.Attempts == attempt && r.LastFailureTime != nil
		})
		row := cacheRow(failed, "content-uid")
		if attempt == 3 {
			assert.Equal(t, snapshotv1alpha1.NodeCacheCopyRetriesExhausted, row.Reason)
			break
		}
		delay := time.Minute
		if attempt == 2 {
			delay = 5 * time.Minute
		}
		deadline := row.LastFailureTime.Add(delay)
		h.tick(deadline.Sub(h.clock.Now()) - time.Nanosecond)
		// Let the requested live read finish without advancing time again.
		select {
		case <-h.progress:
		case <-time.After(10 * time.Second):
			t.Fatal("boundary read did not complete")
		}
		h.tick(time.Nanosecond)
	}
	history := h.broker.recorded()
	var stages []fakeCacheCall
	for _, call := range history {
		if call.operation == "stage" {
			stages = append(stages, call)
		}
	}
	require.Len(t, stages, 3)
	assert.GreaterOrEqual(t, stages[1].at.Sub(stages[0].at), time.Minute)
	assert.GreaterOrEqual(t, stages[2].at.Sub(stages[1].at), 5*time.Minute)
	restarted := restartCacheHarness(t, h)
	restarted.start()
	restarted.call("clean")
	restarted.tick(24 * time.Hour)
	restarted.stop()
	assert.Equal(t, []string{"clean"}, cacheOperations(restarted.broker))
}

func TestCacheUnknownPublicationChecksEveryExpectedContainer(t *testing.T) {
	obj, content := cacheFixture(true)
	content.Spec.Source.PodRef.Containers = []string{"main", "second"}
	content.Status.Storage.Artifacts = append(content.Status.Storage.Artifacts, snapshotv1alpha1.PublishedContainerArtifact{ContainerName: "second", ArtifactHandle: "second-handle"})
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	h.broker.commit = func(context.Context, string) error {
		path, err := nsmount.ResolveArtifactPath(h.controller.basePath, "content-uid", "main")
		if err != nil {
			return err
		}
		if err = os.MkdirAll(path, 0o700); err != nil {
			return err
		}
		if err = types.WriteManifest(path, &types.CheckpointManifest{Artifact: types.ArtifactManifest{ContentUID: "content-uid", ContainerName: "main"}}); err != nil {
			return err
		}
		return errors.New("reply lost")
	}
	h.start()
	h.call("abort")
	failed := h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool {
		r := cacheRow(o, "content-uid")
		return r != nil && r.LastFailureTime != nil
	})
	row := cacheRow(failed, "content-uid")
	assert.Equal(t, snapshotv1alpha1.NodeCacheCopyPending, row.State)
	assert.Equal(t, int32(1), row.Attempts)
	assert.Nil(t, row.Size)
	assert.Equal(t, []string{"clean", "stage", "commit", "abort"}, cacheOperations(h.broker))
}

func TestCacheEventWriteFailureDoesNotReplayTransfer(t *testing.T) {
	obj, content := cacheFixture(true)
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	failedEvent := make(chan *corev1.Event, 1)
	h.controller.events.(*kubefake.Clientset).PrependReactor("create", "events", func(action clienttesting.Action) (bool, runtime.Object, error) {
		failedEvent <- action.(clienttesting.CreateAction).GetObject().(*corev1.Event).DeepCopy()
		return true, nil, errors.New("event API failed")
	})
	h.broker.stage = func(context.Context, cacheFillRequest) (uint64, error) { return 0, errCacheDiskFull }
	h.start()
	h.call("abort")
	select {
	case event := <-failedEvent:
		assert.Equal(t, "CopyFailed", event.Reason)
	case <-time.After(10 * time.Second):
		t.Fatal("event not attempted")
	}
	h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool {
		r := cacheRow(o, "content-uid")
		return r != nil && r.Attempts == 1
	})
	h.stop()
	assert.Equal(t, []string{"clean", "stage", "abort"}, cacheOperations(h.broker))
}

func TestCacheAggregateUsedStaysExactAboveSupportedSingleCopySize(t *testing.T) {
	obj, content := cacheFixture(true)
	size := resource.MustParse("9223372036854775807")
	obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{
		{ContentUID: "old-one", State: snapshotv1alpha1.NodeCacheCopyReady, Size: &size},
		{ContentUID: "old-two", State: snapshotv1alpha1.NodeCacheCopyReady, Size: &size},
	}
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	h.start()
	refused := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyFailed))
	row := cacheRow(refused, "content-uid")
	assert.Equal(t, snapshotv1alpha1.NodeCacheCopySizeLimit, row.Reason)
	assert.Zero(t, row.Attempts)
	expected := resource.MustParse("18446744073709551614")
	assert.Zero(t, refused.Status.Used.Cmp(expected))
	for _, call := range h.broker.recorded() {
		assert.NotEqual(t, "stage", call.operation)
	}
}
