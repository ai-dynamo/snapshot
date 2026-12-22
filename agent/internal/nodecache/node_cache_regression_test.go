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
	"time"

	"github.com/ai-dynamo/snapshot/agent/internal/nsmount"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
	"github.com/ai-dynamo/snapshot/agent/pkg/artifact"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/go-logr/logr/funcr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ktypes "k8s.io/apimachinery/pkg/types"
	kubefake "k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/log"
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
				writeManagedCopy(t, h.controller.basePath, "bad", "bad", "main")
				other := content.DeepCopy()
				other.Name = "bad"
				other.UID = "bad"
				other.ResourceVersion = ""
				require.NoError(t, h.client.Create(context.Background(), other))
			}
			staged := make(chan FillRequest, 1)
			h.broker.stage = func(_ context.Context, r FillRequest) (uint64, error) { staged <- r; return 10, nil }
			h.start()
			select {
			case request := <-staged:
				assert.Equal(t, "content-uid", request.ArtifactUID)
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
				staged := make(chan FillRequest, 1)
				h.broker.stage = func(_ context.Context, r FillRequest) (uint64, error) { staged <- r; return 10, nil }
				h.start()
				select {
				case request := <-staged:
					assert.Equal(t, uint64(1610612736-used), request.FreeBytes)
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
				if row != nil && row.State == snapshotv1alpha1.NodeCacheCopyFilling && !revoked.Swap(true) {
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
				row := cacheRow(o, "content-uid")
				return o.Spec.Snapshots[0].Source == nil && row != nil && row.State == snapshotv1alpha1.NodeCacheCopyPending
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
					if delayAt == "start patch" && row != nil && row.State == snapshotv1alpha1.NodeCacheCopyFilling && !delayed.Swap(true) {
						h.clock.Step(3 * time.Second)
					}
					return cl.SubResource(sub).Patch(ctx, result, patch, opts...)
				},
				Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
					if _, ok := result.(*snapshotv1alpha1.PodSnapshotContent); ok && delayAt == "content GET" {
						live := &snapshotv1alpha1.SnapshotNodeCache{}
						if err := cl.Get(ctx, client.ObjectKey{Name: "node-a"}, live); err != nil {
							return err
						}
						if row := cacheRow(live, "content-uid"); row != nil && row.State == snapshotv1alpha1.NodeCacheCopyFilling && !delayed.Swap(true) {
							h.clock.Step(3 * time.Second)
						}
					}
					return cl.Get(ctx, key, result, opts...)
				},
			})
			h.controller.attemptTimeout = 10 * time.Second
			requests := make(chan FillRequest, 1)
			h.broker.stage = func(_ context.Context, r FillRequest) (uint64, error) { requests <- r; return 10, nil }
			h.start()
			select {
			case request := <-requests:
				want := 10 * time.Second
				if delayAt == "content GET" {
					want = 7 * time.Second
				}
				assert.Equal(t, want, request.Lifetime)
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
	h.broker.delete = func(context.Context, string, string) error {
		if !allowDelete.Load() {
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
	h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) { o.Spec.Snapshots = nil })
	once.Do(func() { close(release) })
	ready := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
	assert.Positive(t, ready.Status.Used.Value())
	assert.Equal(t, int32(2), contentReads.Load())
	var operations []string
	for _, call := range h.broker.recorded() {
		if call.operation != "delete" {
			operations = append(operations, call.operation)
		}
	}
	assert.Equal(t, []string{"clean", "stage", "commit", "abort"}, operations)
	h.restoreMiss("the copy on this node is being removed")
	allowDelete.Store(true)
	h.retryCall("delete")
	h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool { return cacheRow(o, "content-uid") == nil })
	h.event("CopyRemoved")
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
	h.broker.stage = func(context.Context, FillRequest) (uint64, error) {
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
			h.broker.stage = func(context.Context, FillRequest) (uint64, error) { return 0, tc.cause }
			h.start()
			h.call("abort")
			failed := h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool {
				r := cacheRow(o, "content-uid")
				return r != nil && r.LastFailureTime != nil
			})
			row := cacheRow(failed, "content-uid")
			assert.Equal(t, tc.safe, row.Message)
			assert.Empty(t, row.ArtifactUID)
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
	h.broker.stage = func(context.Context, FillRequest) (uint64, error) { return 0, errCacheDiskFull }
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
		if err = markManagedCopy(path); err != nil {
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
	h.broker.stage = func(context.Context, FillRequest) (uint64, error) { return 0, errCacheDiskFull }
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

func TestCacheSlowInspectionsDoNotStarveGrantedUID(t *testing.T) {
	obj, content := cacheFixture(false)
	var bad []snapshotv1alpha1.NodeCacheSnapshot
	for _, uid := range []string{"slow-one", "slow-two"} {
		s := *obj.Spec.Snapshots[0].DeepCopy()
		s.ContentUID = uid
		s.ContentName = uid
		bad = append(bad, s)
	}
	obj.Spec.Snapshots = append(bad, obj.Spec.Snapshots...)
	firstRead := make(chan struct{})
	grantSet := make(chan struct{})
	var release sync.Once
	defer release.Do(func() { close(grantSet) })
	runaway := make(chan struct{}, 1)
	staged := make(chan FillRequest, 1)
	var allow atomic.Bool
	var count atomic.Int32
	var h *cacheHarness
	h = newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
		if _, ok := result.(*snapshotv1alpha1.PodSnapshotContent); ok && strings.HasPrefix(key.Name, "slow-") && !allow.Load() {
			n := count.Add(1)
			if n == 1 {
				close(firstRead)
				select {
				case <-grantSet:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			if n == 12 {
				runaway <- struct{}{}
			}
			h.clock.Step(5 * time.Second)
			return context.DeadlineExceeded
		}
		return cl.Get(ctx, key, result, opts...)
	}})
	for _, uid := range []string{"slow-one", "slow-two"} {
		other := content.DeepCopy()
		other.Name = uid
		other.UID = ktypes.UID(uid)
		other.ResourceVersion = ""
		require.NoError(t, h.client.Create(context.Background(), other))
		writeManagedCopy(t, h.controller.basePath, uid, uid, "main")
	}
	h.broker.stage = func(_ context.Context, r FillRequest) (uint64, error) {
		allow.Store(true)
		staged <- r
		return 10, nil
	}
	h.start()
	select {
	case <-firstRead:
	case <-time.After(10 * time.Second):
		t.Fatal("first optional inspection did not start")
	}
	h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) {
		o.Spec.Snapshots[2].Source = &snapshotv1alpha1.NodeCacheSource{From: snapshotv1alpha1.NodeCacheSourceFromStore}
	})
	release.Do(func() { close(grantSet) })
	select {
	case r := <-staged:
		assert.Equal(t, "content-uid", r.ArtifactUID)
	case <-runaway:
		t.Fatal("slow inspection retries starved the grant")
	case <-time.After(10 * time.Second):
		t.Fatal("grant did not reach Stage")
	}
	h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
	h.tick(5 * time.Second)
	h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool {
		for _, uid := range []string{"content-uid", "slow-one", "slow-two"} {
			r := cacheRow(o, uid)
			if r == nil || r.State != snapshotv1alpha1.NodeCacheCopyReady {
				return false
			}
		}
		return true
	})
	assert.Equal(t, []string{"clean", "stage", "commit"}, cacheOperations(h.broker))
}

// The invalid, source-free witness can obtain metadata only after the preceding
// inspection result has released the single disk slot and its status decision.
func addPublicationWitness(t *testing.T, h *cacheHarness) {
	t.Helper()
	_, content := cacheFixture(false)
	content.Name = "publication-witness"
	content.UID = "publication-witness"
	require.NoError(t, h.client.Create(context.Background(), content))
	writeManagedCopy(t, h.controller.basePath, "publication-witness", "", "main")
	h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) {
		o.Spec.Snapshots = append(o.Spec.Snapshots, snapshotv1alpha1.NodeCacheSnapshot{Namespace: "work", Name: "witness", ContentName: "publication-witness", ContentUID: "publication-witness", Policies: []string{"policy"}})
	})
}

func unreadableCachePublication(t *testing.T, kind string, deleteSource bool) (*cacheHarness, func()) {
	t.Helper()
	if os.Geteuid() == 0 {
		t.Skip("requires an unprivileged user to deny filesystem reads")
	}
	obj, content := cacheFixture(true)
	previous := cachePending(obj.Spec.Snapshots[0], nil)
	previous.Attempts = 1
	stamp := metav1.NewTime(time.Date(2026, 12, 15, 9, 0, 0, 0, time.UTC))
	previous.LastFailureTime = &stamp
	obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{*previous}
	content.Spec.Source.PodRef.Containers = []string{"main", "second"}
	content.Status.Storage.Artifacts = append(content.Status.Storage.Artifacts, snapshotv1alpha1.PublishedContainerArtifact{ContainerName: "second", ArtifactHandle: "second-handle"})
	witness := make(chan struct{}, 1)
	var reads atomic.Int32
	h := newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
		if _, ok := result.(*snapshotv1alpha1.PodSnapshotContent); ok {
			if key.Name == "publication-witness" {
				witness <- struct{}{}
			} else {
				reads.Add(1)
			}
		}
		return cl.Get(ctx, key, result, opts...)
	}})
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
	main := writeManagedCopy(t, h.controller.basePath, "content-uid", "content-uid", "main")
	second, err := nsmount.ResolveArtifactPath(h.controller.basePath, "content-uid", "second")
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(second, 0o700))
	require.NoError(t, types.WriteManifest(second, &types.CheckpointManifest{Artifact: types.ArtifactManifest{ContentUID: "content-uid", ContainerName: "second"}}))
	denied := filepath.Join(main, "manifest.yaml")
	mode := os.FileMode(0o600)
	if kind == "container" {
		denied = main
		mode = 0o700
	}
	if kind == "walk" {
		denied = filepath.Join(main, "payload")
		require.NoError(t, os.Mkdir(denied, 0o700))
		mode = 0o700
	}
	require.NoError(t, os.Chmod(denied, 0))
	var once sync.Once
	restore := func() { once.Do(func() { require.NoError(t, os.Chmod(denied, mode)) }) }
	t.Cleanup(restore)
	if deleteSource {
		require.NoError(t, h.client.Delete(context.Background(), content))
	}
	h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) { o.Spec.Snapshots = nil })
	select {
	case <-cancelled:
	case <-time.After(10 * time.Second):
		t.Fatal("withdrawal did not cancel Commit")
	}
	h.call("abort")
	addPublicationWitness(t, h)
	select {
	case <-witness:
	case <-time.After(10 * time.Second):
		t.Fatal("failed publication inspection did not settle")
	}
	unresolved := &snapshotv1alpha1.SnapshotNodeCache{}
	require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: "node-a"}, unresolved))
	require.True(t, cacheRowsEqual(before, cacheRow(unresolved, "content-uid")), "an unreadable publication lost its durable start")
	assert.True(t, previous.LastFailureTime.Equal(cacheRow(unresolved, "content-uid").LastFailureTime))
	assert.Equal(t, int32(1), cacheRow(unresolved, "content-uid").Attempts)
	assert.Equal(t, int32(2), reads.Load(), "one adoption read and one fill validation; recovery reuses both identities")
	assert.Equal(t, []string{"clean", "stage", "commit", "abort"}, cacheOperations(h.broker))
	return h, restore
}

func TestCacheUnreadablePublicationRetainsOwnership(t *testing.T) {
	for _, kind := range []string{"manifest", "container", "walk"} {
		for _, deleted := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/deleted-%t", kind, deleted), func(t *testing.T) {
				h, restore := unreadableCachePublication(t, kind, deleted)
				restore()
				h.tick(5 * time.Second)
				ready := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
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
		}
	}
}

func TestCacheLostFailurePatchReplyKeepsEvent(t *testing.T) {
	for _, nanos := range []int{0, 500000000} {
		for _, prior := range []int32{0, 2} {
			t.Run(fmt.Sprintf("nanos-%d/prior-%d", nanos, prior), func(t *testing.T) {
				obj, content := cacheFixture(true)
				if prior > 0 {
					row := cachePending(obj.Spec.Snapshots[0], nil)
					row.Attempts = prior
					stamp := metav1.NewTime(time.Date(2026, 12, 15, 9, 0, 0, 0, time.UTC))
					row.LastFailureTime = &stamp
					obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{*row}
				}
				applied := make(chan struct{})
				release := make(chan struct{})
				var once sync.Once
				defer once.Do(func() { close(release) })
				witness := make(chan struct{}, 1)
				var lost atomic.Bool
				h := newCacheHarness(t, obj, content, interceptor.Funcs{
					Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
						if _, ok := result.(*snapshotv1alpha1.PodSnapshotContent); ok && key.Name == "publication-witness" {
							witness <- struct{}{}
						}
						return cl.Get(ctx, key, result, opts...)
					},
					SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, result client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
						err := cl.SubResource(sub).Patch(ctx, result, patch, opts...)
						if err != nil {
							return err
						}
						row := cacheRow(result.(*snapshotv1alpha1.SnapshotNodeCache), "content-uid")
						if row != nil && row.LastFailureTime != nil && row.Attempts == prior+1 && !lost.Swap(true) {
							close(applied)
							select {
							case <-release:
								return context.DeadlineExceeded
							case <-ctx.Done():
								return ctx.Err()
							}
						}
						return nil
					},
				})
				h.clock.SetTime(time.Date(2026, 12, 15, 10, 0, 0, nanos, time.UTC))
				h.broker.stage = func(context.Context, FillRequest) (uint64, error) { return 0, errCacheDiskFull }
				h.start()
				select {
				case <-applied:
				case <-time.After(10 * time.Second):
					t.Fatal("failure patch was not applied")
				}
				addPublicationWitness(t, h)
				once.Do(func() { close(release) })
				select {
				case <-witness:
				case <-time.After(10 * time.Second):
					t.Fatal("failure readback did not settle")
				}
				current := &snapshotv1alpha1.SnapshotNodeCache{}
				require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: "node-a"}, current))
				row := cacheRow(current, "content-uid")
				require.NotNil(t, row)
				assert.Equal(t, prior+1, row.Attempts)
				assert.Zero(t, row.LastFailureTime.Nanosecond())
				require.NotNil(t, row.LastTransitionTime)
				assert.True(t, row.LastFailureTime.Equal(row.LastTransitionTime), "failure and transition were persisted as one decision")
				select {
				case event := <-h.events:
					assert.Equal(t, "CopyFailed", event.Reason)
					assert.Contains(t, event.Message, errCacheDiskFull.Error())
					assert.Contains(t, event.Message, fmt.Sprintf("attempt %d", prior+1))
				default:
					t.Fatal("accepted failure lost its CopyFailed event")
				}
				assert.Equal(t, []string{"clean", "stage", "abort"}, cacheOperations(h.broker))
				if prior == 2 {
					restarted := restartCacheHarness(t, h)
					restarted.start()
					restarted.call("clean")
					restarted.stop()
					assert.Equal(t, []string{"clean"}, cacheOperations(restarted.broker))
				}
			})
		}
	}
}

func addNamedInspectionWitness(t *testing.T, h *cacheHarness, name string) {
	t.Helper()
	_, content := cacheFixture(false)
	content.Name = name
	content.UID = ktypes.UID(name)
	require.NoError(t, h.client.Create(context.Background(), content))
	writeManagedCopy(t, h.controller.basePath, name, "", "main")
	h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) {
		o.Spec.Snapshots = append(o.Spec.Snapshots, snapshotv1alpha1.NodeCacheSnapshot{Namespace: "work", Name: name, ContentName: name, ContentUID: name, Policies: []string{"policy"}})
	})
}

func TestCacheGrantWaitsForItsOwnConclusiveInspection(t *testing.T) {
	obj, content := cacheFixture(true)
	var readable atomic.Bool
	var reads atomic.Int32
	first := make(chan struct{}, 1)
	witness := make(chan string, 8)
	h := newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
		if _, ok := result.(*snapshotv1alpha1.PodSnapshotContent); ok {
			if key.Name == "content" {
				reads.Add(1)
				if !readable.Load() {
					select {
					case first <- struct{}{}:
					default:
					}
					return context.DeadlineExceeded
				}
			}
			if strings.HasPrefix(key.Name, "own-witness-") {
				witness <- key.Name
			}
		}
		return cl.Get(ctx, key, result, opts...)
	}})
	writeManagedCopy(t, h.controller.basePath, "content-uid", "content-uid", "main")
	h.start()
	select {
	case <-first:
	case <-time.After(10 * time.Second):
		t.Fatal("grant inspection did not start")
	}
	addNamedInspectionWitness(t, h, "own-witness-one")
	select {
	case <-witness:
	case <-time.After(10 * time.Second):
		t.Fatal("inconclusive grant prevented unrelated first inspection")
	}
	assert.Equal(t, int32(1), reads.Load())
	assert.Equal(t, []string{"clean"}, cacheOperations(h.broker))
	h.tick(5*time.Second - time.Nanosecond)
	addNamedInspectionWitness(t, h, "own-witness-two")
	select {
	case <-witness:
	case <-time.After(10 * time.Second):
		t.Fatal("inspection before retry boundary did not finish")
	}
	assert.Equal(t, int32(1), reads.Load())
	readable.Store(true)
	h.tick(time.Nanosecond)
	h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
	assert.Equal(t, int32(2), reads.Load())
	assert.Equal(t, []string{"clean"}, cacheOperations(h.broker))
}

func TestCacheStaleGrantProbeRechecksPlacedCopy(t *testing.T) {
	obj, content := cacheFixture(false)
	witness := make(chan struct{}, 1)
	h := newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
		if _, ok := result.(*snapshotv1alpha1.PodSnapshotContent); ok && key.Name == "stale-witness" {
			witness <- struct{}{}
		}
		return cl.Get(ctx, key, result, opts...)
	}})
	addNamedInspectionWitness(t, h, "stale-witness")
	h.start()
	select {
	case <-witness:
	case <-time.After(10 * time.Second):
		t.Fatal("first negative probe did not settle")
	}
	writeManagedCopy(t, h.controller.basePath, "content-uid", "content-uid", "main")
	h.tick(time.Minute)
	h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) {
		o.Spec.Snapshots[0].Source = &snapshotv1alpha1.NodeCacheSource{From: snapshotv1alpha1.NodeCacheSourceFromStore}
	})
	h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
	assert.Equal(t, []string{"clean"}, cacheOperations(h.broker))
}

func TestCacheCommitAllowanceIncludesConcurrentAdoption(t *testing.T) {
	obj, content := cacheFixture(true)
	other := *obj.Spec.Snapshots[0].DeepCopy()
	other.ContentUID = "adopted"
	other.ContentName = "adopted"
	other.Source = nil
	obj.Spec.Snapshots = append(obj.Spec.Snapshots, other)
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	otherContent := content.DeepCopy()
	otherContent.Name = "adopted"
	otherContent.UID = "adopted"
	otherContent.ResourceVersion = ""
	require.NoError(t, h.client.Create(context.Background(), otherContent))
	writeManagedCopy(t, h.controller.basePath, "adopted", "adopted", "main")
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })
	h.broker.stage = func(ctx context.Context, r FillRequest) (uint64, error) {
		close(entered)
		select {
		case <-release:
			return r.FreeBytes, nil
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	h.start()
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("Stage did not start")
	}
	h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool {
		r := cacheRow(o, "adopted")
		return r != nil && r.State == snapshotv1alpha1.NodeCacheCopyReady
	})
	once.Do(func() { close(release) })
	refused := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyFailed))
	assert.Equal(t, snapshotv1alpha1.NodeCacheCopySizeLimit, cacheRow(refused, "content-uid").Reason)
	assert.Zero(t, cacheRow(refused, "content-uid").Attempts)
	assert.Equal(t, []string{"clean", "stage", "abort"}, cacheOperations(h.broker))
}

func TestCacheAbsentCopyDoesNotReadContent(t *testing.T) {
	for _, contentGone := range []bool{false, true} {
		t.Run(map[bool]string{false: "content-present", true: "content-gone"}[contentGone], func(t *testing.T) {
			obj, content := cacheFixture(true)
			row := cachePending(obj.Spec.Snapshots[0], nil)
			row.State = snapshotv1alpha1.NodeCacheCopyFilling
			row.ArtifactUID = "content-uid"
			row.Attempts = 2
			obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{*row}
			if contentGone {
				content = nil
			}
			var contentReads atomic.Int32
			h := newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
				if _, ok := result.(*snapshotv1alpha1.PodSnapshotContent); ok {
					contentReads.Add(1)
				}
				return cl.Get(ctx, key, result, opts...)
			}})
			// The parent exists, but the copy being inspected does not.
			writeManagedCopy(t, h.controller.basePath, "other-uid", "other-uid", "main")
			h.start()
			h.call("clean")
			// A conclusively absent interrupted copy spends its final attempt.
			// An API error instead leaves the probe waiting to retry.
			status := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyFailed))
			h.stop()
			assert.Zero(t, contentReads.Load())
			assert.Equal(t, snapshotv1alpha1.NodeCacheCopyRetriesExhausted, cacheRow(status, "content-uid").Reason)
			assert.Equal(t, []string{"clean"}, cacheOperations(h.broker))
		})
	}
}

func TestCacheInspectionDistinguishesVanishedRootFromMissingChild(t *testing.T) {
	obj, content := cacheFixture(true)
	var removed atomic.Bool
	var h *cacheHarness
	h = newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
		if _, ok := result.(*snapshotv1alpha1.PodSnapshotContent); ok && key.Name == "content" && !removed.Swap(true) {
			root, err := artifact.ResolveContentRoot(h.controller.basePath, "content-uid")
			if err != nil {
				return err
			}
			if err = os.RemoveAll(root); err != nil {
				return err
			}
		}
		return cl.Get(ctx, key, result, opts...)
	}})
	writeManagedCopy(t, h.controller.basePath, "content-uid", "content-uid", "main")
	h.start()
	h.call("stage")
	h.call("commit")
	h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
	assert.Equal(t, []string{"clean", "stage", "commit"}, cacheOperations(h.broker))
}

func denyCacheInspection(t *testing.T, h *cacheHarness, kind string) func() {
	t.Helper()
	if os.Geteuid() == 0 {
		t.Skip("requires an unprivileged user to deny filesystem reads")
	}
	path := writeManagedCopy(t, h.controller.basePath, "content-uid", "content-uid", "main")
	manifest := filepath.Join(path, "manifest.yaml")
	denied := manifest
	if kind == "container" {
		denied = path
	}
	if kind == "ancestor" {
		root, err := artifact.ResolveContentRoot(h.controller.basePath, "content-uid")
		require.NoError(t, err)
		denied = filepath.Dir(root)
	}
	info, err := os.Stat(denied)
	require.NoError(t, err)
	mode := info.Mode().Perm()
	require.NoError(t, os.Chmod(denied, 0))
	var once sync.Once
	restore := func() { once.Do(func() { require.NoError(t, os.Chmod(denied, mode)) }) }
	t.Cleanup(restore)
	_, err = os.ReadFile(manifest)
	require.ErrorIs(t, err, os.ErrPermission, "the fixture must deny an actual filesystem read")
	return restore
}

func cachePermissionHarness(t *testing.T, obj *snapshotv1alpha1.SnapshotNodeCache, content *snapshotv1alpha1.PodSnapshotContent) (*cacheHarness, <-chan string) {
	t.Helper()
	witness := make(chan string, 16)
	h := newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
		if _, ok := result.(*snapshotv1alpha1.PodSnapshotContent); ok && strings.HasPrefix(key.Name, "permission-witness-") {
			witness <- key.Name
		}
		return cl.Get(ctx, key, result, opts...)
	}})
	return h, witness
}

func waitCachePermissionInspection(t *testing.T, h *cacheHarness, witness <-chan string, name string) {
	t.Helper()
	// This follow-up can enter only after the preceding inspection released the
	// shared slot and the owner settled any resulting status transition.
	name = "permission-witness-" + name
	addNamedInspectionWitness(t, h, name)
	deadline := time.NewTimer(10 * time.Second)
	defer deadline.Stop()
	for {
		select {
		case got := <-witness:
			if got == name {
				return
			}
		case <-deadline.C:
			t.Fatal("follow-up inspection did not start")
		}
	}
}

func cachePermissionFailure(t *testing.T, h *cacheHarness, attempt int32) *snapshotv1alpha1.NodeCacheSnapshotStatus {
	t.Helper()
	failed := h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool {
		r := cacheRow(o, "content-uid")
		return r != nil && r.Attempts == attempt && r.LastFailureTime != nil
	})
	row := cacheRow(failed, "content-uid")
	assert.Nil(t, row.Size)
	require.NotNil(t, failed.Status.Used)
	assert.True(t, failed.Status.Used.IsZero())
	assert.Equal(t, errCacheInvalidCopy.Error(), row.Message)
	if attempt < snapshotv1alpha1.NodeCacheMaxAttempts {
		assert.Equal(t, snapshotv1alpha1.NodeCacheCopyPending, row.State)
	} else {
		assert.Equal(t, snapshotv1alpha1.NodeCacheCopyFailed, row.State)
		assert.Equal(t, snapshotv1alpha1.NodeCacheCopyRetriesExhausted, row.Reason)
	}
	select {
	case event := <-h.events:
		assert.Equal(t, "CopyFailed", event.Reason)
		assert.Equal(t, "Warning", event.Type)
		assert.Contains(t, event.Message, fmt.Sprintf("attempt %d", attempt))
		assert.Contains(t, event.Message, errCacheInvalidCopy.Error())
		assert.NotContains(t, event.Message, h.controller.basePath)
	case <-time.After(10 * time.Second):
		t.Fatal("persisted failure did not emit CopyFailed")
	}
	return row.DeepCopy()
}

func TestCachePermissionDenialExhaustsAuthorizedRetries(t *testing.T) {
	for _, kind := range []string{"manifest", "container"} {
		t.Run(kind, func(t *testing.T) {
			obj, content := cacheFixture(true)
			h, witness := cachePermissionHarness(t, obj, content)
			restore := denyCacheInspection(t, h, kind)
			h.start()
			expected := []string{"clean"}
			for attempt := int32(1); attempt <= 3; attempt++ {
				row := cachePermissionFailure(t, h, attempt)
				assert.Equal(t, expected, cacheOperations(h.broker))
				if attempt == 3 {
					break
				}
				delay := time.Minute
				if attempt == 2 {
					delay = 5 * time.Minute
				}
				deadline := row.LastFailureTime.Add(delay)
				h.tick(deadline.Sub(h.clock.Now()) - time.Nanosecond)
				waitCachePermissionInspection(t, h, witness, fmt.Sprintf("before-%d", attempt+1))
				stored := &snapshotv1alpha1.SnapshotNodeCache{}
				require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: "node-a"}, stored))
				assert.True(t, cacheRowsEqual(row, cacheRow(stored, "content-uid")))
				assert.Equal(t, expected, cacheOperations(h.broker))
				assert.Empty(t, h.events)
				h.tick(time.Nanosecond)
			}
			restarted := restartCacheHarness(t, h)
			restarted.start()
			restarted.call("clean")
			restarted.tick(24 * time.Hour)
			waitCachePermissionInspection(t, restarted, witness, "exhausted")
			restarted.stop()
			assert.Equal(t, []string{"clean"}, cacheOperations(restarted.broker))
			assert.Empty(t, restarted.events)
			assert.Empty(t, h.events)
			restore()
			path, err := nsmount.ResolveArtifactPath(h.controller.basePath, "content-uid", "main")
			require.NoError(t, err)
			manifest, err := types.ReadManifest(path)
			require.NoError(t, err)
			assert.Equal(t, "content-uid", manifest.Artifact.ContentUID)
		})
	}
}

func TestCachePermissionRecoveryRechecksDueAttempt(t *testing.T) {
	for _, restart := range []bool{false, true} {
		t.Run(fmt.Sprintf("restart-%t", restart), func(t *testing.T) {
			obj, content := cacheFixture(true)
			h, witness := cachePermissionHarness(t, obj, content)
			restore := denyCacheInspection(t, h, "manifest")
			h.start()
			row := cachePermissionFailure(t, h, 1)
			active := h
			if restart {
				active = restartCacheHarness(t, h)
				active.start()
				active.call("clean")
			}
			deadline := row.LastFailureTime.Add(time.Minute)
			active.tick(deadline.Sub(active.clock.Now()) - time.Nanosecond)
			waitCachePermissionInspection(t, active, witness, "backoff")
			stored := &snapshotv1alpha1.SnapshotNodeCache{}
			require.NoError(t, active.client.Get(active.queryContext, client.ObjectKey{Name: "node-a"}, stored))
			assert.True(t, cacheRowsEqual(row, cacheRow(stored, "content-uid")))
			restore()
			active.tick(time.Nanosecond)
			ready := active.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
			assert.Positive(t, ready.Status.Used.Value())
			assert.Zero(t, cacheRow(ready, "content-uid").Attempts)
			assert.Nil(t, cacheRow(ready, "content-uid").LastFailureTime)
			active.stop()
			assert.Equal(t, []string{"clean"}, cacheOperations(h.broker))
			if restart {
				assert.Equal(t, []string{"clean"}, cacheOperations(active.broker))
			}
			assert.Empty(t, active.events)
		})
	}
}

func TestCachePermissionDenialRetainsUnfundedAndInterruptedCopies(t *testing.T) {
	for _, mode := range []string{"unfunded", "grant-after-optional-denial", "interrupted"} {
		t.Run(mode, func(t *testing.T) {
			obj, content := cacheFixture(mode == "interrupted")
			if mode == "interrupted" {
				row := cachePending(obj.Spec.Snapshots[0], nil)
				row.State = snapshotv1alpha1.NodeCacheCopyFilling
				row.ArtifactUID = "content-uid"
				row.Attempts = 2
				obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{*row}
			}
			h, witness := cachePermissionHarness(t, obj, content)
			restore := denyCacheInspection(t, h, "container")
			h.start()
			waitCachePermissionInspection(t, h, witness, "retained")
			stored := &snapshotv1alpha1.SnapshotNodeCache{}
			require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: "node-a"}, stored))
			assert.Equal(t, obj.Status.Snapshots, stored.Status.Snapshots)
			assert.Equal(t, []string{"clean"}, cacheOperations(h.broker))
			assert.Empty(t, h.events)
			restore()
			if mode == "grant-after-optional-denial" {
				h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) {
					o.Spec.Snapshots[0].Source = &snapshotv1alpha1.NodeCacheSource{From: snapshotv1alpha1.NodeCacheSourceFromStore}
				})
			} else {
				h.tick(5 * time.Second)
			}
			ready := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
			assert.Zero(t, cacheRow(ready, "content-uid").Attempts)
			assert.Nil(t, cacheRow(ready, "content-uid").LastFailureTime)
			h.stop()
			assert.Equal(t, []string{"clean"}, cacheOperations(h.broker))
			assert.Empty(t, h.events)
		})
	}
}

func TestCachePermissionDenialAtContentAncestorSettlesAttempt(t *testing.T) {
	obj, content := cacheFixture(true)
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	restore := denyCacheInspection(t, h, "ancestor")
	h.start()
	row := cachePermissionFailure(t, h, 1)
	restore()
	h.tick(row.LastFailureTime.Add(time.Minute).Sub(h.clock.Now()))
	h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
	h.stop()
	assert.Equal(t, []string{"clean"}, cacheOperations(h.broker))
}

func TestCacheAPIPermissionDenialDoesNotSpendAttempt(t *testing.T) {
	obj, content := cacheFixture(true)
	witness := make(chan string, 8)
	var readable atomic.Bool
	h := newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
		if _, ok := result.(*snapshotv1alpha1.PodSnapshotContent); ok {
			if key.Name == "content" && !readable.Load() {
				return fmt.Errorf("API access denied: %w", os.ErrPermission)
			}
			if strings.HasPrefix(key.Name, "permission-witness-") {
				witness <- key.Name
			}
		}
		return cl.Get(ctx, key, result, opts...)
	}})
	writeManagedCopy(t, h.controller.basePath, "content-uid", "content-uid", "main")
	h.start()
	waitCachePermissionInspection(t, h, witness, "api-denied")
	stored := &snapshotv1alpha1.SnapshotNodeCache{}
	require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: "node-a"}, stored))
	assert.Nil(t, cacheRow(stored, "content-uid"))
	assert.Equal(t, []string{"clean"}, cacheOperations(h.broker))
	assert.Empty(t, h.events)
	readable.Store(true)
	h.tick(5 * time.Second)
	h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
	h.stop()
	assert.Equal(t, []string{"clean"}, cacheOperations(h.broker))
	assert.Empty(t, h.events)
}

func TestCachePermissionFailurePreservesWithdrawalFromFillRequest(t *testing.T) {
	obj, content := cacheFixture(true)
	var reads atomic.Int32
	withdrawn := make(chan error, 1)
	witness := make(chan string, 8)
	h := newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
		if _, ok := result.(*snapshotv1alpha1.PodSnapshotContent); ok {
			if strings.HasPrefix(key.Name, "permission-witness-") {
				witness <- key.Name
			}
			if key.Name == "content" && reads.Add(1) == 2 {
				live := &snapshotv1alpha1.SnapshotNodeCache{}
				err := cl.Get(ctx, client.ObjectKey{Name: "node-a"}, live)
				if err == nil {
					live.Spec.Snapshots[0].Source = nil
					err = cl.Update(ctx, live)
				}
				withdrawn <- err
				return context.DeadlineExceeded
			}
		}
		return cl.Get(ctx, key, result, opts...)
	}})
	denyCacheInspection(t, h, "manifest")
	h.start()
	select {
	case err := <-withdrawn:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("invalid attempt did not recheck its content")
	}
	waitCachePermissionInspection(t, h, witness, "withdrawn")
	h.stop()
	stored := &snapshotv1alpha1.SnapshotNodeCache{}
	require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: "node-a"}, stored))
	require.NotNil(t, cacheRow(stored, "content-uid"))
	assert.Equal(t, snapshotv1alpha1.NodeCacheCopyPending, cacheRow(stored, "content-uid").State)
	assert.Zero(t, cacheRow(stored, "content-uid").Attempts)
	assert.Nil(t, stored.Spec.Snapshots[0].Source)
	assert.Equal(t, []string{"clean"}, cacheOperations(h.broker))
	assert.Empty(t, h.events)
}

func TestCacheGrantValidationRejectsAmbiguousSources(t *testing.T) {
	for _, mode := range []string{"multiple", "unsupported"} {
		t.Run(mode, func(t *testing.T) {
			obj, content := cacheFixture(true)
			if mode == "multiple" {
				second := *obj.Spec.Snapshots[0].DeepCopy()
				second.ContentUID = "second"
				second.ContentName = "second"
				obj.Spec.Snapshots = append(obj.Spec.Snapshots, second)
			} else {
				obj.Spec.Snapshots[0].Source.From = "Unsupported"
			}
			h, witness := cachePermissionHarness(t, obj, content)
			h.start()
			waitCachePermissionInspection(t, h, witness, "grant-invalid")
			h.stop()
			assert.Equal(t, []string{"clean"}, cacheOperations(h.broker))
			assert.Empty(t, h.events)
		})
	}
}

func TestCacheGrantContentIdentityChangeCancelsFill(t *testing.T) {
	for _, field := range []string{"uid", "name"} {
		t.Run(field, func(t *testing.T) {
			obj, content := cacheFixture(true)
			h, witness := cachePermissionHarness(t, obj, content)
			entered := make(chan struct{})
			cancelled := make(chan struct{})
			released := make(chan struct{})
			var once sync.Once
			release := func() { once.Do(func() { close(released) }) }
			defer release()
			h.broker.stage = func(ctx context.Context, _ FillRequest) (uint64, error) {
				close(entered)
				<-ctx.Done()
				close(cancelled)
				<-released
				return 0, ctx.Err()
			}
			h.start()
			select {
			case <-entered:
			case <-time.After(10 * time.Second):
				t.Fatal("Stage did not start")
			}
			h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) {
				if field == "uid" {
					o.Spec.Snapshots[0].ContentUID = "changed"
				} else {
					o.Spec.Snapshots[0].ContentName = "changed"
				}
			})
			select {
			case <-cancelled:
			case <-time.After(10 * time.Second):
				release()
				t.Fatal("changed grant identity did not cancel the original fill")
			}
			h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) { o.Spec.Snapshots[0].Source = nil })
			release()
			h.call("abort")
			waitCachePermissionInspection(t, h, witness, "grant-identity")
			h.stop()
			assert.Equal(t, []string{"clean", "stage", "abort"}, cacheOperations(h.broker))
			assert.Empty(t, h.events)
		})
	}
}

func TestCacheTransientAttemptReadsKeepRetryHistory(t *testing.T) {
	obj, content := cacheFixture(true)
	contentWaiting := make(chan struct{})
	backgroundHeld := make(chan struct{})
	releaseBackground := make(chan struct{})
	grantFailed := make(chan struct{})
	var waiting, armed, failed atomic.Bool
	var held sync.Once
	h := newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
		switch result.(type) {
		case *snapshotv1alpha1.PodSnapshotContent:
			live := &snapshotv1alpha1.SnapshotNodeCache{}
			if err := cl.Get(ctx, client.ObjectKey{Name: "node-a"}, live); err != nil {
				return err
			}
			row := cacheRow(live, "content-uid")
			if row != nil && row.State == snapshotv1alpha1.NodeCacheCopyFilling && !failed.Swap(true) {
				waiting.Store(true)
				close(contentWaiting)
				select {
				case <-backgroundHeld:
				case <-ctx.Done():
					return ctx.Err()
				}
				armed.Store(true)
				return errors.New("temporary content read failure")
			}
		case *snapshotv1alpha1.SnapshotNodeCache:
			if armed.CompareAndSwap(true, false) {
				waiting.Store(false)
				close(grantFailed)
				return errors.New("temporary grant read failure")
			}
			if waiting.Load() {
				block := false
				held.Do(func() { block = true; close(backgroundHeld) })
				if block {
					select {
					case <-releaseBackground:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
			}
		}
		return cl.Get(ctx, key, result, opts...)
	}})
	h.start()
	var release sync.Once
	defer release.Do(func() { close(releaseBackground) })
	select {
	case <-contentWaiting:
	case <-time.After(5 * time.Second):
		t.Fatal("fill did not read content after its durable start")
	}
	h.controller.notify()
	select {
	case <-grantFailed:
	case <-time.After(5 * time.Second):
		t.Fatal("fill did not check its grant after the content read failure")
	}
	release.Do(func() { close(releaseBackground) })
	// Both failed reads belong to the same durable attempt.
	settled := h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool {
		row := cacheRow(o, "content-uid")
		return row != nil && (row.LastFailureTime != nil || row.State == snapshotv1alpha1.NodeCacheCopyReady)
	})
	row := cacheRow(settled, "content-uid")
	require.Equal(t, snapshotv1alpha1.NodeCacheCopyPending, row.State)
	require.EqualValues(t, 1, row.Attempts)
	require.NotNil(t, row.LastFailureTime)
	require.Equal(t, errCacheUnavailable.Error(), row.Message)
	require.NotContains(t, cacheOperations(h.broker), "stage")
	h.tick(time.Minute - time.Nanosecond)
	require.NotContains(t, cacheOperations(h.broker), "stage")
	h.tick(time.Nanosecond)
	h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
}

func TestCacheRetiresOnlyObsoleteFailureKeys(t *testing.T) {
	obj, _ := cacheFixture(false)
	c := &Controller{object: obj, identity: obj.UID}
	logged := 0
	ctx := log.IntoContext(context.Background(), funcr.New(func(_, _ string) { logged++ }, funcr.Options{}))
	failure := errors.New("safe temporary failure")
	c.logFailure(ctx, "read", failure)
	for i := range 100 {
		uid := fmt.Sprintf("uid-%d", i)
		c.object.Spec.Snapshots[0].ContentUID = uid
		c.logFailure(ctx, "probe/"+uid, failure)
		c.logFailure(ctx, "probe/"+uid, failure)
		c.retireFailures(false)
		require.Equal(t, i+2, logged)
		require.Len(t, c.lastLogged, 2)
		require.Contains(t, c.lastLogged, "probe/"+uid)
	}
	c.object.Spec.Snapshots = nil
	c.retireFailures(false)
	require.Equal(t, map[string]string{"read": failure.Error()}, c.lastLogged)
	c.logFailure(ctx, "patch/content-uid", failure)
	c.resetObject(nil)
	require.Equal(t, map[string]string{"read": failure.Error()}, c.lastLogged)
	before := logged
	c.logFailure(ctx, "patch/content-uid", failure)
	require.Equal(t, before+1, logged)
	require.Contains(t, c.lastLogged, "patch/content-uid")
}
