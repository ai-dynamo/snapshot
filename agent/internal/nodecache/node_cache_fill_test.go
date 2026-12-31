// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ai-dynamo/snapshot/agent/internal/localcopy/testutil"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestNodeCacheRefusesManualCopy(t *testing.T) {
	obj, content := cacheFixture(true)
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	path := testutil.WriteNodeCacheCopy(t, h.broker.basePath, "content-uid", "content-uid", "main")
	h.start()
	h.call("clean")
	status := h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool {
		row := cacheRow(o, "content-uid")
		return row != nil && (row.State == snapshotv1alpha1.NodeCacheCopyReady || row.LastFailureTime != nil)
	})
	row := cacheRow(status, "content-uid")
	assert.Equal(t, snapshotv1alpha1.NodeCacheCopyPending, row.State)
	assert.Equal(t, errCacheCopyExists.Error(), row.Message)
	assert.True(t, status.Status.Used.IsZero())
	assert.Equal(t, []string{"clean", "stage", "abort"}, cacheOperations(h.broker))
	assert.FileExists(t, filepath.Join(path, "manifest.yaml"))
}

func TestNodeCacheWithdrawalAbortsWithoutCharging(t *testing.T) {
	obj, content := cacheFixture(true)
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	cancelled := make(chan struct{})
	h.broker.stage = func(ctx context.Context, _ FillRequest) (uint64, error) {
		<-ctx.Done()
		close(cancelled)
		return 0, ctx.Err()
	}
	h.start()
	h.call("stage")
	h.edit(withdrawCacheGrant)
	select {
	case <-cancelled:
	case <-time.After(10 * time.Second):
		t.Fatal("withdrawal did not cancel stage")
	}
	h.call("abort")
	status := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyPending))
	assert.Zero(t, cacheRow(status, "content-uid").Attempts)
}

func TestNodeCacheRejectsUnpublishedContent(t *testing.T) {
	for _, kind := range []string{"legacy", "wrong UID", "unready", "missing handle", "duplicate", "extra publication", "invalid binding", "duplicate containers", "empty containers", "invalid container", "multiple containers"} {
		t.Run(kind, func(t *testing.T) {
			obj, content := cacheFixture(true)
			switch kind {
			case "legacy":
				content.Spec.Storage = nil
			case "wrong UID":
				content.UID = "replacement"
			case "unready":
				content.Status.Conditions = nil
			case "missing handle":
				content.Status.Storage.Artifacts[0].ArtifactHandle = ""
			case "duplicate":
				content.Status.Storage.Artifacts = append(content.Status.Storage.Artifacts, content.Status.Storage.Artifacts[0])
			case "extra publication":
				content.Status.Storage.Artifacts = append(content.Status.Storage.Artifacts, snapshotv1alpha1.PublishedContainerArtifact{ContainerName: "extra", ArtifactHandle: "opaque-extra"})
			case "invalid binding":
				content.Spec.Storage.StoreID = "invalid"
			case "duplicate containers":
				content.Spec.Source.PodRef.Containers = []string{"main", "main"}
			case "empty containers":
				content.Spec.Source.PodRef.Containers = nil
			case "invalid container":
				content.Spec.Source.PodRef.Containers = []string{"../main"}
			case "multiple containers":
				content.Spec.Source.PodRef.Containers = append(content.Spec.Source.PodRef.Containers, "other")
				content.Status.Storage.Artifacts = append([]snapshotv1alpha1.PublishedContainerArtifact{{ContainerName: "other", ArtifactHandle: "second-opaque"}}, content.Status.Storage.Artifacts...)
			}
			h := newCacheHarness(t, obj, content, interceptor.Funcs{})
			// The attempt must fail even when Abort is unavailable.
			h.broker.abort = func(context.Context) error { return errors.New("broker unavailable") }
			h.start()
			if kind == "multiple containers" {
				request := h.call("stage")
				assert.Equal(t, []snapshotv1alpha1.PublishedContainerArtifact{content.Status.Storage.Artifacts[1], content.Status.Storage.Artifacts[0]}, request.request.Sources)
				h.call("commit")
				h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
				assert.Equal(t, []string{"clean", "stage", "commit"}, cacheOperations(h.broker))
				return
			}
			failed := h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool {
				r := cacheRow(o, "content-uid")
				return r != nil && r.Attempts == 1 && r.LastFailureTime != nil
			})
			assert.Equal(t, snapshotv1alpha1.NodeCacheCopyPending, cacheRow(failed, "content-uid").State)
			assert.Equal(t, []string{"clean"}, cacheOperations(h.broker))
		})
	}
}

func TestNodeCacheDeadlineCountsButWithdrawalDoesNot(t *testing.T) {
	obj, content := cacheFixture(true)
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	h.controller.attemptTimeout = time.Minute
	h.broker.stage = func(ctx context.Context, _ FillRequest) (uint64, error) { <-ctx.Done(); return 0, ctx.Err() }
	h.start()
	h.call("stage")
	h.tick(time.Minute)
	h.call("abort")
	failed := h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool {
		r := cacheRow(o, "content-uid")
		return r != nil && r.Attempts == 1
	})
	assert.Equal(t, context.DeadlineExceeded.Error(), cacheRow(failed, "content-uid").Message)
}

func TestNodeCacheAliasChangeDoesNotCancelFill(t *testing.T) {
	obj, content := cacheFixture(true)
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	release := make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })
	h.broker.stage = func(ctx context.Context, _ FillRequest) (uint64, error) {
		select {
		case <-release:
			return 10, nil
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	h.start()
	h.call("stage")
	h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) {
		o.Spec.Snapshots[0].Name = "another-alias"
		o.Spec.Snapshots[0].Policies = []string{"another-policy"}
	})
	once.Do(func() { close(release) })
	h.call("commit")
	ready := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
	assert.Equal(t, "another-alias", cacheRow(ready, "content-uid").Name)
}

func TestNodeCacheContactLossCancelsHangingRead(t *testing.T) {
	for _, timeout := range []time.Duration{5 * time.Minute, 2 * time.Hour} {
		t.Run(timeout.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { testContactLoss(t, timeout) })
		})
	}
}

func testContactLoss(t *testing.T, timeout time.Duration) {
	t.Helper()
	var blocked atomic.Bool
	readStarted := make(chan struct{}, 1)
	release := make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })
	obj, content := cacheFixture(true)
	h := newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if _, ok := obj.(*snapshotv1alpha1.SnapshotNodeCache); ok && blocked.Load() {
			select {
			case readStarted <- struct{}{}:
			default:
			}
			// Simulate a late successful response even after the read deadline.
			<-release
			return cl.Get(context.WithoutCancel(ctx), key, obj, opts...)
		}
		return cl.Get(ctx, key, obj, opts...)
	}})
	h.controller.attemptTimeout = timeout
	stageCancelled := make(chan error, 1)
	h.broker.stage = func(ctx context.Context, _ FillRequest) (uint64, error) {
		<-ctx.Done()
		stageCancelled <- context.Cause(ctx)
		return 0, ctx.Err()
	}
	h.start()
	h.call("stage")
	blocked.Store(true)
	h.controller.wakeController()
	select {
	case <-readStarted:
	case <-time.After(10 * time.Second):
		t.Fatal("live read not started")
	}
	// Let the fill worker arm its timer before advancing the injected clock.
	synctest.Wait()
	h.tick(4 * time.Minute)
	synctest.Wait()
	select {
	case <-stageCancelled:
		t.Fatal("cancelled before contact deadline")
	default:
	}
	h.tick(time.Minute)
	select {
	case cause := <-stageCancelled:
		assert.ErrorIs(t, cause, errCacheWithdrawn)
	case <-time.After(10 * time.Second):
		t.Fatal("hung read prevented cancellation")
	}
	blocked.Store(false)
	h.edit(withdrawCacheGrant)
	once.Do(func() { close(release) })
	h.call("abort")
	pending := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyPending))
	assert.Zero(t, cacheRow(pending, "content-uid").Attempts)
}

func TestNodeCacheCommitDoesNotDependOnAnotherAPIRead(t *testing.T) {
	obj, content := cacheFixture(true)
	var offline atomic.Bool
	var h *cacheHarness
	h = newCacheHarness(t, obj, content, interceptor.Funcs{
		Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if offline.Load() && ctx != h.queryContext {
				return errors.New("API unavailable")
			}
			return cl.Get(ctx, key, obj, opts...)
		},
	})
	h.broker.stage = func(context.Context, FillRequest) (uint64, error) {
		offline.Store(true)
		return 10, nil
	}
	h.broker.commit = func(context.Context, string) error {
		offline.Store(false)
		return nil
	}
	h.start()
	h.call("commit")
	h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
	assert.Equal(t, []string{"clean", "stage", "commit"}, cacheOperations(h.broker))
}

func TestNodeCacheFillHonorsEarlierCallerDeadlineWithoutRounding(t *testing.T) {
	obj, content := cacheFixture(true)
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	h.clock.SetTime(time.Now().Add(time.Hour))
	parent, cancel := context.WithDeadline(context.Background(), h.clock.Now().Add(500*time.Millisecond))
	defer cancel()
	h.parent = parent
	requests := make(chan FillRequest, 1)
	h.broker.stage = func(_ context.Context, request FillRequest) (uint64, error) { requests <- request; return 10, nil }
	h.start()
	select {
	case request := <-requests:
		assert.Equal(t, 500*time.Millisecond, request.Lifetime)
	case <-time.After(10 * time.Second):
		t.Fatal("Stage did not receive the caller's remaining lifetime")
	}
	h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
}

func TestNodeCacheActiveFill(t *testing.T) {
	for _, mode := range []string{"quiet", "watch withdrawal", "missed watch withdrawal"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				obj, content := cacheFixture(true)
				var gets, stages atomic.Int64
				var h *cacheHarness
				h = newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
					if _, ok := result.(*snapshotv1alpha1.SnapshotNodeCache); ok && ctx != h.queryContext {
						gets.Add(1)
					}
					return cl.Get(ctx, key, result, opts...)
				}})
				cancelled := make(chan struct{})
				h.broker.stage = func(ctx context.Context, _ FillRequest) (uint64, error) {
					stages.Add(1)
					<-ctx.Done()
					close(cancelled)
					return 0, ctx.Err()
				}
				h.start()
				h.call("stage")
				synctest.Wait()
				live := &snapshotv1alpha1.SnapshotNodeCache{}
				require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: obj.Name}, live))
				require.NotNil(t, live.Status.UpdatedAt)
				for len(h.patches) > 0 {
					<-h.patches
				}
				before := gets.Load()
				started := h.clock.Now()

				if mode == "quiet" {
					previous := live.Status.UpdatedAt
					for heartbeat := 1; heartbeat <= 15; heartbeat++ {
						for range 59 {
							h.clock.Step(time.Second)
							synctest.Wait()
						}
						require.Equal(t, before, gets.Load(), "quiet fill polled before heartbeat %d", heartbeat)
						h.clock.Step(time.Second)
						synctest.Wait()
						require.Equal(t, before+1, gets.Load(), "heartbeat must reuse its accepted GET")
						select {
						case patch := <-h.patches:
							require.NotNil(t, patch.Status.UpdatedAt)
							require.True(t, patch.Status.UpdatedAt.After(previous.Time))
							require.True(t, patch.Status.UpdatedAt.Time.Equal(h.clock.Now()))
							previous = patch.Status.UpdatedAt
						default:
							t.Fatal("active fill heartbeat patch missing")
						}
						require.Empty(t, h.patches, "unexpected extra heartbeat patch")
						require.EqualValues(t, 1, stages.Load())
						select {
						case <-cancelled:
							t.Fatal("healthy fill was cancelled")
						default:
						}
						before = gets.Load()
					}
					return
				}

				withdrawCacheGrant(live)
				require.NoError(t, h.client.Update(h.queryContext, live))
				if mode == "watch withdrawal" {
					// The informer and live client have separate stores in this fixture.
					updated, err := runtime.DefaultUnstructuredConverter.ToUnstructured(live)
					require.NoError(t, err)
					updated["apiVersion"] = snapshotv1alpha1.GroupVersion.String()
					updated["kind"] = "SnapshotNodeCache"
					_, err = h.dynamic.Resource(snapshotv1alpha1.GroupVersion.WithResource("snapshotnodecaches")).Update(t.Context(), &unstructured.Unstructured{Object: updated}, metav1.UpdateOptions{})
					require.NoError(t, err)
					synctest.Wait()
				} else {
					for range 59 {
						h.clock.Step(time.Second)
						synctest.Wait()
					}
					require.Equal(t, before, gets.Load(), "a missed watch must wait for the heartbeat")
					select {
					case <-cancelled:
						t.Fatal("withdrawal was observed without a read")
					default:
					}
					h.clock.Step(time.Second)
					synctest.Wait()
				}
				select {
				case <-cancelled:
				case <-time.After(5 * time.Second):
					t.Fatal("Stage did not observe withdrawal")
				}
				h.call("abort")
				synctest.Wait()
				expected := started
				if mode == "missed watch withdrawal" {
					expected = started.Add(time.Minute)
				}
				require.Equal(t, expected, h.clock.Now())
				require.EqualValues(t, 1, stages.Load())
				require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: obj.Name}, live))
				require.Equal(t, snapshotv1alpha1.NodeCacheCopyPending, cacheRow(live, "content-uid").State)
				require.Zero(t, cacheRow(live, "content-uid").Attempts, "withdrawing a source preserves a selected Pending row without charging")
			})
		})
	}
}

func TestNodeCacheStoreReadinessRetriesWithoutWatchEvent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(true)
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		h.broker.storeUnavailable = true
		h.start()
		h.call("clean")
		synctest.Wait()
		require.NotContains(t, cacheOperations(h.broker), "stage")
		h.broker.storeUnavailable = false
		h.clock.Step(time.Minute - time.Second)
		synctest.Wait()
		require.NotContains(t, cacheOperations(h.broker), "stage")
		h.clock.Step(time.Second)
		synctest.Wait()
		require.Equal(t, []string{"clean", "stage", "commit"}, cacheOperations(h.broker))
	})
}

func TestNodeCacheUnsyncedStoreDoesNotPollWithoutAnEligibleFill(t *testing.T) {
	for _, tc := range []struct {
		name  string
		state snapshotv1alpha1.NodeCacheCopyState
	}{
		{"no source", ""},
		{"ready", snapshotv1alpha1.NodeCacheCopyReady},
		{"failed", snapshotv1alpha1.NodeCacheCopyFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				obj, content := cacheFixture(tc.state != "")
				s := obj.Spec.Snapshots[0]
				switch tc.state {
				case snapshotv1alpha1.NodeCacheCopyReady:
					setRow(obj, readyRow(*cachePending(s, nil), s.ArtifactUID, 10))
				case snapshotv1alpha1.NodeCacheCopyFailed:
					row := cachePending(s, nil)
					row.Attempts = snapshotv1alpha1.NodeCacheMaxAttempts - 1
					setRow(obj, *failedRow(s, row, errCacheUnavailable, time.Now()))
				}
				h := newCacheHarness(t, obj, content, interceptor.Funcs{})
				h.broker.storeUnavailable = true
				h.start()
				h.call("clean")
				synctest.Wait()
				// The harness signals progress on every controller read.
				for len(h.progress) > 0 {
					<-h.progress
				}
				h.clock.Step(2 * time.Minute)
				synctest.Wait()
				require.Empty(t, h.progress, "store readiness cannot enable this fill")
			})
		})
	}
}
