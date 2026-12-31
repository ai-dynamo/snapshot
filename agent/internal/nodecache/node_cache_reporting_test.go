// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/go-logr/logr/funcr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	kubefake "k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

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

func TestCacheLostFailurePatchReplyKeepsEvent(t *testing.T) {
	for _, nanos := range []int{0, 500000000} {
		for _, prior := range []int32{0, 2} {
			t.Run(fmt.Sprintf("nanos-%d/prior-%d", nanos, prior), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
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

					var lost atomic.Bool
					h := newCacheHarness(t, obj, content, interceptor.Funcs{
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
					once.Do(func() { close(release) })
					synctest.Wait()
					h.tick(cacheRetryInterval)
					synctest.Wait()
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
					case <-time.After(5 * time.Second):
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
			})
		}
	}
}

func TestNodeCacheSafeFailuresFitMessageBudget(t *testing.T) {
	for _, cause := range []error{errCacheSizeLimit, errCacheCopyExists, errCacheWithdrawn, errCacheLegacy, errCacheInvalidCopy, errCacheDiskFull, errCacheStorageRead, errCacheInterrupted, errCacheAccounting, context.DeadlineExceeded, errCacheUnavailable} {
		encoded, err := json.Marshal(cacheSafeFailure(cause).Error())
		require.NoError(t, err)
		assert.LessOrEqual(t, len(encoded)-2, snapshotv1alpha1.NodeCacheMaxMessageLength)
	}
}

func TestCacheEventUsesStatusIdentity(t *testing.T) {
	obj, content := cacheFixture(true)
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	h.start()
	h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
	select {
	case event := <-h.events:
		assert.Equal(t, "CopyReady", event.Reason)
		assert.Equal(t, "Normal", event.Type)
		assert.Equal(t, "default", event.Namespace)
		assert.Equal(t, corev1.ObjectReference{APIVersion: "nvidia.com/v1alpha1", Kind: "SnapshotNodeCache", Name: obj.Name, UID: obj.UID}, event.InvolvedObject)
		assert.Equal(t, metav1.NewTime(h.clock.Now()), event.FirstTimestamp)
		assert.Equal(t, metav1.NewTime(h.clock.Now()), event.LastTimestamp)
		assert.Equal(t, metav1.NewMicroTime(h.clock.Now()), event.EventTime)
		assert.Equal(t, "snapshot", event.ReportingController)
		assert.Equal(t, "node-a", event.ReportingInstance)
	case <-time.After(10 * time.Second):
		t.Fatal("confirmed Ready event did not arrive")
	}
}

func TestNodeCacheFailedFillLogsSafeReason(t *testing.T) {
	obj, content := cacheFixture(true)
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	var mu sync.Mutex
	var output strings.Builder
	logger := funcr.New(func(prefix, args string) { mu.Lock(); defer mu.Unlock(); output.WriteString(prefix + args) }, funcr.Options{})
	h.parent = log.IntoContext(context.Background(), logger)
	h.broker.stage = func(context.Context, FillRequest) (uint64, error) {
		return 0, errors.New("https://secret.invalid?credential=do-not-publish")
	}
	h.start()
	h.status(func(obj *snapshotv1alpha1.SnapshotNodeCache) bool {
		row := cacheRow(obj, "content-uid")
		return row != nil && row.Attempts == 1
	})
	mu.Lock()
	text := output.String()
	mu.Unlock()
	assert.Contains(t, text, "Node cache fill ended")
	assert.Contains(t, text, `"error"=`)
	assert.Contains(t, text, errCacheUnavailable.Error())
	assert.NotContains(t, text, "secret.invalid")
	assert.NotContains(t, text, "do-not-publish")
}

func TestNodeCacheDeleteLogsSafeReason(t *testing.T) {
	obj, content := cacheReadyFixture()
	obj.Spec.Snapshots = nil
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	var mu sync.Mutex
	var output strings.Builder
	failed := make(chan struct{}, 1)
	logger := funcr.New(func(prefix, args string) {
		mu.Lock()
		output.WriteString(prefix + args)
		mu.Unlock()
		if strings.Contains(args, "delete/content-uid") {
			select {
			case failed <- struct{}{}:
			default:
			}
		}
	}, funcr.Options{})
	h.parent = log.IntoContext(context.Background(), logger)
	h.broker.delete = func(context.Context, string) error {
		return errors.New("https://secret.invalid?credential=do-not-publish")
	}
	h.start()
	select {
	case <-failed:
	case <-time.After(10 * time.Second):
		t.Fatal("delete failure was not logged")
	}
	h.stop()
	mu.Lock()
	text := output.String()
	mu.Unlock()
	assert.Contains(t, text, "Node cache operation failed")
	assert.Contains(t, text, errCacheUnavailable.Error())
	assert.NotContains(t, text, "secret.invalid")
	assert.NotContains(t, text, "do-not-publish")
}

func TestNodeCacheStoppedFillLogsAtInfo(t *testing.T) {
	for _, shutdown := range []bool{false, true} {
		t.Run(fmt.Sprintf("shutdown-%t", shutdown), func(t *testing.T) {
			obj, content := cacheFixture(true)
			h := newCacheHarness(t, obj, content, interceptor.Funcs{})
			ended := make(chan string, 1)
			logger := funcr.New(func(_, args string) {
				if strings.Contains(args, "Node cache fill ended") {
					ended <- args
				}
			}, funcr.Options{})
			h.parent = log.IntoContext(context.Background(), logger)
			h.broker.stage = func(ctx context.Context, _ FillRequest) (uint64, error) { <-ctx.Done(); return 0, ctx.Err() }
			h.start()
			h.call("stage")
			if shutdown {
				h.stop()
			} else {
				h.edit(withdrawCacheGrant)
			}
			select {
			case entry := <-ended:
				// funcr's Error method adds an "error" key; Info adds a "level" key.
				assert.NotContains(t, entry, `"error"=`)
				assert.Contains(t, entry, `"level"=0`)
				assert.Contains(t, entry, `"contentUID"="content-uid"`)
			case <-time.After(10 * time.Second):
				t.Fatal("fill completion was not logged")
			}
		})
	}
}

func TestNodeCacheInspectionLogsPermissionError(t *testing.T) {
	obj, content := cacheFixture(true)
	obj.Spec.Source = nil
	row := cachePending(obj.Spec.Snapshots[0], nil)
	row.State, row.ArtifactUID = snapshotv1alpha1.NodeCacheCopyFilling, obj.Spec.Snapshots[0].ArtifactUID
	obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{*row}
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	entries := make(chan string, 1)
	logger := funcr.New(func(_, args string) {
		if strings.Contains(args, "probe/content-uid") {
			select {
			case entries <- args:
			default:
			}
		}
	}, funcr.Options{})
	h.parent = log.IntoContext(context.Background(), logger)
	denyCacheInspection(t, h, "ancestor")
	h.start()
	h.call("clean")
	select {
	case entry := <-entries:
		assert.Contains(t, entry, "permission denied")
	case <-time.After(10 * time.Second):
		t.Fatal("inspection failure was not logged")
	}
}

func TestCacheSlowEventDoesNotHoldHeartbeat(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(true)
		pending := cachePending(obj.Spec.Snapshots[0], nil)
		pending.Attempts = 1
		obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{*pending}
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		h.broker.stage = func(context.Context, FillRequest) (uint64, error) { return 0, errCacheDiskFull }
		// A filled sink blocks the fake Event API until this test drains it.
		for range cap(h.events) {
			h.events <- &corev1.Event{}
		}
		h.start()
		h.call("abort")
		synctest.Wait()
		// A fresh grant can run while the prior failure event is blocked.
		release := make(chan struct{})
		h.broker.stage = func(ctx context.Context, _ FillRequest) (uint64, error) {
			select {
			case <-release:
				return 1, nil
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		}
		h.grant(0)
		h.call("stage")
		synctest.Wait()
		before := readNodeCache(t, h).Status.UpdatedAt
		h.clock.Step(time.Minute)
		synctest.Wait()
		after := readNodeCache(t, h).Status.UpdatedAt
		close(release)
		for len(h.events) > 0 {
			<-h.events
		}
		synctest.Wait()
		require.True(t, after.After(before.Time))
	})
}

func TestNodeCacheLogsEachFailedInspection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(true)
		obj.Spec.Source = nil
		row := cachePending(obj.Spec.Snapshots[0], nil)
		row.State, row.ArtifactUID = snapshotv1alpha1.NodeCacheCopyFilling, obj.Spec.Snapshots[0].ArtifactUID
		obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{*row}
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		var entries []string
		logger := funcr.New(func(_, line string) {
			if strings.Contains(line, "probe/content-uid") {
				entries = append(entries, line)
			}
		}, funcr.Options{})
		h.parent = log.IntoContext(context.Background(), logger)
		failure := errInspectionDenied
		h.broker.inspect = func(context.Context, string) (CopyStatus, error) {
			return CopyStatus{State: CopyAbsent}, failure
		}
		h.broker.storeUnavailable = true
		h.start()
		h.call("clean")
		synctest.Wait()
		for _, err := range []error{errInspectionDenied, errCacheUnavailable, nil} {
			failure = err
			h.tick(time.Minute)
			synctest.Wait()
		}
		require.Len(t, h.broker.inspected(), 4)
		require.Len(t, entries, 3)
		require.Contains(t, entries[0], errInspectionDenied.Error())
		require.Contains(t, entries[1], errInspectionDenied.Error())
		require.Contains(t, entries[2], errCacheUnavailable.Error())
	})
}
