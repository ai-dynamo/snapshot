// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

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

func TestCacheConsumedGrantSurvivesRestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(true)
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		h.broker.stage = func(context.Context, FillRequest) (uint64, error) { return 0, errCacheDiskFull }
		h.start()
		h.call("abort")
		synctest.Wait()
		first := readNodeCache(t, h)
		require.Equal(t, obj.Spec.Source.GrantUID, first.Status.LastGrantUID)
		require.EqualValues(t, 1, cacheRow(first, "content-uid").Attempts)
		h = restartCacheHarness(t, h)
		h.start()
		h.call("clean")
		synctest.Wait()
		h.tick(24 * time.Hour)
		synctest.Wait()
		require.Equal(t, []string{"clean"}, cacheOperations(h.broker))
		require.Equal(t, first.Status, readNodeCache(t, h).Status)
		h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) { grantCacheCopy(o, 0) })
		synctest.Wait()
		live := readNodeCache(t, h)
		require.Equal(t, []string{"clean", "stage", "commit"}, cacheOperations(h.broker))
		require.NotEqual(t, first.Status.LastGrantUID, live.Status.LastGrantUID)
		require.Equal(t, live.Spec.Source.GrantUID, live.Status.LastGrantUID)
	})
}

func TestCacheRequiresSelectedStoreGrant(t *testing.T) {

	for _, mode := range []string{"missing", "legacy", "unlisted", "unsupported"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				obj, content := cacheFixture(true)
				switch mode {
				case "legacy":
					obj.Spec.Source.GrantUID = ""
				case "missing":
					withdrawCacheGrant(obj)
				case "unlisted":
					obj.Spec.Source.ContentUID = "other"
				case "unsupported":
					obj.Spec.Source.From = "Unsupported"
				}
				h := newCacheHarness(t, obj, content, interceptor.Funcs{})
				h.start()
				h.call("clean")
				synctest.Wait()
				h.stop()
				require.Empty(t, h.broker.inspected())
				assert.Equal(t, []string{"clean"}, cacheOperations(h.broker))
				assert.Empty(t, h.events)
			})
		})
	}
}

func TestCacheGrantContentIdentityChangeCancelsFill(t *testing.T) {

	for _, field := range []string{"uid", "name", "grantUID"} {
		t.Run(field, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				obj, content := cacheFixture(true)
				h := newCacheHarness(t, obj, content, interceptor.Funcs{})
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
					if field == "grantUID" {
						grantCacheCopy(o, 0)
					} else if field == "uid" {
						o.Spec.Snapshots[0].ContentUID = "changed"
						o.Spec.Snapshots[0].ArtifactUID = "changed"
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
				h.edit(withdrawCacheGrant)
				release()
				h.call("abort")
				synctest.Wait()
				h.stop()
				assert.Equal(t, []string{"clean", "stage", "abort"}, cacheOperations(h.broker))
				assert.Empty(t, h.events)
			})
		})
	}
}

func TestCacheTransientAttemptReadsKeepRetryHistory(t *testing.T) {
	obj, content := cacheFixture(true)
	grantFailed := make(chan struct{})
	var armed, failed atomic.Bool
	h := newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
		switch result.(type) {
		case *snapshotv1alpha1.PodSnapshotContent:
			if !failed.Swap(true) {
				armed.Store(true)
				return errors.New("temporary content read failure")
			}
		case *snapshotv1alpha1.SnapshotNodeCache:
			if armed.Swap(false) {
				close(grantFailed)
				return errors.New("temporary grant read failure")
			}
		}
		return cl.Get(ctx, key, result, opts...)
	}})
	h.start()
	select {
	case <-grantFailed:
	case <-time.After(5 * time.Second):
		t.Fatal("missing read after content failure")
	}
	h.tick(time.Second)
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
	h.grant(0)
	h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
}

func TestCacheUnreadableContentExhaustsFillRetries(t *testing.T) {
	for _, tc := range []struct {
		name    string
		present bool
		restart bool
	}{{name: "absent"}, {name: "managed", present: true}, {name: "managed with restart", present: true, restart: true}} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				obj, content := pendingCacheFixture()
				h := newCacheHarness(t, obj, content, interceptor.Funcs{
					Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, dst client.Object, opts ...client.GetOption) error {
						if _, ok := dst.(*snapshotv1alpha1.PodSnapshotContent); ok && key.Name == content.Name {
							return errors.New("content API unavailable")
						}
						return cl.Get(ctx, key, dst, opts...)
					},
				})
				if tc.present {
					writeManagedCopy(t, h.broker.basePath, "content-uid", "content-uid", "main")
				}
				start := func() {
					h.start()
					h.call("clean")
					synctest.Wait()
				}
				start()
				for i, delay := range []time.Duration{time.Minute, 5 * time.Minute, 0} {
					row := cacheRow(readNodeCache(t, h), "content-uid")
					require.NotNil(t, row)
					require.EqualValues(t, i+1, row.Attempts, "state %s", row.State)
					require.NotNil(t, row.LastFailureTime)
					require.True(t, row.LastFailureTime.Equal(&metav1.Time{Time: h.clock.Now()}))
					require.Equal(t, []string{"clean"}, cacheOperations(h.broker))
					if delay == 0 {
						require.Equal(t, snapshotv1alpha1.NodeCacheCopyFailed, row.State)
						require.Equal(t, snapshotv1alpha1.NodeCacheCopyRetriesExhausted, row.Reason)
						break
					}
					require.Equal(t, snapshotv1alpha1.NodeCacheCopyPending, row.State)
					if tc.restart && i == 1 {
						h = restartCacheHarness(t, h)
						start()
						recovered := cacheRow(readNodeCache(t, h), "content-uid")
						require.Equal(t, row.LastFailureTime, recovered.LastFailureTime)
						require.Equal(t, row.Attempts, recovered.Attempts)
					}
					h.tick(delay - time.Second)
					synctest.Wait()
					require.Equal(t, row.Attempts, cacheRow(readNodeCache(t, h), "content-uid").Attempts)

					h.clock.Step(time.Second)
					h.grant(0)
					synctest.Wait()
				}
				h.tick(10 * time.Minute)
				synctest.Wait()
				require.EqualValues(t, 3, cacheRow(readNodeCache(t, h), "content-uid").Attempts)
				other := content.DeepCopy()
				other.Name, other.UID = "other", "other"
				other.ResourceVersion = ""
				require.NoError(t, h.client.Create(h.queryContext, other))
				h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) {
					s := o.Spec.Snapshots[0]
					s.ContentName, s.ContentUID, s.ArtifactUID = "other", "other", "other"
					o.Spec.Snapshots = append(o.Spec.Snapshots, s)
					grantCacheCopy(o, 1)
				})
				synctest.Wait()
				require.Equal(t, []string{"clean", "stage", "commit"}, cacheOperations(h.broker))
				ready := cacheRow(readNodeCache(t, h), "other")
				require.NotNil(t, ready)
				require.Equal(t, snapshotv1alpha1.NodeCacheCopyReady, ready.State)
			})
		})
	}
}

func TestCacheWithdrawalAfterContentReadFailures(t *testing.T) {
	for _, tc := range []struct {
		name, sourceUID string
		present         bool
	}{
		{"native", "content-uid", true},
		{"imported", "original-uid", true},
		{"absent", "content-uid", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				obj, content := pendingCacheFixture()
				if tc.sourceUID != string(content.UID) {
					obj.Spec.Snapshots[0].ArtifactUID = tc.sourceUID
					content.Spec.Source = nil
					content.Status.Storage.Artifacts[0].ArtifactHandle = "artifacts/" + tc.sourceUID + "/containers/main"
				}
				var recovered bool
				h := newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, dst client.Object, opts ...client.GetOption) error {
					if _, ok := dst.(*snapshotv1alpha1.PodSnapshotContent); ok && !recovered {
						return errors.New("content API unavailable")
					}
					return cl.Get(ctx, key, dst, opts...)
				}})
				if tc.present {
					writeManagedCopy(t, h.broker.basePath, "content-uid", tc.sourceUID, "main")
				}
				h.start()
				h.call("clean")
				synctest.Wait()
				for _, delay := range []time.Duration{time.Minute, 5 * time.Minute} {
					h.clock.Step(delay)
					h.grant(0)
					synctest.Wait()
				}
				require.Equal(t, []string{"clean"}, cacheOperations(h.broker))
				require.True(t, cacheHasState(snapshotv1alpha1.NodeCacheCopyFailed)(readNodeCache(t, h)))

				recovered = true
				h = restartCacheHarness(t, h)
				h.start()
				h.call("clean")
				synctest.Wait()
				failed := cacheRow(readNodeCache(t, h), "content-uid")
				require.NotNil(t, failed)
				require.Equal(t, snapshotv1alpha1.NodeCacheCopyRetriesExhausted, failed.Reason)
				require.EqualValues(t, 3, failed.Attempts)
				require.Empty(t, failed.ArtifactUID)
				require.False(t, h.controller.RestoreAccess().Lookup("content-uid").Ready)
				release := holdCacheDelete(h)
				h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) {
					o.Spec.Source = nil
					o.Spec.Snapshots = nil
				})
				synctest.Wait()
				during := readNodeCache(t, h)
				calls := h.broker.recorded()
				close(release)
				synctest.Wait()
				require.Equal(t, []string{"content-uid"}, h.broker.inspected())
				if tc.present {
					require.Len(t, calls, 2)
					require.Equal(t, "delete", calls[1].operation)
					require.Equal(t, "content-uid", calls[1].uid)
					removing := cacheRow(during, "content-uid")
					require.NotNil(t, removing)
					require.Equal(t, snapshotv1alpha1.NodeCacheCopyRemoving, removing.State)
					require.Empty(t, removing.ArtifactUID)
					require.Positive(t, during.Status.Used.Value())
					require.Equal(t, removing.Size.Value(), during.Status.Used.Value())
				} else {
					require.Equal(t, []string{"clean"}, cacheOperations(h.broker))
				}
				settled := readNodeCache(t, h)
				require.Empty(t, settled.Status.Snapshots)
				require.True(t, settled.Status.Used.IsZero())
			})
		})
	}
}

func TestCacheStageFailureExhaustsRetriesWithoutInspection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(true)
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		var stages atomic.Int32
		h.broker.inspect = func(context.Context, string) (CopyStatus, error) {
			if stages.Load() == 0 {
				return CopyStatus{State: CopyAbsent}, nil
			}
			return CopyStatus{}, errCacheUnavailable
		}
		start := func() {
			h.controller.attemptTimeout = 30 * time.Second
			h.broker.stage = func(context.Context, FillRequest) (uint64, error) { stages.Add(1); return 0, errCacheUnavailable }
			h.start()
			h.call("clean")
			synctest.Wait()
		}
		start()
		for i, delay := range []time.Duration{time.Minute, 5 * time.Minute, 0} {
			live := readNodeCache(t, h)
			row := cacheRow(live, "content-uid")
			require.NotNil(t, row)
			require.EqualValues(t, i+1, row.Attempts)
			require.NotNil(t, row.LastFailureTime)
			require.True(t, row.LastFailureTime.Time.Equal(h.clock.Now()))
			if delay == 0 {
				require.Equal(t, snapshotv1alpha1.NodeCacheCopyFailed, row.State)
				require.Empty(t, row.ArtifactUID)
				require.Equal(t, snapshotv1alpha1.NodeCacheCopyRetriesExhausted, row.Reason)
				break
			}
			require.Equal(t, snapshotv1alpha1.NodeCacheCopyPending, row.State)
			if i == 1 {
				h = restartCacheHarness(t, h)
				start()
			}
			h.clock.Step(delay)
			synctest.Wait()
			require.EqualValues(t, i+1, stages.Load())
			h.grant(0)
			synctest.Wait()
		}
		h.clock.Step(10 * time.Minute)
		synctest.Wait()
		require.EqualValues(t, 3, stages.Load())
		require.Empty(t, h.broker.inspected())
		h.edit(withdrawCacheGrant)
		synctest.Wait()
		writes, checks := len(h.patches), len(h.broker.inspected())
		h.clock.Step(10 * time.Minute)
		synctest.Wait()
		require.Equal(t, writes, len(h.patches))
		require.Equal(t, checks, len(h.broker.inspected()))
	})
}

func TestNodeCacheFinalGrantSanitizesStageError(t *testing.T) {
	obj, content := cacheFixture(true)
	now := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	failureTime := metav1.NewTime(now)
	row := cachePending(obj.Spec.Snapshots[0], nil)
	row.Attempts = 2
	row.LastFailureTime = &failureTime
	row.ArtifactUID = "stale-directory"
	obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{*row}
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	h.broker.stage = func(context.Context, FillRequest) (uint64, error) {
		return 0, errors.New("https://secret.invalid?credential=do-not-publish")
	}
	h.start()
	h.call("clean")
	h.call("stage")
	h.call("abort")
	failed := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyFailed))
	final := cacheRow(failed, "content-uid")
	assert.Equal(t, int32(3), final.Attempts)
	assert.Equal(t, snapshotv1alpha1.NodeCacheCopyRetriesExhausted, final.Reason)
	assert.Empty(t, final.ArtifactUID)
	assert.NotContains(t, final.Message, "credential")
}
