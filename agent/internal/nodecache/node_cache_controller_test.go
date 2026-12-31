// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestNodeCacheRecoversLocalCopyWithLongSourceUID(t *testing.T) {
	obj, content := cacheFixture(true)
	uid := strings.Repeat("a", 218)
	obj.Spec.Snapshots[0].ArtifactUID = uid
	content.Spec.Source = nil
	content.Status.Storage.Artifacts[0].ArtifactHandle = "artifacts/" + uid + "/containers/main"
	obj.Spec.Source = nil
	row := cachePending(obj.Spec.Snapshots[0], nil)
	row.State, row.ArtifactUID = snapshotv1alpha1.NodeCacheCopyFilling, obj.Spec.Snapshots[0].ArtifactUID
	obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{*row}
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	writeManagedCopy(t, h.broker.basePath, "content-uid", uid, "main")
	h.start()
	ready := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
	require.Equal(t, uid, cacheRow(ready, "content-uid").ArtifactUID)
}

func TestNodeCacheFillDurableStartAndPublication(t *testing.T) {
	obj, content := cacheFixture(true)
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	h.start()
	h.call("clean")
	request := h.call("stage")
	assert.Equal(t, "content-uid", request.uid)
	assert.Equal(t, uint64(1<<20), request.request.FreeBytes)
	assert.Equal(t, content.Spec.Storage, request.request.Binding)
	assert.Equal(t, content.Status.Storage.Artifacts, request.request.Sources)
	assert.Positive(t, request.request.Lifetime)
	assert.LessOrEqual(t, request.request.Lifetime, 2*time.Hour)
	commit := h.call("commit")
	assert.Equal(t, request.id, commit.id)
	ready := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
	assert.Equal(t, "10", ready.Status.Used.String())
	assert.Zero(t, cacheRow(ready, "content-uid").Attempts)
	assert.Equal(t, "content-uid", cacheRow(ready, "content-uid").ArtifactUID)
	var event *corev1.Event
	select {
	case event = <-h.events:
	case <-time.After(10 * time.Second):
		t.Fatal("CopyReady event did not arrive")
	}
	assert.Equal(t, "CopyReady", event.Reason)
	assert.Equal(t, "cache-uid", string(event.InvolvedObject.UID))
	assert.Empty(t, event.InvolvedObject.Namespace)
}

func TestNodeCacheWatchScopeAndNoHeartbeatWithoutGrant(t *testing.T) {
	obj, content := cacheFixture(false)
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	watched := make(chan struct{}, 1)
	h.dynamic.PrependWatchReactor("snapshotnodecaches", func(clienttesting.Action) (bool, watch.Interface, error) {
		select {
		case watched <- struct{}{}:
		default:
		}
		return false, nil, nil
	})
	h.start()
	h.call("clean")
	first := h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool { return o.Status.UpdatedAt != nil })
	require.Empty(t, first.Status.Snapshots)
	select {
	case <-watched:
	case <-time.After(10 * time.Second):
		t.Fatal("expected a watch for the node cache")
	}
	var lists, watches int
	for _, action := range h.dynamic.Actions() {
		if action.GetResource() != snapshotv1alpha1.GroupVersion.WithResource("snapshotnodecaches") {
			continue
		}
		if action.GetVerb() == "list" {
			lists++
			assert.Equal(t, "metadata.name=node-a", action.(clienttesting.ListAction).GetListRestrictions().Fields.String())
		}
		if action.GetVerb() == "watch" {
			watches++
			assert.Equal(t, "metadata.name=node-a", action.(clienttesting.WatchAction).GetWatchRestrictions().Fields.String())
		}
	}
	assert.Positive(t, lists)
	assert.Positive(t, watches)
	for _, call := range h.broker.recorded() {
		assert.NotEqual(t, "stage", call.operation)
	}
}

func TestNodeCacheConflictPreservesSpec(t *testing.T) {
	obj, content := cacheFixture(true)
	var once sync.Once
	h := newCacheHarness(t, obj, content, interceptor.Funcs{SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
		conflict := false
		once.Do(func() { conflict = true })
		if conflict {
			return apierrors.NewConflict(schema.GroupResource{Group: "nvidia.com", Resource: "snapshotnodecaches"}, obj.GetName(), errors.New("concurrent change"))
		}
		return cl.SubResource(sub).Patch(ctx, obj, patch, opts...)
	}})
	h.start()
	// The fake client has no watch event for the conflicting update.
	select {
	case <-h.patches:
		h.tick(cacheRetryInterval)
	case <-time.After(10 * time.Second):
		t.Fatal("expected a conflicting status write")
	}
	h.call("stage")
	h.call("commit")
	h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
	live := &snapshotv1alpha1.SnapshotNodeCache{}
	require.NoError(t, h.client.Get(context.Background(), client.ObjectKey{Name: "node-a"}, live))
	assert.Equal(t, obj.Spec, live.Spec)
}

func TestNodeCacheBlockedCleanupDoesNotPollOrHeartbeat(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(true)
		var gets atomic.Int64
		var h *cacheHarness
		h = newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
			if _, ok := result.(*snapshotv1alpha1.SnapshotNodeCache); ok && ctx != h.queryContext {
				gets.Add(1)
			}
			return cl.Get(ctx, key, result, opts...)
		}})
		release := make(chan struct{})
		var once sync.Once
		defer once.Do(func() { close(release) })
		h.broker.clean = func(context.Context) error { <-release; return nil }
		h.start()
		h.call("clean")
		synctest.Wait()
		for len(h.patches) > 0 {
			<-h.patches
		}
		before := gets.Load()
		for range 10 {
			h.clock.Step(time.Minute)
			synctest.Wait()
		}
		require.Equal(t, before, gets.Load())
		require.Empty(t, h.patches)
		require.Equal(t, []string{"clean"}, cacheOperations(h.broker))
		once.Do(func() { close(release) })
		synctest.Wait()
		require.Equal(t, []string{"clean", "stage", "commit"}, cacheOperations(h.broker))
	})
}

func TestCacheChangeChecksNodeKey(t *testing.T) {
	for _, tc := range []struct {
		name   string
		object any
		want   bool
	}{
		{"node", &snapshotv1alpha1.SnapshotNodeCache{ObjectMeta: metav1.ObjectMeta{Name: "node-a"}}, true},
		{"tombstone", cache.DeletedFinalStateUnknown{Key: "node-a"}, true},
		{"other node", &snapshotv1alpha1.SnapshotNodeCache{ObjectMeta: metav1.ObjectMeta{Name: "node-b"}}, false},
		{"other tombstone", cache.DeletedFinalStateUnknown{Key: "node-b"}, false},
		{"invalid", "node-a", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := New(Config{NodeName: "node-a", MaxSize: resource.MustParse("1Mi")}, nil, nil, nil, nil, nil)
			c.onNodeCacheChange(tc.object)
			select {
			case <-c.wake:
				assert.True(t, tc.want)
			default:
				assert.False(t, tc.want)
			}
		})
	}
}

func TestNodeCacheIdleWaitDoesNotPollTheAPI(t *testing.T) {
	for _, mode := range []string{"idle", "absent", "terminating"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				obj, content := cacheFixture(false)
				var gets atomic.Int64
				read := make(chan struct{}, 100)
				var h *cacheHarness
				h = newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if _, ok := obj.(*snapshotv1alpha1.SnapshotNodeCache); ok && ctx != h.queryContext {
						gets.Add(1)
						read <- struct{}{}
					}
					return cl.Get(ctx, key, obj, opts...)
				}})
				if mode != "idle" {
					require.NoError(t, h.client.Delete(h.queryContext, obj))
					if mode == "terminating" {
						obj.Finalizers = []string{"test/hold"}
						obj.ResourceVersion = ""
						require.NoError(t, h.client.Create(h.queryContext, obj))
						require.NoError(t, h.client.Delete(h.queryContext, obj))
					}
				}
				h.start()
				select {
				case <-read:
				case <-time.After(10 * time.Second):
					t.Fatal("initial GET missing")
				}
				synctest.Wait()
				for len(h.patches) > 0 {
					<-h.patches
				}
				before := gets.Load()
				for range 10 {
					h.clock.Step(time.Minute)
					synctest.Wait()
				}
				require.Equal(t, before, gets.Load(), "idle ticks must not read the API")
				require.Empty(t, h.patches, "idle ticks must not write status")
				live := &snapshotv1alpha1.SnapshotNodeCache{}
				if mode == "terminating" {
					require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: obj.Name}, live))
					live.Finalizers = nil
					require.NoError(t, h.client.Update(h.queryContext, live))
				}
				if mode == "idle" {
					require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: obj.Name}, live))
					grantCacheCopy(live, 0)
					require.NoError(t, h.client.Update(h.queryContext, live))
				} else {
					live, _ = cacheFixture(true)
					live.UID = "replacement"
					require.NoError(t, h.client.Create(h.queryContext, live))
				}
				// The live API changes first. Only a matching informer update wakes admission.
				u, err := runtime.DefaultUnstructuredConverter.ToUnstructured(live)
				require.NoError(t, err)
				u["apiVersion"] = snapshotv1alpha1.GroupVersion.String()
				u["kind"] = "SnapshotNodeCache"
				_, err = h.dynamic.Resource(snapshotv1alpha1.GroupVersion.WithResource("snapshotnodecaches")).Update(h.queryContext, &unstructured.Unstructured{Object: u}, metav1.UpdateOptions{})
				require.NoError(t, err)
				synctest.Wait()
				require.Equal(t, []string{"clean", "stage", "commit"}, cacheOperations(h.broker))
				require.NoError(t, h.client.Get(h.queryContext, client.ObjectKey{Name: obj.Name}, live))
				require.True(t, cacheHasState(snapshotv1alpha1.NodeCacheCopyReady)(live))
			})
		})
	}
}

func TestNodeCacheIdleRemovalDoesNotPollTheAPI(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheReadyFixture()
		obj.Spec.Snapshots = nil
		var gets atomic.Int64
		h := newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*snapshotv1alpha1.SnapshotNodeCache); ok {
				gets.Add(1)
			}
			return cl.Get(ctx, key, obj, opts...)
		}})
		h.broker.delete = func(context.Context, string) error { return errCacheCopyInUse }
		h.start()
		h.call("clean")
		synctest.Wait()
		h.call("delete")
		before := gets.Load()
		for elapsed := time.Second; elapsed < time.Minute; elapsed += time.Second {
			h.clock.Step(time.Second)
			synctest.Wait()
		}
		assert.Equal(t, before, gets.Load(), "deferred work must not trigger API polling")
		h.clock.Step(time.Second)
		synctest.Wait()
		assert.Greater(t, gets.Load(), before, "work must retry at its deadline")
		assert.Equal(t, []string{"clean", "delete", "delete"}, cacheOperations(h.broker))
	})
}
