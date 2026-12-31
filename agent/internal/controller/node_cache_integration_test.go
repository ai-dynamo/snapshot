// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ai-dynamo/snapshot/agent/internal/nodecache"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	kubefake "k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
)

type missingCopyBroker struct {
	cleaned    chan struct{}
	unexpected atomic.Int32
}

func (b *missingCopyBroker) StoreReady() bool { return true }

func (b *missingCopyBroker) Inspect(context.Context, string) (nodecache.CopyStatus, error) {
	b.unexpected.Add(1)
	return nodecache.CopyStatus{}, errors.New("unexpected full inspection")
}
func (b *missingCopyBroker) Probe(context.Context, string) (bool, error) {
	b.unexpected.Add(1)
	return false, errors.New("unexpected probe")
}
func (b *missingCopyBroker) ResetNodeCache(context.Context) error {
	b.unexpected.Add(1)
	return errors.New("unexpected reset of an initialized cache")
}

func (b *missingCopyBroker) Clean(context.Context) error { close(b.cleaned); return nil }
func (b *missingCopyBroker) Stage(context.Context, nodecache.FillRequest) (uint64, error) {
	b.unexpected.Add(1)
	return 0, errors.New("unexpected fill")
}
func (b *missingCopyBroker) Commit(context.Context, string) error {
	b.unexpected.Add(1)
	return errors.New("unexpected commit")
}
func (b *missingCopyBroker) Abort(context.Context, string) error { b.unexpected.Add(1); return nil }
func (b *missingCopyBroker) Delete(context.Context, string) error {
	b.unexpected.Add(1)
	return errors.New("unexpected delete")
}

func TestRestoreReportsMissingThroughCacheController(t *testing.T) {
	for _, path := range []string{"standalone", "group"} {
		t.Run(path, func(t *testing.T) {
			w, content := nodeCacheController(t)
			w.config.PageBroker.RestoreMode = "staged"
			size := resource.MustParse("10")
			obj := &snapshotv1alpha1.SnapshotNodeCache{ObjectMeta: metav1.ObjectMeta{Name: "node-a", UID: "cache-uid"}, Spec: snapshotv1alpha1.SnapshotNodeCacheSpec{Snapshots: []snapshotv1alpha1.NodeCacheSnapshot{{Namespace: "work", Name: "snapshot", ContentName: "content", ContentUID: "content-uid", ArtifactUID: "content-uid", Policies: []string{"policy"}}}}, Status: snapshotv1alpha1.SnapshotNodeCacheStatus{Initialized: true, Snapshots: []snapshotv1alpha1.NodeCacheSnapshotStatus{{ContentUID: "content-uid", State: snapshotv1alpha1.NodeCacheCopyReady, Size: &size}}}}
			live := ctrlfake.NewClientBuilder().WithScheme(w.client.Scheme()).WithObjects(obj).WithStatusSubresource(obj).Build()
			raw, err := runtime.DefaultUnstructuredConverter.ToUnstructured(obj)
			require.NoError(t, err)
			raw["apiVersion"] = snapshotv1alpha1.GroupVersion.String()
			raw["kind"] = "SnapshotNodeCache"
			gvr := snapshotv1alpha1.GroupVersion.WithResource("snapshotnodecaches")
			dynamic := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{gvr: "SnapshotNodeCacheList"}, &unstructured.Unstructured{Object: raw})
			events := kubefake.NewClientset()
			missing := make(chan *corev1.Event, 1)
			events.PrependReactor("create", "events", func(action clienttesting.Action) (bool, runtime.Object, error) {
				event := action.(clienttesting.CreateAction).GetObject().(*corev1.Event)
				if event.Reason == "CopyMissing" {
					missing <- event.DeepCopy()
				}
				return false, nil, nil
			})
			broker := &missingCopyBroker{cleaned: make(chan struct{})}
			cache := nodecache.New(nodecache.Config{NodeName: obj.Name, MaxSize: resource.MustParse("1Mi"), AttemptTimeout: time.Hour}, clocktesting.NewFakeClock(time.Now()), live, dynamic, events, broker)
			base := w.artifacts.nodeCacheBasePath
			w.config.Storage.NodeCacheEnabled = true
			w = NewNodeController(w.config, w.runtime, Clients{Kubernetes: events, API: live, Dynamic: dynamic}, nil, cache.RestoreAccess(), logr.Discard())
			w.artifacts.nodeCacheBasePath = base
			artifacts := w.artifacts
			if path == "group" {
				w.podGroups = &podGroups{}
				artifacts = w.newGroupRestorer(nil, nil, nil).artifacts
			}
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan error, 1)
			go func() { done <- cache.Run(ctx) }()
			t.Cleanup(func() {
				cancel()
				select {
				case err := <-done:
					assert.NoError(t, err)
				case <-time.After(10 * time.Second):
					t.Error("cache controller did not stop")
				}
			})
			// Clean starts after the initial live read has published the managed view.
			select {
			case <-broker.cleaned:
			case <-time.After(10 * time.Second):
				t.Fatal("cache view did not synchronize")
			}
			artifact, err := artifacts.resolveRestoreArtifact(ctx, "pod-key", nodeCacheTarget(), content)
			require.NoError(t, err)
			assert.False(t, artifact.NodeCache)
			assert.Equal(t, "staged", artifact.RestoreMode)
			assert.Equal(t, "this node holds no copy", artifact.NodeCacheMiss)
			require.NotNil(t, artifact.PublishedArtifact)
			select {
			case event := <-missing:
				assert.Equal(t, obj.UID, event.InvolvedObject.UID)
			case <-time.After(10 * time.Second):
				t.Fatal("restore miss was not persisted and reported")
			}
			stored := &snapshotv1alpha1.SnapshotNodeCache{}
			require.NoError(t, live.Get(context.Background(), client.ObjectKey{Name: obj.Name}, stored))
			require.Len(t, stored.Status.Snapshots, 1)
			assert.Equal(t, snapshotv1alpha1.NodeCacheCopyFailed, stored.Status.Snapshots[0].State)
			assert.Equal(t, snapshotv1alpha1.NodeCacheCopyMissing, stored.Status.Snapshots[0].Reason)
			assert.Nil(t, stored.Status.Snapshots[0].Size)
			assert.True(t, stored.Status.Used.IsZero())
			assert.Zero(t, broker.unexpected.Load())
		})
	}
}
