// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/ai-dynamo/snapshot/agent/internal/controller"
	"github.com/ai-dynamo/snapshot/agent/internal/snapshotstore"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	kubefake "k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
	ctrlfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestSharedStoreSourceRecoversFromLateSync(t *testing.T) {
	dynamic := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{snapshotstore.GVR: "SnapshotStoreList"})
	entered := make(chan struct{})
	watched := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	dynamic.PrependReactor("list", "snapshotstores", func(clienttesting.Action) (bool, runtime.Object, error) {
		close(entered)
		<-release
		return false, nil, nil
	})
	dynamic.PrependWatchReactor("snapshotstores", func(action clienttesting.Action) (bool, watch.Interface, error) {
		stream, err := dynamic.Tracker().Watch(action.GetResource(), action.GetNamespace())
		close(watched)
		return true, stream, err
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	source, shutdown := startStoreSource(ctx, dynamic)
	defer func() {
		cancel()
		unblock()
		shutdown()
	}()
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("shared store list did not start")
	}
	assert.False(t, snapshotstore.WaitSynced(ctx, source, 10*time.Millisecond))
	unblock()
	require.True(t, snapshotstore.WaitSynced(ctx, source, 10*time.Second))
	select {
	case <-watched:
	case <-time.After(10 * time.Second):
		t.Fatal("shared store watch did not start")
	}
	cancelled, stop := context.WithCancel(ctx)
	stop()
	assert.False(t, snapshotstore.WaitSynced(cancelled, nil, time.Hour))
	cancel()
	shutdown()
	lists, watches := 0, 0
	for _, action := range dynamic.Actions() {
		if action.GetResource() != snapshotstore.GVR {
			continue
		}
		switch action.GetVerb() {
		case "list":
			lists++
		case "watch":
			watches++
		}
	}
	assert.Equal(t, 1, lists)
	assert.Equal(t, 1, watches)
}

func TestNodeControllerConstructionModes(t *testing.T) {
	for _, storage := range []struct {
		name, claim string
		namedS3     bool
		claims      []string
	}{
		{name: "default PVC", claim: "default"},
		{name: "PVC with named S3", claim: "default", namedS3: true, claims: []string{"listed"}},
		{name: "S3", namedS3: true},
	} {
		for _, mode := range []string{"disabled", "manual", "managed"} {
			t.Run(storage.name+"/"+mode, func(t *testing.T) {
				cfg := &types.AgentConfig{Storage: types.StorageSpec{Type: "pvc", BasePath: types.CheckpointBasePath}, PageBroker: types.PageBrokerSpec{ControlSocketPath: filepath.Join(t.TempDir(), "unavailable.sock")}, Restore: types.RestoreSpec{TimeoutSeconds: 60}}
				cfg.NodeName = "node-a"
				// storage.type keeps the legacy mount contract; S3 sources
				// come from the shared SnapshotStore informer.
				cfg.Storage.ClaimName, cfg.Storage.ClaimNames = storage.claim, storage.claims
				cfg.Storage.NodeCacheEnabled = mode != "disabled"
				if mode == "managed" {
					size := "1Gi"
					cfg.Storage.NodeCacheMaxSize = &size
				}
				require.NoError(t, cfg.Validate())
				scheme := runtime.NewScheme()
				require.NoError(t, snapshotv1alpha1.AddToScheme(scheme))
				require.NoError(t, corev1.AddToScheme(scheme))
				gvr := snapshotv1alpha1.GroupVersion.WithResource("snapshotnodecaches")
				contents := snapshotv1alpha1.GroupVersion.WithResource("podsnapshotcontents")
				var storesOnStartup []runtime.Object
				if storage.namedS3 {
					storesOnStartup = append(storesOnStartup, &snapshotv1alpha1.SnapshotStore{ObjectMeta: metav1.ObjectMeta{Name: "s3-store"}, Spec: snapshotv1alpha1.SnapshotStoreSpec{S3: &snapshotv1alpha1.S3StoreSpec{Bucket: "fixture-bucket", Region: "fixture-region"}}})
				}
				dynamic := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{gvr: "SnapshotNodeCacheList", contents: "PodSnapshotContentList", snapshotstore.GVR: "SnapshotStoreList"}, storesOnStartup...)
				watches := make(chan schema.GroupVersionResource, 8)
				dynamic.PrependWatchReactor("*", func(action clienttesting.Action) (bool, watch.Interface, error) {
					stream, err := dynamic.Tracker().Watch(action.GetResource(), action.GetNamespace())
					watches <- action.GetResource()
					return true, stream, err
				})
				clients := controller.Clients{Kubernetes: kubefake.NewClientset(), Dynamic: dynamic, API: ctrlfake.NewClientBuilder().WithScheme(scheme).Build()}
				ctx, cancel := context.WithCancel(t.Context())
				stores, shutdown := startStoreSource(ctx, dynamic)
				defer func() { cancel(); shutdown() }()
				require.True(t, snapshotstore.WaitSynced(ctx, stores, 5*time.Second))
				resolver := newStoreResolver(cfg, clients, stores)
				assert.Equal(t, storage.claim, resolver.Claims.DefaultClaim)
				assert.Equal(t, storage.claims, resolver.Claims.Listed)
				if storage.namedS3 {
					require.Len(t, resolver.Source.List(), 1)
					require.NotNil(t, resolver.Source.List()[0].Spec.S3)
				}
				node, cache := newNodeControllers(cfg, nil, clients, resolver, logr.Discard())
				if mode == "managed" {
					require.NotNil(t, cache)
					assert.False(t, cache.RestoreAccess().Lookup("uid").Synced)
				} else {
					assert.Nil(t, cache)
				}
				group, groupCtx := errgroup.WithContext(ctx)
				group.Go(func() error { return untilShutdown(ctx, "node", node.Run(groupCtx)) })
				if cache != nil {
					group.Go(func() error { return untilShutdown(ctx, "cache", cache.Run(groupCtx)) })
				}
				// Observe both real informer paths before cancellation. With no cache object
				// or policy, construction must not contact the unavailable broker socket.
				want := 2
				if cache != nil {
					want++
				}
				seen := map[schema.GroupVersionResource]int{}
				for len(seen) < want {
					select {
					case resource := <-watches:
						seen[resource]++
					case <-time.After(5 * time.Second):
						cancel()
						_ = group.Wait()
						t.Fatal("controller watches did not start")
					}
				}
				cancel()
				err := group.Wait()
				if err != nil {
					assert.True(t, errors.Is(err, context.Canceled) || err.Error() == "failed to sync informer caches", "shutdown: %v", err)
				}
				assert.Equal(t, 1, seen[snapshotstore.GVR])
				assert.Equal(t, 1, seen[contents])
				if cache != nil {
					assert.Equal(t, 1, seen[gvr])
				}
				count := 0
				for _, action := range dynamic.Actions() {
					if action.GetVerb() == "watch" && action.GetResource() == gvr {
						count++
						assert.Equal(t, "metadata.name=node-a", action.(clienttesting.WatchAction).GetWatchRestrictions().Fields.String())
					}
				}
				if mode == "managed" {
					assert.Equal(t, 1, count)
				} else {
					assert.Zero(t, count)
				}
			})
		}
	}
}
