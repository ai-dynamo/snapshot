// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/ai-dynamo/snapshot/agent/internal/snapshotstore"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	clienttesting "k8s.io/client-go/testing"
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
