// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"
	"sync"
	"testing"
	"time"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

type fakeCacheCall struct {
	operation string
	at        time.Time
}
type fakeCacheBroker struct {
	reset   func(context.Context) error
	now     func() time.Time
	mu      sync.Mutex
	history []fakeCacheCall

	calls chan fakeCacheCall
	clean func(context.Context) error
}

func (b *fakeCacheBroker) record(call fakeCacheCall) {
	if b.now != nil {
		call.at = b.now()
	}
	b.mu.Lock()
	b.history = append(b.history, call)
	b.mu.Unlock()
	b.calls <- call
}
func (b *fakeCacheBroker) recorded() []fakeCacheCall {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]fakeCacheCall(nil), b.history...)
}

func (b *fakeCacheBroker) ResetNodeCache(ctx context.Context) error {
	b.record(fakeCacheCall{operation: "reset"})
	if b.reset != nil {
		return b.reset(ctx)
	}
	return nil
}
func (b *fakeCacheBroker) Clean(ctx context.Context) error {
	b.record(fakeCacheCall{operation: "clean"})
	if b.clean != nil {
		return b.clean(ctx)
	}
	return nil
}

type cacheHarness struct {
	stopOnce     sync.Once
	parent       context.Context
	queryContext context.Context
	t            *testing.T
	controller   *Controller
	client       client.Client
	dynamic      *dynamicfake.FakeDynamicClient
	broker       *fakeCacheBroker
	clock        *clocktesting.FakeClock
	done         chan error
	cancel       context.CancelFunc
}

func newCacheHarness(t *testing.T, obj *snapshotv1alpha1.SnapshotNodeCache, content *snapshotv1alpha1.PodSnapshotContent, intercept interceptor.Funcs) *cacheHarness {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, snapshotv1alpha1.AddToScheme(scheme))
	h := &cacheHarness{t: t, clock: clocktesting.NewFakeClock(time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)), done: make(chan error, 1)}

	queryContext, queryCancel := context.WithCancel(context.Background())
	h.queryContext = queryContext
	t.Cleanup(queryCancel)
	objects := []client.Object{obj}
	if content != nil {
		objects = append(objects, content)
	}
	h.client = ctrlfake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).WithStatusSubresource(&snapshotv1alpha1.SnapshotNodeCache{}).WithInterceptorFuncs(intercept).Build()
	u, err := runtime.DefaultUnstructuredConverter.ToUnstructured(obj)
	require.NoError(t, err)
	u["apiVersion"] = snapshotv1alpha1.GroupVersion.String()
	u["kind"] = "SnapshotNodeCache"
	h.dynamic = dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{snapshotv1alpha1.GroupVersion.WithResource("snapshotnodecaches"): "SnapshotNodeCacheList"}, &unstructured.Unstructured{Object: u})
	h.broker = &fakeCacheBroker{now: h.clock.Now, calls: make(chan fakeCacheCall, 100)}
	h.controller = New(Config{NodeName: "node-a", MaxSize: resource.MustParse("1Mi")}, h.clock, h.client, h.dynamic, h.broker)
	return h
}
func (h *cacheHarness) start() {
	parent := h.parent
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithCancel(parent)
	h.cancel = cancel
	go func() { h.done <- h.controller.Run(ctx) }()
	h.t.Cleanup(h.stop)
}
func (h *cacheHarness) stop() {
	h.stopOnce.Do(func() {
		h.cancel()
		select {
		case err := <-h.done:
			require.NoError(h.t, err)
		case <-time.After(10 * time.Second):
			h.t.Error("controller did not stop")
		}
	})
}

func (h *cacheHarness) tick(d time.Duration) { h.clock.Step(d); h.controller.wakeController() }
func (h *cacheHarness) call(operation string) fakeCacheCall {
	h.t.Helper()
	timeout := time.NewTimer(10 * time.Second)
	defer timeout.Stop()
	for {
		select {
		case call := <-h.broker.calls:
			if call.operation == operation {
				return call
			}
		case <-timeout.C:
			h.t.Fatalf("expected broker %s", operation)
			return fakeCacheCall{}
		}
	}
}
func cacheOperations(b *fakeCacheBroker) []string {
	var result []string
	for _, call := range b.recorded() {
		result = append(result, call.operation)
	}
	return result
}
