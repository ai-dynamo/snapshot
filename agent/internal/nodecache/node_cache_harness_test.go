// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ai-dynamo/snapshot/agent/internal/localcopy/testutil"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/google/uuid"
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
	"k8s.io/client-go/util/retry"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

type fakeCacheCall struct {
	operation, id, uid string
	at                 time.Time
	request            FillRequest
}
type fakeCacheBroker struct {
	reset            func(context.Context) error
	delete           func(context.Context, string) error
	basePath         string
	inspect          func(context.Context, string) (CopyStatus, error)
	storeUnavailable bool
	now              func() time.Time
	mu               sync.Mutex
	history          []fakeCacheCall
	inspections      []string

	calls  chan fakeCacheCall
	stage  func(context.Context, FillRequest) (uint64, error)
	commit func(context.Context, string) error
	clean  func(context.Context) error
	abort  func(context.Context) error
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
func (b *fakeCacheBroker) Stage(ctx context.Context, r FillRequest) (uint64, error) {
	b.record(fakeCacheCall{operation: "stage", id: r.TransactionID, uid: r.ContentUID, request: r})
	if b.stage != nil {
		return b.stage(ctx, r)
	}
	if _, err := os.Lstat(filepath.Join(b.basePath, ".delete", r.ContentUID)); !errors.Is(err, fs.ErrNotExist) {
		return 0, errCacheUnavailable
	}
	if _, err := os.Lstat(filepath.Join(b.basePath, "artifacts", r.ContentUID)); !errors.Is(err, fs.ErrNotExist) {
		return 0, errCacheCopyExists
	}
	return 10, nil
}
func (b *fakeCacheBroker) Commit(ctx context.Context, id string) error {
	b.record(fakeCacheCall{operation: "commit", id: id})
	if b.commit != nil {
		return b.commit(ctx, id)
	}
	return nil
}
func (b *fakeCacheBroker) Abort(ctx context.Context, id string) error {
	b.record(fakeCacheCall{operation: "abort", id: id})
	if b.abort != nil {
		return b.abort(ctx)
	}
	return nil
}

type cacheHarness struct {
	stopOnce     sync.Once
	parent       context.Context
	progress     chan struct{}
	queryContext context.Context
	events       chan *corev1.Event
	t            *testing.T
	controller   *Controller
	client       client.Client
	dynamic      *dynamicfake.FakeDynamicClient
	broker       *fakeCacheBroker
	clock        *clocktesting.FakeClock
	patches      chan *snapshotv1alpha1.SnapshotNodeCache
	done         chan error
	cancel       context.CancelFunc
}

func grantCacheCopy(obj *snapshotv1alpha1.SnapshotNodeCache, index int) {
	obj.Spec.Source = &snapshotv1alpha1.NodeCacheSource{
		ContentUID: obj.Spec.Snapshots[index].ContentUID,
		GrantUID:   uuid.NewString(),
		From:       snapshotv1alpha1.NodeCacheSourceFromStore,
	}
}

func (h *cacheHarness) grant(index int) {
	h.t.Helper()
	h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) { grantCacheCopy(o, index) })
}

func pendingCacheFixture() (*snapshotv1alpha1.SnapshotNodeCache, *snapshotv1alpha1.PodSnapshotContent) {
	obj, content := cacheFixture(true)
	obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{*cachePending(obj.Spec.Snapshots[0], nil)}
	return obj, content
}

func withdrawCacheGrant(obj *snapshotv1alpha1.SnapshotNodeCache) {
	obj.Spec.Source = nil
}

func cacheFixture(grant bool) (*snapshotv1alpha1.SnapshotNodeCache, *snapshotv1alpha1.PodSnapshotContent) {
	s := snapshotv1alpha1.NodeCacheSnapshot{Namespace: "work", Name: "snapshot", ContentUID: "content-uid", ArtifactUID: "content-uid", ContentName: "content", Policies: []string{"policy"}}
	obj := &snapshotv1alpha1.SnapshotNodeCache{ObjectMeta: metav1.ObjectMeta{Name: "node-a", UID: "cache-uid"}, Spec: snapshotv1alpha1.SnapshotNodeCacheSpec{Snapshots: []snapshotv1alpha1.NodeCacheSnapshot{s}}}
	obj.Status.Initialized = true
	if grant {
		grantCacheCopy(obj, 0)
	}
	content := &snapshotv1alpha1.PodSnapshotContent{ObjectMeta: metav1.ObjectMeta{Name: "content", UID: "content-uid"}}
	content.Spec.Source = &snapshotv1alpha1.PodSnapshotContentSource{PodRef: snapshotv1alpha1.PodReference{Containers: []string{"main"}}}
	content.Spec.Storage = &snapshotv1alpha1.CheckpointStorageBinding{StoreID: "store-v1-" + strings.Repeat("a", 64), SnapshotStoreName: "pvc"}
	content.Status.Storage = &snapshotv1alpha1.CheckpointStorageStatus{Artifacts: []snapshotv1alpha1.PublishedContainerArtifact{{ContainerName: "main", ArtifactHandle: "opaque://publication"}}}
	content.Status.Conditions = []metav1.Condition{{Type: snapshotv1alpha1.PodSnapshotConditionReady, Status: metav1.ConditionTrue, Reason: "Ready", LastTransitionTime: metav1.Now()}}
	return obj, content
}

func newCacheHarness(t *testing.T, obj *snapshotv1alpha1.SnapshotNodeCache, content *snapshotv1alpha1.PodSnapshotContent, intercept interceptor.Funcs) *cacheHarness {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, snapshotv1alpha1.AddToScheme(scheme))
	h := &cacheHarness{t: t, clock: clocktesting.NewFakeClock(time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)), patches: make(chan *snapshotv1alpha1.SnapshotNodeCache, 200), done: make(chan error, 1)}
	h.progress = make(chan struct{}, 1)
	queryContext, queryCancel := context.WithCancel(context.Background())
	h.queryContext = queryContext
	t.Cleanup(queryCancel)
	originalGet := intercept.Get
	intercept.Get = func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		var err error
		if originalGet != nil {
			err = originalGet(ctx, cl, key, obj, opts...)
		} else {
			err = cl.Get(ctx, key, obj, opts...)
		}
		if ctx != h.queryContext {
			select {
			case h.progress <- struct{}{}:
			default:
			}
		}
		return err
	}
	original := intercept.SubResourcePatch
	intercept.SubResourcePatch = func(ctx context.Context, cl client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
		var err error
		if original != nil {
			err = original(ctx, cl, sub, obj, patch, opts...)
		} else {
			err = cl.SubResource(sub).Patch(ctx, obj, patch, opts...)
		}
		if cache, ok := obj.(*snapshotv1alpha1.SnapshotNodeCache); ok {
			select {
			case h.patches <- cache.DeepCopy():
			default:
			}
		}
		return err
	}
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
	eventClient := kubefake.NewClientset()
	h.events = make(chan *corev1.Event, 100)
	eventClient.PrependReactor("create", "events", func(action clienttesting.Action) (bool, runtime.Object, error) {
		event := action.(clienttesting.CreateAction).GetObject().(*corev1.Event)
		h.events <- event.DeepCopy()
		return false, nil, nil
	})
	// Subtest names can contain characters forbidden in an artifact base path.
	basePath, err := os.MkdirTemp("", "snapshot-node-cache-")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(basePath)) })
	h.broker.basePath = basePath
	h.controller = New(Config{NodeName: "node-a", MaxSize: resource.MustParse("1Mi"), AttemptTimeout: 2 * time.Hour}, h.clock, h.client, h.dynamic, eventClient, h.broker)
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
func (h *cacheHarness) status(predicate func(*snapshotv1alpha1.SnapshotNodeCache) bool) *snapshotv1alpha1.SnapshotNodeCache {
	h.t.Helper()
	read := func() *snapshotv1alpha1.SnapshotNodeCache {
		obj := &snapshotv1alpha1.SnapshotNodeCache{}
		require.NoError(h.t, h.client.Get(h.queryContext, client.ObjectKey{Name: "node-a"}, obj))
		return obj
	}
	if obj := read(); predicate(obj) {
		return obj
	}
	timeout := time.NewTimer(10 * time.Second)
	defer timeout.Stop()
	h.controller.wakeController()
	for {
		select {
		case <-h.progress:
			if obj := read(); predicate(obj) {
				return obj
			}
		case <-h.patches:
			if obj := read(); predicate(obj) {
				return obj
			}
		case <-timeout.C:
			h.t.Fatal("expected status transition did not arrive")
			return nil
		}
	}
}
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
func (h *cacheHarness) edit(edit func(*snapshotv1alpha1.SnapshotNodeCache)) {
	h.t.Helper()
	// The agent may publish a heartbeat while the test changes selection.
	require.NoError(h.t, retry.RetryOnConflict(retry.DefaultRetry, func() error {
		obj := &snapshotv1alpha1.SnapshotNodeCache{}
		if err := h.client.Get(h.queryContext, client.ObjectKey{Name: "node-a"}, obj); err != nil {
			return err
		}
		edit(obj)
		return h.client.Update(context.Background(), obj)
	}))
	h.controller.wakeController()
}

func cacheHasState(state snapshotv1alpha1.NodeCacheCopyState) func(*snapshotv1alpha1.SnapshotNodeCache) bool {
	return func(obj *snapshotv1alpha1.SnapshotNodeCache) bool {
		row := cacheRow(obj, "content-uid")
		return row != nil && row.State == state
	}
}

func markManagedCopy(containerPath string) error {
	return os.WriteFile(filepath.Join(containerPath, "..", "..", ".snapshot-managed"), nil, 0o600)
}

func writeManagedCopy(t *testing.T, basePath, uid, manifestUID, container string) string {
	t.Helper()
	path := testutil.WriteNodeCacheCopy(t, basePath, uid, manifestUID, container)
	require.NoError(t, markManagedCopy(path))
	return path
}

func (b *fakeCacheBroker) StoreReady() bool { return !b.storeUnavailable }

func (b *fakeCacheBroker) Delete(ctx context.Context, uid string) error {
	b.record(fakeCacheCall{operation: "delete", uid: uid})
	if b.delete != nil {
		return b.delete(ctx, uid)
	}
	return errCacheCopyInUse
}

// retryCall explicitly advances retry eligibility. Plain call never moves time.
func (h *cacheHarness) retryCall(operation string) fakeCacheCall {
	h.t.Helper()
	timer := time.NewTimer(10 * time.Second)
	defer timer.Stop()
	// The first Delete can still be returning when the test releases its reader.
	h.tick(time.Minute)
	for {
		select {
		case call := <-h.broker.calls:
			if call.operation == operation {
				return call
			}
		case <-h.progress:
			h.tick(time.Minute)
		case <-timer.C:
			h.t.Fatalf("expected retried broker %s", operation)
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

func restartCacheHarness(t *testing.T, old *cacheHarness) *cacheHarness {
	t.Helper()
	old.stop()
	obj := &snapshotv1alpha1.SnapshotNodeCache{}
	require.NoError(t, old.client.Get(old.queryContext, client.ObjectKey{Name: "node-a"}, obj))
	h := newCacheHarness(t, obj, nil, interceptor.Funcs{})
	h.client = old.client
	h.controller.client = old.client
	h.broker.basePath = old.broker.basePath
	h.broker.inspect = old.broker.inspect
	h.queryContext = old.queryContext
	h.progress = old.progress
	h.patches = old.patches
	h.clock.SetTime(old.clock.Now())
	return h
}

func (h *cacheHarness) event(reason string) {
	h.t.Helper()
	deadline := time.NewTimer(10 * time.Second)
	defer deadline.Stop()
	for {
		select {
		case event := <-h.events:
			if event.Reason == reason {
				return
			}
		case <-deadline.C:
			h.t.Fatalf("event %s did not arrive", reason)
			return
		}
	}
}

func (b *fakeCacheBroker) inspected() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]string(nil), b.inspections...)
}

func (b *fakeCacheBroker) Inspect(ctx context.Context, uid string) (CopyStatus, error) {
	b.mu.Lock()
	b.inspections = append(b.inspections, uid)
	b.mu.Unlock()
	if b.inspect != nil {
		return b.inspect(ctx, uid)
	}
	return b.fixture(uid)
}

// Translate existing test fixtures to broker replies. PageBroker tests own layout safety.
func (b *fakeCacheBroker) fixture(uid string) (CopyStatus, error) {
	root := filepath.Join(b.basePath, "artifacts", uid)
	if gone, err := testutil.DirectoryAbsent(filepath.Join(b.basePath, ".delete", uid)); err != nil {
		// PageBroker cannot establish the state of an unsafe cleanup path.
		return CopyStatus{}, errCacheUnavailable
	} else if !gone {
		return CopyStatus{State: CopyRemoving}, nil
	}
	if _, err := os.Lstat(root); errors.Is(err, fs.ErrNotExist) {
		return CopyStatus{State: CopyAbsent}, nil
	}
	if marker, err := os.Lstat(filepath.Join(root, ".snapshot-managed")); err != nil || !marker.Mode().IsRegular() || marker.Size() != 0 {
		return CopyStatus{}, errCacheInvalidCopy
	}
	if children, err := os.ReadDir(root); err != nil || len(children) != 2 {
		return CopyStatus{}, errCacheInvalidCopy
	}
	entries, err := os.ReadDir(filepath.Join(root, "containers"))
	if err != nil || len(entries) == 0 {
		return CopyStatus{}, errCacheInvalidCopy
	}
	result := CopyStatus{State: CopyPresent}
	for _, entry := range entries {
		if !entry.IsDir() {
			return CopyStatus{}, errCacheInvalidCopy
		}
	}
	err = filepath.WalkDir(root, func(_ string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		if !d.Type().IsRegular() {
			return errCacheInvalidCopy
		}
		info, err := d.Info()
		if err == nil {
			result.Size += uint64(info.Size())
		}
		return err
	})
	return result, err
}
