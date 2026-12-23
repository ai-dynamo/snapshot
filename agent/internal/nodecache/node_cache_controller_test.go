// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ai-dynamo/snapshot/agent/internal/localcopy/testutil"
	"k8s.io/client-go/tools/cache"

	"github.com/ai-dynamo/snapshot/agent/internal/nsmount"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/go-logr/logr/funcr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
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
	"sigs.k8s.io/controller-runtime/pkg/log"
)

type fakeCacheCall struct {
	operation, id, uid string
	at                 time.Time
	request            FillRequest
}
type fakeCacheBroker struct {
	delete           func(context.Context, string, string) error
	storeUnavailable bool
	now              func() time.Time
	mu               sync.Mutex
	history          []fakeCacheCall
	calls            chan fakeCacheCall
	stage            func(context.Context, FillRequest) (uint64, error)
	commit           func(context.Context, string) error
	clean            func(context.Context) error
	abort            func(context.Context) error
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

func (b *fakeCacheBroker) Clean(ctx context.Context, id string) error {
	b.record(fakeCacheCall{operation: "clean", id: id})
	if b.clean != nil {
		return b.clean(ctx)
	}
	return nil
}
func (b *fakeCacheBroker) Stage(ctx context.Context, r FillRequest) (uint64, error) {
	b.record(fakeCacheCall{operation: "stage", id: r.TransactionID, uid: r.ArtifactUID, request: r})
	if b.stage != nil {
		return b.stage(ctx, r)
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
		From:       snapshotv1alpha1.NodeCacheSourceFromStore,
	}
}

func withdrawCacheGrant(obj *snapshotv1alpha1.SnapshotNodeCache) {
	obj.Spec.Source = nil
}

func cacheFixture(grant bool) (*snapshotv1alpha1.SnapshotNodeCache, *snapshotv1alpha1.PodSnapshotContent) {
	s := snapshotv1alpha1.NodeCacheSnapshot{Namespace: "work", Name: "snapshot", ContentUID: "content-uid", ContentName: "content", Policies: []string{"policy"}}
	obj := &snapshotv1alpha1.SnapshotNodeCache{ObjectMeta: metav1.ObjectMeta{Name: "node-a", UID: "cache-uid"}, Spec: snapshotv1alpha1.SnapshotNodeCacheSpec{Snapshots: []snapshotv1alpha1.NodeCacheSnapshot{s}}}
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
	h.controller = New(Config{NodeName: "node-a", BasePath: basePath, MaxSize: resource.MustParse("1Mi"), AttemptTimeout: 2 * time.Hour}, h.clock, h.client, h.dynamic, eventClient, h.broker)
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

func (h *cacheHarness) tick(d time.Duration) { h.clock.Step(d); h.controller.notify() }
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
	h.controller.notify()
	for {
		select {
		case <-h.progress:
			if obj := read(); predicate(obj) {
				return obj
			}
			h.controller.notify()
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
		case <-h.patches:
			h.controller.notify()
		case <-h.progress:
			h.controller.notify()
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
	h.controller.notify()
}

func cacheHasState(state snapshotv1alpha1.NodeCacheCopyState) func(*snapshotv1alpha1.SnapshotNodeCache) bool {
	return func(obj *snapshotv1alpha1.SnapshotNodeCache) bool {
		row := cacheRow(obj, "content-uid")
		return row != nil && row.State == state
	}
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
	assert.Equal(t, content.Status.Storage.Artifacts, request.request.Publications)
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
	h.start()
	first := h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool { return o.Status.UpdatedAt != nil })
	h.call("clean")
	assert.Empty(t, first.Status.Snapshots)
	for _, action := range h.dynamic.Actions() {
		if action.GetVerb() == "list" {
			assert.Equal(t, "metadata.name=node-a", action.(clienttesting.ListAction).GetListRestrictions().Fields.String())
		}
		if action.GetVerb() == "watch" {
			assert.Equal(t, "metadata.name=node-a", action.(clienttesting.WatchAction).GetWatchRestrictions().Fields.String())
		}
	}
	for _, call := range h.broker.recorded() {
		assert.NotEqual(t, "stage", call.operation)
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

func TestNodeCacheRefusesManualCopy(t *testing.T) {
	obj, content := cacheFixture(true)
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	path := testutil.WriteNodeCacheCopy(t, h.controller.basePath, "content-uid", "content-uid", "main")
	h.start()
	h.call("clean")
	status := h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool {
		row := cacheRow(o, "content-uid")
		return row != nil && (row.State == snapshotv1alpha1.NodeCacheCopyReady || row.LastFailureTime != nil)
	})
	row := cacheRow(status, "content-uid")
	assert.Equal(t, snapshotv1alpha1.NodeCacheCopyPending, row.State)
	assert.Equal(t, errCacheInvalidCopy.Error(), row.Message)
	assert.True(t, status.Status.Used.IsZero())
	assert.Equal(t, []string{"clean"}, cacheOperations(h.broker))
	assert.FileExists(t, filepath.Join(path, "manifest.yaml"))
}

func TestNodeCacheRecoveryOverLimitAndUnsafeTrees(t *testing.T) {
	for _, kind := range []string{"complete", "wrong UID", "symlink"} {
		t.Run(kind, func(t *testing.T) {
			obj, content := cacheFixture(false)
			h := newCacheHarness(t, obj, content, interceptor.Funcs{})
			h.controller.maxSize = resource.MustParse("1")
			uid := "content-uid"
			if kind == "wrong UID" {
				uid = "different"
			}
			path := writeManagedCopy(t, h.controller.basePath, "content-uid", uid, "main")
			require.NoError(t, os.WriteFile(filepath.Join(path, "payload"), []byte("payload"), 0o600))
			if kind == "symlink" {
				require.NoError(t, os.Symlink(t.TempDir(), filepath.Join(path, "unsafe")))
			}
			h.start()
			h.call("clean")
			if kind == "complete" {
				ready := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
				assert.Greater(t, ready.Status.Used.Value(), int64(1))
				assert.Equal(t, "content-uid", cacheRow(ready, "content-uid").ArtifactUID)
			} else {
				h.tick(time.Minute)
				status := h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool { return o.Status.UpdatedAt != nil })
				assert.Empty(t, status.Status.Snapshots)
			}
		})
	}
}

func TestNodeCacheRetryDeadlinesAndRestart(t *testing.T) {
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
	h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool {
		row := cacheRow(o, "content-uid")
		return row != nil && row.State == snapshotv1alpha1.NodeCacheCopyPending && row.ArtifactUID == ""
	})
	h.tick(5*time.Minute - time.Second)
	h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool { return o.Status.UpdatedAt != nil })
	h.tick(time.Second)
	h.call("stage")
	h.call("abort")
	failed := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyFailed))
	final := cacheRow(failed, "content-uid")
	assert.Equal(t, int32(3), final.Attempts)
	assert.Equal(t, snapshotv1alpha1.NodeCacheCopyRetriesExhausted, final.Reason)
	assert.Empty(t, final.ArtifactUID)
	assert.NotContains(t, final.Message, "credential")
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

func TestNodeCacheLostStartAndReadyResponses(t *testing.T) {
	obj, content := cacheFixture(true)
	var mu sync.Mutex
	lost := make(map[snapshotv1alpha1.NodeCacheCopyState]bool)
	var h *cacheHarness
	h = newCacheHarness(t, obj, content, interceptor.Funcs{SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
		err := cl.SubResource(sub).Patch(ctx, obj, patch, opts...)
		if err != nil {
			return err
		}
		cache := obj.(*snapshotv1alpha1.SnapshotNodeCache)
		if len(cache.Status.Snapshots) == 0 {
			return nil
		}
		state := cache.Status.Snapshots[0].State
		mu.Lock()
		defer mu.Unlock()
		if !lost[state] {
			lost[state] = true
			h.clock.Step(time.Second)
			return errors.New("reply lost")
		}
		return nil
	}})
	h.start()
	h.call("stage")
	h.call("commit")
	ready := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
	row := cacheRow(ready, "content-uid")
	require.NotNil(t, row.LastTransitionTime)
	assert.True(t, row.LastTransitionTime.Time.Equal(h.clock.Now().Add(-time.Second)), "readback retained the proposed timestamp")
	assert.Equal(t, []string{"clean", "stage", "commit"}, cacheOperations(h.broker))
}

func TestNodeCacheSafeFailuresFitMessageBudget(t *testing.T) {
	for _, cause := range []error{errCacheSizeLimit, errCacheConflict, errCacheWithdrawn, errCacheLegacy, errCacheInvalidCopy, errCacheDiskFull, errCacheStorageRead, errCacheInterrupted, errCacheAccounting, context.DeadlineExceeded, errCacheUnavailable} {
		encoded, err := json.Marshal(cacheSafeFailure(cause).Error())
		require.NoError(t, err)
		assert.LessOrEqual(t, len(encoded)-2, snapshotv1alpha1.NodeCacheMaxMessageLength)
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
	h.call("stage")
	h.call("commit")
	h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
	live := &snapshotv1alpha1.SnapshotNodeCache{}
	require.NoError(t, h.client.Get(context.Background(), client.ObjectKey{Name: "node-a"}, live))
	assert.Equal(t, obj.Spec, live.Spec)
}

func TestNodeCacheRejectsUnpublishedContent(t *testing.T) {
	for _, kind := range []string{"legacy", "wrong UID", "unready", "missing handle", "duplicate", "multiple containers"} {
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
			case "multiple containers":
				content.Spec.Source.PodRef.Containers = append(content.Spec.Source.PodRef.Containers, "other")
				content.Status.Storage.Artifacts = append(content.Status.Storage.Artifacts, snapshotv1alpha1.PublishedContainerArtifact{ContainerName: "other", ArtifactHandle: "second-opaque"})
			}
			h := newCacheHarness(t, obj, content, interceptor.Funcs{})
			// The attempt must fail even when Abort is unavailable.
			h.broker.abort = func(context.Context) error { return errors.New("broker unavailable") }
			h.start()
			if kind == "multiple containers" {
				request := h.call("stage")
				assert.Equal(t, content.Status.Storage.Artifacts, request.request.Publications)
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

func TestNodeCacheRestartInterruptedAttempt(t *testing.T) {
	for _, complete := range []bool{false, true} {
		t.Run(map[bool]string{false: "absent", true: "already published"}[complete], func(t *testing.T) {
			obj, content := cacheFixture(true)
			row := cachePending(obj.Spec.Snapshots[0], nil)
			row.State = snapshotv1alpha1.NodeCacheCopyFilling
			row.ArtifactUID = "content-uid"
			row.Attempts = 2
			obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{*row}
			h := newCacheHarness(t, obj, content, interceptor.Funcs{})
			if complete {
				writeManagedCopy(t, h.controller.basePath, "content-uid", "content-uid", "main")
			}
			h.start()
			h.call("clean")
			state := snapshotv1alpha1.NodeCacheCopyFailed
			if complete {
				state = snapshotv1alpha1.NodeCacheCopyReady
			}
			status := h.status(cacheHasState(state))
			r := cacheRow(status, "content-uid")
			if complete {
				assert.Equal(t, "content-uid", r.ArtifactUID)
				assert.Zero(t, r.Attempts)
			} else {
				assert.Empty(t, r.ArtifactUID)
				assert.Equal(t, int32(3), r.Attempts)
				assert.Equal(t, snapshotv1alpha1.NodeCacheCopyRetriesExhausted, r.Reason)
			}
		})
	}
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

func TestNodeCacheLostCommitReplyVerifiesPublishedTree(t *testing.T) {
	obj, content := cacheFixture(true)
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
		return errors.New("commit reply lost")
	}
	h.start()
	h.call("stage")
	h.call("commit")
	h.call("abort")
	ready := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
	assert.Positive(t, ready.Status.Used.Value())
	assert.Zero(t, cacheRow(ready, "content-uid").Attempts)
	assert.Equal(t, "content-uid", cacheRow(ready, "content-uid").ArtifactUID)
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

func TestNodeCacheSizeRefusalDoesNotSpendAttempt(t *testing.T) {
	for _, size := range []uint64{1 << 20, (1 << 20) + 1} {
		t.Run(resource.NewQuantity(int64(size), resource.DecimalSI).String(), func(t *testing.T) {
			obj, content := cacheFixture(true)
			h := newCacheHarness(t, obj, content, interceptor.Funcs{})
			h.broker.stage = func(context.Context, FillRequest) (uint64, error) { return size, nil }
			h.start()
			h.call("stage")
			if size == 1<<20 {
				h.call("commit")
				h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
				return
			}
			h.call("abort")
			failed := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyFailed))
			row := cacheRow(failed, "content-uid")
			assert.Equal(t, snapshotv1alpha1.NodeCacheCopySizeLimit, row.Reason)
			assert.Zero(t, row.Attempts)
		})
	}
}

func TestNodeCacheCapacityTurnoverKeepsOwnedRows(t *testing.T) {
	obj, content := cacheFixture(false)
	for i := range snapshotv1alpha1.NodeCacheMaxSnapshots {
		obj.Status.Snapshots = append(obj.Status.Snapshots, snapshotv1alpha1.NodeCacheSnapshotStatus{ContentUID: fmt.Sprintf("old-%03d", i), State: snapshotv1alpha1.NodeCacheCopyReady, Size: resource.NewQuantity(1, resource.BinarySI)})
	}
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	h.start()
	status := h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool { return o.Status.UpdatedAt != nil })
	assert.Len(t, status.Status.Snapshots, snapshotv1alpha1.NodeCacheMaxSnapshots)
	assert.Equal(t, int64(500), status.Status.Used.Value())
}

func TestNodeCachePublicationAfterWithdrawalRetainsOwnership(t *testing.T) {
	obj, content := cacheFixture(true)
	h := newCacheHarness(t, obj, content, interceptor.Funcs{})
	release := make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })
	h.broker.commit = func(context.Context, string) error { <-release; return nil }
	removed := make(chan struct{})
	var finish sync.Once
	defer finish.Do(func() { close(removed) })
	h.broker.delete = func(ctx context.Context, _, _ string) error {
		select {
		case <-removed:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	h.start()
	h.call("commit")
	h.edit(func(o *snapshotv1alpha1.SnapshotNodeCache) { withdrawCacheGrant(o); o.Spec.Snapshots = nil })
	once.Do(func() { close(release) })
	assert.Equal(t, "content-uid", h.call("delete").uid)
	ready := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyRemoving))
	assert.Empty(t, ready.Spec.Snapshots)
	assert.Equal(t, int64(10), ready.Status.Used.Value())
	finish.Do(func() { close(removed) })
	cleaned := h.status(func(o *snapshotv1alpha1.SnapshotNodeCache) bool {
		return len(o.Status.Snapshots) == 0
	})
	assert.True(t, cleaned.Status.Used.IsZero())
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
			<-release
		}
		return cl.Get(ctx, key, obj, opts...)
	}})
	stageCancelled := make(chan struct{})
	h.broker.stage = func(ctx context.Context, _ FillRequest) (uint64, error) {
		<-ctx.Done()
		close(stageCancelled)
		return 0, ctx.Err()
	}
	h.start()
	h.call("stage")
	blocked.Store(true)
	h.controller.notify()
	select {
	case <-readStarted:
	case <-time.After(10 * time.Second):
		t.Fatal("live read not started")
	}
	h.tick(4 * time.Minute)
	select {
	case <-stageCancelled:
		t.Fatal("cancelled before contact deadline")
	default:
	}
	h.tick(time.Minute)
	select {
	case <-stageCancelled:
	case <-time.After(10 * time.Second):
		t.Fatal("hung read prevented cancellation")
	}
	blocked.Store(false)
	h.edit(withdrawCacheGrant)
	once.Do(func() { close(release) })
	h.call("abort")
	h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyPending))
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

func TestNodeCacheConflictAdoptsWithoutDownloadEvent(t *testing.T) {
	obj, content := cacheFixture(true)
	var readyStored atomic.Bool
	afterReady := make(chan struct{}, 1)
	var h *cacheHarness
	h = newCacheHarness(t, obj, content, interceptor.Funcs{
		Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, result client.Object, opts ...client.GetOption) error {
			if readyStored.Load() && ctx != h.queryContext {
				select {
				case afterReady <- struct{}{}:
				default:
				}
			}
			return cl.Get(ctx, key, result, opts...)
		},
		SubResourcePatch: func(ctx context.Context, cl client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			err := cl.SubResource(sub).Patch(ctx, obj, patch, opts...)
			if err == nil && cacheHasState(snapshotv1alpha1.NodeCacheCopyReady)(obj.(*snapshotv1alpha1.SnapshotNodeCache)) {
				readyStored.Store(true)
			}
			return err
		},
	})
	h.broker.stage = func(context.Context, FillRequest) (uint64, error) {
		path, err := nsmount.ResolveArtifactPath(h.controller.basePath, "content-uid", "main")
		if err != nil {
			return 0, err
		}
		if err = os.MkdirAll(path, 0o700); err != nil {
			return 0, err
		}
		if err = types.WriteManifest(path, &types.CheckpointManifest{Artifact: types.ArtifactManifest{ContentUID: "content-uid", ContainerName: "main"}}); err != nil {
			return 0, err
		}
		if err = markManagedCopy(path); err != nil {
			return 0, err
		}
		return 0, errCacheConflict
	}
	h.start()
	h.call("abort")
	h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
	select {
	case <-afterReady:
	case <-time.After(10 * time.Second):
		t.Fatal("Ready transition was not settled")
	}
	select {
	case event := <-h.events:
		t.Fatalf("adoption emitted %s", event.Reason)
	default:
	}
}

func (b *fakeCacheBroker) Delete(ctx context.Context, id, uid string) error {
	b.record(fakeCacheCall{operation: "delete", id: id, uid: uid})
	if b.delete != nil {
		return b.delete(ctx, id, uid)
	}
	return errCacheCopyInUse
}

// retryCall explicitly advances retry eligibility. Plain call never moves time.
func (h *cacheHarness) retryCall(operation string) fakeCacheCall {
	h.t.Helper()
	timer := time.NewTimer(10 * time.Second)
	defer timer.Stop()
	h.tick(time.Second)
	for {
		select {
		case call := <-h.broker.calls:
			if call.operation == operation {
				return call
			}
		case <-h.progress:
			h.tick(time.Second)
		case <-h.patches:
			h.tick(time.Second)
		case <-timer.C:
			h.t.Fatalf("expected retried broker %s", operation)
			return fakeCacheCall{}
		}
	}
}

func TestCacheEnqueueUsesNodeKey(t *testing.T) {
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
			c.enqueue(tc.object)
			select {
			case <-c.wake:
				assert.True(t, tc.want)
			default:
				assert.False(t, tc.want)
			}
		})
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
	h.broker.delete = func(context.Context, string, string) error {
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

func (b *fakeCacheBroker) StoreReady() bool { return !b.storeUnavailable }

func TestNodeCacheIdleRetriesDoNotPollTheAPI(t *testing.T) {
	for _, kind := range []string{"removal", "missing copy"} {
		t.Run(kind, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				obj, content := cacheReadyFixture()
				if kind == "removal" {
					obj.Spec.Snapshots = nil
				}
				var gets atomic.Int64
				h := newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if _, ok := obj.(*snapshotv1alpha1.SnapshotNodeCache); ok {
						gets.Add(1)
					}
					return cl.Get(ctx, key, obj, opts...)
				}})
				h.broker.delete = func(context.Context, string, string) error { return errCacheCopyInUse }
				h.start()
				h.call("clean")
				synctest.Wait()
				delay := 5 * time.Second
				if kind == "removal" {
					h.call("delete")
					for _, step := range []time.Duration{time.Second, 2 * time.Second} {
						h.clock.Step(step)
						synctest.Wait()
					}
					require.Equal(t, []string{"clean", "delete", "delete", "delete"}, cacheOperations(h.broker))
					delay = 3 * time.Second
				} else {
					denyCacheInspection(t, h, "ancestor")
					access := h.controller.RestoreAccess()
					access.ReportMissing(access.Lookup("content-uid"), "main")
					synctest.Wait()
				}
				before := gets.Load()
				for elapsed := time.Second; elapsed < delay; elapsed += time.Second {
					h.clock.Step(time.Second)
					synctest.Wait()
				}
				assert.Equal(t, before, gets.Load(), "deferred work must not trigger API polling")
				h.clock.Step(time.Second)
				synctest.Wait()
				assert.Greater(t, gets.Load(), before, "work must retry at its deadline")
				if kind == "removal" {
					assert.Equal(t, []string{"clean", "delete", "delete", "delete", "delete"}, cacheOperations(h.broker))
				}
			})
		})
	}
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
	if os.Geteuid() == 0 {
		t.Skip("requires an unprivileged user to deny filesystem reads")
	}
	obj, content := cacheFixture(false)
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

func TestNodeCacheFillStartsSoonAfterStoreBecomesReady(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(true)
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		h.broker.storeUnavailable = true
		h.start()
		h.call("clean")
		synctest.Wait()
		require.NotContains(t, cacheOperations(h.broker), "stage")
		h.broker.storeUnavailable = false
		for range 6 {
			h.clock.Step(time.Second)
			synctest.Wait()
			for _, call := range h.broker.recorded() {
				if call.operation == "stage" {
					return
				}
			}
		}
		require.Contains(t, cacheOperations(h.broker), "stage", "store readiness must start the fill within six seconds without a watch notification")
	})
}

func TestNodeCacheUnsyncedStoreDoesNotPollWithoutASource(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(false)
		var gets atomic.Int64
		h := newCacheHarness(t, obj, content, interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*snapshotv1alpha1.SnapshotNodeCache); ok {
				gets.Add(1)
			}
			return cl.Get(ctx, key, obj, opts...)
		}})
		h.broker.storeUnavailable = true
		h.start()
		select {
		case <-h.patches:
		case <-time.After(10 * time.Second):
			t.Fatal("initial accounting missing")
		}
		h.call("clean")
		synctest.Wait()
		before := gets.Load()
		for range 120 {
			h.clock.Step(time.Second)
			synctest.Wait()
		}
		require.Zero(t, gets.Load()-before, "a node without a source must not read while the stores sync")
	})
}
