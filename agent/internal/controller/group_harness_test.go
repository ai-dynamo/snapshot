// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	"github.com/go-logr/logr/testr"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
	clientgotesting "k8s.io/client-go/testing"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/ai-dynamo/snapshot/agent/internal/executor"
	"github.com/ai-dynamo/snapshot/agent/internal/group"
	"github.com/ai-dynamo/snapshot/agent/internal/lifecyclehooks"
	"github.com/ai-dynamo/snapshot/agent/internal/pagebroker"
	"github.com/ai-dynamo/snapshot/agent/internal/restorelogs"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/agent/internal/snapshotstore"
	agenttypes "github.com/ai-dynamo/snapshot/agent/internal/types"
	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/ai-dynamo/snapshot/coordinator"
	"github.com/ai-dynamo/snapshot/coordinator/coordinatortest"
)

type groupHarnessHooks struct {
	storage           *storeAccess
	restore           func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error)
	hookExec          lifecyclehooks.Execer
	hookHTTP          *http.Client
	stagingCapacity   func(string) (int64, error)
	stagingImageSize  func(string, []int) (int64, error)
	standalonePublish bool
	checkpoint        func(context.Context, CheckpointParams) (*pagebroker.PublishedArtifact, error)
	checkpointMember  func(context.Context, CheckpointParams) (executor.CheckpointResult, error)
	join              func(context.Context, coordinator.Config) (*group.Member, error)
	sessionConfig     func(context.Context, string, string, group.SessionNode) (coordinator.Config, error)
	postWait          func(context.Context, time.Duration) error
	restoreLogs       *restorelogs.Store
}

type groupHarness struct {
	hooks              groupHarnessHooks
	t                  *testing.T
	pods               *fake.Clientset
	dynamic            *dynamicfake.FakeDynamicClient
	snapshots          client.WithWatch
	config             *agenttypes.AgentConfig
	runtime            *fakeRuntime
	stops              *containerStops
	volumes            snapshotruntime.PodControlVolumes
	clock              *atomic.Pointer[time.Time]
	podDelivery        *watchGate
	snapshotDelivery   *watchGate
	groups             bool
	coordinator        *coordinatortest.Coordinator
	withoutProxy       bool
	restoreEnqueues    *queueAdds[client.ObjectKey]
	restoreCompletions *queueAdds[client.ObjectKey]
	captureEnqueues    *queueAdds[string]
	captureSchedules   chan captureSchedule
	joins              *atomic.Int32
	markers            *recordedRestoreVolumes
	results            *containerResults

	controller *NodeController
	ctx        context.Context
	cancel     context.CancelFunc
	done       chan struct{}
	runErr     error
}

type groupHarnessOption func(*groupHarness)

func withCoordinator(coordinator *coordinatortest.Coordinator) groupHarnessOption {
	return func(h *groupHarness) { h.coordinator = coordinator }
}

func withAttemptSession(uid types.UID) groupHarnessOption {
	return func(h *groupHarness) { h.coordinator = ensureSession(h.t, uid, captureMemberIDs) }
}

func withoutProxy(enabled bool) groupHarnessOption {
	return func(h *groupHarness) { h.withoutProxy = enabled }
}

func withPodGroups(enabled bool) groupHarnessOption {
	return func(h *groupHarness) { h.groups = enabled }
}

func newRestoreHarness(t *testing.T, group *restoreGroup, opts ...groupHarnessOption) *groupHarness {
	t.Helper()
	h := newGroupHarness(t, opts...)
	h.seedRestore(group)
	return h
}

func newCaptureHarness(t *testing.T, group *captureGroup, opts ...groupHarnessOption) *groupHarness {
	t.Helper()
	h := newGroupHarness(t, opts...)
	h.config.NodeName = "node-a"
	h.apply(group.objects()...)
	return h
}

func newGroupHarness(t *testing.T, opts ...groupHarnessOption) *groupHarness {
	t.Helper()
	pods := fake.NewClientset()
	scheme := testScheme(t)
	tracker := clientgotesting.NewObjectTracker(scheme, serializer.NewCodecFactory(scheme).UniversalDecoder())
	snapshots := ctrlfake.NewClientBuilder().WithScheme(scheme).WithObjectTracker(tracker).
		WithStatusSubresource(&snapshotv1alpha1.PodSnapshotContent{}, &snapshotv1alpha1.PodGroupRestore{},
			&snapshotv1alpha1.PodGroupSnapshot{}, &snapshotv1alpha1.PodGroupSnapshotContent{}).
		Build()
	reader := interceptor.NewClient(snapshots, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if pod, ok := obj.(*corev1.Pod); ok {
				live, err := pods.CoreV1().Pods(key.Namespace).Get(ctx, key.Name, metav1.GetOptions{})
				if err == nil {
					live.DeepCopyInto(pod)
				}
				return err
			}
			return c.Get(ctx, key, obj, opts...)
		},
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			pod, ok := obj.(*corev1.Pod)
			if !ok {
				return c.Patch(ctx, obj, patch, opts...)
			}
			data, err := patch.Data(pod)
			if err != nil {
				return err
			}
			patchOptions := (&client.PatchOptions{}).ApplyOptions(opts)
			live, err := pods.CoreV1().Pods(pod.Namespace).Patch(ctx, pod.Name, patch.Type(), data, *patchOptions.AsPatchOptions())
			if err == nil {
				live.DeepCopyInto(pod)
			}
			return err
		},
	})
	storage, err := os.MkdirTemp("", "snapshot-group-")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(storage)) })
	stops := &containerStops{}
	podDelivery, snapshotDelivery := &watchGate{}, &watchGate{}
	pods.PrependWatchReactor("pods", func(action clientgotesting.Action) (bool, watch.Interface, error) {
		request := action.(clientgotesting.WatchActionImpl)
		source, err := pods.Tracker().Watch(action.GetResource(), action.GetNamespace(), request.GetListOptions())
		if err != nil {
			return true, nil, err
		}
		return true, forwardGroupWatch(source, podDelivery, func(event watch.Event) (watch.Event, bool) {
			return event, true
		}), nil
	})
	volumes := snapshotruntime.PodControlVolumes{PodsDir: t.TempDir()}
	h := &groupHarness{
		t: t, pods: pods, dynamic: watchSnapshotStore(tracker, snapshotDelivery), snapshots: reader,
		config:  &agenttypes.AgentConfig{NodeName: testNodeName, Storage: agenttypes.StorageSpec{Type: "pvc", BasePath: storage}},
		runtime: &fakeRuntime{resolveContainerPID: 7, terminateContainerFn: stops.stop},
		stops:   stops, volumes: volumes, joins: &atomic.Int32{}, markers: &recordedRestoreVolumes{PodControlVolumes: volumes},
		results: &containerResults{},
		clock:   &atomic.Pointer[time.Time]{}, podDelivery: podDelivery, snapshotDelivery: snapshotDelivery, groups: true, restoreCompletions: &queueAdds[client.ObjectKey]{},
	}
	for _, option := range opts {
		option(h)
	}
	return h
}

// watchSnapshotStore lets the typed fake and the dynamic informer see the
// same API writes. The watch converts typed records to the wire representation.
func watchSnapshotStore(tracker clientgotesting.ObjectTracker, delivery *watchGate) *dynamicfake.FakeDynamicClient {
	kinds := map[schema.GroupVersionResource]string{
		podSnapshotContentGVR: "PodSnapshotContentList",
		podGroupRestoreGVR:    "PodGroupRestoreList",
		snapshotstore.GVR:     "SnapshotStoreList",
	}
	dynamic := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), kinds)
	dynamic.PrependReactor("list", "*", func(action clientgotesting.Action) (bool, runtime.Object, error) {
		list := action.(clientgotesting.ListActionImpl)
		kind := list.GetKind()
		objects, err := tracker.List(list.GetResource(), kind, action.GetNamespace())
		if err != nil {
			return true, nil, err
		}
		listMeta, err := meta.ListAccessor(objects)
		if err != nil {
			return true, nil, err
		}
		result := &unstructured.UnstructuredList{}
		result.SetResourceVersion(listMeta.GetResourceVersion())
		result.SetGroupVersionKind(snapshotv1alpha1.GroupVersion.WithKind(kinds[list.GetResource()]))
		items, err := meta.ExtractList(objects)
		if err != nil {
			return true, nil, err
		}
		for _, item := range items {
			record, err := snapshotWatchRecord(item, kind)
			if err != nil {
				return true, nil, err
			}
			if list.GetListRestrictions().Labels.Matches(labels.Set(record.GetLabels())) {
				result.Items = append(result.Items, *record)
			}
		}
		return true, result, nil
	})
	dynamic.PrependWatchReactor("*", func(action clientgotesting.Action) (bool, watch.Interface, error) {
		request := action.(clientgotesting.WatchActionImpl)
		source, err := tracker.Watch(request.GetResource(), request.GetNamespace(), request.GetListOptions())
		if err != nil {
			return true, nil, err
		}
		kind := snapshotv1alpha1.GroupVersion.WithKind(kinds[request.GetResource()])
		kind.Kind = kind.Kind[:len(kind.Kind)-len("List")]
		return true, forwardGroupWatch(source, delivery, func(event watch.Event) (watch.Event, bool) {
			record, err := snapshotWatchRecord(event.Object, kind)
			if err != nil {
				return watch.Event{Type: watch.Error, Object: &metav1.Status{Message: err.Error()}}, true
			}
			event.Object = record
			return event, request.GetWatchRestrictions().Labels.Matches(labels.Set(record.GetLabels()))
		}), nil
	})
	return dynamic
}

// watchGate pauses only watch delivery. Lists and live reads stay available.
type watchGate struct{ paused atomic.Pointer[chan struct{}] }

func (g *watchGate) hold(t *testing.T) func() {
	t.Helper()
	release := make(chan struct{})
	require.True(t, g.paused.CompareAndSwap(nil, &release), "watch is already held")
	open := sync.OnceFunc(func() {
		g.paused.Store(nil)
		close(release)
	})
	t.Cleanup(open)
	return open
}

// forwardGroupWatch cancels a paused or blocked send when the informer stops.
func forwardGroupWatch(source watch.Interface, gate *watchGate, filter watch.FilterFunc) watch.Interface {
	events := make(chan watch.Event)
	forward := watch.NewProxyWatcher(events)
	go func() {
		defer source.Stop()
		defer close(events)
		for {
			var event watch.Event
			select {
			case <-forward.StopChan():
				return
			case next, ok := <-source.ResultChan():
				if !ok {
					return
				}
				event = next
			}
			if pending := gate.paused.Load(); pending != nil {
				select {
				case <-forward.StopChan():
					return
				case <-*pending:
				}
			}
			if event, keep := filter(event); keep {
				select {
				case <-forward.StopChan():
					return
				case events <- event:
				}
			}
		}
	}()
	return forward
}

func snapshotWatchRecord(item runtime.Object, kind schema.GroupVersionKind) (*unstructured.Unstructured, error) {
	fields, err := runtime.DefaultUnstructuredConverter.ToUnstructured(item)
	if err != nil {
		return nil, err
	}
	record := &unstructured.Unstructured{Object: fields}
	record.SetGroupVersionKind(kind)
	return record, nil
}

// apply writes the fake API only. Read or wait for a specific informer field
// before stepping if the test needs an update to have reached the cache.
func (h *groupHarness) apply(objects ...client.Object) {
	h.t.Helper()
	for _, obj := range objects {
		if pod, ok := obj.(*corev1.Pod); ok {
			pods := h.pods.CoreV1().Pods(pod.Namespace)
			_, err := pods.Get(h.t.Context(), pod.Name, metav1.GetOptions{})
			if apierrors.IsNotFound(err) {
				_, err = pods.Create(h.t.Context(), pod, metav1.CreateOptions{})
			} else if err == nil {
				_, err = pods.Update(h.t.Context(), pod, metav1.UpdateOptions{})
			}
			require.NoError(h.t, err)
			continue
		}
		current := obj.DeepCopyObject().(client.Object)
		err := h.snapshots.Get(h.t.Context(), client.ObjectKeyFromObject(obj), current)
		if apierrors.IsNotFound(err) {
			require.NoError(h.t, h.snapshots.Create(h.t.Context(), obj))
			continue
		}
		require.NoError(h.t, err)
		updated := obj.DeepCopyObject().(client.Object)
		updated.SetResourceVersion(current.GetResourceVersion())
		require.NoError(h.t, h.snapshots.Update(h.t.Context(), updated))
		status := obj.DeepCopyObject().(client.Object)
		status.SetResourceVersion(updated.GetResourceVersion())
		require.NoError(h.t, h.snapshots.Status().Update(h.t.Context(), status))
	}
}

func (h *groupHarness) seedRestore(group *restoreGroup) {
	h.t.Helper()
	h.apply(group.captured, group.restore)
	for _, content := range group.contents {
		h.apply(content)
	}
	owners := make(map[string]string, len(group.pods))
	h.runtime.resolveContainerPIDs = make(map[string]int, len(group.pods))
	for rank, pod := range group.pods {
		h.apply(pod)
		mountTestRestoreVolume(h.t, h.volumes, string(pod.UID))
		if status := containerStatus(pod, "engine"); status != nil {
			id := snapshotruntime.StripCRIScheme(status.ContainerID)
			owners[id] = string(pod.UID)
			h.runtime.resolveContainerPIDs[id] = 7 + rank
		}
	}
	rt := h.runtime
	h.runtime.podUIDFn = func(_ context.Context, id string) (string, error) {
		if rt.podUID != "" {
			return rt.podUID, nil
		}
		if owner := owners[id]; owner != "" {
			return owner, nil
		}
		return "", status.Error(codes.NotFound, "the runtime has no recorded container")
	}
}

func (h *groupHarness) holdSnapshotUpdates() func() { return h.snapshotDelivery.hold(h.t) }
func (h *groupHarness) holdPodUpdates() func()      { return h.podDelivery.hold(h.t) }

func (h *groupHarness) restoreRetries(pod *corev1.Pod) int {
	return h.controller.restoreQueue.NumRequeues(client.ObjectKeyFromObject(pod))
}

func (h *groupHarness) savedPod(pod *corev1.Pod) (*corev1.Pod, error) {
	return h.pods.CoreV1().Pods(pod.Namespace).Get(h.t.Context(), pod.Name, metav1.GetOptions{})
}

func (h *groupHarness) captureRetryCount(name string) int {
	return h.controller.captureQueue.NumRequeues(name)
}

func (h *groupHarness) observedContent(content *snapshotv1alpha1.PodSnapshotContent, matches func(*snapshotv1alpha1.PodSnapshotContent) bool) {
	h.t.Helper()
	require.Eventually(h.t, func() bool {
		cached, err := h.controller.cachedContent(content.Name)
		return err == nil && cached != nil && cached.UID == content.UID && matches(cached)
	}, 5*time.Second, time.Millisecond)
}

func (h *groupHarness) liveContent(name string) *snapshotv1alpha1.PodSnapshotContent {
	h.t.Helper()
	live := &snapshotv1alpha1.PodSnapshotContent{}
	require.NoError(h.t, h.snapshots.Get(h.t.Context(), client.ObjectKey{Name: name}, live))
	return live
}

// setup installs scripted dependencies before the production controller uses them.
func (h *groupHarness) setup() *groupHarnessHooks {
	h.t.Helper()
	require.Nil(h.t, h.controller, "configure scripted dependencies before starting the controller")
	return &h.hooks
}

func (h *groupHarness) setSnapshotClient(reader client.WithWatch) {
	h.t.Helper()
	require.Nil(h.t, h.controller, "install API faults before starting the controller")
	h.snapshots = reader
}

// prependPodReactor serializes fault installation with fake API calls.
// Workers in stepped tests are held, but their informers can still list.
func (h *groupHarness) prependPodReactor(verb string, reaction clientgotesting.ReactionFunc) {
	h.pods.Lock()
	defer h.pods.Unlock()
	h.pods.PrependReactor(verb, "pods", reaction)
}

// configureAgent changes an agent option before the production constructor reads it.
func (h *groupHarness) configureAgent() *agenttypes.AgentConfig {
	h.t.Helper()
	require.Nil(h.t, h.controller, "configure agent options before starting the controller")
	return h.config
}

// step starts the real informers and keeps the workers paused so a test can
// drive one or more queue keys explicitly.
func (h *groupHarness) step() {
	w, ready := h.buildController()
	w.restoreQueue = holdWorkers(w.restoreQueue)
	w.captureQueue = holdWorkers(w.captureQueue)
	h.runController(w, ready)
	if h.groups {
		require.Eventually(h.t, w.groupRestore.synced, 5*time.Second, time.Millisecond)
	}
}

// start starts the informers and lets Run dispatch both queues.
func (h *groupHarness) start() {
	w, ready := h.buildController()
	h.runController(w, ready)
}

func (h *groupHarness) buildController() (*NodeController, <-chan struct{}) {
	h.t.Helper()
	require.Nil(h.t, h.controller, "start a new controller with crash")
	ready := make(chan struct{})
	var signalReady sync.Once
	testLog := testr.New(h.t)
	var logMu sync.Mutex
	logOpen := true
	// Standalone workers can outlive Run. Stop calling the test logger before
	// the test returns, including when a worker logs while cleanup runs.
	h.t.Cleanup(func() {
		logMu.Lock()
		defer logMu.Unlock()
		logOpen = false
	})
	log := funcr.New(func(prefix, message string) {
		logMu.Lock()
		defer logMu.Unlock()
		if !logOpen {
			return
		}
		testLog.Info(prefix + message)
		// Run has no readiness signal after cache sync and worker startup.
		if strings.Contains(message, "PodSnapshot node controller started and caches synced") {
			signalReady.Do(func() { close(ready) })
		}
	}, funcr.Options{Verbosity: 1})
	w := newDefaultController(h.config, h.pods, h.snapshots, h.dynamic, h.runtime, noopInjector{}, log)
	w.podVolumes = h.markers
	w.writeRestoreSentinelFn = h.results.write
	w.restoreSentinelExistsFn = h.results.exists
	hooks := h.hooks
	// These scenarios supply work orders and publications directly.
	w.snapshotBoundFn = snapshotAlwaysBound
	w.storage = storeAccess{}
	if hooks.storage != nil {
		w.storage = *hooks.storage
	}
	w.manifests.fetch = nil
	if hooks.hookHTTP != nil {
		w.hookHTTP = hooks.hookHTTP
	}
	if hooks.hookExec != nil {
		w.hookExec = hooks.hookExec
	}
	if hooks.stagingCapacity != nil {
		w.staging.capacity = hooks.stagingCapacity
	}
	if hooks.stagingImageSize != nil {
		w.staging.minimumSize = hooks.stagingImageSize
	}
	if hooks.checkpoint != nil {
		w.checkpointFn = hooks.checkpoint
	}
	if hooks.checkpointMember != nil {
		w.checkpointMemberFn = hooks.checkpointMember
	}
	if hooks.standalonePublish {
		w.writeRestoreSentinelFn = func(int, string, []byte) error { return nil }
		w.restoreSentinelExistsFn = func(int, string) (bool, error) { return false, nil }
		w.controlSentinelExistsFn = func(int, string) (bool, error) { return false, nil }
	}
	if h.withoutProxy {
		w.RestoreWithoutProxy()
	}
	if hooks.restore != nil {
		w.restoreFn = hooks.restore
	}
	if hooks.restoreLogs != nil {
		w.restoreLogs = hooks.restoreLogs
	}
	w.nowFn = func() time.Time {
		if now := h.clock.Load(); now != nil {
			return *now
		}
		return time.Now()
	}
	if h.groups {
		w.EnablePodGroups(group.DiscoveryConfig{Selector: labels.Nothing()})
		join := hooks.join
		sessionServer := h.coordinator
		if join == nil {
			join = group.Join
		}
		w.podGroups.joiner = &testGroupJoiner{
			config: func(ctx context.Context, attempt, member string, sessionNode group.SessionNode) (coordinator.Config, error) {
				h.joins.Add(1)
				if hooks.sessionConfig != nil {
					return hooks.sessionConfig(ctx, attempt, member, sessionNode)
				}
				node, err := sessionNode.Node(ctx)
				if err != nil {
					return coordinator.Config{}, err
				}
				if node != h.config.NodeName {
					return coordinator.Config{}, fmt.Errorf("coordinator session node is %q", node)
				}
				if sessionServer == nil {
					if hooks.join != nil {
						return coordinator.Config{Attempt: attempt, Member: member}, nil
					}
					return coordinator.Config{}, errors.New("no coordinator in this scenario")
				}
				return sessionServer.Config(types.UID(attempt), member), nil
			},
			join: join,
		}
	}
	if hooks.postWait != nil {
		w.postRestoreWaitFn = hooks.postWait
	}

	capture := &recordedQueue[string]{TypedRateLimitingInterface: w.captureQueue, additions: h.captureEnqueues}
	if schedules := h.captureSchedules; schedules != nil {
		capture.addAfter = func(name string, delay time.Duration) {
			select {
			case schedules <- captureSchedule{name: name, delay: delay}:
			default:
			}
			capture.TypedRateLimitingInterface.AddAfter(name, delay)
		}
	}
	w.captureQueue = capture
	w.requeueCaptureFn = capture.AddAfter
	w.restoreQueue = &recordedQueue[client.ObjectKey]{TypedRateLimitingInterface: w.restoreQueue, additions: h.restoreEnqueues, completions: h.restoreCompletions}
	return w, ready
}

func (h *groupHarness) runController(w *NodeController, ready <-chan struct{}) {
	h.t.Helper()
	h.ctx, h.cancel = context.WithCancel(h.t.Context())
	finished := make(chan struct{})
	h.done = finished
	h.controller = w
	go func() {
		defer close(finished)
		h.runErr = w.Run(h.ctx)
	}()
	h.t.Cleanup(func() {
		h.cancel()
		select {
		case <-finished:
		case <-time.After(5 * time.Second):
			h.t.Error("controller did not shut down")
		}
	})
	select {
	case <-ready:
	case <-finished:
		require.NoError(h.t, h.runErr)
		select {
		case <-ready:
		default:
			h.t.Fatal("controller exited before startup")
		}
	case <-time.After(5 * time.Second):
		h.t.Fatal("controller did not sync")
	}
}

type captureSchedule struct {
	name  string
	delay time.Duration
}

type queueAdds[T comparable] struct {
	mu     sync.Mutex
	counts map[T]int
}

func (a *queueAdds[T]) count(key T) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.counts[key]
}

type recordedQueue[T comparable] struct {
	workqueue.TypedRateLimitingInterface[T]
	additions   *queueAdds[T]
	completions *queueAdds[T]
	addAfter    func(T, time.Duration)
}

func (a *queueAdds[T]) add(key T) {
	if a == nil {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.counts == nil {
		a.counts = make(map[T]int)
	}
	a.counts[key]++
}

func (q *recordedQueue[T]) Add(key T) {
	q.TypedRateLimitingInterface.Add(key)
	q.additions.add(key)
}

func (q *recordedQueue[T]) Done(key T) {
	q.TypedRateLimitingInterface.Done(key)
	q.completions.add(key)
}

func (q *recordedQueue[T]) AddAfter(key T, delay time.Duration) {
	if q.addAfter != nil {
		q.addAfter(key, delay)
		return
	}
	q.TypedRateLimitingInterface.AddAfter(key, delay)
}

// heldWorkerQueue keeps Run's workers from competing with a synchronous step.
// The queue still owns rate limiting and event delivery.
type heldWorkerQueue[T comparable] struct {
	workqueue.TypedRateLimitingInterface[T]
	closed chan struct{}
	once   sync.Once
}

func holdWorkers[T comparable](queue workqueue.TypedRateLimitingInterface[T]) *heldWorkerQueue[T] {
	return &heldWorkerQueue[T]{TypedRateLimitingInterface: queue, closed: make(chan struct{})}
}

func (q *heldWorkerQueue[T]) Get() (_ T, shutdown bool) {
	<-q.closed
	return *new(T), true
}

func (q *heldWorkerQueue[T]) ShutDown() {
	q.once.Do(func() { close(q.closed) })
	q.TypedRateLimitingInterface.ShutDown()
}

func (h *groupHarness) observedAttempt(attempt *snapshotv1alpha1.PodGroupRestore, matches func(*snapshotv1alpha1.PodGroupRestore) bool) {
	h.t.Helper()
	require.Eventually(h.t, func() bool {
		cached, found, err := cachedGroupRestore(h.controller.groupRestore.attempts, attempt.Namespace, attempt.UID)
		return err == nil && found && matches(cached)
	}, 5*time.Second, time.Millisecond)
}

func (h *groupHarness) condition(name, conditionType string) *corev1.PodCondition {
	h.t.Helper()
	live, err := h.pods.CoreV1().Pods("inference").Get(h.t.Context(), name, metav1.GetOptions{})
	require.NoError(h.t, err)
	return restorePodCondition(live, conditionType)
}

func (h *groupHarness) observed(pod *corev1.Pod, matches func(*corev1.Pod) bool) {
	h.t.Helper()
	require.Eventually(h.t, func() bool {
		cached, err := h.controller.restorePodLister.Pods(pod.Namespace).Get(pod.Name)
		return err == nil && cached.UID == pod.UID && matches(cached)
	}, 5*time.Second, time.Millisecond)
}

// hasPendingRestore detects leaks keyed by a deleted Pod's UID. A replacement
// has a different UID and could never observe the old entry at the API boundary.
func (h *groupHarness) hasPendingRestore(pod *corev1.Pod) bool {
	worker := h.controller.groupRestore
	return worker.pendingRestoreStop(pod) != nil || worker.pendingRestoreOutcome(pod) != nil
}

func (h *groupHarness) observedPodDeleted(pod *corev1.Pod) {
	h.t.Helper()
	require.Eventually(h.t, func() bool {
		_, err := h.controller.restorePodLister.Pods(pod.Namespace).Get(pod.Name)
		return apierrors.IsNotFound(err)
	}, 5*time.Second, time.Millisecond)
}

func (h *groupHarness) reconcile(pod *corev1.Pod) bool {
	h.t.Helper()
	key := client.ObjectKeyFromObject(pod)
	h.controller.processRestoreQueueItem(h.ctx, key)
	return h.restoreRetries(pod) > 0
}

// reconcileTargets steps distinct queue keys concurrently for the barriers
// that require more than one member. Each step still uses the production worker.
func (h *groupHarness) reconcileTargets(pods []*corev1.Pod) []bool {
	h.t.Helper()
	retries := make([]bool, len(pods))
	var workers sync.WaitGroup
	for i, pod := range pods {
		workers.Go(func() { retries[i] = h.reconcile(pod) })
	}
	workers.Wait()
	return retries
}

func (h *groupHarness) captureMembers(contents []*snapshotv1alpha1.PodSnapshotContent) {
	h.t.Helper()
	var workers sync.WaitGroup
	for _, content := range contents {
		workers.Go(func() { h.capture(content.Name) })
	}
	workers.Wait()
}

// captureRetryDelay dispatches one key actually delivered by the queue.
func (h *groupHarness) captureRetryDelay(content *snapshotv1alpha1.PodSnapshotContent) time.Duration {
	h.t.Helper()
	queue := h.controller.captureQueue.(*heldWorkerQueue[string]).TypedRateLimitingInterface
	start := time.Now()
	key, shutdown := queue.Get()
	require.False(h.t, shutdown)
	require.Equal(h.t, content.Name, key)
	delay := time.Since(start)
	h.capture(content.Name)
	return delay
}

func (h *groupHarness) capture(name string) {
	h.t.Helper()
	h.controller.processCaptureQueueItem(h.ctx, name)
}

func (h *groupHarness) live(pod *corev1.Pod) *corev1.Pod {
	h.t.Helper()
	live, err := h.pods.CoreV1().Pods(pod.Namespace).Get(h.t.Context(), pod.Name, metav1.GetOptions{})
	require.NoError(h.t, err)
	return live
}

func (h *groupHarness) beforePodUID(before func()) {
	prior := h.runtime.podUIDFn
	h.runtime.podUIDFn = func(ctx context.Context, id string) (string, error) {
		before()
		return prior(ctx, id)
	}
}

func (h *groupHarness) at(now time.Time) {
	h.clock.Store(&now)
}

func (h *groupHarness) observeStart(pod *corev1.Pod, container, id string) {
	h.controller.RestoreContainerStarted(client.ObjectKeyFromObject(pod), pod.UID, container, id)
}

func (h *groupHarness) release(pod *corev1.Pod, id string) {
	h.t.Helper()
	data := podcontract.FormatRestoreComplete(podcontract.RestoreComplete{PID: 42, Attempt: restoreGroupUID, ContainerID: id})
	require.NoError(h.t, h.volumes.Write(h.t.Context(), string(pod.UID), "engine", podcontract.RestoreCompleteFile, data))
}

func (h *groupHarness) marker(pod *corev1.Pod, name string) ([]byte, error) {
	return h.volumes.Read(string(pod.UID), "engine", name)
}

// containerResults stands in for StatusDirPath in each restore
// container, keyed by the container's host PID.
type containerResults struct {
	mu      sync.Mutex
	files   map[int]map[string]string
	written []string
}

func (r *containerResults) seed(pid int, name, data string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.files == nil {
		r.files = map[int]map[string]string{}
	}
	if r.files[pid] == nil {
		r.files[pid] = map[string]string{}
	}
	r.files[pid][name] = data
}

func (r *containerResults) write(pid int, name string, data []byte) error {
	r.seed(pid, name, string(data))
	r.mu.Lock()
	defer r.mu.Unlock()
	r.written = append(r.written, fmt.Sprintf("%d/%s", pid, name))
	return nil
}

func (r *containerResults) exists(pid int, name string) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	_, ok := r.files[pid][name]
	return ok, nil
}

func (r *containerResults) get(pid int, name string) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.files[pid][name]
}

func (r *containerResults) writes() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.written)
}

func (h *groupHarness) stop() {
	h.t.Helper()
	h.cancel()
	select {
	case <-h.done:
	case <-time.After(5 * time.Second):
		h.t.Fatal("controller did not stop")
	}
	require.NoError(h.t, h.runErr)
}

func (h *groupHarness) crash() *groupHarness {
	h.t.Helper()
	h.stop()
	restarted := *h
	restarted.controller = nil
	restarted.step()
	return &restarted
}

func podActionVerbs(pods *fake.Clientset) []string {
	var verbs []string
	for _, action := range pods.Actions() {
		if action.GetResource().Resource == "pods" && action.GetVerb() != "list" && action.GetVerb() != "watch" {
			verbs = append(verbs, action.GetVerb())
		}
	}
	return verbs
}
