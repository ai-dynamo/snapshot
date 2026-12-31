// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	"github.com/go-logr/logr/testr"
	specs "github.com/opencontainers/runtime-spec/specs-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	ktypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	corev1listers "k8s.io/client-go/listers/core/v1"
	clientgotesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"
	clocktesting "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/ai-dynamo/snapshot/agent/internal/executor"
	"github.com/ai-dynamo/snapshot/agent/internal/group"
	"github.com/ai-dynamo/snapshot/agent/internal/nsmount"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/agent/internal/targetstatus"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/ai-dynamo/snapshot/coordinator"
)

const (
	testNodeName    = "test-node"
	testContainerID = "test-container"
)

type fakeRuntime struct {
	mu                   sync.Mutex
	containerIDByPod     string
	resolvedContainerIDs []string
	resolveContainerPID  int
	resolveContainerPIDs map[string]int
	resolveContainerFn   func(context.Context, string) (int, *specs.Spec, error)
	terminateContainerFn func(context.Context, string) error
	containerStateFn     func(context.Context, string) (runtimeapi.ContainerState, error)
	// podUID is the Pod's UID on the node, as the runtime reports it.
	podUID   string
	podUIDFn func(context.Context, string) (string, error)
	// sandboxIPs are the IPs of the Pod's sandbox, sandboxID its ID (defaulting
	// to "sandbox-1" when sandboxIPs is non-empty), and sandboxPodUIDs the Pod
	// UIDs they were asked for. containerSandboxID overrides the sandbox ID
	// reported for destination containers; when empty, it matches sandboxID.
	sandboxID             string
	sandboxIPs            []string
	sandboxPodUIDs        []string
	containerSandboxID    string
	containerSandboxErr   error
	containerSandboxCalls []string
	// exited holds the IDs of containers that no longer run; every other
	// container runs.
	exited       map[string]bool
	runningErr   error
	runningCalls int
}

func (r *fakeRuntime) ContainerRunning(_ context.Context, id string) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.runningCalls++
	if r.runningErr != nil {
		return false, r.runningErr
	}
	return !r.exited[id], nil
}

func (r *fakeRuntime) exit(id string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.exited == nil {
		r.exited = map[string]bool{}
	}
	r.exited[id] = true
}

var _ snapshotruntime.Runtime = (*fakeRuntime)(nil)

func (r *fakeRuntime) ResolveContainer(ctx context.Context, id string) (int, *specs.Spec, error) {
	if r.resolveContainerFn != nil {
		return r.resolveContainerFn(ctx, id)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.resolvedContainerIDs = append(r.resolvedContainerIDs, id)
	if r.resolveContainerPID > 0 {
		pid := r.resolveContainerPID
		if mapped, ok := r.resolveContainerPIDs[id]; ok {
			pid = mapped
		}
		return pid, &specs.Spec{}, nil
	}
	return 0, nil, errors.New("not implemented")
}

func (r *fakeRuntime) ResolveContainerIDByPod(_ context.Context, _, _, _ string) (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.containerIDByPod != "" {
		return r.containerIDByPod, nil
	}
	return "", errors.New("not implemented")
}

func (r *fakeRuntime) ResolveContainerByPod(_ context.Context, _, _, _ string) (int, *specs.Spec, error) {
	return 0, nil, errors.New("not implemented")
}

func (r *fakeRuntime) ResolveContainerImageID(_ context.Context, _ string) (string, error) {
	return "", errors.New("not implemented")
}

func (r *fakeRuntime) ResolveContainerPodUID(ctx context.Context, id string) (string, error) {
	if r.podUIDFn != nil {
		return r.podUIDFn(ctx, id)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.podUID != "" {
		return r.podUID, nil
	}
	return "", errors.New("the runtime cannot identify the Pod UID")
}

func (r *fakeRuntime) ResolvePodSandboxIPs(_ context.Context, podUID string) (string, []string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.sandboxPodUIDs = append(r.sandboxPodUIDs, podUID)
	if len(r.sandboxIPs) != 0 {
		id := r.sandboxID
		if id == "" {
			id = "sandbox-1"
		}
		return id, r.sandboxIPs, nil
	}
	return "", nil, errors.New("not implemented")
}

func (r *fakeRuntime) ResolveContainerSandboxID(_ context.Context, id string) (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.containerSandboxCalls = append(r.containerSandboxCalls, id)
	if r.containerSandboxErr != nil {
		return "", r.containerSandboxErr
	}
	if r.containerSandboxID != "" {
		return r.containerSandboxID, nil
	}
	if r.sandboxID != "" {
		return r.sandboxID, nil
	}
	if len(r.sandboxIPs) != 0 {
		return "sandbox-1", nil
	}
	return "", errors.New("not implemented")
}

func (r *fakeRuntime) ContainerState(ctx context.Context, id string) (runtimeapi.ContainerState, error) {
	if r.containerStateFn != nil {
		return r.containerStateFn(ctx, id)
	}
	return runtimeapi.ContainerState_CONTAINER_RUNNING, nil
}

func (r *fakeRuntime) TerminateContainer(ctx context.Context, id string) error {
	if r.terminateContainerFn != nil {
		return r.terminateContainerFn(ctx, id)
	}
	return errors.New("not implemented")
}

func (r *fakeRuntime) ExecSync(context.Context, string, []string, time.Duration) ([]byte, []byte, error) {
	return nil, nil, errors.New("not implemented")
}

func (r *fakeRuntime) Close() error { return nil }

type noopInjector struct{}

func (noopInjector) MountBundle(_ context.Context, _ int) (nsmount.MountPoint, error) {
	return noopMountPoint{}, nil
}

func (noopInjector) MountArtifact(_ context.Context, _ nsmount.MountPoint, _ string) (nsmount.MountPoint, error) {
	return noopMountPoint{}, nil
}

func (noopInjector) MountCuInterpose(context.Context, nsmount.MountPoint) (nsmount.MountPoint, error) {
	return noopMountPoint{}, nil
}

func (noopInjector) MountPageBroker(_ context.Context, _ nsmount.MountPoint, _ string) (nsmount.MountPoint, error) {
	return noopMountPoint{}, nil
}

type noopMountPoint struct{}

func (noopMountPoint) Unmount(context.Context) error { return nil }
func (noopMountPoint) Release() error                { return nil }
func (noopMountPoint) NsFd() *os.File                { return nil }

var _ executor.RestoreMounter = noopInjector{}

func TestNewDefaultControllerSetsDefaultOperations(t *testing.T) {
	w := newDefaultController(
		&types.AgentConfig{},
		fake.NewClientset(),
		nil,
		nil,
		&fakeRuntime{},
		noopInjector{},
		testr.New(t),
	)
	t.Cleanup(w.restoreQueue.ShutDown)
	t.Cleanup(w.retryStatusQueue.ShutDown)
	if w.checkpointFn == nil || w.restoreFn == nil || w.podVolumes == nil || w.restoreQueue == nil || w.retryStatusQueue == nil || w.retryStatusStore == nil {
		t.Fatal("default controller operations must be initialized")
	}
	if w.writeRestoreSentinelFn == nil ||
		w.restoreSentinelExistsFn == nil || w.controlSentinelExistsFn == nil || w.sendSignalFn == nil {
		t.Fatal("default controller must initialize standalone marker and signal operations")
	}
	if w.compatibility.compare == nil {
		t.Fatal("default controller must compare restore compatibility")
	}
}

func testScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(scheme))
	require.NoError(t, snapshotv1alpha1.AddToScheme(scheme))
	return scheme
}

func makeTestController(t *testing.T, pod *corev1.Pod, apiObjects ...runtime.Object) *NodeController {
	t.Helper()
	clientObjects := make([]runtime.Object, len(apiObjects))
	copy(clientObjects, apiObjects)
	clientBuilder := ctrlfake.NewClientBuilder().WithScheme(testScheme(t))
	for _, object := range clientObjects {
		clientBuilder = clientBuilder.WithRuntimeObjects(object)
	}
	coreObjects := []runtime.Object{}
	podIndexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	if pod != nil {
		coreObjects = append(coreObjects, pod)
		clientBuilder = clientBuilder.WithRuntimeObjects(pod)
		require.NoError(t, podIndexer.Add(pod))
	}
	clientBuilder = clientBuilder.WithStatusSubresource(&corev1.Pod{})
	cfg := &types.AgentConfig{
		NodeName: testNodeName,
		Storage:  types.StorageSpec{Type: "pvc", BasePath: t.TempDir()},
	}
	w := newDefaultController(cfg, fake.NewClientset(coreObjects...), clientBuilder.Build(), nil, &fakeRuntime{}, noopInjector{}, testr.New(t))
	w.podVolumes = &recordedRestoreVolumes{
		PodControlVolumes: snapshotruntime.PodControlVolumes{PodsDir: t.TempDir()},
		read:              func(string, string, string) ([]byte, error) { return nil, nil },
		write:             func(context.Context, string, string, string, []byte) error { return nil },
	}
	w.manifests.fetch = nil
	w.restorePodLister = corev1listers.NewPodLister(podIndexer)
	w.sendSignalFn = (&testNodeProcesses{}).Signal
	w.reviveGPUProcessesFn = (&testNodeProcesses{}).Revive
	w.groupStatus = targetstatus.NewWriter(w.clientset)
	w.writeRestoreSentinelFn = func(int, string, []byte) error { return nil }
	w.restoreSentinelExistsFn = func(int, string) (bool, error) { return false, nil }
	w.controlSentinelExistsFn = func(int, string) (bool, error) { return false, nil }
	// Set the clock and requeue as newDefaultController does.
	w.nowFn = time.Now
	w.requeueCaptureFn = w.captureQueue.AddAfter
	w.snapshotBoundFn = snapshotAlwaysBound
	w.storage = storeAccess{}
	w.podIPWaitTimeout = 0
	w.retryStatusQueue.ShutDown()
	w.retryStatusQueue = newRetryStatusQueue(time.Millisecond)
	t.Cleanup(w.restoreQueue.ShutDown)
	t.Cleanup(w.retryStatusQueue.ShutDown)
	t.Cleanup(w.captureQueue.ShutDown)
	w.memberCapture = w.newMemberCapture()
	return w
}

func lastPodStatusApply(t *testing.T, w *NodeController) clientgotesting.PatchAction {
	t.Helper()
	actions := w.clientset.(*fake.Clientset).Actions()
	for i := len(actions) - 1; i >= 0; i-- {
		patch, ok := actions[i].(clientgotesting.PatchAction)
		if ok && patch.GetSubresource() == "status" {
			return patch
		}
	}
	t.Fatal("no Pod status apply action found")
	return nil
}

func isFinalizerPatch(action clientgotesting.Action) bool {
	patch, ok := action.(clientgotesting.PatchAction)
	return ok && patch.GetSubresource() == "" && strings.Contains(string(patch.GetPatch()), `"finalizers"`)
}

func hasPodStatusApply(w *NodeController) bool {
	for _, action := range w.clientset.(*fake.Clientset).Actions() {
		if patch, ok := action.(clientgotesting.PatchAction); ok && patch.GetSubresource() == "status" {
			return true
		}
	}
	return false
}

func sawEventReason(clientset *fake.Clientset, reason string) bool {
	return eventForReason(clientset, reason) != nil
}

func eventForReason(clientset *fake.Clientset, reason string) *corev1.Event {
	events := eventsForReason(clientset, reason)
	if len(events) == 0 {
		return nil
	}
	return events[0]
}

// eventsForReason returns every event created under one reason, so a test can
// assert on how many there are and not only that there was one.
func eventsForReason(clientset *fake.Clientset, reason string) []*corev1.Event {
	var events []*corev1.Event
	for _, action := range clientset.Actions() {
		create, ok := action.(clientgotesting.CreateAction)
		if !ok || create.GetResource().Resource != "events" {
			continue
		}
		event, ok := create.GetObject().(*corev1.Event)
		if ok && event.Reason == reason {
			events = append(events, event)
		}
	}
	return events
}

func pendingRestoreReason(t *testing.T, err error) string {
	t.Helper()
	var pending *restorePendingError
	require.ErrorAs(t, err, &pending)
	return pending.reason
}

func restorePod(annotations map[string]string) *corev1.Pod {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "restore-worker",
			Namespace:   "inference",
			UID:         ktypes.UID("restore-pod-uid"),
			Annotations: annotations,
		},
		Spec: corev1.PodSpec{
			NodeName:   testNodeName,
			Containers: []corev1.Container{{Name: "main"}},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			Conditions: []corev1.PodCondition{{
				Type:   corev1.PodReady,
				Status: corev1.ConditionFalse,
			}},
			ContainerStatuses: []corev1.ContainerStatus{{
				Name:        "main",
				Ready:       true,
				ContainerID: "containerd://" + testContainerID,
				State:       corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
			}},
		},
	}
	snapshotName, restoreRequested := annotations[podcontract.RestoreFromAnnotation]
	_, hasExplicitMapping := annotations[podcontract.RestoreContainerMapAnnotation]
	if !restoreRequested || hasExplicitMapping {
		return pod
	}
	shaped, err := podcontract.Build(
		pod,
		podcontract.Request{
			SnapshotName:    snapshotName,
			SourceContainer: "main",
		},
		podcontract.Options{},
	)
	if err != nil {
		panic(err)
	}
	return shaped
}

func multiRestorePod() *corev1.Pod {
	pod := restorePod(map[string]string{
		podcontract.RestoreFromAnnotation:         "snapshot-a",
		podcontract.RestoreContainerMapAnnotation: "main=engine-0,main=engine-1",
	})
	pod.Spec.Volumes = []corev1.Volume{{
		Name:         podcontract.SnapshotControlVolumeName,
		VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
	}}
	pod.Spec.Containers = []corev1.Container{
		{
			Name: "engine-0",
			VolumeMounts: []corev1.VolumeMount{{
				Name:      podcontract.SnapshotControlVolumeName,
				MountPath: podcontract.SnapshotControlMountPath,
				SubPath:   "engine-0",
			}},
		},
		{
			Name: "engine-1",
			VolumeMounts: []corev1.VolumeMount{{
				Name:      podcontract.SnapshotControlVolumeName,
				MountPath: podcontract.SnapshotControlMountPath,
				SubPath:   "engine-1",
			}},
		},
	}
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{
		{Name: "engine-0", ContainerID: "containerd://engine-0-id", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}},
		{Name: "engine-1", ContainerID: "containerd://engine-1-id", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}},
	}
	shaped, err := podcontract.Build(
		pod,
		podcontract.Request{
			SnapshotName:    "snapshot-a",
			SourceContainer: "main",
			Mappings: []podcontract.ContainerMapping{
				{Source: "main", Destination: "engine-0"},
				{Source: "main", Destination: "engine-1"},
			},
		},
		podcontract.Options{},
	)
	if err != nil {
		panic(err)
	}
	return shaped
}

func processQueuedRestorePod(t *testing.T, w *NodeController, pod *corev1.Pod) {
	t.Helper()
	indexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
	require.NoError(t, indexer.Add(pod))
	w.restorePodLister = corev1listers.NewPodLister(indexer)
	w.restoreQueue.Add(client.ObjectKeyFromObject(pod))
	item, shutdown := w.restoreQueue.Get()
	require.False(t, shutdown)
	w.processRestoreQueueItem(context.Background(), item)
}

func restoredPodCondition(pod *corev1.Pod) *corev1.PodCondition {
	for i := range pod.Status.Conditions {
		if pod.Status.Conditions[i].Type == corev1.PodConditionType(podcontract.RestoredCondition) {
			return &pod.Status.Conditions[i]
		}
	}
	return nil
}

// succeedingRestore returns a controller whose restore of the returned Pod's
// main container succeeds.
func succeedingRestore(t *testing.T) (*NodeController, *corev1.Pod) {
	t.Helper()
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	snapshot, content := readySnapshotObjects()
	w := makeTestController(t, pod, snapshot, content)
	path, err := nsmount.ResolveArtifactPath(w.config.Storage.BasePath, string(content.UID), "main")
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(path, 0o700))
	w.restoreFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
		return executor.RestoreResult{PlaceholderHostPID: 4242, RestoredPID: 1}, nil
	}
	return w, pod
}

func assertNoContainerRecorded(t *testing.T, w *NodeController, pod *corev1.Pod) {
	t.Helper()
	live, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(context.Background(), pod.Name, metav1.GetOptions{})
	require.NoError(t, err)
	recorded, ok := live.Annotations[podcontract.RestoreContainerIDsAnnotation]
	assert.True(t, ok, "an early end must still be recorded")
	assert.Empty(t, recorded)
	record, handled := w.restoreRecord(pod)
	assert.True(t, handled)
	assert.Empty(t, record)
}

// restartContainer makes the API server show pod's main container running
// as containerID, as kubelet does when it restarts the container.
func restartContainer(t *testing.T, w *NodeController, pod *corev1.Pod, containerID string) *corev1.Pod {
	t.Helper()
	live := livePod(t, w, pod)
	live.Status.ContainerStatuses = []corev1.ContainerStatus{runningContainerStatus("main", containerID)}
	live, err := w.clientset.CoreV1().Pods(live.Namespace).UpdateStatus(context.Background(), live, metav1.UpdateOptions{})
	require.NoError(t, err)
	return live
}

func livePod(t *testing.T, w *NodeController, pod *corev1.Pod) *corev1.Pod {
	t.Helper()
	live, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(context.Background(), pod.Name, metav1.GetOptions{})
	require.NoError(t, err)
	return live
}

func readySnapshotObjects() (*snapshotv1alpha1.PodSnapshot, *snapshotv1alpha1.PodSnapshotContent) {
	contentName := "podsnapshotcontent-snapshot-uid"
	snapshot := &snapshotv1alpha1.PodSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "snapshot-a", Namespace: "inference", UID: ktypes.UID("snapshot-uid")},
		Spec: snapshotv1alpha1.PodSnapshotSpec{
			Source: snapshotv1alpha1.PodSnapshotSource{
				PodRef: &snapshotv1alpha1.PodReference{Name: "source", Containers: []string{"main"}},
			},
		},
		Status: snapshotv1alpha1.PodSnapshotStatus{
			BoundPodSnapshotContentName: &contentName,
			Conditions: []metav1.Condition{{
				Type: snapshotv1alpha1.PodSnapshotConditionReady, Status: metav1.ConditionTrue,
			}},
		},
	}
	content := &snapshotv1alpha1.PodSnapshotContent{
		ObjectMeta: metav1.ObjectMeta{Name: contentName, UID: ktypes.UID("content-uid")},
		Spec: snapshotv1alpha1.PodSnapshotContentSpec{
			PodSnapshotRef: &snapshotv1alpha1.PodSnapshotReference{Namespace: "inference", Name: "snapshot-a", UID: snapshot.UID},
			Source: &snapshotv1alpha1.PodSnapshotContentSource{
				PodRef:   snapshotv1alpha1.PodReference{Name: "source", Containers: []string{"main"}},
				NodeName: "source-node",
			},
		},
		Status: snapshotv1alpha1.PodSnapshotContentStatus{Conditions: []metav1.Condition{{
			Type: snapshotv1alpha1.PodSnapshotConditionReady, Status: metav1.ConditionTrue,
		}}},
	}
	return snapshot, content
}

func TestTweakNodePodListOptions(t *testing.T) {
	t.Run("node only", func(t *testing.T) {
		opts := &metav1.ListOptions{}
		tweakNodePodListOptions(testNodeName)(opts)
		assert.Empty(t, opts.LabelSelector)
		assert.Equal(t, "spec.nodeName="+testNodeName, opts.FieldSelector)
	})

	t.Run("label and node", func(t *testing.T) {
		opts := &metav1.ListOptions{}
		tweakLabeledNodePodListOptions("capture-eligible=true", testNodeName)(opts)
		assert.Equal(t, "capture-eligible=true", opts.LabelSelector)
		assert.Equal(t, "spec.nodeName="+testNodeName, opts.FieldSelector)
	})
}

func TestEnqueueRestorePodFiltersAndDeduplicatesEvents(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	w := makeTestController(t, pod)
	t.Cleanup(w.restoreQueue.ShutDown)

	withoutRestore := pod.DeepCopy()
	withoutRestore.Annotations = nil
	w.enqueueRestorePod(withoutRestore)

	wrongNode := pod.DeepCopy()
	wrongNode.Spec.NodeName = "other-node"
	w.enqueueRestorePod(wrongNode)
	assert.Zero(t, w.restoreQueue.Len())

	w.enqueueRestorePod(pod)
	w.enqueueRestorePod(pod.DeepCopy())
	assert.Equal(t, 1, w.restoreQueue.Len())
}

func TestRestoreQueueRequeuesDirtyKeyAfterDone(t *testing.T) {
	w := makeTestController(t, restorePod(nil))
	t.Cleanup(w.restoreQueue.ShutDown)
	key := client.ObjectKey{Namespace: "inference", Name: "restore-worker"}

	w.restoreQueue.Add(key)
	item, shutdown := w.restoreQueue.Get()
	require.False(t, shutdown)
	assert.Equal(t, key, item)

	w.restoreQueue.Add(key)
	assert.Zero(t, w.restoreQueue.Len(), "an in-progress key must not run concurrently")
	w.restoreQueue.Done(item)
	assert.Equal(t, 1, w.restoreQueue.Len(), "an update during processing must run after Done")

	item, shutdown = w.restoreQueue.Get()
	require.False(t, shutdown)
	w.restoreQueue.Done(item)
}

func TestProcessRestoreQueueItemUsesCachedPod(t *testing.T) {
	for _, tc := range []struct {
		name, snapshot string
		deleting       bool
		wantPending    bool
		wantEvents     int
		wantRequeues   int
	}{
		{name: "restore requested", snapshot: "snapshot-a", wantPending: true, wantEvents: 1, wantRequeues: 1},
		{name: "ordinary pod under queued key"},
		{name: "deleting pod with only protection", deleting: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				t.Log("Queue the key and seed the cache with the current Pod")
				pod := restorePod(map[string]string{})
				if tc.snapshot != "" {
					pod.Annotations[podcontract.RestoreFromAnnotation] = tc.snapshot
				}
				if tc.deleting {
					deletion := metav1.Now()
					pod.DeletionTimestamp = &deletion
					pod.Finalizers = []string{restorePodFinalizer}
				}
				w := makeTestController(t, pod)
				w.restoreQueue.ShutDown()
				testClock := clocktesting.NewFakeClock(time.Now())
				w.restoreQueue = workqueue.NewTypedRateLimitingQueueWithConfig(workqueue.DefaultTypedControllerRateLimiter[client.ObjectKey](), workqueue.TypedRateLimitingQueueConfig[client.ObjectKey]{Clock: testClock})
				defer w.restoreQueue.ShutDown()
				restoreCalls := 0
				w.restoreFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
					restoreCalls++
					return executor.RestoreResult{}, nil
				}

				t.Log("Dispatch the queued key and check the observed Pod")
				processQueuedRestorePod(t, w, pod)
				assert.Zero(t, restoreCalls)
				assert.Equal(t, tc.wantPending, hasPodStatusApply(w))
				if tc.wantPending {
					assert.Contains(t, string(lastPodStatusApply(t, w).GetPatch()), `"reason":"SnapshotPending"`)
				}
				eventCount := 0
				for _, action := range w.clientset.(*fake.Clientset).Actions() {
					if action.Matches("create", "events") {
						eventCount++
					}
				}
				assert.Equal(t, tc.wantEvents, eventCount)
				live, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(t.Context(), pod.Name, metav1.GetOptions{})
				require.NoError(t, err)
				assert.False(t, hasFinalizer(live, restorePodFinalizer))

				t.Log("Advance the retry clock")
				synctest.Wait()
				assert.Zero(t, w.restoreQueue.Len())
				testClock.Step(restoreSafetyRequeueInterval)
				synctest.Wait()
				assert.Equal(t, tc.wantRequeues, w.restoreQueue.Len())
			})
		})
	}
}

func TestPreflightRestore(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	snapshot, content := readySnapshotObjects()
	w := makeTestController(t, pod, snapshot, content)
	path, err := nsmount.ResolveArtifactPath(w.config.Storage.BasePath, string(content.UID), "main")
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(path, 0o700))
	require.NoError(t, types.WriteManifest(path, &types.CheckpointManifest{
		Artifact: types.ArtifactManifest{ContentUID: string(content.UID), ContainerName: "main"},
	}))

	plan, err := w.preflightRestore(context.Background(), pod)
	require.NoError(t, err)
	require.NotNil(t, plan)
	assert.Equal(t, "snapshot-a", plan.artifact.SnapshotName)
	assert.Equal(t, string(content.UID), plan.artifact.ContentUID)
	assert.Equal(t, "main", plan.artifact.SourceContainerName)
	assert.Equal(t, path, plan.artifact.Path)
	assert.Equal(t, []podcontract.ContainerMapping{{Source: "main", Destination: "main"}}, plan.mappings)
}

func TestStandaloneRestoreRefusesGroupMembership(t *testing.T) {
	for _, field := range []string{"PodSnapshot", "PodSnapshotContent"} {
		t.Run(field, func(t *testing.T) {
			pod := restorePod(map[string]string{
				podcontract.RestoreFromAnnotation: "snapshot-a", podcontract.SkipCompatCheckAnnotation: "true",
			})
			snapshot, content := readySnapshotObjects()
			membership := &snapshotv1alpha1.PodGroupSnapshotMembership{
				ObjectIdentity: snapshotv1alpha1.ObjectIdentity{Name: "captured-pair", UID: "group-content-uid"},
				MemberID:       "leader",
			}
			if field == "PodSnapshot" {
				snapshot.Spec.PodGroup = membership
				// Membership can be refused even before the snapshot is Ready.
				snapshot.Status = snapshotv1alpha1.PodSnapshotStatus{}
			} else {
				content.Spec.PodGroup = membership
				content.Status = snapshotv1alpha1.PodSnapshotContentStatus{}
			}
			w := makeTestController(t, pod, snapshot, content)
			w.restoreFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
				t.Fatal("standalone restore must not execute for a group member")
				return executor.RestoreResult{}, nil
			}
			require.Nil(t, w.podGroups)
			require.True(t, w.compatibility.skipCompatCheckRequested(pod))

			assert.False(t, w.reconcileRestorePod(t.Context(), pod))
			payload := string(lastPodStatusApply(t, w).GetPatch())
			assert.Contains(t, payload, podcontract.RestoreReasonIncompatible)
			assert.Contains(t, payload, "Member leader of PodGroupSnapshotContent captured-pair restores only with its group")
			assertNoContainerRecorded(t, w, pod)
		})
	}
}

func TestStandaloneGroupMemberRefusalDoesNotReachAReplacementPod(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	snapshot, _ := readySnapshotObjects()
	snapshot.Spec.PodGroup = &snapshotv1alpha1.PodGroupSnapshotMembership{
		ObjectIdentity: snapshotv1alpha1.ObjectIdentity{Name: "captured-pair", UID: "group-content-uid"},
		MemberID:       "leader",
	}
	snapshot.Status = snapshotv1alpha1.PodSnapshotStatus{}
	w := makeTestController(t, pod, snapshot)
	clientset := w.clientset.(*fake.Clientset)
	pods := clientset.CoreV1().Pods(pod.Namespace)
	replacement := pod.DeepCopy()
	replacement.UID = "replacement-uid"
	replacement.Annotations = map[string]string{podcontract.RestoreFromGroupAnnotation: "another-snapshot"}
	failReads(w, func(obj client.Object) error {
		if _, reading := obj.(*snapshotv1alpha1.PodSnapshot); reading {
			require.NoError(t, pods.Delete(t.Context(), pod.Name, metav1.DeleteOptions{}))
			_, err := pods.Create(t.Context(), replacement, metav1.CreateOptions{})
			require.NoError(t, err)
		}
		return nil
	})
	clientset.PrependReactor("patch", "pods", func(action clientgotesting.Action) (bool, runtime.Object, error) {
		var patch corev1.Pod
		require.NoError(t, json.Unmarshal(action.(clientgotesting.PatchAction).GetPatch(), &patch))
		if patch.UID != "" && patch.UID != replacement.UID {
			return true, nil, apierrors.NewConflict(action.GetResource().GroupResource(), pod.Name, errors.New("stale Pod UID"))
		}
		return false, nil, nil
	})

	assert.False(t, w.reconcileRestorePod(t.Context(), pod), "the conflict's read finds another request and drops this one")

	live, err := pods.Get(t.Context(), pod.Name, metav1.GetOptions{})
	require.NoError(t, err)
	assert.Equal(t, replacement.UID, live.UID)
	assert.Nil(t, findRestoredCondition(live), "the stale preflight must not report on the replacement")
	assert.NotContains(t, live.Annotations, podcontract.RestoreContainerIDsAnnotation)
	assert.Empty(t, eventsForReason(clientset, podcontract.RestoreReasonIncompatible))
}

func TestReconcileRestorePodRunsMappedDestinationsConcurrently(t *testing.T) {
	pod := multiRestorePod()
	snapshot, content := readySnapshotObjects()
	w := makeTestController(t, pod, snapshot, content)
	path, err := nsmount.ResolveArtifactPath(w.config.Storage.BasePath, string(content.UID), "main")
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(path, 0o700))

	started := make(chan string, 2)
	release := make(chan struct{})
	w.restoreFn = func(_ context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
		started <- req.DestinationContainerName
		<-release
		if req.DestinationContainerName == "engine-0" {
			return executor.RestoreResult{PlaceholderHostPID: 100, RestoredPID: 1}, nil
		}
		return executor.RestoreResult{PlaceholderHostPID: 101, RestoredPID: 1}, nil
	}
	sentinels := make(chan int, 2)
	w.writeRestoreSentinelFn = func(pid int, name string, _ []byte) error {
		assert.Equal(t, podcontract.RestoreCompleteFile, name)
		sentinels <- pid
		return nil
	}

	done := make(chan bool, 1)
	go func() { done <- w.reconcileRestorePod(context.Background(), pod) }()

	seen := map[string]bool{}
	for range 2 {
		select {
		case destination := <-started:
			seen[destination] = true
		case <-time.After(time.Second):
			t.Fatal("restore workers did not overlap")
		}
	}
	assert.Equal(t, map[string]bool{"engine-0": true, "engine-1": true}, seen)
	assert.Contains(t, string(lastPodStatusApply(t, w).GetPatch()), `"reason":"RestoreInProgress"`)
	close(release)
	assert.False(t, <-done)

	assert.ElementsMatch(t, []int{100, 101}, []int{<-sentinels, <-sentinels})
	payload := string(lastPodStatusApply(t, w).GetPatch())
	assert.Contains(t, payload, `"status":"True"`)
	assert.Contains(t, payload, `"reason":"RestoreSucceeded"`)
}

func TestExecuteRestorePassesTheNodesProxyMode(t *testing.T) {
	for name, withoutProxy := range map[string]bool{"with the proxy": false, "without the proxy": true} {
		t.Run(name, func(t *testing.T) {
			pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
			w := makeTestController(t, pod)
			if withoutProxy {
				w.RestoreWithoutProxy()
			}
			var got executor.RestoreRequest
			w.restoreFn = func(_ context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
				got = req
				return executor.RestoreResult{}, nil
			}
			plan := &restorePlan{artifact: &restoreArtifact{}}

			_, err := w.newRestoreOperation(pod, plan, "main", "container-id", time.Now()).executeRestore(context.Background())

			require.NoError(t, err)
			assert.Equal(t, withoutProxy, got.WithoutProxy)
		})
	}
}

func TestReconcileRestorePodReportsPartialSuccess(t *testing.T) {
	pod := multiRestorePod()
	snapshot, content := readySnapshotObjects()
	w := makeTestController(t, pod, snapshot, content)
	w.runtime = &fakeRuntime{resolveContainerPID: 4242}
	path, err := nsmount.ResolveArtifactPath(w.config.Storage.BasePath, string(content.UID), "main")
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(path, 0o700))

	w.restoreFn = func(_ context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
		if req.DestinationContainerName == "engine-1" {
			return executor.RestoreResult{}, errors.New("restore failed")
		}
		return executor.RestoreResult{PlaceholderHostPID: 100, RestoredPID: 1}, nil
	}

	requeue := w.reconcileRestorePod(context.Background(), pod)

	assert.False(t, requeue)
	payload := string(lastPodStatusApply(t, w).GetPatch())
	assert.Contains(t, payload, `"status":"False"`)
	assert.Contains(t, payload, `"reason":"RestorePartiallySucceeded"`)
	assert.Contains(t, payload, "not restored: engine-1: restore failed")
	live, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(t.Context(), pod.Name, metav1.GetOptions{})
	require.NoError(t, err)
	assert.True(t, isRestoreTerminal(live))
}

func TestReconcileRestorePodReportsAllDestinationsFailed(t *testing.T) {
	pod := multiRestorePod()
	snapshot, content := readySnapshotObjects()
	w := makeTestController(t, pod, snapshot, content)
	w.runtime = &fakeRuntime{resolveContainerPID: 4242}
	path, err := nsmount.ResolveArtifactPath(w.config.Storage.BasePath, string(content.UID), "main")
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(path, 0o700))
	w.restoreFn = func(_ context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
		return executor.RestoreResult{}, fmt.Errorf("%s restore failed", req.DestinationContainerName)
	}

	requeue := w.reconcileRestorePod(context.Background(), pod)

	assert.False(t, requeue)
	payload := string(lastPodStatusApply(t, w).GetPatch())
	assert.Contains(t, payload, `"status":"False"`)
	assert.Contains(t, payload, `"reason":"RestoreFailed"`)
	assert.Contains(t, payload, "engine-0: engine-0 restore failed")
	assert.Contains(t, payload, "engine-1: engine-1 restore failed")
}

func TestIsRestoreTerminalRequiresKnownTerminalOutcome(t *testing.T) {
	tests := []struct {
		name   string
		status corev1.ConditionStatus
		reason string
		want   bool
	}{
		{name: "succeeded", status: corev1.ConditionTrue, reason: podcontract.RestoreReasonSucceeded, want: true},
		{name: "failed", status: corev1.ConditionFalse, reason: podcontract.RestoreReasonFailed, want: true},
		{name: "partially succeeded", status: corev1.ConditionFalse, reason: podcontract.RestoreReasonPartiallySucceeded, want: true},
		{name: "in progress", status: corev1.ConditionFalse, reason: podcontract.RestoreReasonInProgress},
		{name: "incompatible", status: corev1.ConditionFalse, reason: podcontract.RestoreReasonIncompatible, want: true},
		{name: "store unavailable", status: corev1.ConditionFalse, reason: podcontract.RestoreReasonStoreUnavailable, want: true},
		{name: "unknown status", status: corev1.ConditionUnknown, reason: podcontract.RestoreReasonSucceeded},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			pod := restorePod(nil)
			pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
				Type:   corev1.PodConditionType(podcontract.RestoredCondition),
				Status: test.status,
				Reason: test.reason,
			})

			assert.Equal(t, test.want, isRestoreTerminal(pod))
		})
	}
}

func TestRestorePodContainersKeepsAggregateInProgressWhileDestinationIsPending(t *testing.T) {
	for _, tc := range []struct {
		name, change, wantMessage string
	}{
		{name: "publishes partial progress", wantMessage: "1 pending"},
		{name: "Pod replaced during execution", change: "replace"},
		{name: "kubelet update during execution", change: "kubelet", wantMessage: "Restoring 2 destination container(s)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				t.Log("Observe one running and one pending restore destination")
				pod := multiRestorePod()
				pod.ResourceVersion = "10"
				pod.Status.ContainerStatuses = pod.Status.ContainerStatuses[:1]
				pod.Finalizers = []string{restorePodFinalizer}
				w := makeTestController(t, pod)
				clientset := w.clientset.(*fake.Clientset)
				tracker := clientset.Tracker()
				applyPatch := clientgotesting.ObjectReaction(tracker)
				clientset.PrependReactor("patch", "pods", func(action clientgotesting.Action) (bool, runtime.Object, error) {
					patch := action.(clientgotesting.PatchAction)
					_, live, err := observePodPatch(tracker, patch)
					if err != nil {
						return true, nil, err
					}
					if live.ResourceVersion != "10" {
						return false, nil, nil
					}

					// Give the progress response a fresh version for the aggregate write.
					_, obj, err := applyPatch(action)
					if err != nil {
						return true, nil, err
					}
					written := obj.(*corev1.Pod)
					written.ResourceVersion = "11"
					return true, written, tracker.Update(patch.GetResource(), written, pod.Namespace)
				})
				pods := clientset.CoreV1().Pods(pod.Namespace)
				w.restoreFn = func(ctx context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
					assert.Equal(t, "engine-0", req.DestinationContainerName)
					if tc.change != "" {
						live, err := pods.Get(ctx, pod.Name, metav1.GetOptions{})
						if err != nil {
							return executor.RestoreResult{}, err
						}
						live.ResourceVersion = "12"
						switch tc.change {
						case "replace":
							live.UID, live.Status.Conditions = "replacement-pod", nil
						case "kubelet":
							live.Status.PodIP = "10.0.0.2"
						}
						if _, err := pods.Update(ctx, live, metav1.UpdateOptions{}); err != nil {
							return executor.RestoreResult{}, err
						}
					}
					return executor.RestoreResult{PlaceholderHostPID: 100, RestoredPID: 1}, nil
				}
				plan := &restorePlan{
					artifact: &restoreArtifact{SnapshotName: "snapshot-a", ContentUID: "content-uid", SourceContainerName: "main"},
					mappings: []podcontract.ContainerMapping{
						{Source: "main", Destination: "engine-0"},
						{Source: "main", Destination: "engine-1"},
					},
				}

				t.Log("Let the pending destination time out and inspect the aggregate report")
				requeue := w.restorePodContainers(t.Context(), pod, plan, "inference/restore-worker")
				assert.True(t, requeue)
				assert.False(t, sawEventReason(clientset, restoreStatusUpdateFailedReason))
				payload := string(lastPodStatusApply(t, w).GetPatch())
				assert.Contains(t, payload, `"reason":"RestoreInProgress"`)
				assert.Contains(t, payload, "1 succeeded")
				assert.Contains(t, payload, "1 pending")

				live, err := pods.Get(t.Context(), pod.Name, metav1.GetOptions{})
				require.NoError(t, err)
				condition := restoredPodCondition(live)
				if tc.wantMessage == "" {
					assert.Nil(t, condition)
				} else if assert.NotNil(t, condition) {
					assert.Contains(t, condition.Message, tc.wantMessage)
				}
			})
		})
	}
}

// Each destination's failure reaches the retry status annotation, and a pass
// that only waits for a retry changes nothing.
func TestRestorePodContainersRecordsEveryDestinationsLastFailure(t *testing.T) {
	pod := multiRestorePod()
	pod.Annotations[podcontract.RestoreRetryLimitAnnotation] = "2"
	pod.Finalizers = []string{restorePodFinalizer}
	w := makeTestController(t, pod)
	w.config.Restore.TimeoutSeconds = 600
	w.runtime = &fakeRuntime{resolveContainerPID: 4242}
	w.restoreFn = func(_ context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
		if req.DestinationContainerName == "engine-0" {
			return executor.RestoreResult{}, untouched(storeUnreachable)
		}
		return executor.RestoreResult{}, changedByCRIU
	}
	plan := &restorePlan{
		artifact: &restoreArtifact{SnapshotName: "snapshot-a", ContentUID: "content-uid", SourceContainerName: "main"},
		mappings: []podcontract.ContainerMapping{{Source: "main", Destination: "engine-0"}, {Source: "main", Destination: "engine-1"}},
	}

	assert.True(t, w.restorePodContainers(context.Background(), pod, plan, "inference/restore-worker"))
	writeQueuedRetryStatus(w)

	status, found := publishedRetryStatus(t, w, pod)
	require.True(t, found)
	assert.Equal(t, &types.FailureSummary{Step: "preparing PageBroker restore", Cause: "PageBroker STORAGE_UNAVAILABLE: store unreachable"}, status["engine-0"].LastFailure)
	assert.False(t, status["engine-0"].RetryAt.IsZero())
	assert.Equal(t, &types.FailureSummary{Step: "restoring with CRIU", Cause: "criu restore failed"}, status["engine-1"].LastFailure)
	assert.True(t, status["engine-1"].RetryAt.IsZero())

	writes := len(retryStatusApplies(w))
	live, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(context.Background(), pod.Name, metav1.GetOptions{})
	require.NoError(t, err)
	assert.True(t, w.restorePodContainers(context.Background(), live, plan, "inference/restore-worker"))
	assert.Zero(t, w.retryStatusQueue.Len(), "a pass that only waited queued a retry status write")
	assert.Len(t, retryStatusApplies(w), writes)
}

func TestLogWithStepAddsTheStepKeyOnlyWhenNamed(t *testing.T) {
	var lines []string
	log := funcr.New(func(_, args string) { lines = append(lines, args) }, funcr.Options{})

	logWithStep(log, &executor.StepError{Step: executor.StepRunNSRestore, Err: errors.New("boom")}).Error(nil, "named")
	logWithStep(log, errors.New("boom")).Error(nil, "plain")

	require.Len(t, lines, 2)
	assert.Contains(t, lines[0], `"step"="running nsrestore"`)
	assert.NotContains(t, lines[1], `"step"`)
}

func TestRestoreTallyVerdictCoversEveryOutcome(t *testing.T) {
	tests := []struct {
		name        string
		tally       restoreTally
		wantStatus  corev1.ConditionStatus
		wantReason  string
		wantMessage string
	}{
		{
			name: "a destination is still pending",
			tally: restoreTally{
				total:     2,
				succeeded: []string{"engine-0"},
				pending:   []string{"engine-1"},
			},
			wantStatus:  corev1.ConditionFalse,
			wantReason:  podcontract.RestoreReasonInProgress,
			wantMessage: "Restore from PodSnapshot snapshot-a remains in progress: 1 succeeded, 0 failed, 1 pending (engine-1)",
		},
		{
			// Pending outranks a refusal already in: the pass is not over, so
			// the terminal reasons cannot be published yet.
			name: "a destination is pending and another was refused",
			tally: restoreTally{
				total:                  3,
				succeeded:              []string{"engine-0"},
				incompatible:           []string{"engine-1"},
				incompatibilityReasons: []string{"engine-1: gpu-count: source 1, target 0"},
				pending:                []string{"engine-2"},
			},
			wantStatus:  corev1.ConditionFalse,
			wantReason:  podcontract.RestoreReasonInProgress,
			wantMessage: "Restore from PodSnapshot snapshot-a remains in progress: 1 succeeded, 0 failed, 1 incompatible, 1 pending (engine-2)",
		},
		{
			name:        "every destination restored",
			tally:       restoreTally{total: 2, succeeded: []string{"engine-0", "engine-1"}},
			wantStatus:  corev1.ConditionTrue,
			wantReason:  podcontract.RestoreReasonSucceeded,
			wantMessage: "Restored 2 destination container(s) from PodSnapshot snapshot-a: engine-0, engine-1",
		},
		{
			name: "some restored and the rest not",
			tally: restoreTally{
				total:          3,
				succeeded:      []string{"engine-0"},
				failed:         []string{"engine-1"},
				failureReasons: []string{"engine-1: restore pod is missing mounts /cache/vllm, /models"},
				incompatible:   []string{"engine-2"},
			},
			wantStatus: corev1.ConditionFalse,
			wantReason: podcontract.RestoreReasonPartiallySucceeded,
			wantMessage: "Restored 1 of 3 destination containers from PodSnapshot snapshot-a; " +
				"not restored: engine-1: restore pod is missing mounts /cache/vllm, /models; engine-2",
		},
		{
			name: "every destination refused",
			tally: restoreTally{
				total:        2,
				incompatible: []string{"engine-0", "engine-1"},
				incompatibilityReasons: []string{
					"engine-0: cpu-arch: source amd64, target arm64",
					"engine-1: gpu-count: source 1, target 0",
				},
			},
			wantStatus: corev1.ConditionFalse,
			wantReason: podcontract.RestoreReasonIncompatible,
			wantMessage: "Refused restore; this node cannot run the checkpoint: " +
				"engine-0: cpu-arch: source amd64, target arm64; engine-1: gpu-count: source 1, target 0",
		},
		{
			name: "some failed and some refused",
			tally: restoreTally{
				total:          2,
				failed:         []string{"engine-0"},
				failureReasons: []string{"engine-0: restore pod is missing mount /cache/vllm"},
				incompatible:   []string{"engine-1"},
			},
			wantStatus: corev1.ConditionFalse,
			wantReason: podcontract.RestoreReasonFailed,
			wantMessage: "Restore failed for 1 destination container(s) and refused 1 incompatible destination(s) " +
				"from PodSnapshot snapshot-a: engine-0: restore pod is missing mount /cache/vllm",
		},
		{
			name: "every destination failed",
			tally: restoreTally{
				total:          2,
				failed:         []string{"engine-0", "engine-1"},
				failureReasons: []string{"engine-0: restore pod is missing mount /cache/vllm", "engine-1: CRIU restore failed: boom"},
			},
			wantStatus: corev1.ConditionFalse,
			wantReason: podcontract.RestoreReasonFailed,
			wantMessage: "Restore failed for all 2 destination container(s) from PodSnapshot snapshot-a: " +
				"engine-0: restore pod is missing mount /cache/vllm; engine-1: CRIU restore failed: boom",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			verdict := test.tally.verdict("snapshot-a")

			assert.Equal(t, test.wantStatus, verdict.status)
			assert.Equal(t, test.wantReason, verdict.reason)
			assert.Equal(t, test.wantMessage, verdict.message)
		})
	}
}

func TestPreflightRestoreRejectsInvalidMappingBeforeExecution(t *testing.T) {
	pod := multiRestorePod()
	pod.Annotations[podcontract.RestoreContainerMapAnnotation] = "worker=engine-0"
	snapshot, content := readySnapshotObjects()
	w := makeTestController(t, pod, snapshot, content)
	restoreCalls := 0
	w.restoreFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
		restoreCalls++
		return executor.RestoreResult{}, nil
	}

	requeue := w.reconcileRestorePod(context.Background(), pod)

	assert.False(t, requeue)
	assert.Zero(t, restoreCalls)
	assert.Contains(t, string(lastPodStatusApply(t, w).GetPatch()), `"reason":"RestoreFailed"`)
	for _, action := range w.clientset.(*fake.Clientset).Actions() {
		if isFinalizerPatch(action) {
			t.Fatal("invalid mapping must not add a restore finalizer")
		}
	}
}

func TestPreflightRestoreRejectsSharedMultiDestinationControlMount(t *testing.T) {
	pod := multiRestorePod()
	pod.Spec.Containers[1].VolumeMounts[0].SubPath = "engine-0"
	snapshot, content := readySnapshotObjects()
	w := makeTestController(t, pod, snapshot, content)

	plan, err := w.preflightRestore(context.Background(), pod)

	assert.Nil(t, plan)
	require.Error(t, err)
	assert.Contains(t, err.Error(), `subPath "engine-1"`)
}

func TestPreflightRestoreRejectsInvalidRestorePodContract(t *testing.T) {
	snapshot, content := readySnapshotObjects()
	tests := map[string]func(*corev1.Pod){
		"control volume": func(pod *corev1.Pod) {
			pod.Spec.Volumes = nil
		},
		"control environment": func(pod *corev1.Pod) {
			pod.Spec.Containers[0].Env = nil
		},
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
			mutate(pod)
			w := makeTestController(t, pod, snapshot, content)

			plan, err := w.preflightRestore(context.Background(), pod)

			assert.Nil(t, plan)
			require.Error(t, err)
		})
	}
}

func TestValidateRestoreTargetIgnoresWorkloadStartupProbe(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	pod.Spec.Containers[0].StartupProbe = &corev1.Probe{
		ProbeHandler:     corev1.ProbeHandler{Exec: &corev1.ExecAction{Command: []string{"true"}}},
		PeriodSeconds:    7,
		FailureThreshold: 42,
	}
	snapshot, content := readySnapshotObjects()

	target, mappings, err := validateRestoreTarget(pod, snapshot, content)

	require.NoError(t, err)
	assert.Equal(t, "snapshot-a", target.SnapshotName)
	assert.Equal(t, []podcontract.ContainerMapping{{Source: "main", Destination: "main"}}, mappings)
}

func TestPreflightRestoreRetriesInProgressCondition(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
		Type: corev1.PodConditionType(podcontract.RestoredCondition), Status: corev1.ConditionFalse, Reason: "RestoreInProgress",
	})
	snapshot, content := readySnapshotObjects()
	w := makeTestController(t, pod, snapshot, content)
	path, err := nsmount.ResolveArtifactPath(w.config.Storage.BasePath, string(content.UID), "main")
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(path, 0o700))

	plan, err := w.preflightRestore(context.Background(), pod)

	require.NoError(t, err)
	require.NotNil(t, plan)
	assert.Equal(t, path, plan.artifact.Path)
}

func TestPreflightRestorePendingStates(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	t.Run("missing snapshot", func(t *testing.T) {
		w := makeTestController(t, pod)
		artifact, err := w.preflightRestore(context.Background(), pod)
		assert.Nil(t, artifact)
		assert.Equal(t, "SnapshotPending", pendingRestoreReason(t, err))
	})
	t.Run("missing content", func(t *testing.T) {
		snapshot, _ := readySnapshotObjects()
		w := makeTestController(t, pod, snapshot)
		artifact, err := w.preflightRestore(context.Background(), pod)
		assert.Nil(t, artifact)
		assert.Equal(t, "ContentPending", pendingRestoreReason(t, err))
	})
	t.Run("content not ready", func(t *testing.T) {
		snapshot, content := readySnapshotObjects()
		content.Status.Conditions = nil
		w := makeTestController(t, pod, snapshot, content)
		artifact, err := w.preflightRestore(context.Background(), pod)
		assert.Nil(t, artifact)
		assert.Equal(t, "ContentPending", pendingRestoreReason(t, err))
	})
}

func TestReconcileRestorePodFailsWhenReadyArtifactIsMissing(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	snapshot, content := readySnapshotObjects()
	w := makeTestController(t, pod, snapshot, content)
	restoreCalls := 0
	w.restoreFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
		restoreCalls++
		return executor.RestoreResult{}, nil
	}

	requeue := w.reconcileRestorePod(context.Background(), pod)

	assert.False(t, requeue)
	assert.Zero(t, restoreCalls)
	payload := string(lastPodStatusApply(t, w).GetPatch())
	assert.Contains(t, payload, `"reason":"RestoreFailed"`)
	assert.Contains(t, payload, "for Ready PodSnapshotContent "+content.Name+" is missing")
	event := eventForReason(w.clientset.(*fake.Clientset), podcontract.RestoreReasonFailed)
	require.NotNil(t, event)
	assert.Equal(t, corev1.EventTypeWarning, event.Type)
}

func TestPreflightRestoreFailsWhenInProgressSnapshotDisappears(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
		Type: corev1.PodConditionType(podcontract.RestoredCondition), Status: corev1.ConditionFalse, Reason: podcontract.RestoreReasonInProgress,
	})
	w := makeTestController(t, pod)

	artifact, err := w.preflightRestore(context.Background(), pod)

	assert.Nil(t, artifact)
	require.Error(t, err)
	var pending *restorePendingError
	assert.False(t, errors.As(err, &pending))
	assert.Contains(t, err.Error(), "disappeared while restore was in progress")
}

func TestRestorePreflightAPIErrorsUseStablePendingMessages(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	snapshot, _ := readySnapshotObjects()

	tests := []struct {
		name        string
		objects     []runtime.Object
		failType    client.Object
		wantReason  string
		wantMessage string
	}{
		{
			name:        "snapshot read",
			failType:    &snapshotv1alpha1.PodSnapshot{},
			wantReason:  "SnapshotPending",
			wantMessage: "Unable to read PodSnapshot inference/snapshot-a; retrying",
		},
		{
			name:        "content read",
			objects:     []runtime.Object{snapshot},
			failType:    &snapshotv1alpha1.PodSnapshotContent{},
			wantReason:  "ContentPending",
			wantMessage: "Unable to read bound PodSnapshotContent podsnapshotcontent-snapshot-uid; retrying",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			w := makeTestController(t, pod)
			w.client = ctrlfake.NewClientBuilder().
				WithScheme(testScheme(t)).
				WithRuntimeObjects(tc.objects...).
				WithInterceptorFuncs(interceptor.Funcs{
					Get: func(ctx context.Context, delegated client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
						if reflect.TypeOf(obj) == reflect.TypeOf(tc.failType) {
							return errors.New("transient apiserver detail")
						}
						return delegated.Get(ctx, key, obj, opts...)
					},
				}).
				Build()

			artifact, err := w.preflightRestore(context.Background(), pod)

			assert.Nil(t, artifact)
			assert.Equal(t, tc.wantReason, pendingRestoreReason(t, err))
			assert.EqualError(t, err, tc.wantMessage)
			assert.NotContains(t, err.Error(), "transient apiserver detail")
		})
	}
}

func TestDeletingSnapshotDependencyFailsRestoreBeforeLaunch(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	snapshot, content := readySnapshotObjects()
	now := metav1.Now()
	snapshot.DeletionTimestamp = &now
	snapshot.Finalizers = []string{"test-finalizer"}
	w := makeTestController(t, pod, snapshot, content)
	restoreCalls := 0
	w.restoreFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
		restoreCalls++
		return executor.RestoreResult{}, nil
	}

	requeue := w.reconcileRestorePod(context.Background(), pod)

	assert.False(t, requeue)
	assert.Zero(t, restoreCalls)
	payload := string(lastPodStatusApply(t, w).GetPatch())
	assert.Contains(t, payload, `"reason":"RestoreFailed"`)
	assert.Contains(t, payload, "PodSnapshot inference/snapshot-a is deleting")
}

func TestDeletingContentDependencyFailsRestoreBeforeLaunch(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	snapshot, content := readySnapshotObjects()
	now := metav1.Now()
	content.DeletionTimestamp = &now
	content.Finalizers = []string{"test-finalizer"}
	w := makeTestController(t, pod, snapshot, content)
	restoreCalls := 0
	w.restoreFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
		restoreCalls++
		return executor.RestoreResult{}, nil
	}

	requeue := w.reconcileRestorePod(context.Background(), pod)

	assert.False(t, requeue)
	assert.Zero(t, restoreCalls)
	payload := string(lastPodStatusApply(t, w).GetPatch())
	assert.Contains(t, payload, `"reason":"RestoreFailed"`)
	assert.Contains(t, payload, "PodSnapshotContent "+content.Name+" is deleting")
}

func TestPreflightRestoreWaitsForPodIPBeforeTCPRestore(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	snapshot, content := readySnapshotObjects()
	w := makeTestController(t, pod, snapshot, content)
	w.config.CRIU.TcpEstablished = true
	path, pathErr := nsmount.ResolveArtifactPath(w.config.Storage.BasePath, string(content.UID), "main")
	require.NoError(t, pathErr)
	require.NoError(t, os.MkdirAll(path, 0o700))

	artifact, err := w.preflightRestore(context.Background(), pod)

	assert.Nil(t, artifact)
	assert.Equal(t, "PodIPPending", pendingRestoreReason(t, err))
}

func TestReconcileRestorePodReportsPendingPreflightConditionAndEvent(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		reported, replacement bool
		wantEvent             bool
	}{
		{name: "records pending before emitting the event", wantEvent: true},
		{name: "pending is already recorded", reported: true},
		{name: "Pod replaced before the pending write", replacement: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Log("Observe a restore Pod whose snapshot is missing")
			pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
			pod.ResourceVersion = "10"
			if tc.reported {
				setPodCondition(&pod.Status, corev1.PodCondition{
					Type: podcontract.RestoredCondition, Status: corev1.ConditionFalse,
					Reason: "SnapshotPending", Message: "Waiting for PodSnapshot " + pod.Namespace + "/snapshot-a",
				})
			}
			current := pod.DeepCopy()
			if tc.replacement {
				current.UID, current.ResourceVersion = "replacement-pod", "11"
			}
			w := makeTestController(t, current)
			clientset := w.clientset.(*fake.Clientset)
			clientset.PrependReactor("patch", "pods", func(action clientgotesting.Action) (bool, runtime.Object, error) {
				_, _, err := observePodPatch(clientset.Tracker(), action.(clientgotesting.PatchAction))
				return err != nil, nil, err
			})

			t.Log("Reconcile and check the pending transition")
			assert.True(t, w.reconcileRestorePod(t.Context(), pod))
			assert.Equal(t, tc.wantEvent, sawEventReason(clientset, "SnapshotPending"))
			assert.False(t, sawEventReason(clientset, restoreStatusUpdateFailedReason))
			assert.Equal(t, !tc.reported, hasPodStatusApply(w))
			if tc.wantEvent {
				actions := clientset.Actions()
				require.Len(t, actions, 2)
				assert.Equal(t, "status", actions[0].GetSubresource())
				assert.Equal(t, "events", actions[1].GetResource().Resource)
			}
			live, err := clientset.CoreV1().Pods(pod.Namespace).Get(t.Context(), pod.Name, metav1.GetOptions{})
			require.NoError(t, err)
			condition := restoredPodCondition(live)
			if tc.replacement {
				assert.Nil(t, condition)
			} else if assert.NotNil(t, condition) {
				assert.Equal(t, corev1.ConditionFalse, condition.Status)
				assert.Equal(t, "SnapshotPending", condition.Reason)
			}
		})
	}
}

func TestPendingDependencyDoesNotOverwriteRestoreInProgress(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
		Type: corev1.PodConditionType(podcontract.RestoredCondition), Status: corev1.ConditionFalse, Reason: podcontract.RestoreReasonInProgress,
	})
	w := makeTestController(t, pod)

	requeue := w.handleRestorePreflightError(context.Background(), pod, newRestorePendingError("ArtifactPending", "waiting"))

	assert.True(t, requeue)
	assert.False(t, hasPodStatusApply(w))
	assert.Equal(t, podcontract.RestoreReasonInProgress, restoredPodCondition(pod).Reason)
	assert.True(t, sawEventReason(w.clientset.(*fake.Clientset), "ArtifactPending"))
}

func TestProcessRestoreQueueItemReportsNonRunningPhaseAsFailed(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	pod.Status.Phase = corev1.PodFailed
	w := makeTestController(t, pod)

	processQueuedRestorePod(t, w, pod)

	payload := string(lastPodStatusApply(t, w).GetPatch())
	assert.Contains(t, payload, `"reason":"RestoreFailed"`)
	assert.Contains(t, payload, "phase Failed")
	assert.True(t, sawEventReason(w.clientset.(*fake.Clientset), podcontract.RestoreReasonFailed))
}

func TestContainerPollingDoesNotSetInProgressBeforeExecution(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	pod.Status.ContainerStatuses[0].ContainerID = ""
	snapshot, content := readySnapshotObjects()
	w := makeTestController(t, pod, snapshot, content)
	path, err := nsmount.ResolveArtifactPath(w.config.Storage.BasePath, string(content.UID), "main")
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(path, 0o700))
	plan, err := w.preflightRestore(context.Background(), pod)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	containerID, requeue := w.resolveRestoreContainerID(ctx, pod, plan.mappings[0].Destination, "inference/restore-worker")

	assert.Empty(t, containerID)
	assert.False(t, requeue)
	assert.False(t, hasPodStatusApply(w))
}

// In a vCluster tenant the runtime knows the container by the host Pod's name,
// so the runtime lookup never matches; the NRI report must resolve it.
func TestResolveRestoreContainerIDUsesContainerStartedUnderNRI(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	pod.Status.ContainerStatuses[0].ContainerID = ""
	podKey := client.ObjectKeyFromObject(pod)

	t.Run("reported before the pass", func(t *testing.T) {
		w := makeTestController(t, pod)
		w.RestoreContainerStarted(podKey, pod.UID, "main", "nri-container")
		assert.Equal(t, 1, w.restoreQueue.Len(), "the Pod is requeued at once")

		containerID, requeue := w.resolveRestoreContainerID(context.Background(), pod, "main", podKey.String())

		assert.Equal(t, "nri-container", containerID)
		assert.False(t, requeue)
		containerID, _ = w.resolveRestoreContainerID(canceledContext(), pod, "main", podKey.String())
		assert.Empty(t, containerID, "a report is used once")
	})

	t.Run("reported while the pass polls", func(t *testing.T) {
		w := makeTestController(t, pod)
		go func() {
			time.Sleep(5 * restoreContainerResolveInterval)
			w.RestoreContainerStarted(podKey, pod.UID, "main", "nri-container")
		}()
		start := time.Now()

		containerID, requeue := w.resolveRestoreContainerID(context.Background(), pod, "main", podKey.String())

		assert.Equal(t, "nri-container", containerID)
		assert.False(t, requeue)
		assert.Less(t, time.Since(start), restoreContainerResolveTimeout/10, "not after the runtime poll gives up")
	})

	t.Run("another Pod's report", func(t *testing.T) {
		w := makeTestController(t, pod)
		w.RestoreContainerStarted(podKey, "other-uid", "main", "nri-container")

		containerID, _ := w.resolveRestoreContainerID(canceledContext(), pod, "main", podKey.String())

		assert.Empty(t, containerID)
	})

	t.Run("forgotten with the Pod", func(t *testing.T) {
		w := makeTestController(t, pod)
		w.RestoreContainerStarted(podKey, pod.UID, "main", "nri-container")
		w.forgetRestorePod(pod)

		containerID, _ := w.resolveRestoreContainerID(canceledContext(), pod, "main", podKey.String())

		assert.Empty(t, containerID)
	})

	t.Run("stopped before the pass", func(t *testing.T) {
		w := makeTestController(t, pod)
		w.RestoreContainerStarted(podKey, pod.UID, "main", "nri-container")
		w.RestoreContainerStopped(pod.UID, "main", "nri-container")

		containerID, _ := w.resolveRestoreContainerID(canceledContext(), pod, "main", podKey.String())

		assert.Empty(t, containerID, "the pass waits for a replacement")
	})

	t.Run("replaced before the stop arrives", func(t *testing.T) {
		w := makeTestController(t, pod)
		w.RestoreContainerStarted(podKey, pod.UID, "main", "nri-container")
		w.RestoreContainerStarted(podKey, pod.UID, "main", "nri-replacement")
		w.RestoreContainerStopped(pod.UID, "main", "nri-container")

		containerID, _ := w.resolveRestoreContainerID(canceledContext(), pod, "main", podKey.String())

		assert.Equal(t, "nri-replacement", containerID)
	})
}

// canceledContext makes resolveRestoreContainerID check once and return.
func canceledContext() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx
}

func TestPreflightRestoreValidatesContentBacklink(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	tests := map[string]func(*snapshotv1alpha1.PodSnapshotContent){
		"namespace": func(content *snapshotv1alpha1.PodSnapshotContent) {
			content.Spec.PodSnapshotRef.Namespace = "other"
		},
		"name": func(content *snapshotv1alpha1.PodSnapshotContent) {
			content.Spec.PodSnapshotRef.Name = "other"
		},
		"missing UID": func(content *snapshotv1alpha1.PodSnapshotContent) {
			content.Spec.PodSnapshotRef.UID = ""
		},
		"mismatched UID": func(content *snapshotv1alpha1.PodSnapshotContent) {
			content.Spec.PodSnapshotRef.UID = "other-uid"
		},
		// Once the list has an entry, the list decides, also against the
		// PodSnapshot that asked for the checkpoint.
		"list names only another PodSnapshot": func(content *snapshotv1alpha1.PodSnapshotContent) {
			content.Status.BoundPodSnapshots = []snapshotv1alpha1.BoundPodSnapshot{
				{Namespace: "other", Name: "consumer", UID: "other-uid"},
			}
		},
		"list names a replaced PodSnapshot": func(content *snapshotv1alpha1.PodSnapshotContent) {
			ref := content.Spec.PodSnapshotRef
			content.Status.BoundPodSnapshots = []snapshotv1alpha1.BoundPodSnapshot{
				{Namespace: ref.Namespace, Name: ref.Name, UID: "replaced-uid"},
			}
		},
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			snapshot, content := readySnapshotObjects()
			mutate(content)
			w := makeTestController(t, pod, snapshot, content)
			_, err := w.preflightRestore(context.Background(), pod)
			require.Error(t, err)
			assert.Contains(t, err.Error(), "does not list PodSnapshot")
		})
	}
}

// A PodSnapshot that the list names is admitted, whatever spec.snapshotRef
// of the content says.
func TestPreflightRestoreAdmitsAListedPodSnapshot(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	snapshot, content := readySnapshotObjects()
	content.Status.BoundPodSnapshots = []snapshotv1alpha1.BoundPodSnapshot{
		{Namespace: "other", Name: "consumer", UID: "other-uid"},
		{Namespace: snapshot.Namespace, Name: snapshot.Name, UID: snapshot.UID},
	}
	content.Spec.PodSnapshotRef.UID = "an-older-podsnapshot"
	w := makeTestController(t, pod, snapshot, content)

	listed, err := w.getPodSnapshotContentFromSnapshot(context.Background(), pod, snapshot)

	require.NoError(t, err)
	assert.Equal(t, content.Name, listed.Name)
}

func TestPreflightRestoreTerminalStates(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	tests := map[string]struct {
		mutateSnapshot func(*snapshotv1alpha1.PodSnapshot)
		mutateContent  func(*snapshotv1alpha1.PodSnapshotContent)
		mutatePod      func(*corev1.Pod)
		want           string
	}{
		"snapshot failed": {
			mutateSnapshot: func(snapshot *snapshotv1alpha1.PodSnapshot) {
				snapshot.Status.Conditions = []metav1.Condition{{
					Type: snapshotv1alpha1.PodSnapshotConditionFailed, Status: metav1.ConditionTrue, Message: "dump aborted",
				}}
			},
			want: "dump aborted",
		},
		"content failed": {
			mutateContent: func(content *snapshotv1alpha1.PodSnapshotContent) {
				content.Status.Conditions = []metav1.Condition{{
					Type: snapshotv1alpha1.PodSnapshotConditionFailed, Status: metav1.ConditionTrue, Message: "criu failed",
				}}
			},
			want: "criu failed",
		},
		"missing captured container": {
			mutatePod: func(target *corev1.Pod) {
				target.Spec.Containers = []corev1.Container{{Name: "sidecar"}}
			},
			want: `has no destination container named "main"`,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			target := pod.DeepCopy()
			snapshot, content := readySnapshotObjects()
			if tc.mutateSnapshot != nil {
				tc.mutateSnapshot(snapshot)
			}
			if tc.mutateContent != nil {
				tc.mutateContent(content)
			}
			if tc.mutatePod != nil {
				tc.mutatePod(target)
			}
			w := makeTestController(t, target, snapshot, content)
			artifact, err := w.preflightRestore(context.Background(), target)
			require.Error(t, err)
			assert.Nil(t, artifact)
			assert.Contains(t, err.Error(), tc.want)
		})
	}
}

func TestReconcileRestorePodReportsInvalidBacklinkAsFailedCondition(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	snapshot, content := readySnapshotObjects()
	content.Spec.PodSnapshotRef.UID = "other-uid"
	w := makeTestController(t, pod, snapshot, content)

	w.reconcileRestorePod(context.Background(), pod)

	payload := string(lastPodStatusApply(t, w).GetPatch())
	assert.Contains(t, payload, `"status":"False"`)
	assert.Contains(t, payload, `"reason":"RestoreFailed"`)
}

func TestProcessRestoreQueueItemEmitsEventWhenRestoreAlreadyCompleted(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	pod.Finalizers = []string{restorePodFinalizer}
	pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
		Type: corev1.PodConditionType(podcontract.RestoredCondition), Status: corev1.ConditionTrue, Reason: "RestoreSucceeded",
	})
	w := makeTestController(t, pod)

	processQueuedRestorePod(t, w, pod)

	assert.True(t, sawEventReason(w.clientset.(*fake.Clientset), "RestoreAlreadyCompleted"))
	live, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(context.Background(), pod.Name, metav1.GetOptions{})
	require.NoError(t, err)
	assert.False(t, hasFinalizer(live, restorePodFinalizer))
}

// A terminal restore pod outlives the restore, and the agent that restarts under
// it has no record of having reported one. The report has to survive a resync as
// a single event rather than one per interval.
func TestProcessRestoreQueueItemReportsATerminalRestoreOnce(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	pod.Finalizers = []string{restorePodFinalizer}
	pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
		Type:    corev1.PodConditionType(podcontract.RestoredCondition),
		Status:  corev1.ConditionFalse,
		Reason:  podcontract.RestoreReasonIncompatible,
		Message: "Refused restore; this node cannot run the checkpoint: cpu-arch: source amd64, target arm64",
	})
	w := makeTestController(t, pod)

	processQueuedRestorePod(t, w, pod)
	processQueuedRestorePod(t, w, pod)

	assert.Len(t, eventsForReason(w.clientset.(*fake.Clientset), "RestoreAlreadyFailed"), 1)
}

func TestTerminalRestorePodKeepsItsRecordAfterAnAgentRestart(t *testing.T) {
	tests := []struct {
		name        string
		annotations map[string]string
		want        map[string]string
	}{
		{
			name:        "recorded by this agent",
			annotations: map[string]string{podcontract.RestoreContainerIDsAnnotation: "main=" + testContainerID},
			want:        map[string]string{"main": testContainerID},
		},
		{
			name: "restored by an older agent",
			want: map[string]string{},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
			for key, value := range test.annotations {
				pod.Annotations[key] = value
			}
			pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
				Type:   corev1.PodConditionType(podcontract.RestoredCondition),
				Status: corev1.ConditionTrue,
				Reason: podcontract.RestoreReasonSucceeded,
			})
			w := makeTestController(t, pod)

			processQueuedRestorePod(t, w, pod)

			record, handled := w.restoreRecord(pod)
			assert.True(t, handled)
			assert.Equal(t, test.want, record)
		})
	}
}

func TestEndedRestoreAfterAnAgentRestart(t *testing.T) {
	tests := []struct {
		name         string
		recorded     *string
		wantRepeated bool
	}{
		{name: "recorded container restarted", recorded: ptr.To("main=first"), wantRepeated: true},
		{name: "early end", recorded: ptr.To("")},
		{name: "restored by an older agent"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			pod := endedRestorePod("", "second")
			delete(pod.Annotations, podcontract.RestoreContainerIDsAnnotation)
			if test.recorded != nil {
				pod.Annotations[podcontract.RestoreContainerIDsAnnotation] = *test.recorded
			}
			w := makeTestController(t, pod)
			w.runtime = &fakeRuntime{resolveContainerPID: 4242}

			processQueuedRestorePod(t, w, pod)

			clientset := w.clientset.(*fake.Clientset)
			assert.Equal(t, test.wantRepeated, sawEventReason(clientset, restoreRepeatedReason))
			assert.Equal(t, !test.wantRepeated, sawEventReason(clientset, restoreAlreadyCompletedReason))
		})
	}
}

func TestRestoreAgainWhenTheContainerRestarts(t *testing.T) {
	w, pod := succeedingRestore(t)
	w.runtime = &fakeRuntime{resolveContainerPID: 4242}
	restoreCalls := 0
	w.restoreFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
		restoreCalls++
		return executor.RestoreResult{PlaceholderHostPID: 4242, RestoredPID: 1}, nil
	}
	processQueuedRestorePod(t, w, pod)
	require.Equal(t, 1, restoreCalls)

	live := restartContainer(t, w, pod, "second")
	processQueuedRestorePod(t, w, live)
	assert.Equal(t, 1, restoreCalls, "setting the restore back in progress must not restore")
	assert.True(t, sawEventReason(w.clientset.(*fake.Clientset), restoreRepeatedReason))
	assert.False(t, w.restoreHandled(live))

	live = livePod(t, w, pod)
	require.Equal(t, podcontract.RestoreReasonInProgress, restoredPodCondition(live).Reason)
	processQueuedRestorePod(t, w, live)
	assert.Equal(t, 2, restoreCalls)
	live = livePod(t, w, pod)
	assert.Equal(t, podcontract.RestoreReasonSucceeded, restoredPodCondition(live).Reason)
	assert.Equal(t, "main=second", live.Annotations[podcontract.RestoreContainerIDsAnnotation])
	record, _ := w.restoreRecord(live)
	assert.Equal(t, map[string]string{"main": "second"}, record)
}

func TestProcessRestoreQueueItemIgnoresFailedRestoreDuringPreflight(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	pod.Finalizers = []string{restorePodFinalizer}
	pod.Status.Phase = corev1.PodFailed
	pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
		Type:    corev1.PodConditionType(podcontract.RestoredCondition),
		Status:  corev1.ConditionFalse,
		Reason:  podcontract.RestoreReasonFailed,
		Message: "original restore failure",
	})
	w := makeTestController(t, pod)
	getCalls := 0
	w.client = ctrlfake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithRuntimeObjects(pod).
		WithStatusSubresource(&corev1.Pod{}).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, delegated client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				getCalls++
				return delegated.Get(ctx, key, obj, opts...)
			},
		}).
		Build()

	processQueuedRestorePod(t, w, pod)

	assert.Zero(t, getCalls, "failed restore preflight must not read PodSnapshot or PodSnapshotContent")
	condition := restoredPodCondition(pod)
	require.NotNil(t, condition)
	assert.Equal(t, podcontract.RestoreReasonFailed, condition.Reason)
	assert.Equal(t, "original restore failure", condition.Message)
	event := eventForReason(w.clientset.(*fake.Clientset), "RestoreAlreadyFailed")
	require.NotNil(t, event)
	assert.Equal(t, corev1.EventTypeWarning, event.Type)
	assert.Equal(t, "original restore failure", event.Message)
	live, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(context.Background(), pod.Name, metav1.GetOptions{})
	require.NoError(t, err)
	assert.False(t, hasFinalizer(live, restorePodFinalizer))
}

func TestDeletingInProgressRestoreRemovesFinalizer(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	pod.Finalizers = []string{restorePodFinalizer}
	now := metav1.Now()
	pod.DeletionTimestamp = &now
	pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
		Type: corev1.PodConditionType(podcontract.RestoredCondition), Status: corev1.ConditionFalse, Reason: podcontract.RestoreReasonInProgress,
	})
	w := makeTestController(t, pod)

	processQueuedRestorePod(t, w, pod)

	live, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(context.Background(), pod.Name, metav1.GetOptions{})
	require.NoError(t, err)
	assert.False(t, hasFinalizer(live, restorePodFinalizer))
	assert.False(t, hasPodStatusApply(w))
}

func TestReconcileRestorePodEmitsEventWhenStatusUpdateFails(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	w := makeTestController(t, pod)
	w.clientset.(*fake.Clientset).PrependReactor("patch", "pods", func(clientgotesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("status patch failed")
	})

	requeue := w.reconcileRestorePod(context.Background(), pod)

	assert.True(t, requeue)
	assert.True(t, sawEventReason(w.clientset.(*fake.Clientset), "RestoreStatusUpdateFailed"))
}

func TestRestoreRecordsTheContainerBeforeTheCondition(t *testing.T) {
	w, pod := succeedingRestore(t)

	processQueuedRestorePod(t, w, pod)

	recordAt, conditionAt := -1, -1
	for i, action := range w.clientset.(*fake.Clientset).Actions() {
		patch, ok := action.(clientgotesting.PatchAction)
		switch {
		case !ok:
		case strings.Contains(string(patch.GetPatch()), podcontract.RestoreContainerIDsAnnotation):
			recordAt = i
		case strings.Contains(string(patch.GetPatch()), `"reason":"RestoreSucceeded"`):
			conditionAt = i
		}
	}
	require.NotEqual(t, -1, recordAt, "the restored container must be recorded")
	require.NotEqual(t, -1, conditionAt, "the restore must end")
	assert.Less(t, recordAt, conditionAt)

	live, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(context.Background(), pod.Name, metav1.GetOptions{})
	require.NoError(t, err)
	assert.Equal(t, "main="+testContainerID, live.Annotations[podcontract.RestoreContainerIDsAnnotation])
	record, handled := w.restoreRecord(pod)
	assert.True(t, handled)
	assert.Equal(t, map[string]string{"main": testContainerID}, record)
}

func TestRestoreDoesNotWriteTheRecordAgainAfterAConflict(t *testing.T) {
	w, pod := succeedingRestore(t)
	clientset := w.clientset.(*fake.Clientset)
	conflicted := false
	clientset.PrependReactor("patch", "pods", func(action clientgotesting.Action) (bool, runtime.Object, error) {
		patch := action.(clientgotesting.PatchAction)
		if conflicted || patch.GetSubresource() != "status" || !strings.Contains(string(patch.GetPatch()), podcontract.RestoreReasonSucceeded) {
			return false, nil, nil
		}
		conflicted = true
		return true, nil, apierrors.NewConflict(patch.GetResource().GroupResource(), pod.Name, errors.New("a syncer wrote the status"))
	})

	processQueuedRestorePod(t, w, pod)

	records := 0
	for _, action := range clientset.Actions() {
		if patch, ok := action.(clientgotesting.PatchAction); ok && strings.Contains(string(patch.GetPatch()), podcontract.RestoreContainerIDsAnnotation) {
			records++
		}
	}
	assert.True(t, conflicted)
	assert.Equal(t, 1, records)
	live, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(context.Background(), pod.Name, metav1.GetOptions{})
	require.NoError(t, err)
	condition := restoredPodCondition(live)
	require.NotNil(t, condition)
	assert.Equal(t, podcontract.RestoreReasonSucceeded, condition.Reason)
	assert.Equal(t, "main="+testContainerID, live.Annotations[podcontract.RestoreContainerIDsAnnotation])
}

func TestRestoreDoesNotEndWhenTheRecordFails(t *testing.T) {
	w, pod := succeedingRestore(t)
	w.clientset.(*fake.Clientset).PrependReactor("patch", "pods", func(action clientgotesting.Action) (bool, runtime.Object, error) {
		patch := action.(clientgotesting.PatchAction)
		if strings.Contains(string(patch.GetPatch()), podcontract.RestoreContainerIDsAnnotation) {
			return true, nil, errors.New("annotation update failed")
		}
		return false, nil, nil
	})

	processQueuedRestorePod(t, w, pod)

	assert.False(t, w.restoreHandled(pod))
	assert.True(t, sawEventReason(w.clientset.(*fake.Clientset), restoreStatusUpdateFailedReason))
	live, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(context.Background(), pod.Name, metav1.GetOptions{})
	require.NoError(t, err)
	condition := restoredPodCondition(live)
	require.NotNil(t, condition)
	assert.Equal(t, podcontract.RestoreReasonInProgress, condition.Reason)
}

func TestFailRestorePodRecordsNoContainer(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	w := makeTestController(t, pod)

	w.failRestorePod(context.Background(), pod, errors.New("PodSnapshot snapshot-a not found"))

	assertNoContainerRecorded(t, w, pod)
}

func TestPreflightRestoreAllowsUnrelatedAnnotations(t *testing.T) {
	pod := restorePod(map[string]string{
		podcontract.RestoreFromAnnotation: "snapshot-a",
		"example.com/team":                "inference",
	})
	snapshot, content := readySnapshotObjects()
	w := makeTestController(t, pod, snapshot, content)
	path, err := nsmount.ResolveArtifactPath(w.config.Storage.BasePath, string(content.UID), "main")
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(path, 0o700))

	plan, err := w.preflightRestore(context.Background(), pod)
	require.NoError(t, err)
	require.NotNil(t, plan)
	assert.Equal(t, string(content.UID), plan.artifact.ContentUID)
	assert.Equal(t, "main", plan.artifact.SourceContainerName)
}

func TestReconcileRestorePodRunsPreflightOnce(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	snapshot, content := readySnapshotObjects()
	w := makeTestController(t, pod, snapshot, content)
	path, err := nsmount.ResolveArtifactPath(w.config.Storage.BasePath, string(content.UID), "main")
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(path, 0o700))
	getCalls := 0
	w.client = ctrlfake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithRuntimeObjects(pod, snapshot, content).
		WithStatusSubresource(&corev1.Pod{}).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, delegated client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				getCalls++
				return delegated.Get(ctx, key, obj, opts...)
			},
		}).
		Build()
	w.restoreFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
		return executor.RestoreResult{PlaceholderHostPID: 4242, RestoredPID: 1}, nil
	}

	requeue := w.reconcileRestorePod(context.Background(), pod)

	assert.False(t, requeue)
	assert.Equal(t, 2, getCalls, "preflight should read PodSnapshot and PodSnapshotContent once")
}

func TestGroupRestoreFinalizerPatchPreservesConcurrentChanges(t *testing.T) {
	for _, row := range []struct {
		name          string
		add, replaced bool
	}{
		{name: "add", add: true},
		{name: "remove"},
		{name: "add after replacement", add: true, replaced: true},
		{name: "remove after replacement", replaced: true},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Log("Race a member's finalizer patch with another writer")
			rg := newRestoreGroup(t)
			pod := rg.pods[0]
			pod.ResourceVersion = "1"
			if !row.add {
				pod.Finalizers = []string{restorePodFinalizer}
				setPodCondition(&pod.Status, corev1.PodCondition{Type: podcontract.RestoredCondition,
					Status: corev1.ConditionTrue, Reason: podcontract.RestoreReasonSucceeded})
			}
			h := newRestoreHarness(t, rg)
			h.setup().sessionConfig = func(context.Context, string, string, group.SessionNode) (coordinator.Config, error) {
				return coordinator.Config{}, group.ErrNoAttempt
			}
			const other = "other.example.com/protect"
			writes := 0
			h.prependPodReactor("patch", func(action clientgotesting.Action) (bool, runtime.Object, error) {
				if action.GetSubresource() != "" {
					return false, nil, nil
				}
				writes++
				var patch corev1.Pod
				if err := json.Unmarshal(action.(clientgotesting.PatchAction).GetPatch(), &patch); err != nil {
					return true, nil, err
				}
				assert.Equal(t, pod.UID, patch.UID)
				if writes == 1 {
					assert.Equal(t, "1", patch.ResourceVersion)
					obj, err := h.pods.Tracker().Get(action.GetResource(), pod.Namespace, pod.Name)
					if err != nil {
						return true, nil, err
					}
					live := obj.(*corev1.Pod)
					live.ResourceVersion = "2"
					live.Finalizers = append(live.Finalizers, other)
					if row.replaced {
						live.UID = "replacement"
					}
					if err := h.pods.Tracker().Update(action.GetResource(), live, pod.Namespace); err != nil {
						return true, nil, err
					}
					return true, nil, apierrors.NewConflict(action.GetResource().GroupResource(), pod.Name, errors.New("Pod changed"))
				}
				assert.Equal(t, "2", patch.ResourceVersion)
				return false, nil, nil
			})
			h.step()
			h.reconcile(pod)

			live := h.live(pod)
			assert.Contains(t, live.Finalizers, other)
			if row.replaced {
				assert.Equal(t, 1, writes, "do not retry on the replacement")
				assert.Equal(t, !row.add, hasFinalizer(live, restorePodFinalizer))
			} else {
				assert.Equal(t, 2, writes)
				assert.Equal(t, row.add, hasFinalizer(live, restorePodFinalizer))
			}
		})
	}
}

func TestRestoreFinalizerIsNotAddedWhilePreflightIsPending(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "missing-snapshot"})
	w := makeTestController(t, pod)

	processQueuedRestorePod(t, w, pod)

	live, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(context.Background(), pod.Name, metav1.GetOptions{})
	require.NoError(t, err)
	assert.False(t, hasFinalizer(live, restorePodFinalizer))
	for _, action := range w.clientset.(*fake.Clientset).Actions() {
		if update, ok := action.(clientgotesting.UpdateAction); ok && update.GetResource().Resource == "pods" {
			t.Fatal("restore finalizer must be patched, not updated")
		}
		patch, ok := action.(clientgotesting.PatchAction)
		if ok && patch.GetSubresource() == "" {
			t.Fatal("preflight-pending restore must not add a finalizer")
		}
	}
}

// TestRestoreFinalizerProtectsExecutionAndIsRemovedAfterSuccess checks that a
// restore starts only after both writes land on the Pod that was planned.
func TestRestoreFinalizerProtectsExecutionAndIsRemovedAfterSuccess(t *testing.T) {
	for _, tc := range []struct {
		name, stage, change  string
		wantProtectionErrors int
	}{
		{name: "continues from the finalizer response"},
		{name: "replaced before finalizer", stage: "before finalizer", change: "replace"},
		{name: "replaced before progress", stage: "before progress", change: "replace"},
		{name: "group route before progress", stage: "before progress", change: "group"},
		{name: "kubelet update before progress", stage: "before progress", change: "kubelet"},
		{name: "admission changes the finalizer response", stage: "finalizer admission"},
		{name: "admission changes the progress response", stage: "progress admission"},
		{name: "admission removes protection from the finalizer response", stage: "finalizer admission", change: "finalizer", wantProtectionErrors: 1},
		{name: "admission removes protection from the progress response", stage: "progress admission", change: "finalizer", wantProtectionErrors: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Log("Prepare a ready standalone restore and a versioned Pod")
			pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
			pod.ResourceVersion = "10"
			current := pod.DeepCopy()
			if tc.stage == "before finalizer" {
				current.UID, current.ResourceVersion = "replacement-pod", "11"
			}
			snapshot, content := readySnapshotObjects()
			w := makeTestController(t, current, snapshot, content)
			w.config.PageBroker = types.PageBrokerSpec{ControlSocketPath: "/pagebroker/control/pagebroker.sock"}
			path, err := nsmount.ResolveArtifactPath(w.config.Storage.BasePath, string(content.UID), "main")
			require.NoError(t, err)
			require.NoError(t, os.MkdirAll(path, 0o700))

			clientset := w.clientset.(*fake.Clientset)
			tracker := clientset.Tracker()
			applyPatch := clientgotesting.ObjectReaction(tracker)
			var startWrites []string
			clientset.PrependReactor("patch", "pods", func(action clientgotesting.Action) (bool, runtime.Object, error) {
				patch := action.(clientgotesting.PatchAction)
				submitted, _, err := observePodPatch(tracker, patch)
				if err != nil {
					return true, nil, err
				}
				condition := restoredPodCondition(submitted)
				adding := patch.GetSubresource() == "" && hasFinalizer(submitted, restorePodFinalizer)
				progress := condition != nil && condition.Reason == podcontract.RestoreReasonInProgress
				if adding || progress {
					startWrites = append(startWrites, string(submitted.UID)+"/"+submitted.ResourceVersion)
				}
				_, obj, err := applyPatch(action)
				if err != nil {
					return true, nil, err
				}
				written := obj.(*corev1.Pod)
				version, err := strconv.Atoi(written.ResourceVersion)
				if err != nil {
					return true, nil, err
				}
				written.ResourceVersion = strconv.Itoa(version + 1)
				if adding && tc.stage == "finalizer admission" || progress && tc.stage == "progress admission" {
					if tc.change == "finalizer" {
						written.Finalizers = nil
					} else {
						written.Annotations[podcontract.RestoreFromAnnotation] = "snapshot-b"
					}
				}

				// A write from another client lands before the next status apply.
				live := written.DeepCopy()
				if adding && tc.stage == "before progress" {
					live.ResourceVersion = strconv.Itoa(version + 2)
					switch tc.change {
					case "replace":
						live.UID, live.Finalizers = "replacement-pod", nil
					case "group":
						live.Annotations[podcontract.RestoreFromGroupAnnotation] = "captured-pair"
					case "kubelet":
						live.Status.PodIP = "10.0.0.2"
					}
				}
				return true, written, tracker.Update(patch.GetResource(), live, patch.GetNamespace())
			})

			restoreCalls := 0
			var request executor.RestoreRequest
			pods := clientset.CoreV1().Pods(pod.Namespace)
			w.restoreFn = func(ctx context.Context, _ snapshotruntime.Runtime, _ logr.Logger, got executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
				restoreCalls++
				request = got
				live, getErr := pods.Get(ctx, pod.Name, metav1.GetOptions{})
				if assert.NoError(t, getErr) {
					assert.True(t, hasFinalizer(live, restorePodFinalizer))
				}
				return executor.RestoreResult{PlaceholderHostPID: 4242, RestoredPID: 1}, nil
			}

			t.Log("Dispatch the original plan and check the effect of the writes")
			logs := &logRecorder{}
			ctx := logr.NewContext(t.Context(), logr.New(&recordingSink{recorder: logs}))
			requeue := w.reconcileRestorePod(ctx, pod)
			assert.Len(t, logs.fieldsOf("Cannot start restore on an unprotected Pod"), tc.wantProtectionErrors)
			live, err := pods.Get(t.Context(), pod.Name, metav1.GetOptions{})
			require.NoError(t, err)
			if tc.stage != "" {
				assert.True(t, requeue)
				assert.Zero(t, restoreCalls)
				assert.False(t, sawEventReason(clientset, restoreFinalizerUpdateFailedReason))
				assert.False(t, sawEventReason(clientset, restoreStatusUpdateFailedReason))
				if tc.stage != "progress admission" {
					assert.Nil(t, restoredPodCondition(live))
				}
				if tc.change == "replace" {
					assert.False(t, hasFinalizer(live, restorePodFinalizer))
				}
				if tc.stage == "finalizer admission" {
					assert.False(t, hasPodStatusApply(w))
				}
				if tc.change != "kubelet" {
					return
				}

				t.Log("Dispatch again from the Pod updated by the kubelet")
				processQueuedRestorePod(t, w, live)
			} else {
				assert.False(t, requeue)
				assert.Equal(t, []string{string(pod.UID) + "/10", string(pod.UID) + "/11"}, startWrites)
			}

			assert.Equal(t, 1, restoreCalls)
			assert.Equal(t, "main", request.ArtifactContainerName)
			assert.Equal(t, "main", request.DestinationContainerName)
			assert.Equal(t, "/pagebroker/control/pagebroker.sock", request.PageBrokerControlSocketPath)
			live, err = pods.Get(t.Context(), pod.Name, metav1.GetOptions{})
			require.NoError(t, err)
			assert.False(t, hasFinalizer(live, restorePodFinalizer))
			assert.Contains(t, string(lastPodStatusApply(t, w).GetPatch()), `"reason":"RestoreSucceeded"`)
		})
	}
}

// observePodPatch checks any preconditions the fake tracker would ignore.
func observePodPatch(tracker clientgotesting.ObjectTracker, patch clientgotesting.PatchAction) (*corev1.Pod, *corev1.Pod, error) {
	var submitted corev1.Pod
	if err := json.Unmarshal(patch.GetPatch(), &submitted); err != nil {
		return &submitted, nil, err
	}
	object, err := tracker.Get(patch.GetResource(), patch.GetNamespace(), patch.GetName())
	if err != nil {
		return &submitted, nil, err
	}
	live := object.(*corev1.Pod)
	if submitted.UID != "" && submitted.UID != live.UID ||
		submitted.ResourceVersion != "" && submitted.ResourceVersion != live.ResourceVersion {
		return &submitted, nil, apierrors.NewConflict(patch.GetResource().GroupResource(), patch.GetName(), errors.New("stale Pod"))
	}
	return &submitted, live, nil
}

func TestRestoreStatusRetryUsesCompletionSentinelWithoutReplayingRestore(t *testing.T) {
	for _, tc := range []struct {
		name, fault           string
		skipBefore, skipAfter string
		failed, wantWarning   bool
		committed, discard    bool
	}{
		{name: "status error", wantWarning: true},
		{name: "conflicts", fault: "conflicts", failed: true},
		{name: "timeout", fault: "timeout", failed: true, wantWarning: true},
		{name: "timeout after commit", fault: "timeout after commit", failed: true, wantWarning: true, committed: true},
		{name: "equivalent skip setting at conflict", skipAfter: "false"},
		{name: "changed skip setting at conflict", skipBefore: "false", skipAfter: "true", discard: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Log("Prepare one restore and fail its terminal status write")
			pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
			if tc.skipAfter != "" {
				pod.ResourceVersion = "10"
			}
			if tc.skipBefore != "" {
				pod.Annotations[podcontract.SkipCompatCheckAnnotation] = tc.skipBefore
			}
			snapshot, content := readySnapshotObjects()
			w := makeTestController(t, pod, snapshot, content)
			w.runtime = &fakeRuntime{resolveContainerPID: 4242}
			path, err := nsmount.ResolveArtifactPath(w.config.Storage.BasePath, string(content.UID), "main")
			require.NoError(t, err)
			require.NoError(t, os.MkdirAll(path, 0o700))

			restoreCalls := 0
			w.restoreFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
				restoreCalls++
				if tc.failed {
					return executor.RestoreResult{}, errors.New("the original restore failure")
				}
				return executor.RestoreResult{PlaceholderHostPID: 4242, RestoredPID: 1}, nil
			}
			sentinelWritten := false
			w.writeRestoreSentinelFn = func(pid int, name string, _ []byte) error {
				assert.Equal(t, 4242, pid)
				if tc.failed {
					assert.Equal(t, podcontract.RestoreFailedFile, name)
				} else {
					assert.Equal(t, podcontract.RestoreCompleteFile, name)
					sentinelWritten = true
				}
				return nil
			}
			w.restoreSentinelExistsFn = func(pid int, name string) (bool, error) {
				assert.Equal(t, 4242, pid)
				assert.Equal(t, podcontract.RestoreCompleteFile, name)
				return sentinelWritten, nil
			}
			statusPatches := 0
			retrying := false
			clientset := w.clientset.(*fake.Clientset)
			clientset.PrependReactor("patch", "pods", func(action clientgotesting.Action) (bool, runtime.Object, error) {
				patch := action.(clientgotesting.PatchAction)
				if patch.GetSubresource() != "status" {
					return false, nil, nil
				}
				statusPatches++
				if statusPatches == 1 || retrying {
					return false, nil, nil
				}
				if tc.skipAfter != "" {
					if statusPatches == 2 {
						_, live, err := observePodPatch(clientset.Tracker(), patch)
						if err != nil {
							return true, nil, err
						}
						updated := live.DeepCopy()
						updated.Annotations[podcontract.SkipCompatCheckAnnotation] = tc.skipAfter
						updated.ResourceVersion = "11"
						if err := clientset.Tracker().Update(patch.GetResource(), updated, pod.Namespace); err != nil {
							return true, nil, err
						}
					}
					_, _, err := observePodPatch(clientset.Tracker(), patch)
					return err != nil, nil, err
				}
				switch tc.fault {
				case "conflicts":
					return true, nil, apierrors.NewConflict(patch.GetResource().GroupResource(), pod.Name, errors.New("Pod changed"))
				case "timeout after commit":
					current, err := clientset.Tracker().Get(patch.GetResource(), pod.Namespace, pod.Name)
					if err != nil {
						return true, nil, err
					}
					live := current.(*corev1.Pod).DeepCopy()
					if err := json.Unmarshal(patch.GetPatch(), live); err != nil {
						return true, nil, err
					}
					if err := clientset.Tracker().Update(patch.GetResource(), live, pod.Namespace); err != nil {
						return true, nil, err
					}
					fallthrough
				case "timeout":
					return true, nil, apierrors.NewTimeoutError("terminal status timed out", 0)
				default:
					return true, nil, errors.New("terminal status failed")
				}
			})

			processQueuedRestorePod(t, w, pod)
			assert.Equal(t, 1, restoreCalls)
			assert.Equal(t, tc.wantWarning, sawEventReason(clientset, restoreStatusUpdateFailedReason))

			live, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(context.Background(), pod.Name, metav1.GetOptions{})
			require.NoError(t, err)
			if tc.skipAfter != "" {
				_, held := w.restoreCompletions.Load(pod.UID)
				assert.False(t, held)
				assert.Equal(t, tc.discard, hasFinalizer(live, restorePodFinalizer))
				assert.Equal(t, !tc.discard, w.restoreHandled(live))
				condition := restoredPodCondition(live)
				require.NotNil(t, condition)
				if tc.discard {
					assert.Equal(t, podcontract.RestoreReasonInProgress, condition.Reason)
				} else {
					assert.Equal(t, corev1.ConditionTrue, condition.Status)
					assert.Equal(t, podcontract.RestoreReasonSucceeded, condition.Reason)
				}
				return
			}

			assert.False(t, w.restoreHandled(pod))
			assert.True(t, hasFinalizer(live, restorePodFinalizer))
			condition := restoredPodCondition(live)
			require.NotNil(t, condition)
			// Keep the informer behind the API when the timeout hid a successful write.
			if tc.committed {
				assert.Equal(t, podcontract.RestoreReasonFailed, condition.Reason)
				condition.Reason = podcontract.RestoreReasonInProgress
			} else {
				assert.Equal(t, podcontract.RestoreReasonInProgress, condition.Reason)
			}

			t.Log("Retry publication without restoring the destination again")
			retrying = true
			previousPatches := statusPatches
			processQueuedRestorePod(t, w, live)
			assert.Equal(t, 1, restoreCalls, "a status retry must not replay CRIU")
			if tc.committed {
				assert.Equal(t, previousPatches, statusPatches)
			}
			assert.True(t, w.restoreHandled(live))

			live, err = w.clientset.CoreV1().Pods(pod.Namespace).Get(context.Background(), pod.Name, metav1.GetOptions{})
			require.NoError(t, err)
			assert.False(t, hasFinalizer(live, restorePodFinalizer))
			condition = restoredPodCondition(live)
			require.NotNil(t, condition)
			if tc.failed {
				assert.Equal(t, corev1.ConditionFalse, condition.Status)
				assert.Equal(t, podcontract.RestoreReasonFailed, condition.Reason)
				assert.Contains(t, condition.Message, "the original restore failure")
			} else {
				assert.Equal(t, corev1.ConditionTrue, condition.Status)
				assert.Equal(t, podcontract.RestoreReasonSucceeded, condition.Reason)
			}
		})
	}
}

func TestRestoreFinalizerRemovalRetriesWithoutReplayingRestore(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	snapshot, content := readySnapshotObjects()
	w := makeTestController(t, pod, snapshot, content)
	path, err := nsmount.ResolveArtifactPath(w.config.Storage.BasePath, string(content.UID), "main")
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(path, 0o700))
	restoreCalls := 0
	w.restoreFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
		restoreCalls++
		return executor.RestoreResult{PlaceholderHostPID: 4242, RestoredPID: 1}, nil
	}
	finalizerPatches := 0
	w.clientset.(*fake.Clientset).PrependReactor("patch", "pods", func(action clientgotesting.Action) (bool, runtime.Object, error) {
		if !isFinalizerPatch(action) {
			return false, nil, nil
		}
		finalizerPatches++
		if finalizerPatches == 2 {
			return true, nil, errors.New("finalizer update failed")
		}
		return false, nil, nil
	})

	processQueuedRestorePod(t, w, pod)
	assert.Equal(t, 1, restoreCalls)
	assert.True(t, sawEventReason(w.clientset.(*fake.Clientset), restoreFinalizerUpdateFailedReason))

	live, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(context.Background(), pod.Name, metav1.GetOptions{})
	require.NoError(t, err)
	processQueuedRestorePod(t, w, live)
	assert.Equal(t, 1, restoreCalls)
	live, err = w.clientset.CoreV1().Pods(pod.Namespace).Get(context.Background(), pod.Name, metav1.GetOptions{})
	require.NoError(t, err)
	assert.False(t, hasFinalizer(live, restorePodFinalizer))
}

func TestApplyRestoredConditionUsesServerSideApply(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	w := makeTestController(t, pod)
	_, err := w.applyRestoredCondition(context.Background(), pod, corev1.ConditionFalse, "SnapshotPending", "waiting")
	require.NoError(t, err)

	patch := lastPodStatusApply(t, w)
	assert.Equal(t, ktypes.ApplyPatchType, patch.GetPatchType())
	payload := string(patch.GetPatch())
	assert.Contains(t, payload, `"type":"nvidia.com/Restored"`)
	assert.Contains(t, payload, `"reason":"SnapshotPending"`)
	assert.Contains(t, payload, `"message":"waiting"`)
	assert.NotContains(t, payload, `"type":"Ready"`)
	assert.NotContains(t, payload, `"annotations"`)
}

func TestApplyRestoredConditionPreservesTransitionTimeForSameStatus(t *testing.T) {
	transition := metav1.NewTime(time.Unix(123, 0))
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
		Type: corev1.PodConditionType(podcontract.RestoredCondition), Status: corev1.ConditionFalse, LastTransitionTime: transition,
	})
	w := makeTestController(t, pod)
	_, err := w.applyRestoredCondition(context.Background(), pod, corev1.ConditionFalse, "ArtifactPending", "waiting")
	require.NoError(t, err)

	assert.Contains(t, string(lastPodStatusApply(t, w).GetPatch()), transition.UTC().Format(time.RFC3339))
}

// TestCaptureQueueHoldsRetriggersUntilDone is the property that replaced the capture Lease:
// triggers arriving mid-reconcile fold into one redelivery, after Done.
func TestCaptureQueueHoldsRetriggersUntilDone(t *testing.T) {
	w := makeTestController(t, restorePod(nil))
	const name = "podsnapshotcontent-abc"

	w.captureQueue.Add(name)
	got, shutdown := w.captureQueue.Get()
	require.False(t, shutdown)
	assert.Equal(t, name, got)

	// Three triggers arrive mid-reconcile (content event, resync, source-pod event).
	w.captureQueue.Add(name)
	w.captureQueue.Add(name)
	w.captureQueue.Add(name)
	assert.Equal(t, 0, w.captureQueue.Len(), "a key being processed is not handed out again")

	w.captureQueue.Done(name)
	assert.Equal(t, 1, w.captureQueue.Len(), "the triggers collapse into a single redelivery")

	got, shutdown = w.captureQueue.Get()
	require.False(t, shutdown)
	assert.Equal(t, name, got)
	w.captureQueue.Done(name)
}

func TestEnqueueCaptureForSourcePodQueuesEveryNamedWorkOrder(t *testing.T) {
	w := makeTestController(t, restorePod(nil))
	w.contentIndexer = seedIndex(t,
		contentForWorker0("podsnapshotcontent-a", metav1.Unix(1000, 0), ""),
		contentForWorker0("podsnapshotcontent-b", metav1.Unix(2000, 0), ""),
	)

	w.enqueueCaptureForSourcePod(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "inference", Name: "worker-0"},
	})

	assert.Equal(t, 2, w.captureQueue.Len())
}

func TestEnqueueCaptureForSourcePodIgnoresUnknownPod(t *testing.T) {
	w := makeTestController(t, restorePod(nil))
	w.contentIndexer = seedIndex(t)

	w.enqueueCaptureForSourcePod(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "inference", Name: "worker-0"},
	})
	w.enqueueCaptureForSourcePod("not-a-pod")

	assert.Equal(t, 0, w.captureQueue.Len())
}

// TestProcessCaptureQueueItemRequeuesOnError: a failed reconcile is retried rather than left to
// the resync.
func TestProcessCaptureQueueItemRequeuesOnError(t *testing.T) {
	w := makeTestController(t, restorePod(nil))
	// An indexer without podRefIndex makes captureOwnerForPod fail; any reconcile error will do.
	w.contentIndexer = cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
	content := makeWorkOrder("podsnapshotcontent-abc", testNodeName, "abc")
	pod := makeSourcePod()
	pod.Spec.NodeName = testNodeName
	w.client = ctrlfake.NewClientBuilder().WithScheme(testScheme(t)).
		WithObjects(content, pod).
		WithStatusSubresource(&snapshotv1alpha1.PodSnapshotContent{}).Build()
	require.NoError(t, w.contentIndexer.Add(mustUnstructured(t, content)))

	w.captureQueue.Add(content.Name)
	got, _ := w.captureQueue.Get()
	w.processCaptureQueueItem(context.Background(), got)

	assert.Eventually(t, func() bool { return w.captureQueue.Len() == 1 }, time.Second, 5*time.Millisecond,
		"a reconcile error must be requeued with backoff")
}

func TestRunRestoreCleanupFailureStillCompletesRestore(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	w := makeTestController(t, pod)
	w.config.PageBroker.RestoreMode = "direct"
	w.config.CustomStorageAvailable = true
	artifactPath := t.TempDir()
	artifact := &restoreArtifact{
		SnapshotName:        "snapshot-a",
		ContentUID:          "content-uid",
		SourceContainerName: "main",
		Path:                artifactPath,
		BasePath:            w.config.Storage.BasePath,
		RestoreMode:         w.config.PageBroker.RestoreMode,
	}

	var request executor.RestoreRequest
	w.restoreFn = func(_ context.Context, _ snapshotruntime.Runtime, _ logr.Logger, got executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
		request = got
		return executor.RestoreResult{PlaceholderHostPID: 4242, RestoredPID: 77}, executor.NewRestoreCleanupError(errors.New("unmount checkpoint artifact: unmount failed"))
	}
	var sentinelPID int
	var sentinelContents string
	w.writeRestoreSentinelFn = func(pid int, _ string, contents []byte) error {
		sentinelPID = pid
		sentinelContents = string(contents)
		return nil
	}

	err := w.runRestore(context.Background(), pod, &restorePlan{artifact: artifact}, "engine-0", "ctr-abc", time.Time{}, false)
	require.NoError(t, err)
	assert.Equal(t, "content-uid", request.ContentUID)
	assert.Equal(t, "direct", request.PageBrokerRestoreMode)
	assert.True(t, request.CustomStorageAvailable)
	assert.Equal(t, w.config.Storage.BasePath, request.BasePath)
	assert.Equal(t, "main", request.ArtifactContainerName)
	assert.Equal(t, "engine-0", request.DestinationContainerName)
	assert.Equal(t, 4242, sentinelPID)
	assert.Equal(t, "pid=77\n", sentinelContents)
	assert.True(t, sawEventReason(w.clientset.(*fake.Clientset), "RestoreCleanupFailed"))
}

func TestRunRestoreRetriesFullRestoreUntilFailureCleanupSucceeds(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	w := makeTestController(t, pod)
	w.runtime = &fakeRuntime{resolveContainerPID: 4242}
	artifact := &restoreArtifact{SnapshotName: "snapshot-a", ContentUID: "content-uid", SourceContainerName: "main"}
	restoreCalls := 0
	w.restoreFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
		restoreCalls++
		return executor.RestoreResult{}, errors.New("criu restore failed")
	}
	signalCalls := 0
	w.sendSignalFn = func(logr.Logger, int, syscall.Signal, string) error {
		signalCalls++
		if signalCalls == 1 {
			return errors.New("placeholder still busy")
		}
		return nil
	}

	err := w.runRestore(context.Background(), pod, &restorePlan{artifact: artifact}, "main", "ctr-abc", time.Time{}, true)
	require.Error(t, err)
	assert.Equal(t, 1, restoreCalls)

	err = w.runRestore(context.Background(), pod, &restorePlan{artifact: artifact}, "main", "ctr-abc", time.Time{}, false)
	require.Error(t, err)
	assert.Equal(t, 2, restoreCalls, "CRIU restore should retry when the previous cleanup did not finish")
}

func TestRunRestoreFailureKillsPlaceholder(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	pod.Finalizers = []string{restorePodFinalizer}
	w := makeTestController(t, pod)
	w.runtime = &fakeRuntime{resolveContainerPID: 4242}
	artifact := &restoreArtifact{SnapshotName: "snapshot-a", ContentUID: "content-uid", SourceContainerName: "main"}
	restoreCalls := 0
	w.restoreFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
		restoreCalls++
		return executor.RestoreResult{}, errors.New("criu restore failed")
	}
	signalCalls := 0
	w.sendSignalFn = func(logr.Logger, int, syscall.Signal, string) error {
		signalCalls++
		return nil
	}
	err := w.runRestore(context.Background(), pod, &restorePlan{artifact: artifact}, "main", "ctr-abc", time.Time{}, true)
	require.Error(t, err)
	assert.Equal(t, 1, restoreCalls)
	assert.Equal(t, 1, signalCalls)
}

func TestRunRestoreWritesRestoredPIDToCompletionSentinel(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	w := makeTestController(t, pod)
	artifact := &restoreArtifact{SnapshotName: "snapshot-a", ContentUID: "content-uid", SourceContainerName: "main"}
	w.restoreFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
		return executor.RestoreResult{PlaceholderHostPID: 4242, RestoredPID: 77}, nil
	}
	written := map[string]string{}
	w.writeRestoreSentinelFn = func(pid int, name string, contents []byte) error {
		assert.Equal(t, 4242, pid)
		written[name] = string(contents)
		return nil
	}

	err := w.runRestore(context.Background(), pod, &restorePlan{artifact: artifact}, "main", "ctr-abc", time.Time{}, false)
	require.NoError(t, err)
	require.Equal(t, map[string]string{podcontract.RestoreCompleteFile: "pid=77\n"}, written)
	parsed, err := podcontract.ParseRestoreComplete([]byte(written[podcontract.RestoreCompleteFile]))
	require.NoError(t, err)
	assert.Equal(t, 77, parsed.PID)
}

// Every path that kills the placeholder first tries to leave restore-failed, so
// a restarted container does not wait for a restore that will not come. The
// marker is best effort: the kill happens even when it cannot be written.
func TestRunRestoreMarksFailureBeforeKillingPlaceholder(t *testing.T) {
	for name, tc := range map[string]struct {
		restoreErr     error
		failedWriteErr error
		completeErr    error
	}{
		"restore error": {
			restoreErr: errors.New("criu restore failed"),
		},
		"restore error and marker write fails": {
			restoreErr:     errors.New("criu restore failed"),
			failedWriteErr: errors.New("control volume gone"),
		},
		"restore-complete write fails": {
			completeErr: errors.New("control volume gone"),
		},
		"restore-complete and marker writes fail": {
			completeErr:    errors.New("control volume gone"),
			failedWriteErr: errors.New("control volume gone"),
		},
	} {
		t.Run(name, func(t *testing.T) {
			pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
			w := makeTestController(t, pod)
			w.runtime = &fakeRuntime{resolveContainerPID: 4242}
			artifact := &restoreArtifact{SnapshotName: "snapshot-a", ContentUID: "content-uid", SourceContainerName: "main"}
			w.restoreFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
				if tc.restoreErr != nil {
					return executor.RestoreResult{}, tc.restoreErr
				}
				return executor.RestoreResult{PlaceholderHostPID: 4242, RestoredPID: 77}, nil
			}
			var calls []string
			w.writeRestoreSentinelFn = func(pid int, name string, _ []byte) error {
				assert.Equal(t, 4242, pid)
				calls = append(calls, "write "+name)
				if name == podcontract.RestoreFailedFile {
					return tc.failedWriteErr
				}
				return tc.completeErr
			}
			w.sendSignalFn = func(_ logr.Logger, pid int, sig syscall.Signal, _ string) error {
				assert.Equal(t, 4242, pid)
				assert.Equal(t, syscall.SIGKILL, sig)
				calls = append(calls, "kill")
				return nil
			}

			err := w.runRestore(context.Background(), pod, &restorePlan{artifact: artifact}, "main", "ctr-abc", time.Time{}, false)
			require.Error(t, err)
			want := []string{"write " + podcontract.RestoreFailedFile, "kill"}
			if tc.restoreErr == nil {
				want = append([]string{"write " + podcontract.RestoreCompleteFile}, want...)
			}
			assert.Equal(t, want, calls)
		})
	}
}

// The restore proxy exits by itself once it sees restore-failed, so the kill
// can find the placeholder already gone. That is not a second failure.
func TestRunRestoreIgnoresPlaceholderThatAlreadyExited(t *testing.T) {
	for name, tc := range map[string]struct {
		restoreErr  error
		completeErr error
		want        string
	}{
		"restore error":                {restoreErr: errors.New("criu restore failed"), want: "criu restore failed"},
		"restore-complete write fails": {completeErr: errors.New("control volume gone"), want: "failed to write restore-complete sentinel: control volume gone"},
	} {
		t.Run(name, func(t *testing.T) {
			pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
			w := makeTestController(t, pod)
			w.runtime = &fakeRuntime{resolveContainerPID: 4242}
			artifact := &restoreArtifact{SnapshotName: "snapshot-a", ContentUID: "content-uid", SourceContainerName: "main"}
			w.restoreFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
				return executor.RestoreResult{PlaceholderHostPID: 4242, RestoredPID: 77}, tc.restoreErr
			}
			w.writeRestoreSentinelFn = func(_ int, name string, _ []byte) error {
				if name == podcontract.RestoreCompleteFile {
					return tc.completeErr
				}
				return nil
			}
			w.sendSignalFn = func(_ logr.Logger, pid int, _ syscall.Signal, _ string) error {
				return fmt.Errorf("failed to signal PID %d: %w", pid, syscall.ESRCH)
			}

			err := w.runRestore(context.Background(), pod, &restorePlan{artifact: artifact}, "main", "ctr-abc", time.Time{}, false)

			require.EqualError(t, err, tc.want)
		})
	}
}

func TestRunRestoreFailureWritesNothingForUnresolvedContainer(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	w := makeTestController(t, pod)
	w.runtime = &fakeRuntime{} // ResolveContainer fails
	artifact := &restoreArtifact{SnapshotName: "snapshot-a", ContentUID: "content-uid", SourceContainerName: "main"}
	w.restoreFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
		return executor.RestoreResult{}, errors.New("criu restore failed")
	}
	w.writeRestoreSentinelFn = func(int, string, []byte) error {
		t.Error("no PID was resolved, so there is no container root to write through")
		return nil
	}
	w.sendSignalFn = func(logr.Logger, int, syscall.Signal, string) error {
		t.Error("no PID was resolved, so nothing may be killed")
		return nil
	}

	err := w.runRestore(context.Background(), pod, &restorePlan{artifact: artifact}, "main", "ctr-abc", time.Time{}, false)

	require.ErrorContains(t, err, "criu restore failed")
	require.ErrorContains(t, err, "placeholder PID could not be resolved after restore failure")
}

// A failed attempt can stop the container after the runtime reported its PID,
// so the write through /host/proc fails. The container's own filesystem is
// gone with it, so the agent writes nothing elsewhere and still kills.
func TestRunRestoreFailureWritesNothingElseForAStoppedContainer(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	w := makeTestController(t, pod)
	w.runtime = &fakeRuntime{resolveContainerPID: 4242}
	artifact := &restoreArtifact{SnapshotName: "snapshot-a", ContentUID: "content-uid", SourceContainerName: "main"}
	w.restoreFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
		return executor.RestoreResult{}, errors.New("criu restore failed")
	}
	var calls []string
	w.writeRestoreSentinelFn = func(pid int, name string, _ []byte) error {
		calls = append(calls, fmt.Sprintf("write %d %s", pid, name))
		return fmt.Errorf("open /host/proc/%d/root: %w", pid, syscall.ENOENT)
	}
	w.sendSignalFn = func(logr.Logger, int, syscall.Signal, string) error {
		calls = append(calls, "kill")
		return nil
	}

	err := w.runRestore(context.Background(), pod, &restorePlan{artifact: artifact}, "main", "ctr-abc", time.Time{}, false)

	require.Error(t, err)
	assert.Equal(t, []string{"write 4242 " + podcontract.RestoreFailedFile, "kill"}, calls)
}

func TestRestoreDestinations(t *testing.T) {
	t.Run("map annotation needs no API read", func(t *testing.T) {
		pod := multiRestorePod()
		w := makeTestController(t, pod) // no PodSnapshot exists

		got, err := w.RestoreDestinations(context.Background(), pod)

		require.NoError(t, err)
		assert.Equal(t, []string{"engine-0", "engine-1"}, got)
	})

	t.Run("without a map the destination is the captured container", func(t *testing.T) {
		pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
		snapshot, content := readySnapshotObjects()
		w := makeTestController(t, pod, snapshot, content)

		got, err := w.RestoreDestinations(context.Background(), pod)

		require.NoError(t, err)
		assert.Equal(t, []string{content.Spec.Source.PodRef.Containers[0]}, got)
	})

	t.Run("without a map a PodSnapshot still being taken is enough", func(t *testing.T) {
		pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
		snapshot, _ := readySnapshotObjects()
		snapshot.Status = snapshotv1alpha1.PodSnapshotStatus{} // not Ready, no content bound
		w := makeTestController(t, pod, snapshot)

		got, err := w.RestoreDestinations(context.Background(), pod)

		require.NoError(t, err)
		assert.Equal(t, snapshot.Spec.Source.PodRef.Containers, got)
	})

	t.Run("without a map a missing PodSnapshot is an error", func(t *testing.T) {
		pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
		w := makeTestController(t, pod)

		_, err := w.RestoreDestinations(context.Background(), pod)

		require.Error(t, err)
	})
}

func TestRunRestoreFinalizesExistingCompletionSentinelWithoutReplay(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
		Type:   corev1.PodConditionType(podcontract.RestoredCondition),
		Status: corev1.ConditionFalse,
		Reason: podcontract.RestoreReasonInProgress,
	})
	w := makeTestController(t, pod)
	w.runtime = &fakeRuntime{resolveContainerPID: 4242}
	w.restoreSentinelExistsFn = func(pid int, name string) (bool, error) {
		assert.Equal(t, 4242, pid)
		assert.Equal(t, podcontract.RestoreCompleteFile, name)
		return true, nil
	}
	w.restoreFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
		t.Fatal("restore executor must not be replayed after the completion sentinel exists")
		return executor.RestoreResult{}, nil
	}
	artifact := &restoreArtifact{SnapshotName: "snapshot-a", ContentUID: "content-uid", SourceContainerName: "main"}

	err := w.runRestore(context.Background(), pod, &restorePlan{artifact: artifact}, "main", "ctr-abc", time.Time{}, true)
	require.NoError(t, err)
}

// An agent older than this change wrote restore-complete on the control
// volume, and stopped before it wrote the condition.
func TestRunRestoreFinalizesCompletionSentinelOnTheControlVolumeWithoutReplay(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
		Type:   corev1.PodConditionType(podcontract.RestoredCondition),
		Status: corev1.ConditionFalse,
		Reason: podcontract.RestoreReasonInProgress,
	})
	w := makeTestController(t, pod)
	w.runtime = &fakeRuntime{resolveContainerPID: 4242}
	w.controlSentinelExistsFn = func(pid int, name string) (bool, error) {
		assert.Equal(t, 4242, pid)
		assert.Equal(t, podcontract.RestoreCompleteFile, name)
		return true, nil
	}
	w.restoreFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
		t.Fatal("restore executor must not be replayed after an older agent wrote the completion sentinel")
		return executor.RestoreResult{}, nil
	}
	artifact := &restoreArtifact{SnapshotName: "snapshot-a", ContentUID: "content-uid", SourceContainerName: "main"}

	err := w.runRestore(context.Background(), pod, &restorePlan{artifact: artifact}, "main", "ctr-abc", time.Time{}, true)
	require.NoError(t, err)
}

// See SNEP-999, Temporary checks for upgrades.
func TestRecoverCompletedRestoreReadsTheControlVolumeOnlyWithoutARecord(t *testing.T) {
	for _, tc := range []struct {
		name     string
		recorded bool
		want     bool
	}{
		{name: "restored by an older agent", want: true},
		{name: "recorded by this agent", recorded: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
			if tc.recorded {
				pod.Annotations[podcontract.RestoreContainerIDsAnnotation] = "main=ctr-old"
			}
			pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
				Type:   corev1.PodConditionType(podcontract.RestoredCondition),
				Status: corev1.ConditionFalse,
				Reason: podcontract.RestoreReasonInProgress,
			})
			w := makeTestController(t, pod)
			w.runtime = &fakeRuntime{resolveContainerPID: 4242}
			read := false
			w.controlSentinelExistsFn = func(int, string) (bool, error) {
				read = true
				return true, nil
			}
			artifact := &restoreArtifact{SnapshotName: "snapshot-a", ContentUID: "content-uid", SourceContainerName: "main"}

			completed, err := w.newRestoreOperation(pod, &restorePlan{artifact: artifact}, "main", "ctr-abc", time.Time{}).recoverCompletedRestore(context.Background())

			require.NoError(t, err)
			assert.Equal(t, tc.want, completed)
			assert.Equal(t, !tc.recorded, read)
		})
	}
}

func TestRestoreDestinationsForGroup(t *testing.T) {
	pod := restorePod(map[string]string{
		podcontract.RestoreFromGroupAnnotation:   "pair",
		podcontract.RestoreGroupLabelsAnnotation: "replica",
		podcontract.RestoreMemberLabelAnnotation: "member",
	})
	pod.Labels = map[string]string{"replica": "1", "member": "worker"}
	t.Run("pod groups are disabled", func(t *testing.T) {
		target := pod.DeepCopy()
		target.Annotations[podcontract.RestoreContainerMapAnnotation] = "main=engine"
		w := makeTestController(t, target)
		got, err := w.RestoreDestinations(t.Context(), target)
		require.ErrorContains(t, err, "pod groups are disabled on this agent")
		assert.Empty(t, got)

		got, err = w.RestoreDestinations(t.Context(), multiRestorePod())
		require.NoError(t, err)
		assert.Equal(t, []string{"engine-0", "engine-1"}, got)
	})

	t.Run("explicit map before any claim or snapshot", func(t *testing.T) {
		target := pod.DeepCopy()
		target.Annotations[podcontract.RestoreContainerMapAnnotation] = "main=engine"
		w := makeTestController(t, target)
		w.EnablePodGroups(group.DiscoveryConfig{Selector: labels.Everything()})
		got, err := w.RestoreDestinations(t.Context(), target)
		require.NoError(t, err)
		assert.Equal(t, []string{"engine"}, got)

		target.Annotations[podcontract.RestoreContainerMapAnnotation] = "main=engine,main=copy"
		_, err = w.RestoreDestinations(t.Context(), target)
		require.ErrorContains(t, err, "names 2 destinations")

		delete(target.Labels, "member")
		target.Annotations[podcontract.RestoreContainerMapAnnotation] = "main=engine"
		_, err = w.RestoreDestinations(t.Context(), target)
		require.ErrorContains(t, err, "invalid member ID")
	})

	t.Run("implicit map uses the binding for the member label", func(t *testing.T) {
		_, content := readySnapshotObjects()
		groupContent := &snapshotv1alpha1.PodGroupSnapshotContent{
			ObjectMeta: metav1.ObjectMeta{Name: "group-content", UID: "group-content-uid"},
			Status: snapshotv1alpha1.PodGroupSnapshotContentStatus{
				Members: []snapshotv1alpha1.PodGroupSnapshotContentMemberStatus{{
					ID: "worker", Content: snapshotv1alpha1.ObjectIdentity{Name: content.Name, UID: content.UID},
				}},
			},
		}
		snapshot := &snapshotv1alpha1.PodGroupSnapshot{
			ObjectMeta: metav1.ObjectMeta{Name: "pair", Namespace: pod.Namespace},
			Status: snapshotv1alpha1.PodGroupSnapshotStatus{
				BoundGroupContentRef: &snapshotv1alpha1.ObjectIdentity{Name: groupContent.Name, UID: groupContent.UID},
			},
		}
		w := makeTestController(t, pod, snapshot, groupContent, content)
		w.EnablePodGroups(group.DiscoveryConfig{Selector: labels.Everything()})
		got, err := w.RestoreDestinations(t.Context(), pod)
		require.NoError(t, err)
		assert.Equal(t, content.Spec.Source.PodRef.Containers, got)

		snapshot.Status.BoundGroupContentRef.UID = "replaced"
		require.NoError(t, w.client.Update(t.Context(), snapshot))
		_, err = w.RestoreDestinations(t.Context(), pod)
		require.ErrorContains(t, err, "not replaced")
	})
}

func TestRestoreArtifactReady(t *testing.T) {
	w := makeTestController(t, nil)
	ready, err := w.artifacts.restoreArtifactReady(testr.New(t), "inference/restore-worker", w.config.Storage.BasePath+"/missing")
	require.NoError(t, err)
	assert.False(t, ready)

	file := w.config.Storage.BasePath + "/file"
	require.NoError(t, os.WriteFile(file, []byte("x"), 0o600))
	_, err = w.artifacts.restoreArtifactReady(testr.New(t), "inference/restore-worker", file)
	require.Error(t, err)
}

const wantContainerOperationAttempts = 4

// TestRestoreFinalizerRemovalUsesTheObservedPod covers the handoff from the
// status response to the metadata patch and the dispatch retry on conflict.
func TestRestoreFinalizerRemovalUsesTheObservedPod(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status corev1.ConditionStatus
		change string
		before string
	}{
		{name: "standalone succeeds", status: corev1.ConditionTrue},
		{name: "standalone fails", status: corev1.ConditionFalse},
		{name: "another finalizer added", change: "add"},
		{name: "same-name replacement", change: "replace"},
		{name: "replaced before status", before: "replace"},
		{name: "group route before status", before: "group"},
		{name: "kubelet updated status", before: "kubelet"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Log("Start with a protected restore Pod and an API that enforces preconditions")
			pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
			pod.UID, pod.ResourceVersion = "original-pod", "10"
			pod.Finalizers = []string{restorePodFinalizer}
			snapshot, _ := readySnapshotObjects()
			snapshot.Spec.PodGroup = &snapshotv1alpha1.PodGroupSnapshotMembership{
				ObjectIdentity: snapshotv1alpha1.ObjectIdentity{Name: "captured-pair", UID: "group-content-uid"},
				MemberID:       "leader",
			}
			// Seed the change before the stale worker makes its terminal apply.
			current := pod.DeepCopy()
			if tc.before != "" {
				current.ResourceVersion = "11"
			}
			switch tc.before {
			case "replace":
				current.UID = "replacement-pod"
			case "group":
				current.Annotations[podcontract.RestoreFromGroupAnnotation] = "captured-pair"
			case "kubelet":
				current.Status.Phase = corev1.PodRunning
			}
			w := makeTestController(t, current, snapshot)
			clientset := w.clientset.(*fake.Clientset)
			var versions []string
			clientset.PrependReactor("patch", "pods", func(action clientgotesting.Action) (bool, runtime.Object, error) {
				patch := action.(clientgotesting.PatchAction)
				submitted, live, err := observePodPatch(clientset.Tracker(), patch)
				_, record := submitted.Annotations[podcontract.RestoreContainerIDsAnnotation]
				if patch.GetSubresource() == "" && !record {
					versions = append(versions, submitted.ResourceVersion)
				}
				if err != nil {
					return true, nil, err
				}
				if patch.GetSubresource() == "status" {
					live.Status.Conditions = submitted.Status.Conditions
					live.ResourceVersion = "11"
					written := live.DeepCopy()
					switch tc.change {
					case "add":
						live.Finalizers = append(live.Finalizers, "example.test/keep")
						live.ResourceVersion = "12"
					case "replace":
						live.UID = "replacement-pod"
						live.ResourceVersion = "12"
					}
					err := clientset.Tracker().Update(patch.GetResource(), live, pod.Namespace)
					return true, written, err
				}
				return false, nil, nil
			})

			t.Log("Finish using the written status or retry the refusal after another write")
			if tc.change == "" {
				clientset.ClearActions()
				status := tc.status
				if tc.before != "" {
					status = corev1.ConditionTrue
				}
				require.NoError(t, w.finishRestore(t.Context(), pod, nil, status, "TestFinished", "finished"))
				reads := 0
				for _, action := range clientset.Actions() {
					if action.GetVerb() == "get" {
						reads++
					}
				}
				if tc.before == "" {
					assert.Zero(t, reads)
				} else {
					assert.Equal(t, 1, reads)
				}
			} else {
				assert.True(t, w.reconcileRestorePod(t.Context(), pod))
			}
			pods := clientset.CoreV1().Pods(pod.Namespace)
			live, err := pods.Get(t.Context(), pod.Name, metav1.GetOptions{})
			require.NoError(t, err)
			if tc.before == "replace" || tc.before == "group" {
				assert.Nil(t, restoredPodCondition(live))
				assert.False(t, w.restoreHandled(live))
				assert.Empty(t, eventsForReason(clientset, "TestFinished"))
				assert.True(t, hasFinalizer(live, restorePodFinalizer))
				assert.Empty(t, versions)
				assert.NotContains(t, live.Annotations, podcontract.RestoreContainerIDsAnnotation)
				return
			}
			if tc.change == "" {
				assert.Contains(t, live.Annotations, podcontract.RestoreContainerIDsAnnotation)
				condition := restoredPodCondition(live)
				require.NotNil(t, condition)
				status := tc.status
				if tc.before == "kubelet" {
					status = corev1.ConditionTrue
				}
				assert.Equal(t, status, condition.Status)
				assert.Equal(t, "TestFinished", condition.Reason)
				assert.Equal(t, "finished", condition.Message)
			}
			if tc.change == "add" {
				assert.True(t, hasFinalizer(live, restorePodFinalizer))
				processQueuedRestorePod(t, w, live)
				live, err = pods.Get(t.Context(), pod.Name, metav1.GetOptions{})
				require.NoError(t, err)
				assert.Equal(t, []string{"example.test/keep"}, live.Finalizers)
				assert.Equal(t, []string{"11", "12"}, versions)
			} else {
				assert.Equal(t, []string{"11"}, versions)
				assert.Equal(t, tc.change == "replace", hasFinalizer(live, restorePodFinalizer))
			}
			assert.Empty(t, eventsForReason(clientset, restoreFinalizerUpdateFailedReason))
		})
	}
}
