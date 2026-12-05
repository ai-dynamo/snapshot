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
	"sync"

	"testing"
	"testing/synctest"
	"time"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	"github.com/go-logr/logr/testr"
	specs "github.com/opencontainers/runtime-spec/specs-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ktypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	corev1listers "k8s.io/client-go/listers/core/v1"
	clientgotesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/ai-dynamo/snapshot/agent/internal/executor"
	"github.com/ai-dynamo/snapshot/agent/internal/nsmount"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/agent/internal/targetstatus"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
	"github.com/ai-dynamo/snapshot/api/compat"
	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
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
	terminateContainerFn func(context.Context, string) error
	containerStateFn     func(context.Context, string) (runtimeapi.ContainerState, error)
	// podUID is the Pod's UID on the node, as the runtime reports it.
	podUID   string
	podUIDFn func(context.Context, string) (string, error)
}

var _ snapshotruntime.Runtime = (*fakeRuntime)(nil)

func (r *fakeRuntime) ResolveContainer(_ context.Context, id string) (int, *specs.Spec, error) {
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
	if r.podUID != "" {
		return r.podUID, nil
	}
	return "restore-pod-uid", nil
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
	return nil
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
	if w.checkpointFn == nil || w.restoreFn == nil || w.writePodControlSentinelFn == nil || w.readPodControlSentinelFn == nil || w.executeCheckpointFn == nil || w.restoreQueue == nil {
		t.Fatal("default controller operations must be initialized")
	}
	if w.compareFn == nil {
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
	if pod != nil {
		coreObjects = append(coreObjects, pod)
		clientBuilder = clientBuilder.WithRuntimeObjects(pod)
	}
	clientBuilder = clientBuilder.WithStatusSubresource(&corev1.Pod{})
	w := &NodeController{
		config: &types.AgentConfig{
			NodeName: testNodeName,
			Storage:  types.StorageSpec{Type: "pvc", BasePath: t.TempDir()},
		},
		clientset:                 fake.NewClientset(coreObjects...),
		client:                    clientBuilder.Build(),
		runtime:                   &fakeRuntime{},
		injector:                  noopInjector{},
		restoreFn:                 executor.Restore,
		writePodControlSentinelFn: func(context.Context, string, string, string, []byte) error { return nil },
		readPodControlSentinelFn:  func(string, string, string) ([]byte, error) { return nil, nil },

		restoreQueue: workqueue.NewTypedDelayingQueue[client.ObjectKey](),
		compareFn:    compat.Compare,
		log:          testr.New(t),
		captureQueue: newTestCaptureQueue(t),
		stopCh:       make(chan struct{}),
	}
	// Set the clock and requeue as newDefaultController does.
	w.nowFn = time.Now
	w.requeueCaptureFn = w.captureQueue.AddAfter
	t.Cleanup(w.restoreQueue.ShutDown)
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
	w.processRestoreQueueItem(context.Background(), context.WithoutCancel(context.Background()), item)
}

func restoredPodCondition(pod *corev1.Pod) *corev1.PodCondition {
	for i := range pod.Status.Conditions {
		if pod.Status.Conditions[i].Type == corev1.PodConditionType(podcontract.RestoredCondition) {
			return &pod.Status.Conditions[i]
		}
	}
	return nil
}

func readySnapshotObjects() (*snapshotv1alpha1.PodSnapshot, *snapshotv1alpha1.PodSnapshotContent) {
	contentName := "podsnapshotcontent-snapshot-uid"
	snapshot := &snapshotv1alpha1.PodSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "snapshot-a", Namespace: "inference", UID: ktypes.UID("snapshot-uid")},
		Spec: snapshotv1alpha1.PodSnapshotSpec{
			Source: snapshotv1alpha1.PodSnapshotSource{
				PodRef: snapshotv1alpha1.PodReference{Name: "source", Containers: []string{"main"}},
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
			PodSnapshotRef: snapshotv1alpha1.PodSnapshotReference{Namespace: "inference", Name: "snapshot-a", UID: snapshot.UID},
			Source: snapshotv1alpha1.PodSnapshotContentSource{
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
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	w := makeTestController(t, pod)
	w.restoreQueue.ShutDown()
	testClock := clocktesting.NewFakeClock(time.Now())
	w.restoreQueue = workqueue.NewTypedDelayingQueueWithConfig(workqueue.TypedDelayingQueueConfig[client.ObjectKey]{Clock: testClock})
	t.Cleanup(w.restoreQueue.ShutDown)
	indexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
	require.NoError(t, indexer.Add(pod))
	w.restorePodLister = corev1listers.NewPodLister(indexer)
	key := client.ObjectKeyFromObject(pod)
	w.restoreQueue.Add(key)
	item, shutdown := w.restoreQueue.Get()
	require.False(t, shutdown)

	w.processRestoreQueueItem(context.Background(), context.WithoutCancel(context.Background()), item)

	assert.Contains(t, string(lastPodStatusApply(t, w).GetPatch()), `"reason":"SnapshotPending"`)
	assert.Zero(t, w.restoreQueue.Len())
	testClock.Step(restoreSafetyRequeueInterval)
	assert.Eventually(t, func() bool { return w.restoreQueue.Len() == 1 }, time.Second, time.Millisecond)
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
			require.True(t, w.skipCompatCheckRequested(pod))

			assert.False(t, w.reconcileRestorePod(t.Context(), context.WithoutCancel(t.Context()), pod))
			payload := string(lastPodStatusApply(t, w).GetPatch())
			assert.Contains(t, payload, podcontract.RestoreReasonIncompatible)
			assert.Contains(t, payload, "Member leader of PodGroupSnapshotContent captured-pair restores only with its group")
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
		if action.GetSubresource() != "status" {
			return false, nil, nil
		}
		var patch corev1.Pod
		require.NoError(t, json.Unmarshal(action.(clientgotesting.PatchAction).GetPatch(), &patch))
		if patch.UID != "" && patch.UID != replacement.UID {
			return true, nil, apierrors.NewConflict(action.GetResource().GroupResource(), pod.Name, errors.New("stale Pod UID"))
		}
		return false, nil, nil
	})

	assert.False(t, w.reconcileRestorePod(t.Context(), context.WithoutCancel(t.Context()), pod))

	live, err := pods.Get(t.Context(), pod.Name, metav1.GetOptions{})
	require.NoError(t, err)
	assert.Equal(t, replacement.UID, live.UID)
	assert.Nil(t, findRestoredCondition(live), "the stale preflight must not report on the replacement")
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
		return executor.RestoreResult{RestoredPID: 1}, nil
	}
	sentinels := make(chan string, 2)
	w.writePodControlSentinelFn = func(_ context.Context, podUID, destination, name string, _ []byte) error {
		assert.Equal(t, string(pod.UID), podUID)
		assert.Equal(t, podcontract.RestoreCompleteFile, name)
		sentinels <- destination
		return nil
	}

	done := make(chan bool, 1)
	go func() {
		done <- w.reconcileRestorePod(context.Background(), context.WithoutCancel(context.Background()), pod)
	}()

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

	assert.ElementsMatch(t, []string{"engine-0", "engine-1"}, []string{<-sentinels, <-sentinels})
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
		return executor.RestoreResult{RestoredPID: 1}, nil
	}

	requeue := w.reconcileRestorePod(context.Background(), context.WithoutCancel(context.Background()), pod)

	assert.False(t, requeue)
	payload := string(lastPodStatusApply(t, w).GetPatch())
	assert.Contains(t, payload, `"status":"False"`)
	assert.Contains(t, payload, `"reason":"RestorePartiallySucceeded"`)
	assert.Contains(t, payload, "not restored: engine-1: restore failed")
	assert.True(t, isRestoreTerminal(pod))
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

	requeue := w.reconcileRestorePod(context.Background(), context.WithoutCancel(context.Background()), pod)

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
	pod := multiRestorePod()
	pod.Status.ContainerStatuses = pod.Status.ContainerStatuses[:1]
	w := makeTestController(t, pod)
	ctx, cancel := context.WithCancel(context.Background())
	w.restoreFn = func(_ context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
		assert.Equal(t, "engine-0", req.DestinationContainerName)
		return executor.RestoreResult{RestoredPID: 1}, nil
	}
	// The known destination has succeeded once publication is complete.
	// End the pending destination's wait at that point.
	w.writePodControlSentinelFn = func(_ context.Context, _, _, name string, _ []byte) error {
		assert.Equal(t, podcontract.RestoreCompleteFile, name)
		cancel()
		return nil
	}
	t.Cleanup(cancel)
	plan := &restorePlan{
		artifact: &restoreArtifact{SnapshotName: "snapshot-a", ContentUID: "content-uid", SourceContainerName: "main"},
		mappings: []podcontract.ContainerMapping{
			{Source: "main", Destination: "engine-0"},
			{Source: "main", Destination: "engine-1"},
		},
	}
	requeue := w.restorePodContainers(ctx, context.WithoutCancel(ctx), pod, plan, "inference/restore-worker")

	assert.True(t, requeue)
	payload := string(lastPodStatusApply(t, w).GetPatch())
	assert.Contains(t, payload, `"reason":"RestoreInProgress"`)
	assert.Contains(t, payload, "1 succeeded")
	assert.Contains(t, payload, "1 pending")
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

	requeue := w.reconcileRestorePod(context.Background(), context.WithoutCancel(context.Background()), pod)

	assert.False(t, requeue)
	assert.Zero(t, restoreCalls)
	assert.Contains(t, string(lastPodStatusApply(t, w).GetPatch()), `"reason":"RestoreFailed"`)
	for _, action := range w.clientset.(*fake.Clientset).Actions() {
		if patch, ok := action.(clientgotesting.PatchAction); ok && patch.GetSubresource() == "" {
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

	requeue := w.reconcileRestorePod(context.Background(), context.WithoutCancel(context.Background()), pod)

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

	requeue := w.reconcileRestorePod(context.Background(), context.WithoutCancel(context.Background()), pod)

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

	requeue := w.reconcileRestorePod(context.Background(), context.WithoutCancel(context.Background()), pod)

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
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	w := makeTestController(t, pod)

	requeue := w.reconcileRestorePod(context.Background(), context.WithoutCancel(context.Background()), pod)

	assert.True(t, requeue)
	payload := string(lastPodStatusApply(t, w).GetPatch())
	assert.Contains(t, payload, `"status":"False"`)
	assert.Contains(t, payload, `"reason":"SnapshotPending"`)
	assert.True(t, sawEventReason(w.clientset.(*fake.Clientset), "SnapshotPending"))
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
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			snapshot, content := readySnapshotObjects()
			mutate(content)
			w := makeTestController(t, pod, snapshot, content)
			_, err := w.preflightRestore(context.Background(), pod)
			require.Error(t, err)
			assert.Contains(t, err.Error(), "stale backlink")
		})
	}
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

	w.reconcileRestorePod(context.Background(), context.WithoutCancel(context.Background()), pod)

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

	requeue := w.reconcileRestorePod(context.Background(), context.WithoutCancel(context.Background()), pod)

	assert.True(t, requeue)
	assert.True(t, sawEventReason(w.clientset.(*fake.Clientset), "RestoreStatusUpdateFailed"))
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
		return executor.RestoreResult{RestoredPID: 1}, nil
	}

	requeue := w.reconcileRestorePod(context.Background(), context.WithoutCancel(context.Background()), pod)

	assert.False(t, requeue)
	assert.Equal(t, 2, getCalls, "preflight should read PodSnapshot and PodSnapshotContent once")
}

func TestRestoreFinalizerPatchPreservesConcurrentChanges(t *testing.T) {
	for _, tc := range []struct {
		name     string
		add      bool
		replaced bool
	}{
		{name: "add", add: true},
		{name: "remove"},
		{name: "add after replacement", add: true, replaced: true},
		{name: "remove after replacement", replaced: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
				Namespace: "inference", Name: "target", UID: "original", ResourceVersion: "1",
			}}
			if !tc.add {
				pod.Finalizers = []string{restorePodFinalizer}
			}
			const other = "other.example.com/protect"
			live := pod.DeepCopy()
			live.ResourceVersion = "2"
			live.Finalizers = append(live.Finalizers, other)
			if tc.replaced {
				live.UID = "replacement"
			}
			clientset := fake.NewClientset(live)
			w := &NodeController{clientset: clientset}
			var writes int
			clientset.PrependReactor("patch", "pods", func(action clientgotesting.Action) (bool, runtime.Object, error) {
				writes++
				var patch corev1.Pod
				if err := json.Unmarshal(action.(clientgotesting.PatchAction).GetPatch(), &patch); err != nil {
					return true, nil, err
				}
				assert.Equal(t, pod.UID, patch.UID)
				if writes == 1 {
					assert.Equal(t, "1", patch.ResourceVersion)
					return true, nil, apierrors.NewConflict(schema.GroupResource{Resource: "pods"},
						pod.Name, errors.New("Pod changed"))
				}
				assert.Equal(t, "2", patch.ResourceVersion)
				return false, nil, nil
			})
			if tc.add {
				err := w.addRestoreFinalizer(t.Context(), pod)
				if tc.replaced {
					require.ErrorIs(t, err, targetstatus.ErrReplaced)
				} else {
					require.NoError(t, err)
				}
			} else {
				require.NoError(t, w.removeRestoreFinalizer(t.Context(), pod))
			}

			got, err := clientset.CoreV1().Pods(pod.Namespace).Get(t.Context(), pod.Name, metav1.GetOptions{})
			require.NoError(t, err)
			if tc.replaced {
				assert.Equal(t, 1, writes, "the conflict must not be retried on a replacement Pod")
				assert.Equal(t, live.Finalizers, got.Finalizers)
				return
			}
			assert.Equal(t, 2, writes)
			assert.Contains(t, got.Finalizers, other)
			assert.Equal(t, tc.add, hasFinalizer(got, restorePodFinalizer))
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

func TestRestoreFinalizerProtectsExecutionAndIsRemovedAfterSuccess(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	snapshot, content := readySnapshotObjects()
	w := makeTestController(t, pod, snapshot, content)
	w.config.PageBroker = types.PageBrokerSpec{ControlSocketPath: "/pagebroker/control/pagebroker.sock"}
	path, err := nsmount.ResolveArtifactPath(w.config.Storage.BasePath, string(content.UID), "main")
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(path, 0o700))
	restoreCalls := 0
	var request executor.RestoreRequest
	w.restoreFn = func(ctx context.Context, _ snapshotruntime.Runtime, _ logr.Logger, got executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
		restoreCalls++
		request = got
		live, getErr := w.clientset.CoreV1().Pods(pod.Namespace).Get(ctx, pod.Name, metav1.GetOptions{})
		require.NoError(t, getErr)
		assert.True(t, hasFinalizer(live, restorePodFinalizer))
		return executor.RestoreResult{RestoredPID: 1}, nil
	}

	processQueuedRestorePod(t, w, pod)

	assert.Equal(t, 1, restoreCalls)
	assert.Equal(t, "main", request.ArtifactContainerName)
	assert.Equal(t, "main", request.DestinationContainerName)
	assert.Equal(t, "/pagebroker/control/pagebroker.sock", request.PageBrokerControlSocketPath)
	live, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(context.Background(), pod.Name, metav1.GetOptions{})
	require.NoError(t, err)
	assert.False(t, hasFinalizer(live, restorePodFinalizer))
	assert.Contains(t, string(lastPodStatusApply(t, w).GetPatch()), `"reason":"RestoreSucceeded"`)
}

func TestRestoreStatusRetryUsesCompletionSentinelWithoutReplayingRestore(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	snapshot, content := readySnapshotObjects()
	w := makeTestController(t, pod, snapshot, content)
	w.runtime = &fakeRuntime{resolveContainerPID: 4242}
	path, err := nsmount.ResolveArtifactPath(w.config.Storage.BasePath, string(content.UID), "main")
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(path, 0o700))

	restoreCalls := 0
	w.restoreFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
		restoreCalls++
		return executor.RestoreResult{RestoredPID: 1}, nil
	}
	sentinelWritten := false
	w.writePodControlSentinelFn = func(_ context.Context, podUID, destination, name string, _ []byte) error {
		assert.Equal(t, string(pod.UID), podUID)
		assert.Equal(t, "main", destination)
		assert.Equal(t, podcontract.RestoreCompleteFile, name)
		sentinelWritten = true
		return nil
	}
	w.readPodControlSentinelFn = func(podUID, destination, name string) ([]byte, error) {
		assert.Equal(t, string(pod.UID), podUID)
		assert.Equal(t, "main", destination)
		if name == podcontract.RestoreFailedFile {
			return nil, nil
		}
		assert.Equal(t, podcontract.RestoreCompleteFile, name)
		if sentinelWritten {
			return []byte("pid=1\n"), nil
		}
		return nil, nil
	}
	statusPatches := 0
	w.clientset.(*fake.Clientset).PrependReactor("patch", "pods", func(action clientgotesting.Action) (bool, runtime.Object, error) {
		patch := action.(clientgotesting.PatchAction)
		if patch.GetSubresource() != "status" {
			return false, nil, nil
		}
		statusPatches++
		if statusPatches == 2 {
			return true, nil, errors.New("terminal status failed")
		}
		return false, nil, nil
	})

	processQueuedRestorePod(t, w, pod)
	assert.Equal(t, 1, restoreCalls)
	assert.False(t, w.restoreHandled(pod))
	assert.True(t, sawEventReason(w.clientset.(*fake.Clientset), restoreStatusUpdateFailedReason))

	live, err := w.clientset.CoreV1().Pods(pod.Namespace).Get(context.Background(), pod.Name, metav1.GetOptions{})
	require.NoError(t, err)
	assert.True(t, hasFinalizer(live, restorePodFinalizer))
	condition := restoredPodCondition(live)
	require.NotNil(t, condition)
	assert.Equal(t, podcontract.RestoreReasonInProgress, condition.Reason)

	processQueuedRestorePod(t, w, live)
	assert.Equal(t, 1, restoreCalls, "completion sentinel must prevent CRIU replay")
	assert.True(t, w.restoreHandled(live))

	live, err = w.clientset.CoreV1().Pods(pod.Namespace).Get(context.Background(), pod.Name, metav1.GetOptions{})
	require.NoError(t, err)
	assert.False(t, hasFinalizer(live, restorePodFinalizer))
	condition = restoredPodCondition(live)
	require.NotNil(t, condition)
	assert.Equal(t, corev1.ConditionTrue, condition.Status)
	assert.Equal(t, podcontract.RestoreReasonSucceeded, condition.Reason)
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
		return executor.RestoreResult{RestoredPID: 1}, nil
	}
	metadataPatches := 0
	w.clientset.(*fake.Clientset).PrependReactor("patch", "pods", func(action clientgotesting.Action) (bool, runtime.Object, error) {
		patch := action.(clientgotesting.PatchAction)
		if patch.GetSubresource() != "" {
			return false, nil, nil
		}
		metadataPatches++
		if metadataPatches == 2 {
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
	err := w.applyRestoredCondition(context.Background(), pod, corev1.ConditionFalse, "SnapshotPending", "waiting")
	require.NoError(t, err)

	patch := lastPodStatusApply(t, w)
	assert.Equal(t, ktypes.ApplyPatchType, patch.GetPatchType())
	payload := string(patch.GetPatch())
	assert.Contains(t, payload, `"uid":"`+string(pod.UID)+`"`)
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
	err := w.applyRestoredCondition(context.Background(), pod, corev1.ConditionFalse, "ArtifactPending", "waiting")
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
		return executor.RestoreResult{RestoredPID: 77}, executor.NewRestoreCleanupError(errors.New("unmount checkpoint artifact: unmount failed"))
	}
	var sentinelContents string
	w.writePodControlSentinelFn = func(_ context.Context, podUID, destination, name string, contents []byte) error {
		assert.Equal(t, string(pod.UID), podUID)
		assert.Equal(t, "engine-0", destination)
		assert.Equal(t, podcontract.RestoreCompleteFile, name)
		sentinelContents = string(contents)
		return nil
	}

	err := w.runRestore(context.Background(), context.WithoutCancel(context.Background()), pod, &restorePlan{artifact: artifact}, "engine-0", "ctr-abc", time.Time{}, false)
	require.NoError(t, err)
	assert.Equal(t, "content-uid", request.ContentUID)
	assert.Equal(t, "direct", request.PageBrokerRestoreMode)
	assert.True(t, request.CustomStorageAvailable)
	assert.Equal(t, w.config.Storage.BasePath, request.BasePath)
	assert.Equal(t, "main", request.ArtifactContainerName)
	assert.Equal(t, "engine-0", request.DestinationContainerName)
	assert.Equal(t, "pid=77\n", sentinelContents)
	assert.True(t, sawEventReason(w.clientset.(*fake.Clientset), "RestoreCleanupFailed"))
}

// TestStandaloneRestorePublishesWhenCleanupOutlivesTheDeadline ensures that
// a cleanup error after a successful reconstruction cannot undo that restore.
func TestStandaloneRestorePublishesWhenCleanupOutlivesTheDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
		w := makeTestController(t, pod)
		w.config.Restore.TimeoutSeconds = 1
		stopped := recordContainerStops(w, 0)
		w.clientset.(*fake.Clientset).PrependReactor("create", "events", func(action clientgotesting.Action) (bool, runtime.Object, error) {
			event := action.(clientgotesting.CreateAction).GetObject().(*corev1.Event)
			if event.Reason == restoreSourceSelectedReason {
				<-time.After(2 * time.Second) // synctest advances the clock during the event write.
			}
			return false, nil, nil
		})
		w.restoreFn = func(ctx context.Context, _ snapshotruntime.Runtime, _ logr.Logger, _ executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
			assert.NoError(t, ctx.Err(), "the source event must leave the executor its full budget")
			<-ctx.Done()
			assert.ErrorIs(t, ctx.Err(), context.DeadlineExceeded)
			return executor.RestoreResult{RestoredPID: 77}, executor.NewRestoreCleanupError(ctx.Err())
		}
		var marker string
		w.writePodControlSentinelFn = func(_ context.Context, podUID, destination, name string, contents []byte) error {
			assert.Equal(t, string(pod.UID), podUID)
			assert.Equal(t, "engine-0", destination)
			assert.Equal(t, podcontract.RestoreCompleteFile, name)
			marker = string(contents)
			return nil
		}

		plan := &restorePlan{artifact: &restoreArtifact{SnapshotName: "snapshot-a", NodeCache: true}}
		err := w.runRestore(t.Context(), context.WithoutCancel(t.Context()), pod, plan, "engine-0", testContainerID, time.Time{}, false)
		require.NoError(t, err)
		assert.Equal(t, "pid=77\n", marker)
		assert.Empty(t, stopped(), "successful reconstruction must keep running")
	})
}

func TestRunRestoreRetriesStoppingTheSameDestination(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
		w := makeTestController(t, pod)
		w.runtime = &fakeRuntime{resolveContainerPID: 4242}
		artifact := &restoreArtifact{SnapshotName: "snapshot-a", ContentUID: "content-uid", SourceContainerName: "main"}
		restoreCalls := 0
		w.restoreFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
			restoreCalls++
			return executor.RestoreResult{}, errors.New("criu restore failed")
		}
		stopCalls := 0
		w.runtime.(*fakeRuntime).terminateContainerFn = func(_ context.Context, id string) error {
			assert.Equal(t, testContainerID, id)
			stopCalls++
			if stopCalls == 1 {
				return errors.New("placeholder still busy")
			}
			return nil
		}

		err := w.runRestore(context.Background(), context.WithoutCancel(context.Background()), pod, &restorePlan{artifact: artifact}, "main", testContainerID, time.Time{}, true)
		require.Error(t, err)
		assert.Equal(t, 1, restoreCalls)

		assert.Equal(t, 2, stopCalls, "the same container stop must retry within this pass")
	})
}

// TestFailRestoreWithCheckPreservesTheRestoreError keeps both the original
// restore failure and the identity failure that prevented cleanup.
func TestFailRestoreWithCheckPreservesTheRestoreError(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	w := makeTestController(t, pod)
	w.runtime = &fakeRuntime{resolveContainerPID: 4242}
	op := restoreOperation{controller: w, pod: pod, log: w.log}
	restoreErr := errors.New("CRIU restore failed")

	err := op.failRestoreWithCheck(context.Background(), restoreErr, func() error {
		return targetstatus.ErrContainerChanged
	})
	assert.ErrorIs(t, err, restoreErr)
	assert.ErrorIs(t, err, targetstatus.ErrContainerChanged)
}

func TestRunRestoreFailureStopsPlaceholder(t *testing.T) {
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
	var calls []string
	w.writePodControlSentinelFn = func(_ context.Context, _, _, name string, _ []byte) error {
		calls = append(calls, "write "+name)
		return nil
	}
	w.runtime.(*fakeRuntime).terminateContainerFn = func(_ context.Context, id string) error {
		calls = append(calls, "stop "+id)
		return nil
	}
	err := w.runRestore(context.Background(), context.WithoutCancel(context.Background()), pod, &restorePlan{artifact: artifact}, "main", testContainerID, time.Time{}, true)
	require.Error(t, err)
	assert.Equal(t, 1, restoreCalls)
	assert.Equal(t, []string{"write " + podcontract.RestoreFailedFile, "stop " + testContainerID}, calls)
}

// TestRestorePublicationRefusesAnObservedReplacement exercises the final
// destination check after the executor has reconstructed the workload.
func TestRestorePublicationRefusesAnObservedReplacement(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	w := makeTestController(t, pod)
	w.runtime = &fakeRuntime{resolveContainerPID: 4242, podUID: "verified-host-uid"}
	writes := 0
	w.writePodControlSentinelFn = func(context.Context, string, string, string, []byte) error { writes++; return nil }
	w.restoreFn = func(ctx context.Context, _ snapshotruntime.Runtime, _ logr.Logger, _ executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
		live := pod.DeepCopy()
		live.Status.ContainerStatuses[0].ContainerID = "containerd://replacement"
		if _, err := w.clientset.CoreV1().Pods(live.Namespace).UpdateStatus(ctx, live, metav1.UpdateOptions{}); err != nil {
			return executor.RestoreResult{}, err
		}
		return executor.RestoreResult{RestoredPID: 77}, nil
	}
	artifact := &restoreArtifact{SnapshotName: "snapshot-a", ContentUID: "content-uid", SourceContainerName: "main"}

	err := w.runRestore(t.Context(), context.WithoutCancel(t.Context()), pod, &restorePlan{artifact: artifact}, "main", testContainerID, time.Time{}, false)

	require.ErrorIs(t, err, targetstatus.ErrContainerChanged)
	require.Zero(t, writes)
}

// TestStandaloneRestoreChecksTheRuntimeWhenKubeletLags covers the NRI fast
// path when kubelet still reports the previous container as terminated.
func TestStandaloneRestoreChecksTheRuntimeWhenKubeletLags(t *testing.T) {
	for _, running := range []bool{true, false} {
		t.Run(fmt.Sprintf("original running: %t", running), func(t *testing.T) {
			pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
			pod.Status.ContainerStatuses[0].ContainerID = "containerd://previous"
			pod.Status.ContainerStatuses[0].State = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{}}
			w := makeTestController(t, pod)
			w.startedRestoreContainers.Store(restoreContainerKey(pod.UID, "main"), testContainerID)
			w.runtime.(*fakeRuntime).containerStateFn = func(_ context.Context, id string) (runtimeapi.ContainerState, error) {
				assert.Equal(t, testContainerID, id)
				if running {
					return runtimeapi.ContainerState_CONTAINER_RUNNING, nil
				}
				return runtimeapi.ContainerState_CONTAINER_EXITED, nil
			}
			w.restoreFn = func(_ context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
				assert.Equal(t, testContainerID, req.ContainerID)
				return executor.RestoreResult{RestoredPID: 77}, nil
			}
			writes := 0
			w.writePodControlSentinelFn = func(_ context.Context, _, _, name string, _ []byte) error {
				assert.Equal(t, podcontract.RestoreCompleteFile, name)
				writes++
				return nil
			}

			plan := &restorePlan{artifact: &restoreArtifact{SnapshotName: "snapshot-a"}}
			outcome := w.restoreDestination(t.Context(), context.WithoutCancel(t.Context()), pod, plan, "main", pod.Namespace+"/"+pod.Name, false)
			if running {
				require.Equal(t, restoreResultSucceeded, outcome.state, outcome.reason)
				assert.Equal(t, 1, writes)
			} else {
				require.Equal(t, restoreResultFailed, outcome.state)
				assert.Zero(t, writes)
			}
		})
	}
}

// TestRestoreFailureUsesTheVerifiedContainerAndPodVolume checks cleanup
// after a destination was replaced while the restore was running.
func TestRestoreFailureUsesTheVerifiedContainerAndPodVolume(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	w := makeTestController(t, pod)
	w.runtime = &fakeRuntime{resolveContainerPID: 4242, podUID: "verified-host-uid"}
	stopped := recordContainerStops(w, 0)
	var markerPath string
	w.writePodControlSentinelFn = func(_ context.Context, podUID, destination, name string, _ []byte) error {
		markerPath = podUID + "/" + destination + "/" + name
		return nil
	}
	restoreErr := errors.New("restore failed after replacement")
	w.restoreFn = func(ctx context.Context, _ snapshotruntime.Runtime, _ logr.Logger, _ executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
		live := pod.DeepCopy()
		live.Status.ContainerStatuses[0].ContainerID = "containerd://replacement"
		if _, err := w.clientset.CoreV1().Pods(live.Namespace).UpdateStatus(ctx, live, metav1.UpdateOptions{}); err != nil {
			return executor.RestoreResult{}, err
		}
		return executor.RestoreResult{}, restoreErr
	}
	artifact := &restoreArtifact{SnapshotName: "snapshot-a", ContentUID: "content-uid", SourceContainerName: "main"}

	err := w.runRestore(t.Context(), context.WithoutCancel(t.Context()), pod, &restorePlan{artifact: artifact}, "main", testContainerID, time.Time{}, false)

	require.ErrorIs(t, err, restoreErr)
	require.Equal(t, "verified-host-uid/main/"+podcontract.RestoreFailedFile, markerPath)
	require.Equal(t, []string{testContainerID}, stopped())
}

// TestRestorePublicationUsesTheNodeUIDAfterATransientLookupError checks
// that a tenant Pod's API UID is never used as its publication path.
func TestRestorePublicationUsesTheNodeUIDAfterATransientLookupError(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	w := makeTestController(t, pod)
	calls := 0
	w.runtime = &fakeRuntime{podUIDFn: func(ctx context.Context, id string) (string, error) {
		assert.Equal(t, testContainerID, id)
		_, bounded := ctx.Deadline()
		assert.True(t, bounded)
		calls++
		if calls == 1 {
			return "", status.Error(codes.Unavailable, "CRI read failed")
		}
		return "verified-host-uid", nil
	}}
	w.restoreFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
		return executor.RestoreResult{RestoredPID: 77}, nil
	}
	var written []string
	w.writePodControlSentinelFn = func(_ context.Context, uid, container, name string, _ []byte) error {
		written = append(written, uid+"/"+container+"/"+name)
		return nil
	}
	artifact := &restoreArtifact{SnapshotName: "snapshot-a", ContentUID: "content-uid", SourceContainerName: "main"}

	require.NoError(t, w.runRestore(t.Context(), context.WithoutCancel(t.Context()), pod, &restorePlan{artifact: artifact}, "main", testContainerID, time.Time{}, false))
	require.Equal(t, 2, calls)
	require.Equal(t, []string{"verified-host-uid/main/restore-complete"}, written)
}

// TestFailedCompletionWriteStopsTheOriginalDestination simulates a
// replacement after publication has checked the destination.
func TestFailedCompletionWriteStopsTheOriginalDestination(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	w := makeTestController(t, pod)
	w.runtime = &fakeRuntime{podUID: "verified-host-uid"}
	stopped := recordContainerStops(w, 0)
	w.restoreFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
		return executor.RestoreResult{RestoredPID: 77}, nil
	}
	var writes []string
	w.writePodControlSentinelFn = func(_ context.Context, uid, destination, name string, _ []byte) error {
		writes = append(writes, uid+"/"+destination+"/"+name)
		if name == podcontract.RestoreCompleteFile {
			live := pod.DeepCopy()
			live.Status.ContainerStatuses[0].ContainerID = "containerd://replacement"
			if _, err := w.clientset.CoreV1().Pods(live.Namespace).UpdateStatus(t.Context(), live, metav1.UpdateOptions{}); err != nil {
				return err
			}
			return errors.New("completion write failed")
		}
		return nil
	}
	artifact := &restoreArtifact{SnapshotName: "snapshot-a", ContentUID: "content-uid", SourceContainerName: "main"}

	err := w.runRestore(t.Context(), context.WithoutCancel(t.Context()), pod, &restorePlan{artifact: artifact}, "main", testContainerID, time.Time{}, false)

	require.ErrorContains(t, err, "completion write failed")
	require.Equal(t, []string{"verified-host-uid/main/restore-complete", "verified-host-uid/main/restore-failed"}, writes)
	require.Equal(t, []string{testContainerID}, stopped())
}

func TestRunRestoreWritesRestoredPIDToCompletionSentinel(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	w := makeTestController(t, pod)
	artifact := &restoreArtifact{SnapshotName: "snapshot-a", ContentUID: "content-uid", SourceContainerName: "main"}
	w.restoreFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
		return executor.RestoreResult{RestoredPID: 77}, nil
	}
	written := map[string]string{}
	w.writePodControlSentinelFn = func(_ context.Context, podUID, destination, name string, contents []byte) error {
		assert.Equal(t, string(pod.UID), podUID)
		assert.Equal(t, "main", destination)
		written[name] = string(contents)
		return nil
	}

	err := w.runRestore(context.Background(), context.WithoutCancel(context.Background()), pod, &restorePlan{artifact: artifact}, "main", testContainerID, time.Time{}, false)
	require.NoError(t, err)
	require.Equal(t, map[string]string{podcontract.RestoreCompleteFile: "pid=77\n"}, written)
	parsed, err := podcontract.ParseRestoreComplete([]byte(written[podcontract.RestoreCompleteFile]))
	require.NoError(t, err)
	assert.Equal(t, 77, parsed.PID)
}

// Every path that stops the placeholder first tries to leave restore-failed,
// so a restarted container does not wait for a restore that will not come.
// The agent still stops the placeholder if it cannot write the marker.
func TestRunRestoreMarksFailureBeforeStoppingPlaceholder(t *testing.T) {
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
				return executor.RestoreResult{RestoredPID: 77}, nil
			}
			var calls []string
			w.writePodControlSentinelFn = func(_ context.Context, podUID, destination, name string, _ []byte) error {
				assert.Equal(t, string(pod.UID), podUID)
				assert.Equal(t, "main", destination)
				calls = append(calls, "write "+name)
				if name == podcontract.RestoreFailedFile {
					return tc.failedWriteErr
				}
				return tc.completeErr
			}
			w.runtime.(*fakeRuntime).terminateContainerFn = func(_ context.Context, id string) error {
				assert.Equal(t, testContainerID, id)
				calls = append(calls, "kill")
				return nil
			}

			err := w.runRestore(context.Background(), context.WithoutCancel(context.Background()), pod, &restorePlan{artifact: artifact}, "main", testContainerID, time.Time{}, false)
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
				return executor.RestoreResult{RestoredPID: 77}, tc.restoreErr
			}
			w.writePodControlSentinelFn = func(_ context.Context, _, _, name string, _ []byte) error {
				if name == podcontract.RestoreCompleteFile {
					return tc.completeErr
				}
				return nil
			}

			err := w.runRestore(context.Background(), context.WithoutCancel(context.Background()), pod, &restorePlan{artifact: artifact}, "main", testContainerID, time.Time{}, false)

			require.EqualError(t, err, tc.want)
		})
	}
}

// Cleanup reaches the Pod's volume even when no process can be resolved.
// kubelet names that path after the Pod's UID on the node, which in a vCluster
// differs from the UID of the Pod the agent sees.
func TestRunRestoreFailureMarksUnresolvedContainerThroughHostPath(t *testing.T) {
	for name, tc := range map[string]struct {
		runtimePodUID string
		want          string
	}{
		"the runtime knows the Pod's UID on the node": {runtimePodUID: "host-uid", want: "host-uid"},
		"the runtime cannot tell":                     {want: "restore-pod-uid"},
	} {
		t.Run(name, func(t *testing.T) {
			pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
			w := makeTestController(t, pod)
			w.runtime = &fakeRuntime{podUID: tc.runtimePodUID} // ResolveContainer fails
			artifact := &restoreArtifact{SnapshotName: "snapshot-a", ContentUID: "content-uid", SourceContainerName: "main"}
			w.restoreFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
				return executor.RestoreResult{}, errors.New("criu restore failed")
			}
			var written []string
			w.writePodControlSentinelFn = func(_ context.Context, podUID, container, name string, _ []byte) error {
				written = append(written, podUID+"/"+container+"/"+name)
				return nil
			}
			stopped := recordContainerStops(w, 0)

			err := w.runRestore(context.Background(), context.WithoutCancel(context.Background()), pod, &restorePlan{artifact: artifact}, "main", testContainerID, time.Time{}, false)

			require.Error(t, err)
			assert.Equal(t, []string{testContainerID}, stopped())
			assert.Equal(t, []string{tc.want + "/main/" + podcontract.RestoreFailedFile}, written)
		})
	}
}

// TestRestoreFailureMarksPodWhenRuntimeUIDLookupFails covers a native Pod
// whose exact container can be stopped even though the UID lookup failed.
func TestRestoreFailureMarksPodWhenRuntimeUIDLookupFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
		w := makeTestController(t, pod)
		w.runtime.(*fakeRuntime).podUIDFn = func(context.Context, string) (string, error) {
			return "", status.Error(codes.Unavailable, "CRI status unavailable")
		}
		var events []string
		w.writePodControlSentinelFn = func(_ context.Context, uid, container, name string, _ []byte) error {
			assert.Equal(t, string(pod.UID), uid)
			assert.Equal(t, "main", container)
			assert.Equal(t, podcontract.RestoreFailedFile, name)
			events = append(events, "write")
			return nil
		}
		w.runtime.(*fakeRuntime).terminateContainerFn = func(_ context.Context, id string) error {
			assert.Equal(t, testContainerID, id)
			events = append(events, "stop")
			return nil
		}

		op := &restoreOperation{controller: w, pod: pod, destination: "main", containerID: testContainerID, log: w.log}
		restoreErr := errors.New("CRIU restore failed")
		require.ErrorIs(t, op.failRestore(t.Context(), restoreErr), restoreErr)
		assert.Equal(t, []string{"write", "stop"}, events)
	})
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
		w.podGroups = &podGroups{}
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
		w.podGroups = &podGroups{}
		got, err := w.RestoreDestinations(t.Context(), pod)
		require.NoError(t, err)
		assert.Equal(t, content.Spec.Source.PodRef.Containers, got)

		snapshot.Status.BoundGroupContentRef.UID = "replaced"
		require.NoError(t, w.client.Update(t.Context(), snapshot))
		_, err = w.RestoreDestinations(t.Context(), pod)
		require.ErrorContains(t, err, "not replaced")
	})
}

func TestRunRestoreFinalizesExistingCompletionSentinelWithoutReplay(t *testing.T) {
	for name, replaced := range map[string]bool{"original container": false, "replacement during the read": true} {
		t.Run(name, func(t *testing.T) {
			pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
			pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
				Type:   corev1.PodConditionType(podcontract.RestoredCondition),
				Status: corev1.ConditionFalse,
				Reason: podcontract.RestoreReasonInProgress,
			})
			w := makeTestController(t, pod)
			w.runtime = &fakeRuntime{podUID: "verified-host-uid"}
			stopped := recordContainerStops(w, 0)
			w.readPodControlSentinelFn = func(podUID, destination, name string) ([]byte, error) {
				assert.Equal(t, "verified-host-uid", podUID)
				assert.Equal(t, "main", destination)
				if name == podcontract.RestoreFailedFile {
					return nil, nil
				}
				assert.Equal(t, podcontract.RestoreCompleteFile, name)
				if replaced {
					live := pod.DeepCopy()
					live.Status.ContainerStatuses[0].ContainerID = "containerd://replacement"
					if _, err := w.clientset.CoreV1().Pods(live.Namespace).UpdateStatus(t.Context(), live, metav1.UpdateOptions{}); err != nil {
						return nil, err
					}
				}
				return []byte("pid=77\n"), nil
			}
			w.restoreFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
				t.Fatal("restore executor must not be replayed after the completion sentinel exists")
				return executor.RestoreResult{}, nil
			}
			artifact := &restoreArtifact{SnapshotName: "snapshot-a", ContentUID: "content-uid", SourceContainerName: "main"}

			err := w.runRestore(context.Background(), context.WithoutCancel(context.Background()), pod, &restorePlan{artifact: artifact}, "main", testContainerID, time.Time{}, true)
			if replaced {
				require.ErrorIs(t, err, targetstatus.ErrContainerChanged)
			} else {
				require.NoError(t, err)
			}
			require.Empty(t, stopped())
		})
	}
}

// TestStandaloneRecoveryNeedsTheOriginalRuntimeContainer ensures kubelet's
// stale status cannot authorize release from a retained Pod-wide marker.
func TestStandaloneRecoveryNeedsTheOriginalRuntimeContainer(t *testing.T) {
	for _, duringRead := range []bool{false, true} {
		t.Run(fmt.Sprintf("vanished during marker read: %t", duringRead), func(t *testing.T) {
			pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
			pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
				Type: corev1.PodConditionType(podcontract.RestoredCondition), Status: corev1.ConditionFalse,
				Reason: podcontract.RestoreReasonInProgress,
			})
			w := makeTestController(t, pod)
			markerReads := 0
			w.runtime.(*fakeRuntime).podUIDFn = func(context.Context, string) (string, error) {
				if duringRead && markerReads == 0 {
					return "host-uid", nil
				}
				return "", status.Error(codes.NotFound, "original container disappeared")
			}
			w.readPodControlSentinelFn = func(_, _, name string) ([]byte, error) {
				if name == podcontract.RestoreFailedFile {
					return nil, nil
				}
				markerReads++
				return []byte("pid=77\n"), nil
			}
			plan := &restorePlan{artifact: &restoreArtifact{SnapshotName: "snapshot-a"}}
			err := w.runRestore(t.Context(), context.WithoutCancel(t.Context()), pod, plan, "main", testContainerID, time.Time{}, true)
			if duringRead {
				assert.ErrorIs(t, err, targetstatus.ErrContainerChanged)
				assert.Equal(t, 1, markerReads)
			} else {
				require.Equal(t, codes.NotFound, status.Code(err))
				assert.Zero(t, markerReads)
			}
		})
	}
}

// TestStandaloneRecoveryChecksTerminatedDestinationIdentity exercises stale
// kubelet Running status against the current ID, even after that ID exited.
func TestStandaloneRecoveryChecksTerminatedDestinationIdentity(t *testing.T) {
	for _, tc := range []struct {
		name, reportedID string
		state            runtimeapi.ContainerState
		changed          bool
	}{
		{name: "the released container exited", reportedID: testContainerID, state: runtimeapi.ContainerState_CONTAINER_EXITED},
		{name: "the replacement exited", reportedID: "replacement", state: runtimeapi.ContainerState_CONTAINER_EXITED, changed: true},
		{name: "kubelet still reports the previous container", reportedID: "previous", state: runtimeapi.ContainerState_CONTAINER_RUNNING},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
			pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
				Type: corev1.PodConditionType(podcontract.RestoredCondition), Status: corev1.ConditionFalse,
				Reason: podcontract.RestoreReasonInProgress,
			})
			live := pod.DeepCopy()
			live.Status.ContainerStatuses[0].ContainerID = "containerd://" + tc.reportedID
			live.Status.ContainerStatuses[0].State = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{}}
			// The destination can be terminated while the Pod is still running.
			live.Spec.Containers = append(live.Spec.Containers, corev1.Container{Name: "sidecar"})
			live.Status.ContainerStatuses = append(live.Status.ContainerStatuses, corev1.ContainerStatus{
				Name: "sidecar", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
			})
			w := makeTestController(t, live)
			rt := w.runtime.(*fakeRuntime)
			rt.containerStateFn = func(context.Context, string) (runtimeapi.ContainerState, error) {
				return tc.state, nil
			}
			w.readPodControlSentinelFn = func(_, _, name string) ([]byte, error) {
				if name == podcontract.RestoreCompleteFile {
					return []byte("pid=77\n"), nil
				}
				return nil, nil
			}
			w.restoreFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
				t.Fatal("recovery must never replay CRIU after finding the release marker")
				return executor.RestoreResult{}, nil
			}
			writes := 0
			w.writePodControlSentinelFn = func(context.Context, string, string, string, []byte) error {
				writes++
				return nil
			}
			stopped := recordContainerStops(w, 0)
			plan := &restorePlan{artifact: &restoreArtifact{SnapshotName: "snapshot-a"}}
			err := w.runRestore(t.Context(), context.WithoutCancel(t.Context()), pod, plan, "main", testContainerID, time.Time{}, true)
			if tc.changed {
				require.ErrorIs(t, err, targetstatus.ErrContainerChanged)
			} else {
				require.NoError(t, err)
			}
			assert.Zero(t, writes)
			assert.Empty(t, stopped())
		})
	}
}

func TestRestoreArtifactReady(t *testing.T) {
	w := makeTestController(t, nil)
	ready, err := w.restoreArtifactReady(testr.New(t), "inference/restore-worker", w.config.Storage.BasePath+"/missing")
	require.NoError(t, err)
	assert.False(t, ready)

	file := w.config.Storage.BasePath + "/file"
	require.NoError(t, os.WriteFile(file, []byte("x"), 0o600))
	_, err = w.restoreArtifactReady(testr.New(t), "inference/restore-worker", file)
	require.Error(t, err)
}

const wantContainerOperationAttempts = 4
