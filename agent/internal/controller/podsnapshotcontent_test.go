// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	crfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/ai-dynamo/snapshot/agent/internal/pagebroker"
	snapshottypes "github.com/ai-dynamo/snapshot/agent/internal/types"
	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

func TestPreflightCuInterpose(t *testing.T) {
	launched := append(podcontract.CuInterposeLauncherPrefix(), "worker")
	for _, tc := range []struct {
		name, annotation string
		command          []string
		requested        bool
		wantError        string
	}{
		{name: "native", command: []string{"worker"}},
		{name: "disabled with launcher", annotation: "disabled", command: launched},
		{name: "launcher without annotation", command: launched},
		{name: "enabled", annotation: "enabled", command: launched, requested: true},
		{name: "enabled without launcher", annotation: "enabled", command: []string{"worker"}, wantError: "must start with"},
		{name: "malformed annotation", annotation: "yes", command: launched, wantError: "expected enabled or disabled"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pod := &corev1.Pod{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Command: tc.command}}}}
			if tc.annotation != "" {
				pod.Annotations = map[string]string{podcontract.CuInterposeAnnotation: tc.annotation}
			}
			requested, err := preflightCuInterpose(pod, "main")
			if tc.wantError != "" {
				require.ErrorContains(t, err, tc.wantError)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.requested, requested)
		})
	}
}

// TestReconcileCapture_CuInterposeWithoutLauncherFails proves a misconfigured opt-in
// fails without waiting for readiness and without touching the source.
func TestReconcileCapture_CuInterposeWithoutLauncherFails(t *testing.T) {
	content := makeWorkOrder("podsnapshotcontent-abc", "node-a", "abc")
	pod := makeSourcePod()
	pod.Annotations = map[string]string{podcontract.CuInterposeAnnotation: "enabled"}
	pod.Spec.Containers = []corev1.Container{{Name: "main", Command: []string{"worker"}}}
	pod.Status.ContainerStatuses[0].Ready = false
	fc := &fakeCheckpointer{}
	w := makeNodeController(t, fc, content, pod)

	require.NoError(t, w.reconcileCapture(context.Background(), content.Name))

	assert.False(t, fc.wasCalled())
	cond := meta.FindStatusCondition(getContent(t, w, content.Name).Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed)
	require.NotNil(t, cond)
	assert.Equal(t, "CuInterposeMisconfigured", cond.Reason)
}

// TestReconcileCapture_CuInterposeOptInReachesCapture proves a launched opt-in
// reaches the capture seam with the request set.
func TestReconcileCapture_CuInterposeOptInReachesCapture(t *testing.T) {
	content := makeWorkOrder("podsnapshotcontent-abc", "node-a", "abc")
	pod := makeSourcePod()
	pod.Annotations = map[string]string{podcontract.CuInterposeAnnotation: "enabled"}
	pod.Spec.Containers = []corev1.Container{{Name: "main", Command: append(podcontract.CuInterposeLauncherPrefix(), "worker")}}
	fc := &fakeCheckpointer{}
	w := makeNodeController(t, fc, content, pod)
	w.runtime = &fakeRuntime{resolveContainerPID: 7}

	require.NoError(t, w.reconcileCapture(context.Background(), content.Name))

	require.True(t, fc.wasCalled())
	assert.True(t, fc.lastParams().CuInterposeRequested)
}

// fakeCheckpointer records calls behind the checkpointFn seam and returns a configured error.
type fakeCheckpointer struct {
	mu       sync.Mutex
	called   bool
	params   CheckpointParams
	err      error
	artifact *pagebroker.PublishedArtifact
}

// fn is the checkpointFn seam the NodeController invokes for the dump.
func (fc *fakeCheckpointer) fn(_ context.Context, params CheckpointParams) (*pagebroker.PublishedArtifact, error) {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	fc.called = true
	fc.params = params
	return fc.artifact, fc.err
}

// wasCalled reports whether the seam was invoked.
func (fc *fakeCheckpointer) wasCalled() bool {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	return fc.called
}

// lastParams returns the params from the most recent seam invocation.
func (fc *fakeCheckpointer) lastParams() CheckpointParams {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	return fc.params
}

// contentScheme builds a scheme with the PodSnapshotContent and core types registered.
func contentScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	require.NoError(t, snapshotv1alpha1.AddToScheme(s))
	require.NoError(t, corev1.AddToScheme(s))
	return s
}

// makeNodeController builds a NodeController wired to a fake typed client, runtime, and seam. Any
// PodSnapshotContent in objs is also added to the podRef index (mirroring the content informer's
// cache) so reconcileCapture can resolve which work order owns the source pod; tests that need a
// different index state override w.contentIndexer after construction.
func makeNodeController(t *testing.T, fc *fakeCheckpointer, objs ...client.Object) *NodeController {
	t.Helper()
	s := contentScheme(t)
	w := &NodeController{
		config:    &snapshottypes.AgentConfig{NodeName: "node-a", Storage: snapshottypes.StorageSpec{Type: "pvc", BasePath: t.TempDir()}},
		clientset: k8sfake.NewClientset(),
		client: crfake.NewClientBuilder().WithScheme(s).WithObjects(objs...).
			WithStatusSubresource(&snapshotv1alpha1.PodSnapshotContent{}).Build(),
		runtime:      &fakeRuntime{},
		log:          logr.Discard(),
		captureQueue: newTestCaptureQueue(t),
		// The capture path recovers the source on failure, which signals it.
		sendSignalFn: func(logr.Logger, int, syscall.Signal, string) error { return nil },
		hostProcPath: "/proc",
	}
	// Set the clock and requeue as newDefaultController does.
	w.nowFn = time.Now
	w.requeueCaptureFn = w.captureQueue.AddAfter
	w.contentIndexer = cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{podRefIndex: podRefIndexFunc})
	for _, o := range objs {
		if _, ok := o.(*snapshotv1alpha1.PodSnapshotContent); ok {
			stored := &snapshotv1alpha1.PodSnapshotContent{}
			require.NoError(t, w.client.Get(context.Background(), client.ObjectKeyFromObject(o), stored))
			require.NoError(t, w.contentIndexer.Add(mustUnstructured(t, stored)))
		}
	}
	w.checkpointFn = fc.fn
	return w
}

// newTestCaptureQueue builds the capture workqueue with the production rate limiter, shut down at
// test end so its delaying goroutine does not outlive the test.
func newTestCaptureQueue(t *testing.T) workqueue.TypedRateLimitingInterface[string] {
	t.Helper()
	q := workqueue.NewTypedRateLimitingQueueWithConfig(
		workqueue.DefaultTypedControllerRateLimiter[string](),
		workqueue.TypedRateLimitingQueueConfig[string]{Name: "capture-contents-test"},
	)
	t.Cleanup(q.ShutDown)
	return q
}

// makeWorkOrder builds a PodSnapshotContent work order pinned to a node.
func makeWorkOrder(name, node, suffix string) *snapshotv1alpha1.PodSnapshotContent {
	return &snapshotv1alpha1.PodSnapshotContent{
		ObjectMeta: metav1.ObjectMeta{
			Name:   name,
			UID:    types.UID(name + "-uid"),
			Labels: map[string]string{snapshotv1alpha1.SnapshotNodeLabel: node},
		},
		Spec: snapshotv1alpha1.PodSnapshotContentSpec{
			PodSnapshotRef: snapshotv1alpha1.PodSnapshotReference{Namespace: "inference", Name: "podsnapshot-" + suffix},
			Source:         snapshotv1alpha1.PodSnapshotContentSource{PodRef: snapshotv1alpha1.PodReference{Name: "worker-0", UID: types.UID("pod-uid"), Containers: []string{"main"}}, NodeName: node},
		},
	}
}

// makeSourcePod builds a ready source pod with no snapshot annotations. The
// target and artifact identity come from the work order.
func makeSourcePod() *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "worker-0",
			Namespace: "inference",
			UID:       types.UID("pod-uid"),
			Labels:    map[string]string{},
		},
		Spec: corev1.PodSpec{NodeName: "node-a"},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			ContainerStatuses: []corev1.ContainerStatus{
				// Kubelet reports a container Ready only while it runs.
				{Name: "main", Ready: true, ContainerID: "containerd://abc123",
					State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}},
			},
		},
	}
}

// TestSingleTargetContainer asserts the capture read tolerates only exactly one container.
func TestSingleTargetContainer(t *testing.T) {
	cases := []struct {
		name       string
		containers []string
		want       string
		wantErr    bool
	}{
		{name: "exactly one", containers: []string{"main"}, want: "main"},
		{name: "empty", containers: []string{}, wantErr: true},
		{name: "nil", containers: nil, wantErr: true},
		{name: "two", containers: []string{"main", "sidecar"}, wantErr: true},
		{name: "single empty string", containers: []string{""}, wantErr: true},
		{name: "single whitespace", containers: []string{"  "}, wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := singleTargetContainer(tc.containers)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

// TestReconcileCapture_InvalidTargetContainerFails proves the capture path self-defends against a
// work order whose PodReference.Containers violates the exactly-one CRD cap.
func TestReconcileCapture_InvalidTargetContainerFails(t *testing.T) {
	cases := []struct {
		name       string
		containers []string
	}{
		{name: "empty", containers: []string{}},
		{name: "two", containers: []string{"main", "sidecar"}},
		{name: "single blank name", containers: []string{""}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			content := makeWorkOrder("podsnapshotcontent-x", "node-a", "x")
			content.Spec.Source.PodRef.Containers = tc.containers
			pod := makeSourcePod()
			w := makeNodeController(t, &fakeCheckpointer{}, content, pod)

			require.NoError(t, w.reconcileCapture(context.Background(), content.Name))

			got := getContent(t, w, content.Name)
			cond := meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed)
			require.NotNil(t, cond)
			assert.Equal(t, metav1.ConditionTrue, cond.Status)
			assert.Equal(t, "InvalidTargetContainer", cond.Reason)
		})
	}
}

// getContent reads a PodSnapshotContent back from the fake client.
func getContent(t *testing.T, w *NodeController, name string) *snapshotv1alpha1.PodSnapshotContent {
	t.Helper()
	c := &snapshotv1alpha1.PodSnapshotContent{}
	require.NoError(t, w.client.Get(context.Background(), types.NamespacedName{Name: name}, c))
	return c
}

// getPod reads a Pod back from the fake client (used to assert CaptureEligibleLabel changes).
func getPod(t *testing.T, w *NodeController, namespace, name string) *corev1.Pod {
	t.Helper()
	p := &corev1.Pod{}
	require.NoError(t, w.client.Get(context.Background(), types.NamespacedName{Namespace: namespace, Name: name}, p))
	return p
}

func TestReconcileCapture_IgnoresOtherNode(t *testing.T) {
	content := makeWorkOrder("podsnapshotcontent-x", "node-b", "x")
	fc := &fakeCheckpointer{}
	w := makeNodeController(t, fc, content)

	require.NoError(t, w.reconcileCapture(context.Background(), content.Name))
	assert.False(t, fc.wasCalled())
	got := getContent(t, w, content.Name)
	assert.Empty(t, got.Status.Conditions)
}

// TestReconcileCapture_PromotesPodAndCaptures covers the happy path: a valid source pod is
// promoted and dumped in one pass, because validation and the dump are one unit of work.
func TestReconcileCapture_PromotesPodAndCaptures(t *testing.T) {
	content := makeWorkOrder("podsnapshotcontent-x", "node-a", "x")
	pod := makeSourcePod()
	fc := &fakeCheckpointer{}
	w := makeNodeController(t, fc, content, pod)
	w.runtime = &fakeRuntime{resolveContainerPID: 7}

	require.NoError(t, w.reconcileCapture(context.Background(), content.Name))

	assert.True(t, fc.wasCalled())
	assert.Equal(t, "true", getPod(t, w, "inference", "worker-0").Labels[snapshotv1alpha1.CaptureEligibleLabel])
	assert.NotNil(t, meta.FindStatusCondition(
		getContent(t, w, content.Name).Status.Conditions,
		snapshotv1alpha1.PodSnapshotConditionReady,
	))
}

func TestReconcileCapture_DeletingContentDoesNotLabelPod(t *testing.T) {
	content := makeWorkOrder("podsnapshotcontent-x", "node-a", "x")
	now := metav1.Now()
	content.DeletionTimestamp = &now
	content.Finalizers = []string{"test-finalizer"}
	pod := makeSourcePod()
	w := makeNodeController(t, &fakeCheckpointer{}, content, pod)

	require.NoError(t, w.reconcileCapture(context.Background(), content.Name))

	_, labeled := getPod(t, w, "inference", "worker-0").Labels[snapshotv1alpha1.CaptureEligibleLabel]
	assert.False(t, labeled)
	assert.Empty(t, getContent(t, w, content.Name).Status.Conditions)
}

func TestReconcileCapture_DeletingContentDoesNotStartCapture(t *testing.T) {
	content := makeWorkOrder("podsnapshotcontent-x", "node-a", "x")
	now := metav1.Now()
	content.DeletionTimestamp = &now
	content.Finalizers = []string{"test-finalizer"}
	pod := makeSourcePod()
	pod.Labels[snapshotv1alpha1.CaptureEligibleLabel] = "true"
	fc := &fakeCheckpointer{}
	w := makeNodeController(t, fc, content, pod)
	w.runtime = &fakeRuntime{resolveContainerPID: 7}

	require.NoError(t, w.reconcileCapture(context.Background(), content.Name))

	assert.False(t, fc.wasCalled())
	assert.Empty(t, getContent(t, w, content.Name).Status.Conditions)
	assert.Empty(t, w.clientset.(*k8sfake.Clientset).Actions())
}

func TestReconcileCapture_ProvenanceInvalidFailsAndUnlabels(t *testing.T) {
	content := makeWorkOrder("podsnapshotcontent-x", "node-a", "x")
	pod := makeSourcePod()
	pod.UID = types.UID("stale-uid") // UID mismatch vs the work order's pinned source UID
	pod.Labels[snapshotv1alpha1.CaptureEligibleLabel] = "true"
	w := makeNodeController(t, &fakeCheckpointer{}, content, pod)

	require.NoError(t, w.reconcileCapture(context.Background(), content.Name))

	cond := meta.FindStatusCondition(getContent(t, w, content.Name).Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed)
	require.NotNil(t, cond)
	assert.Equal(t, "StalePodReference", cond.Reason)
	_, labeled := getPod(t, w, "inference", "worker-0").Labels[snapshotv1alpha1.CaptureEligibleLabel]
	assert.False(t, labeled, "eligible label must be removed on cancellation")
}

// TestReconcileCapture_ConcurrentTriggerCannotFailARunningCapture is the regression the capture
// Lease used to cover: the dump turns the source terminal, so a trigger landing mid-dump would
// read a dead pod and write a sticky SourcePodGone. The key is in progress, so it is held.
func TestReconcileCapture_ConcurrentTriggerCannotFailARunningCapture(t *testing.T) {
	content := makeWorkOrder("podsnapshotcontent-abc", "node-a", "abc")
	pod := makeSourcePod()
	fc := &fakeCheckpointer{}
	w := makeNodeController(t, fc, content, pod)
	w.runtime = &fakeRuntime{resolveContainerPID: 7}

	dumping := make(chan struct{})
	finish := make(chan struct{})
	w.checkpointFn = func(ctx context.Context, params CheckpointParams) (*pagebroker.PublishedArtifact, error) {
		close(dumping)
		<-finish
		// The dump kills the source: by the time it returns, the pod is terminal.
		terminal := makeSourcePod()
		terminal.Status.Phase = corev1.PodFailed
		require.NoError(t, w.client.Update(ctx, terminal))
		return fc.fn(ctx, params)
	}

	w.captureQueue.Add(content.Name)
	name, _ := w.captureQueue.Get()
	done := make(chan struct{})
	go func() {
		defer close(done)
		w.processCaptureQueueItem(context.Background(), name)
	}()

	<-dumping
	// Both informers fire while the dump runs; neither may reach a reconcile.
	w.enqueueContent(mustUnstructured(t, content))
	w.enqueueCaptureForSourcePod(pod)
	assert.Equal(t, 0, w.captureQueue.Len(), "a work order being captured must not be handed to a second worker")

	close(finish)
	<-done

	got := getContent(t, w, content.Name)
	assert.NotNil(t, meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionReady))
	assert.Nil(t, meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed))
}

// TestReconcileCapture_RedeliveryDoesNotRepeatAFailedCapture covers the reconcile that follows a
// terminal write at once. A trigger that arrived during the capture redelivers the key the moment
// it is released, before the informer delivers the write, so the cached work order still reads as
// pending. The failure left the source running, and capturing it now would end a workload whose
// snapshot already failed.
func TestReconcileCapture_RedeliveryDoesNotRepeatAFailedCapture(t *testing.T) {
	content := makeWorkOrder("podsnapshotcontent-abc", "node-a", "abc")
	pod := makeSourcePod()
	w := makeNodeController(t, &fakeCheckpointer{}, content, pod)
	w.runtime = &fakeRuntime{resolveContainerPID: 7}
	captures := 0
	w.checkpointFn = func(context.Context, CheckpointParams) (*pagebroker.PublishedArtifact, error) {
		captures++
		if captures == 1 {
			return nil, errors.New("staging refused")
		}
		return nil, nil
	}

	require.NoError(t, w.reconcileCapture(context.Background(), content.Name))
	failed := meta.FindStatusCondition(getContent(t, w, content.Name).Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed)
	require.NotNil(t, failed)

	// The index still holds the work order as it was before the write.
	assert.NoError(t, w.reconcileCapture(context.Background(), content.Name))

	assert.Equal(t, 1, captures, "a work order that already failed must not be captured again")
	assert.Equal(t, failed, meta.FindStatusCondition(getContent(t, w, content.Name).Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed))
}

// TestReconcileCapture_RedeliveryDoesNotSweepACapturedPod is the same reconcile after a capture
// that succeeded. The dump ended the target, so a stale pending work order reads its exit code as
// a crashed checkpoint container, and the sweep would kill the containers still running.
func TestReconcileCapture_RedeliveryDoesNotSweepACapturedPod(t *testing.T) {
	content := boundWorkOrder("podsnapshotcontent-abc", "node-a", "abc")
	pod := makeSourcePod()
	pod.Status.ContainerStatuses = append(pod.Status.ContainerStatuses, corev1.ContainerStatus{
		Name: "helper", ContainerID: "containerd://helper-id", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
	})
	rt := &fakeRuntime{resolveContainerPID: 7}
	w := makeNodeController(t, &fakeCheckpointer{}, content, pod)
	w.runtime = rt
	w.checkpointFn = func(ctx context.Context, _ CheckpointParams) (*pagebroker.PublishedArtifact, error) {
		// The dump ends the target, and the kubelet reports it while the store publishes.
		ended := getPod(t, w, pod.Namespace, pod.Name)
		ended.Status.ContainerStatuses[0].Ready = false
		ended.Status.ContainerStatuses[0].State = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 137}}
		require.NoError(t, w.client.Status().Update(ctx, ended))
		return &pagebroker.PublishedArtifact{StoreId: testStoreID, ArtifactHandle: "artifact-abc"}, nil
	}

	require.NoError(t, w.reconcileCapture(context.Background(), content.Name))
	ready := getContent(t, w, content.Name).Status.Conditions
	require.NotNil(t, meta.FindStatusCondition(ready, snapshotv1alpha1.PodSnapshotConditionReady))

	// The index still holds the work order as it was before the write. From here on the
	// runtime resolves nothing, so a sweep is seen and signals no process.
	rt.mu.Lock()
	rt.resolveContainerPID = 0
	rt.resolvedContainerIDs = nil
	rt.mu.Unlock()
	assert.NoError(t, w.reconcileCapture(context.Background(), content.Name))

	assert.Empty(t, rt.resolvedContainerIDs, "the containers of a captured pod must not be resolved or signaled")
	assert.False(t, sawEventReason(w.clientset.(*k8sfake.Clientset), "CheckpointFailed"),
		"a captured pod must not get a checkpoint failure event")
	assert.Equal(t, ready, getContent(t, w, content.Name).Status.Conditions)
}

// TestReconcileCapture_RecreatedWorkOrderIsCaptured covers a work order that is deleted and
// created again under its name before a reconcile saw the first one end. The new one has its own
// UID, and the record of the first must not hide it.
func TestReconcileCapture_RecreatedWorkOrderIsCaptured(t *testing.T) {
	content := makeWorkOrder("podsnapshotcontent-abc", "node-a", "abc")
	pod := makeSourcePod()
	w := makeNodeController(t, &fakeCheckpointer{}, content, pod)
	w.runtime = &fakeRuntime{resolveContainerPID: 7}
	captures := 0
	w.checkpointFn = func(context.Context, CheckpointParams) (*pagebroker.PublishedArtifact, error) {
		captures++
		if captures == 1 {
			return nil, errors.New("staging refused")
		}
		return nil, nil
	}
	require.NoError(t, w.reconcileCapture(context.Background(), content.Name))
	require.NoError(t, w.client.Delete(context.Background(), getContent(t, w, content.Name)))

	recreated := makeWorkOrder(content.Name, "node-a", "abc")
	recreated.UID = types.UID("recreated-uid")
	require.NoError(t, w.client.Create(context.Background(), recreated))
	require.NoError(t, w.contentIndexer.Update(mustUnstructured(t, getContent(t, w, content.Name))))

	require.NoError(t, w.reconcileCapture(context.Background(), content.Name))

	assert.Equal(t, 2, captures, "a work order with a new UID must be captured")
	assert.NotNil(t, meta.FindStatusCondition(getContent(t, w, content.Name).Status.Conditions, snapshotv1alpha1.PodSnapshotConditionReady))
}

// TestReconcileCapture_UnwrittenTerminalStatusIsRetried keeps the retry contract of a terminal
// write that did not land: nothing is remembered, and the next reconcile records the result.
func TestReconcileCapture_UnwrittenTerminalStatusIsRetried(t *testing.T) {
	content := makeWorkOrder("podsnapshotcontent-abc", "node-a", "abc")
	content.CreationTimestamp = metav1.Unix(1000, 0)
	pod := podWithFailedSibling()
	rejected := false
	funcs := interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			if !rejected {
				rejected = true
				return errors.New("status patch rejected")
			}
			return c.SubResource(sub).Patch(ctx, obj, patch, opts...)
		},
	}
	w := makeNodeControllerWithInterceptor(t, &fakeCheckpointer{}, funcs, content, pod)

	require.Error(t, w.reconcileCapture(context.Background(), content.Name))
	require.NoError(t, w.reconcileCapture(context.Background(), content.Name))

	failed := meta.FindStatusCondition(getContent(t, w, content.Name).Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed)
	require.NotNil(t, failed, "the reconcile after a rejected write must record the result")
	assert.Equal(t, "CheckpointContainerFailed", failed.Reason)
}

// TestReconcileCapture_SettledRecordIsDroppedOnceTheCacheShowsTheResult keeps the record as long
// as the cache is behind, and no longer.
func TestReconcileCapture_SettledRecordIsDroppedOnceTheCacheShowsTheResult(t *testing.T) {
	content := makeWorkOrder("podsnapshotcontent-abc", "node-a", "abc")
	pod := makeSourcePod()
	fc := &fakeCheckpointer{err: errors.New("staging refused")}
	w := makeNodeController(t, fc, content, pod)
	w.runtime = &fakeRuntime{resolveContainerPID: 7}

	require.NoError(t, w.reconcileCapture(context.Background(), content.Name))
	require.NoError(t, w.reconcileCapture(context.Background(), content.Name))
	_, settled := w.settledCaptures.Load(content.Name)
	require.True(t, settled)

	require.NoError(t, w.contentIndexer.Update(mustUnstructured(t, getContent(t, w, content.Name))))
	require.NoError(t, w.reconcileCapture(context.Background(), content.Name))
	_, settled = w.settledCaptures.Load(content.Name)
	assert.False(t, settled)
}

func TestReconcileCapture_FailedContainerUnsticksAndFails(t *testing.T) {
	content := makeWorkOrder("podsnapshotcontent-abc", "node-a", "abc")
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "worker-0",
			Namespace: "inference",
			UID:       types.UID("pod-uid"),
			Labels:    map[string]string{},
		},
		Spec: corev1.PodSpec{NodeName: "node-a"},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			ContainerStatuses: []corev1.ContainerStatus{
				{Name: "main", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}, ContainerID: "containerd://main-id"},
				{Name: "helper", State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1, Reason: "Error"}}, ContainerID: "containerd://helper-id"},
			},
		},
	}
	fc := &fakeCheckpointer{}
	rt := &fakeRuntime{} // PID 0 → ResolveContainer errors → SendSignalToPID skipped (no real signal sent)
	w := makeNodeController(t, fc, content, pod)
	w.runtime = rt

	require.NoError(t, w.reconcileCapture(context.Background(), content.Name))

	got := getContent(t, w, content.Name)
	cond := meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed)
	require.NotNil(t, cond)
	assert.Equal(t, "CheckpointContainerFailed", cond.Reason)
	assert.Contains(t, cond.Message, "helper")
	assert.True(t, sawEventReason(w.clientset.(*k8sfake.Clientset), "CheckpointFailed"))
	// Only the still-running sibling is resolved for the SIGKILL; the dead container is skipped.
	assert.Equal(t, []string{"main-id"}, rt.resolvedContainerIDs)
	assert.False(t, fc.wasCalled())
}

func TestFailCheckpointOnContainerExit_IgnoresCleanExit(t *testing.T) {
	w := makeNodeController(t, &fakeCheckpointer{})
	pod := &corev1.Pod{Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{
		{Name: "main", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}},
		{Name: "helper", State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 0}}},
	}}}

	handled, err := w.failCheckpointOnContainerExit(context.Background(), &snapshotv1alpha1.PodSnapshotContent{}, pod)
	require.NoError(t, err)
	assert.False(t, handled)
}

// TestReconcileCapture_NonOwnerNeverKillsTheOwnersSource is the regression behind moving the
// ownership guard above the unstick sweep: mid-dump the target shows a non-zero exit, and a
// sibling reaching that sweep would SIGKILL the container the owner is still dumping.
func TestReconcileCapture_NonOwnerNeverKillsTheOwnersSource(t *testing.T) {
	owner := makeWorkOrder("podsnapshotcontent-old", "node-a", "abc")
	owner.CreationTimestamp = metav1.Unix(1000, 0)
	sibling := makeWorkOrder("podsnapshotcontent-new", "node-a", "abc")
	sibling.CreationTimestamp = metav1.Unix(2000, 0)

	// The pod as it looks while the owner's dump is terminating the target.
	pod := makeSourcePod()
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{
		{Name: "main", State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 137}}, ContainerID: "containerd://main-id"},
		{Name: "helper", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}, ContainerID: "containerd://helper-id"},
	}
	fc := &fakeCheckpointer{}
	rt := &fakeRuntime{}
	w := makeNodeController(t, fc, owner, sibling, pod)
	w.runtime = rt

	require.NoError(t, w.reconcileCapture(context.Background(), sibling.Name))

	assert.Empty(t, rt.resolvedContainerIDs,
		"a non-owner must not resolve or signal containers of a pod another work order is dumping")
	assert.False(t, sawEventReason(w.clientset.(*k8sfake.Clientset), "CheckpointFailed"),
		"a non-owner must not announce a failure for the owner's pod")
	assert.Empty(t, getContent(t, w, sibling.Name).Status.Conditions,
		"a non-owner must not write its own terminal status from the owner's pod state")
	assert.Empty(t, getContent(t, w, owner.Name).Status.Conditions)
	assert.False(t, fc.wasCalled())
}

// TestReconcileCapture_ContainerExitStatusWriteErrorRequeues keeps the unstick path on the same
// retry contract as every other terminal write: an unwritten status surfaces as an error.
func TestReconcileCapture_ContainerExitStatusWriteErrorRequeues(t *testing.T) {
	content := makeWorkOrder("podsnapshotcontent-abc", "node-a", "abc")
	content.CreationTimestamp = metav1.Unix(1000, 0)
	pod := podWithFailedSibling()
	funcs := interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			return errors.New("status patch rejected")
		},
	}
	w := makeNodeControllerWithInterceptor(t, &fakeCheckpointer{}, funcs, content, pod)

	err := w.reconcileCapture(context.Background(), content.Name)

	require.Error(t, err, "an unwritten terminal status must requeue, not be swallowed")
	assert.Contains(t, err.Error(), "status patch rejected")
	assert.Empty(t, getContent(t, w, content.Name).Status.Conditions)
}

func TestReconcileCapture_UsesContentUIDArtifactIdentity(t *testing.T) {
	content := makeWorkOrder("podsnapshotcontent-unrelated-name", "node-a", "abc")
	pod := makeSourcePod()
	fc := &fakeCheckpointer{}
	w := makeNodeController(t, fc, content, pod)
	w.runtime = &fakeRuntime{resolveContainerPID: 7}

	require.NoError(t, w.reconcileCapture(context.Background(), content.Name))

	require.True(t, fc.wasCalled())
	params := fc.lastParams()
	assert.Equal(t, string(content.UID), params.ContentUID)
	assert.Equal(t, filepath.Join(w.config.Storage.BasePath, "artifacts", string(content.UID), "containers", "main"), params.HostPath)
	assert.NotNil(t, meta.FindStatusCondition(
		getContent(t, w, content.Name).Status.Conditions,
		snapshotv1alpha1.PodSnapshotConditionReady,
	))
}

func TestReconcileCapture_ResumeWritesReady(t *testing.T) {
	content := makeWorkOrder("podsnapshotcontent-abc", "node-a", "abc")
	pod := makeSourcePod()
	fc := &fakeCheckpointer{}
	w := makeNodeController(t, fc, content, pod)
	// Pre-create the artifact directory at the resolved destination so the resume check fires.
	dest := filepath.Join(w.config.Storage.BasePath, "artifacts", string(content.UID), "containers", "main")
	require.NoError(t, os.MkdirAll(dest, 0o755))
	require.NoError(t, snapshottypes.WriteManifest(dest, &snapshottypes.CheckpointManifest{Artifact: snapshottypes.ArtifactManifest{ContentUID: string(content.UID), ContainerName: "main"}}))

	require.NoError(t, w.reconcileCapture(context.Background(), content.Name))
	assert.False(t, fc.wasCalled())
	got := getContent(t, w, content.Name)
	cond := meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionReady)
	require.NotNil(t, cond)
}

// TestReconcileCapture_ArtifactRecoveryPrecedesLivenessFailures covers the crash window:
// the dump committed the artifact and terminated the source (pod Failed, target container
// exited 137, PID unresolvable), but the agent died before the Ready write. Recovery must
// mark Ready instead of tripping any liveness-derived failure.
func TestReconcileCapture_ArtifactRecoveryPrecedesLivenessFailures(t *testing.T) {
	content := makeWorkOrder("podsnapshotcontent-abc", "node-a", "abc")
	pod := makeSourcePod()
	pod.Status.Phase = corev1.PodFailed
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name:  "main",
		State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 137, Reason: "Error"}},
	}}
	fc := &fakeCheckpointer{}
	rt := &fakeRuntime{} // PID 0 → ResolveContainer would error if reached
	w := makeNodeController(t, fc, content, pod)
	w.runtime = rt
	dest := filepath.Join(w.config.Storage.BasePath, "artifacts", string(content.UID), "containers", "main")
	require.NoError(t, os.MkdirAll(dest, 0o755))
	require.NoError(t, snapshottypes.WriteManifest(dest, &snapshottypes.CheckpointManifest{Artifact: snapshottypes.ArtifactManifest{ContentUID: string(content.UID), ContainerName: "main"}}))

	require.NoError(t, w.reconcileCapture(context.Background(), content.Name))

	assert.False(t, fc.wasCalled())
	assert.Empty(t, rt.resolvedContainerIDs, "recovery must not resolve or signal the dead container")
	got := getContent(t, w, content.Name)
	assert.NotNil(t, meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionReady))
	assert.Nil(t, meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed))
}

// TestReconcileCapture_TerminalPodWithoutArtifactFails proves the artifact-first ordering
// does not swallow genuine failures: a dead source with no committed artifact stays terminal.
func TestReconcileCapture_TerminalPodWithoutArtifactFails(t *testing.T) {
	content := makeWorkOrder("podsnapshotcontent-abc", "node-a", "abc")
	pod := makeSourcePod()
	pod.Status.Phase = corev1.PodFailed
	pod.Status.ContainerStatuses = nil
	w := makeNodeController(t, &fakeCheckpointer{}, content, pod)

	require.NoError(t, w.reconcileCapture(context.Background(), content.Name))

	got := getContent(t, w, content.Name)
	cond := meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed)
	require.NotNil(t, cond)
	assert.Equal(t, "SourcePodGone", cond.Reason)
}

// TestReconcileCapture_ReadyDoesNotStarveNewDump: a finished work order does not keep ownership
// of its source pod.
func TestReconcileCapture_ReadyDoesNotStarveNewDump(t *testing.T) {
	ready := makeWorkOrder("podsnapshotcontent-old", "node-a", "abc")
	ready.CreationTimestamp = metav1.Unix(1000, 0)
	meta.SetStatusCondition(&ready.Status.Conditions, metav1.Condition{
		Type:    snapshotv1alpha1.PodSnapshotConditionReady,
		Status:  metav1.ConditionTrue,
		Reason:  "Captured",
		Message: "Checkpoint captured and verified",
	})
	pending := makeWorkOrder("podsnapshotcontent-new", "node-a", "abc")
	pending.CreationTimestamp = metav1.Unix(2000, 0)
	pod := makeSourcePod()
	fc := &fakeCheckpointer{}
	w := makeNodeController(t, fc, ready, pending, pod)
	w.runtime = &fakeRuntime{resolveContainerPID: 7}

	require.NoError(t, w.reconcileCapture(context.Background(), pending.Name))
	assert.True(t, fc.wasCalled())
}

func TestReconcileCapture_InvalidReadySpecDoesNotStarveNewDump(t *testing.T) {
	ready := makeWorkOrder("podsnapshotcontent-old", "node-a", "abc")
	ready.CreationTimestamp = metav1.Unix(1000, 0)
	ready.Spec.Source.PodRef.Containers = nil
	meta.SetStatusCondition(&ready.Status.Conditions, metav1.Condition{
		Type:    snapshotv1alpha1.PodSnapshotConditionReady,
		Status:  metav1.ConditionTrue,
		Reason:  "Captured",
		Message: "Checkpoint captured and verified",
	})
	pending := makeWorkOrder("podsnapshotcontent-new", "node-a", "abc")
	pending.CreationTimestamp = metav1.Unix(2000, 0)
	pod := makeSourcePod()
	fc := &fakeCheckpointer{}
	w := makeNodeController(t, fc, ready, pending, pod)
	w.runtime = &fakeRuntime{resolveContainerPID: 7}

	require.NoError(t, w.reconcileCapture(context.Background(), pending.Name))
	assert.True(t, fc.wasCalled())
}

// TestReconcileCapture_OlderWorkOrderOwnsTheSourcePod pins one-capture-per-pod: keys are per work
// order, so the newer sibling must stand down.
func TestReconcileCapture_OlderWorkOrderOwnsTheSourcePod(t *testing.T) {
	older := makeWorkOrder("podsnapshotcontent-old", "node-a", "abc")
	older.CreationTimestamp = metav1.Unix(1000, 0)
	newer := makeWorkOrder("podsnapshotcontent-new", "node-a", "abc")
	newer.CreationTimestamp = metav1.Unix(2000, 0)
	pod := makeSourcePod()
	fc := &fakeCheckpointer{}
	w := makeNodeController(t, fc, older, newer, pod)
	w.runtime = &fakeRuntime{resolveContainerPID: 7}

	require.NoError(t, w.reconcileCapture(context.Background(), newer.Name))

	assert.False(t, fc.wasCalled(), "the newer work order must not dump while an older one is active")
	assert.Empty(t, getContent(t, w, newer.Name).Status.Conditions)
}

// TestReconcileCapture_RunningCaptureKeepsItsSourceContainer proves that a work order which comes
// to sort first while a dump runs waits: one dump per container at a time.
func TestReconcileCapture_RunningCaptureKeepsItsSourceContainer(t *testing.T) {
	for _, tc := range []struct {
		name string
		// arrive changes the cached work orders while the first capture runs.
		arrive func(t *testing.T, w *NodeController, capturing, newcomer *snapshotv1alpha1.PodSnapshotContent)
	}{
		{
			// Creation times have one-second resolution, so the tie falls to the name.
			name: "a work order created later in the same second sorts first",
			arrive: func(*testing.T, *NodeController, *snapshotv1alpha1.PodSnapshotContent, *snapshotv1alpha1.PodSnapshotContent) {
			},
		},
		{
			name: "the capturing work order is deleted",
			arrive: func(t *testing.T, w *NodeController, capturing, newcomer *snapshotv1alpha1.PodSnapshotContent) {
				newcomer.CreationTimestamp = metav1.Unix(2000, 0)
				deleting := capturing.DeepCopy()
				deleting.DeletionTimestamp = &metav1.Time{Time: metav1.Now().Time}
				deleting.Finalizers = []string{"test"}
				require.NoError(t, w.contentIndexer.Update(mustUnstructured(t, deleting)))
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			capturing := makeWorkOrder("podsnapshotcontent-b", "node-a", "b")
			capturing.CreationTimestamp = metav1.Unix(1000, 0)
			pod := makeSourcePod()
			w := makeNodeController(t, &fakeCheckpointer{}, capturing, pod)
			w.runtime = &fakeRuntime{resolveContainerPID: 7}

			var mu sync.Mutex
			var dumped []string
			dumping := make(chan struct{})
			finish := make(chan struct{})
			w.checkpointFn = func(_ context.Context, params CheckpointParams) (*pagebroker.PublishedArtifact, error) {
				mu.Lock()
				dumped = append(dumped, params.ContentUID)
				first := len(dumped) == 1
				mu.Unlock()
				if first {
					close(dumping)
					<-finish
				}
				return nil, nil
			}
			dumps := func() []string {
				mu.Lock()
				defer mu.Unlock()
				return append([]string(nil), dumped...)
			}

			done := make(chan error, 1)
			go func() { done <- w.reconcileCapture(context.Background(), capturing.Name) }()
			<-dumping

			newcomer := makeWorkOrder("podsnapshotcontent-a", "node-a", "a")
			newcomer.CreationTimestamp = capturing.CreationTimestamp
			tc.arrive(t, w, capturing, newcomer)
			require.NoError(t, w.client.Create(context.Background(), newcomer))
			require.NoError(t, w.contentIndexer.Add(mustUnstructured(t, newcomer)))

			require.NoError(t, w.reconcileCapture(context.Background(), newcomer.Name))

			assert.Equal(t, []string{string(capturing.UID)}, dumps(),
				"a work order must not dump a container that another work order is dumping")
			assert.Empty(t, getContent(t, w, newcomer.Name).Status.Conditions)

			close(finish)
			require.NoError(t, <-done)

			// The container is free again once the capture that held it has ended.
			require.NoError(t, w.reconcileCapture(context.Background(), newcomer.Name))
			assert.Equal(t, []string{string(capturing.UID), string(newcomer.UID)}, dumps())
		})
	}
}

// TestReconcileCapture_DumpPastItsDeadlineKeepsItsSourceContainer proves the claim lasts as long as
// the dump, which runs on past the checkpoint deadline.
func TestReconcileCapture_DumpPastItsDeadlineKeepsItsSourceContainer(t *testing.T) {
	overrun := makeWorkOrder("podsnapshotcontent-b", "node-a", "b")
	overrun.CreationTimestamp = metav1.Unix(1000, 0)
	w := makeNodeController(t, &fakeCheckpointer{}, overrun, makeSourcePod())
	w.runtime = &fakeRuntime{resolveContainerPID: 7}
	w.config.Checkpoint = snapshottypes.CheckpointSpec{TimeoutSeconds: ptr.To(1)}

	var mu sync.Mutex
	var dumped []string
	deadlinePassed := make(chan struct{})
	finish := make(chan struct{})
	w.checkpointFn = func(ctx context.Context, params CheckpointParams) (*pagebroker.PublishedArtifact, error) {
		mu.Lock()
		dumped = append(dumped, params.ContentUID)
		first := len(dumped) == 1
		mu.Unlock()
		if first {
			<-ctx.Done()
			close(deadlinePassed)
			<-finish
		}
		return nil, nil
	}
	dumps := func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), dumped...)
	}

	done := make(chan error, 1)
	go func() { done <- w.reconcileCapture(context.Background(), overrun.Name) }()
	<-deadlinePassed

	// Created in the same second with a name that sorts first, so the order gives it the pod.
	waiting := makeWorkOrder("podsnapshotcontent-a", "node-a", "a")
	waiting.CreationTimestamp = overrun.CreationTimestamp
	require.NoError(t, w.client.Create(context.Background(), waiting))
	require.NoError(t, w.contentIndexer.Add(mustUnstructured(t, waiting)))

	// Every redelivery finds the claim held, for as long as the dump runs.
	for range 3 {
		w.captureQueue.Add(waiting.Name)
		name, _ := w.captureQueue.Get()
		w.processCaptureQueueItem(context.Background(), name)
	}
	assert.Equal(t, []string{string(overrun.UID)}, dumps(),
		"a work order must not dump a container whose dump outlived its deadline and still runs")
	assert.Empty(t, getContent(t, w, waiting.Name).Status.Conditions)

	close(finish)
	require.NoError(t, <-done)

	require.NoError(t, w.reconcileCapture(context.Background(), waiting.Name))
	assert.Equal(t, []string{string(overrun.UID), string(waiting.UID)}, dumps())
}

// TestReconcileCapture_RunningCaptureKeepsItsSourceContainerFromTheSweep proves the claim is taken
// above the unstick sweep, which would SIGKILL the container that is being dumped.
func TestReconcileCapture_RunningCaptureKeepsItsSourceContainerFromTheSweep(t *testing.T) {
	capturing := makeWorkOrder("podsnapshotcontent-b", "node-a", "b")
	capturing.CreationTimestamp = metav1.Unix(1000, 0)
	pod := makeSourcePod()
	pod.Status.ContainerStatuses = append(pod.Status.ContainerStatuses, corev1.ContainerStatus{
		Name: "helper", ContainerID: "containerd://helper-id",
		State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
	})
	rt := &fakeRuntime{resolveContainerPID: 7}
	w := makeNodeController(t, &fakeCheckpointer{}, capturing, pod)
	w.runtime = rt

	var once sync.Once
	dumping := make(chan struct{})
	finish := make(chan struct{})
	w.checkpointFn = func(context.Context, CheckpointParams) (*pagebroker.PublishedArtifact, error) {
		once.Do(func() {
			close(dumping)
			<-finish
		})
		return nil, nil
	}

	done := make(chan error, 1)
	go func() { done <- w.reconcileCapture(context.Background(), capturing.Name) }()
	<-dumping

	failed := getPod(t, w, pod.Namespace, pod.Name)
	failed.Status.ContainerStatuses[1].State = corev1.ContainerState{
		Terminated: &corev1.ContainerStateTerminated{ExitCode: 1, Reason: "Error"},
	}
	require.NoError(t, w.client.Status().Update(context.Background(), failed))
	// PID 0 → ResolveContainer errors → a sweep records its containers and sends no real signal.
	rt.mu.Lock()
	rt.resolveContainerPID = 0
	resolvedByTheCapture := len(rt.resolvedContainerIDs)
	rt.mu.Unlock()

	// Created in the same second with a name that sorts first, so the order gives it the pod.
	waiting := makeWorkOrder("podsnapshotcontent-a", "node-a", "a")
	waiting.CreationTimestamp = capturing.CreationTimestamp
	require.NoError(t, w.client.Create(context.Background(), waiting))
	require.NoError(t, w.contentIndexer.Add(mustUnstructured(t, waiting)))

	require.NoError(t, w.reconcileCapture(context.Background(), waiting.Name))

	rt.mu.Lock()
	swept := append([]string(nil), rt.resolvedContainerIDs[resolvedByTheCapture:]...)
	rt.mu.Unlock()
	assert.Empty(t, swept,
		"a work order must not resolve or signal containers of a pod while its target container is being dumped")
	assert.False(t, sawEventReason(w.clientset.(*k8sfake.Clientset), "CheckpointFailed"),
		"a waiting work order must not announce a failure for a pod that is being dumped")
	assert.Empty(t, getContent(t, w, waiting.Name).Status.Conditions)

	close(finish)
	require.NoError(t, <-done)
}

// TestReconcileCapture_RunningCaptureHoldsOnlyItsSourceContainer proves the claim covers one
// container: a work order for another container of the pod is not held back.
func TestReconcileCapture_RunningCaptureHoldsOnlyItsSourceContainer(t *testing.T) {
	for _, tc := range []struct {
		name string
		// retarget points the newcomer at a container other than the one being dumped.
		retarget func(newcomer *snapshotv1alpha1.PodSnapshotContent)
	}{
		{
			name: "another container of the same pod",
			retarget: func(newcomer *snapshotv1alpha1.PodSnapshotContent) {
				newcomer.Spec.Source.PodRef.Containers = []string{"sidecar"}
			},
		},
		{
			name: "a container of the same name in another pod",
			retarget: func(newcomer *snapshotv1alpha1.PodSnapshotContent) {
				newcomer.Spec.Source.PodRef.Name = "worker-1"
				newcomer.Spec.Source.PodRef.UID = types.UID("other-pod-uid")
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			capturing := makeWorkOrder("podsnapshotcontent-b", "node-a", "b")
			capturing.CreationTimestamp = metav1.Unix(1000, 0)
			pod := makeSourcePod()
			pod.Spec.Containers = append(pod.Spec.Containers, corev1.Container{Name: "sidecar"})
			pod.Status.ContainerStatuses = append(pod.Status.ContainerStatuses, corev1.ContainerStatus{
				Name: "sidecar", Ready: true, ContainerID: "containerd://def456",
				State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
			})
			otherPod := makeSourcePod()
			otherPod.Name = "worker-1"
			otherPod.UID = types.UID("other-pod-uid")
			w := makeNodeController(t, &fakeCheckpointer{}, capturing, pod, otherPod)
			w.runtime = &fakeRuntime{resolveContainerPID: 7}

			var mu sync.Mutex
			var dumped []string
			dumping := make(chan struct{})
			finish := make(chan struct{})
			w.checkpointFn = func(_ context.Context, params CheckpointParams) (*pagebroker.PublishedArtifact, error) {
				mu.Lock()
				dumped = append(dumped, params.ContentUID)
				first := len(dumped) == 1
				mu.Unlock()
				if first {
					close(dumping)
					<-finish
				}
				return nil, nil
			}

			done := make(chan error, 1)
			go func() { done <- w.reconcileCapture(context.Background(), capturing.Name) }()
			<-dumping

			// Created in the same second with a name that sorts first, so the order lets it through.
			newcomer := makeWorkOrder("podsnapshotcontent-a", "node-a", "a")
			newcomer.CreationTimestamp = capturing.CreationTimestamp
			tc.retarget(newcomer)
			require.NoError(t, w.client.Create(context.Background(), newcomer))
			require.NoError(t, w.contentIndexer.Add(mustUnstructured(t, newcomer)))

			require.NoError(t, w.reconcileCapture(context.Background(), newcomer.Name))

			mu.Lock()
			got := append([]string(nil), dumped...)
			mu.Unlock()
			assert.Equal(t, []string{string(capturing.UID), string(newcomer.UID)}, got,
				"the claim on one container must not hold back a dump of another container")

			close(finish)
			require.NoError(t, <-done)
		})
	}
}

// TestReconcileCapture_EndedCaptureFreesItsSourceContainer proves a capture that ends without a
// recorded checkpoint frees its container, so later work orders do not wait for an agent restart.
func TestReconcileCapture_EndedCaptureFreesItsSourceContainer(t *testing.T) {
	for _, tc := range []struct {
		name string
		// dump is how the dump of the first work order ends.
		dump func() (*pagebroker.PublishedArtifact, error)
		// rejectResult fails the status write that follows the dump of the first work order.
		rejectResult bool
	}{
		{
			name: "the dump fails",
			dump: func() (*pagebroker.PublishedArtifact, error) { return nil, errors.New("criu boom") },
		},
		{
			name: "the dump panics",
			dump: func() (*pagebroker.PublishedArtifact, error) { panic("boom") },
		},
		{
			name:         "the result is not recorded",
			dump:         func() (*pagebroker.PublishedArtifact, error) { return nil, nil },
			rejectResult: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			first := makeWorkOrder("podsnapshotcontent-b", "node-a", "b")
			first.CreationTimestamp = metav1.Unix(1000, 0)
			var dumped []string
			funcs := interceptor.Funcs{
				SubResourcePatch: func(ctx context.Context, c client.Client, _ string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
					// Only a write after the dump is the result: a write before it must land.
					if tc.rejectResult && obj.GetName() == first.Name && len(dumped) > 0 {
						return errors.New("apiserver unavailable")
					}
					return c.Status().Patch(ctx, obj, patch, opts...)
				},
			}
			w := makeNodeControllerWithInterceptor(t, &fakeCheckpointer{}, funcs, first, makeSourcePod())
			w.runtime = &fakeRuntime{resolveContainerPID: 7}
			w.checkpointFn = func(_ context.Context, params CheckpointParams) (*pagebroker.PublishedArtifact, error) {
				dumped = append(dumped, params.ContentUID)
				if params.ContentUID == string(first.UID) {
					return tc.dump()
				}
				return nil, nil
			}

			// Through the queue worker, which is what recovers a panic.
			w.captureQueue.Add(first.Name)
			name, _ := w.captureQueue.Get()
			w.processCaptureQueueItem(context.Background(), name)
			require.Equal(t, []string{string(first.UID)}, dumped)

			// Same second, a name that sorts first: only a leftover claim could stop it.
			next := makeWorkOrder("podsnapshotcontent-a", "node-a", "a")
			next.CreationTimestamp = first.CreationTimestamp
			require.NoError(t, w.client.Create(context.Background(), next))
			require.NoError(t, w.contentIndexer.Add(mustUnstructured(t, next)))

			require.NoError(t, w.reconcileCapture(context.Background(), next.Name))
			assert.Equal(t, []string{string(first.UID), string(next.UID)}, dumped,
				"a capture that ended must not keep its source container claimed")
		})
	}
}

func TestReconcileCapture_ReadyContentIsNoOp(t *testing.T) {
	ready := makeWorkOrder("podsnapshotcontent-ready", "node-a", "abc")
	meta.SetStatusCondition(&ready.Status.Conditions, metav1.Condition{
		Type:    snapshotv1alpha1.PodSnapshotConditionReady,
		Status:  metav1.ConditionTrue,
		Reason:  "Captured",
		Message: "Checkpoint captured and verified",
	})
	pod := makeSourcePod()
	fc := &fakeCheckpointer{}
	w := makeNodeController(t, fc, ready, pod)

	// A Ready work order is terminal: nothing to dump, nothing to release —
	// the dump already terminated the source process.
	require.NoError(t, w.reconcileCapture(context.Background(), ready.Name))
	assert.False(t, fc.wasCalled())
}

func TestReconcileCapture_PodNotFoundFails(t *testing.T) {
	content := makeWorkOrder("podsnapshotcontent-x", "node-a", "x")
	w := makeNodeController(t, &fakeCheckpointer{}, content) // no pod

	require.NoError(t, w.reconcileCapture(context.Background(), content.Name))
	got := getContent(t, w, content.Name)
	cond := meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed)
	require.NotNil(t, cond)
	assert.Equal(t, "SourcePodNotFound", cond.Reason)
}

func TestClassifySourcePod(t *testing.T) {
	content := makeWorkOrder("podsnapshotcontent-x", "node-a", "x") // PodRef Name worker-0, UID pod-uid
	running := func(uid string, phase corev1.PodPhase, deleting bool) *corev1.Pod {
		p := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "worker-0", Namespace: "inference", UID: types.UID(uid)},
			Status:     corev1.PodStatus{Phase: phase},
		}
		if deleting {
			now := metav1.Now()
			p.DeletionTimestamp = &now
		}
		return p
	}

	reason, _ := classifySourcePodIdentity(content, running("pod-uid", corev1.PodRunning, false))
	assert.Equal(t, "", reason)

	reason, _ = classifySourcePodIdentity(content, running("other-uid", corev1.PodRunning, false))
	assert.Equal(t, "StalePodReference", reason)

	reason, _ = classifySourcePodLiveness(running("pod-uid", corev1.PodRunning, false))
	assert.Equal(t, "", reason)

	for _, phase := range []corev1.PodPhase{corev1.PodFailed, corev1.PodSucceeded} {
		reason, _ = classifySourcePodLiveness(running("pod-uid", phase, false))
		assert.Equal(t, "SourcePodGone", reason)
	}

	reason, _ = classifySourcePodLiveness(running("pod-uid", corev1.PodRunning, true))
	assert.Equal(t, "SourcePodGone", reason)
}

func TestReconcileCapture_StalePodUIDFails(t *testing.T) {
	content := makeWorkOrder("podsnapshotcontent-x", "node-a", "x")
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "worker-0", Namespace: "inference", UID: types.UID("different-uid")},
		Spec:       corev1.PodSpec{NodeName: "node-a"},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning},
	}
	w := makeNodeController(t, &fakeCheckpointer{}, content, pod)

	require.NoError(t, w.reconcileCapture(context.Background(), content.Name))
	got := getContent(t, w, content.Name)
	cond := meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed)
	require.NotNil(t, cond)
	assert.Equal(t, "StalePodReference", cond.Reason)
}

func TestReconcileCapture_PodFailedFails(t *testing.T) {
	content := makeWorkOrder("podsnapshotcontent-x", "node-a", "x")
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "worker-0", Namespace: "inference", UID: types.UID("pod-uid")},
		Spec:       corev1.PodSpec{NodeName: "node-a"},
		Status:     corev1.PodStatus{Phase: corev1.PodFailed},
	}
	w := makeNodeController(t, &fakeCheckpointer{}, content, pod)

	require.NoError(t, w.reconcileCapture(context.Background(), content.Name))
	got := getContent(t, w, content.Name)
	cond := meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed)
	require.NotNil(t, cond)
	assert.Equal(t, "SourcePodGone", cond.Reason)
}

func TestReconcileCapture_NotReadyQuiesceNoOp(t *testing.T) {
	content := makeWorkOrder("podsnapshotcontent-x", "node-a", "x")
	pod := makeSourcePod()
	pod.Status.ContainerStatuses[0].Ready = false
	fc := &fakeCheckpointer{}
	w := makeNodeController(t, fc, content, pod)

	require.NoError(t, w.reconcileCapture(context.Background(), content.Name))
	assert.False(t, fc.wasCalled())
	got := getContent(t, w, content.Name)
	assert.Empty(t, got.Status.Conditions)
}

func TestReconcileCapture_CapturesFromPod(t *testing.T) {
	content := makeWorkOrder("podsnapshotcontent-abc", "node-a", "abc")
	pod := makeSourcePod()
	fc := &fakeCheckpointer{}
	w := makeNodeController(t, fc, content, pod)
	w.runtime = &fakeRuntime{resolveContainerPID: 7}

	require.NoError(t, w.reconcileCapture(context.Background(), content.Name))

	require.True(t, fc.wasCalled())
	params := fc.lastParams()
	assert.Equal(t, string(content.UID), params.ContentUID)
	assert.Equal(t, "main", params.ContainerName)
	assert.Equal(t, "abc123", params.ContainerID)
	assert.Equal(t, 7, params.ContainerPID)
	dest := filepath.Join(w.config.Storage.BasePath, "artifacts", string(content.UID), "containers", "main")
	assert.Equal(t, dest, params.HostPath)
	assert.NotNil(t, meta.FindStatusCondition(
		getContent(t, w, content.Name).Status.Conditions,
		snapshotv1alpha1.PodSnapshotConditionReady,
	))
}

func TestRunCheckpoint_WritesReady(t *testing.T) {
	content := makeWorkOrder("podsnapshotcontent-abc", "node-a", "abc")
	fc := &fakeCheckpointer{}
	w := makeNodeController(t, fc, content)
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "worker-0", Namespace: "inference", UID: types.UID("pod-uid")}}
	artifactPath := filepath.Join(w.config.Storage.BasePath, "artifacts", string(content.UID), "containers", "main")

	require.NoError(t, w.runCheckpoint(context.Background(), content, pod, "main", "abc123", 7, false, string(content.UID), artifactPath))

	assert.True(t, fc.wasCalled())
	require.NotNil(t, meta.FindStatusCondition(
		getContent(t, w, content.Name).Status.Conditions,
		snapshotv1alpha1.PodSnapshotConditionReady,
	), "a successful dump must end with a durable Ready condition")
}

func TestRunCheckpoint_WritesFailedOnError(t *testing.T) {
	content := makeWorkOrder("podsnapshotcontent-abc", "node-a", "abc")
	fc := &fakeCheckpointer{err: errors.New("criu boom")}
	w := makeNodeController(t, fc, content)
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "worker-0", Namespace: "inference", UID: types.UID("pod-uid")}}
	artifactPath := filepath.Join(w.config.Storage.BasePath, "artifacts", string(content.UID), "containers", "main")

	// A recorded failure is a settled outcome, so the queue is told not to retry it.
	require.NoError(t, w.runCheckpoint(context.Background(), content, pod, "main", "abc123", 7, false, string(content.UID), artifactPath))

	got := getContent(t, w, content.Name)
	cond := meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed)
	require.NotNil(t, cond)
	assert.Equal(t, reasonCheckpointFailed, cond.Reason)
}

func TestExecutorCheckpointInspectionFailureDoesNotKill(t *testing.T) {
	w := makeNodeController(t, &fakeCheckpointer{})
	w.config.PageBroker = snapshottypes.PageBrokerSpec{ControlSocketPath: filepath.Join(t.TempDir(), "pagebroker.sock")}
	ctx, target := startKillableTarget(t)
	defer func() {
		_ = target.Process.Kill()
		_ = target.Wait()
	}()

	_, err := w.executorCheckpoint(context.Background(), CheckpointParams{
		Pod: &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
			Name:      "worker-0",
			Namespace: "inference",
		}},
		ContainerName: "main",
		ContainerID:   "abc123",
		ContainerPID:  target.Process.Pid,
		ContentUID:    "content-uid",
	})
	require.ErrorContains(t, err, "failed to resolve container")
	var status syscall.WaitStatus
	waitedPID, waitErr := syscall.Wait4(target.Process.Pid, &status, syscall.WNOHANG, nil)
	require.NoError(t, waitErr)
	require.Zero(t, waitedPID, "preflight failure must not kill the source")
	require.NoError(t, ctx.Err())
}

// TestReconcileCapture_TerminalPodWithArtifactRecoversReady: the agent died before recording a
// finished capture, so a terminal pod with a committed artifact recovers Ready, not SourcePodGone.
func TestReconcileCapture_TerminalPodWithArtifactRecoversReady(t *testing.T) {
	content := makeWorkOrder("podsnapshotcontent-abc", "node-a", "abc")
	pod := makeSourcePod()
	pod.Status.Phase = corev1.PodFailed
	w := makeNodeController(t, &fakeCheckpointer{}, content, pod)
	dest := filepath.Join(w.config.Storage.BasePath, "artifacts", string(content.UID), "containers", "main")
	require.NoError(t, os.MkdirAll(dest, 0o755))
	require.NoError(t, snapshottypes.WriteManifest(dest, &snapshottypes.CheckpointManifest{Artifact: snapshottypes.ArtifactManifest{ContentUID: string(content.UID), ContainerName: "main"}}))

	require.NoError(t, w.reconcileCapture(context.Background(), content.Name))

	got := getContent(t, w, content.Name)
	assert.NotNil(t, meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionReady))
	assert.Nil(t, meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed))
}

// TestReconcileCapture_PodNotFoundWithArtifactRecoversReady is the same recovery with the source
// pod deleted outright rather than terminal.
func TestReconcileCapture_PodNotFoundWithArtifactRecoversReady(t *testing.T) {
	content := makeWorkOrder("podsnapshotcontent-abc", "node-a", "abc")
	w := makeNodeController(t, &fakeCheckpointer{}, content) // no pod
	dest := filepath.Join(w.config.Storage.BasePath, "artifacts", string(content.UID), "containers", "main")
	require.NoError(t, os.MkdirAll(dest, 0o755))
	require.NoError(t, snapshottypes.WriteManifest(dest, &snapshottypes.CheckpointManifest{Artifact: snapshottypes.ArtifactManifest{ContentUID: string(content.UID), ContainerName: "main"}}))

	require.NoError(t, w.reconcileCapture(context.Background(), content.Name))

	got := getContent(t, w, content.Name)
	assert.NotNil(t, meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionReady))
	assert.Nil(t, meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed))
}

// startKillableTarget starts a short-lived sleep process the test can assert was left alone.
func startKillableTarget(t *testing.T) (context.Context, *exec.Cmd) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	target := exec.CommandContext(ctx, "sleep", "30")
	require.NoError(t, target.Start())
	t.Cleanup(func() {
		if target.ProcessState == nil {
			_ = target.Process.Kill()
		}
	})
	return ctx, target
}

// mustUnstructured converts a typed object to the *unstructured.Unstructured the dynamic informer
// (and thus the podRef index) stores.
func mustUnstructured(t *testing.T, obj runtime.Object) *unstructured.Unstructured {
	t.Helper()
	m, err := runtime.DefaultUnstructuredConverter.ToUnstructured(obj)
	require.NoError(t, err)
	return &unstructured.Unstructured{Object: m}
}

// contentForWorker0 builds a PodSnapshotContent referencing pod inference/worker-0 with a given
// creation time, optionally carrying a terminal condition (PodSnapshotConditionReady/Failed).
func contentForWorker0(name string, created metav1.Time, terminal string) *snapshotv1alpha1.PodSnapshotContent {
	c := &snapshotv1alpha1.PodSnapshotContent{
		ObjectMeta: metav1.ObjectMeta{Name: name, CreationTimestamp: created},
		Spec: snapshotv1alpha1.PodSnapshotContentSpec{
			PodSnapshotRef: snapshotv1alpha1.PodSnapshotReference{Namespace: "inference", Name: "snapshot-" + name},
			Source:         snapshotv1alpha1.PodSnapshotContentSource{PodRef: snapshotv1alpha1.PodReference{Name: "worker-0", UID: types.UID("pod-uid")}, NodeName: "node-a"},
		},
	}
	if terminal != "" {
		meta.SetStatusCondition(&c.Status.Conditions, metav1.Condition{Type: terminal, Status: metav1.ConditionTrue, Reason: "Done"})
	}
	return c
}

func TestPodRefIndexFunc(t *testing.T) {
	keys, err := podRefIndexFunc(mustUnstructured(t, contentForWorker0("podsnapshotcontent-abc", metav1.Unix(1000, 0), "")))
	require.NoError(t, err)
	assert.Equal(t, []string{"inference/worker-0"}, keys)
}

func TestPodRefIndexFunc_MissingFieldsOrWrongType(t *testing.T) {
	keys, err := podRefIndexFunc(&unstructured.Unstructured{Object: map[string]interface{}{"spec": map[string]interface{}{}}})
	require.NoError(t, err)
	assert.Nil(t, keys)

	keys, err = podRefIndexFunc("not-unstructured")
	require.NoError(t, err)
	assert.Nil(t, keys)
}

func TestContentFromInformerObj(t *testing.T) {
	u := mustUnstructured(t, contentForWorker0("podsnapshotcontent-abc", metav1.Unix(1000, 0), ""))

	c, ok := contentFromInformerObj(u)
	require.True(t, ok)
	assert.Equal(t, "podsnapshotcontent-abc", c.Name)

	c, ok = contentFromInformerObj(cache.DeletedFinalStateUnknown{Key: "k", Obj: u})
	require.True(t, ok)
	assert.Equal(t, "podsnapshotcontent-abc", c.Name)

	_, ok = contentFromInformerObj(cache.DeletedFinalStateUnknown{Key: "k", Obj: "bad"})
	assert.False(t, ok)
	_, ok = contentFromInformerObj("bad")
	assert.False(t, ok)
}

func TestChooseActiveContent_OldestNonTerminalWins(t *testing.T) {
	// "podsnapshotcontent-a" sorts first by name but is newer; oldest-by-CreationTimestamp must win.
	newer := mustUnstructured(t, contentForWorker0("podsnapshotcontent-a", metav1.Unix(2000, 0), ""))
	older := mustUnstructured(t, contentForWorker0("podsnapshotcontent-b", metav1.Unix(1000, 0), ""))
	assert.Equal(t, "podsnapshotcontent-b", chooseActiveContent([]interface{}{newer, older}))
}

func TestChooseActiveContent_SkipsTerminalAndTieBreaksByName(t *testing.T) {
	terminal := mustUnstructured(t, contentForWorker0("podsnapshotcontent-old", metav1.Unix(1000, 0), snapshotv1alpha1.PodSnapshotConditionReady))
	tieA := mustUnstructured(t, contentForWorker0("podsnapshotcontent-a", metav1.Unix(2000, 0), ""))
	tieB := mustUnstructured(t, contentForWorker0("podsnapshotcontent-b", metav1.Unix(2000, 0), ""))
	assert.Equal(t, "podsnapshotcontent-a", chooseActiveContent([]interface{}{terminal, tieB, tieA}))
}

func TestChooseActiveContent_SkipsDeletingContent(t *testing.T) {
	deletingContent := contentForWorker0("podsnapshotcontent-old", metav1.Unix(1000, 0), "")
	now := metav1.Now()
	deletingContent.DeletionTimestamp = &now
	activeContent := mustUnstructured(t, contentForWorker0("podsnapshotcontent-new", metav1.Unix(2000, 0), ""))

	assert.Equal(t, "podsnapshotcontent-new", chooseActiveContent([]interface{}{mustUnstructured(t, deletingContent), activeContent}))
}

func TestChooseActiveContent_AllTerminalReturnsEmpty(t *testing.T) {
	ready := mustUnstructured(t, contentForWorker0("podsnapshotcontent-a", metav1.Unix(1000, 0), snapshotv1alpha1.PodSnapshotConditionReady))
	failed := mustUnstructured(t, contentForWorker0("podsnapshotcontent-b", metav1.Unix(2000, 0), snapshotv1alpha1.PodSnapshotConditionFailed))
	assert.Equal(t, "", chooseActiveContent([]interface{}{ready, failed}))
}

// podWithFailedSibling builds the inference/worker-0 source pod with the target Running and a
// sibling Terminated non-zero, so a reconcile triggers the unstick.
func podWithFailedSibling() *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "worker-0",
			Namespace: "inference",
			UID:       types.UID("pod-uid"),
			Labels:    map[string]string{},
		},
		Spec: corev1.PodSpec{NodeName: "node-a"},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			ContainerStatuses: []corev1.ContainerStatus{
				{Name: "main", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}, ContainerID: "containerd://main-id"},
				{Name: "helper", State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1, Reason: "Error"}}, ContainerID: "containerd://helper-id"},
			},
		},
	}
}

func seedIndex(t *testing.T, contents ...*snapshotv1alpha1.PodSnapshotContent) cache.Indexer {
	t.Helper()
	idx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{podRefIndex: podRefIndexFunc})
	for _, c := range contents {
		require.NoError(t, idx.Add(mustUnstructured(t, c)))
	}
	return idx
}

func TestReconcileCapture_TriggersUnstick(t *testing.T) {
	content := makeWorkOrder("podsnapshotcontent-abc", "node-a", "abc")
	content.CreationTimestamp = metav1.Unix(1000, 0)
	pod := podWithFailedSibling()
	fc := &fakeCheckpointer{}
	rt := &fakeRuntime{}
	w := makeNodeController(t, fc, content, pod)
	w.runtime = rt

	require.NoError(t, w.reconcileCapture(context.Background(), content.Name))

	got := getContent(t, w, content.Name)
	cond := meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed)
	require.NotNil(t, cond)
	assert.Equal(t, "CheckpointContainerFailed", cond.Reason)
	assert.Equal(t, []string{"main-id"}, rt.resolvedContainerIDs)
	assert.False(t, fc.wasCalled())
}

// TestReconcileCapture_PodNotIndexedNoOp guards the fail-closed side of ownership: nothing
// indexed means no owner, so no dump may start.
func TestReconcileCapture_PodNotIndexedNoOp(t *testing.T) {
	content := makeWorkOrder("podsnapshotcontent-abc", "node-a", "abc")
	pod := makeSourcePod()
	fc := &fakeCheckpointer{}
	w := makeNodeController(t, fc, content, pod)
	w.runtime = &fakeRuntime{resolveContainerPID: 7}
	w.contentIndexer = seedIndex(t) // override: empty index

	require.NoError(t, w.reconcileCapture(context.Background(), content.Name))

	assert.False(t, fc.wasCalled())
	assert.Empty(t, getContent(t, w, content.Name).Status.Conditions)
}

func TestReconcileCapture_IndexErrorReturned(t *testing.T) {
	content := makeWorkOrder("podsnapshotcontent-abc", "node-a", "abc")
	pod := makeSourcePod()
	fc := &fakeCheckpointer{}
	w := makeNodeController(t, fc, content, pod)
	w.runtime = &fakeRuntime{resolveContainerPID: 7}
	// Indexer without podRefIndex registered → ByIndex returns an error; reconcile surfaces it
	// so the queue retries, and writes no status.
	w.contentIndexer = cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
	require.NoError(t, w.contentIndexer.Add(mustUnstructured(t, content)))

	require.Error(t, w.reconcileCapture(context.Background(), content.Name))

	assert.False(t, fc.wasCalled())
	assert.Empty(t, getContent(t, w, content.Name).Status.Conditions)
}

// TestRunCheckpoint_TimeoutFailsTheWorkOrder covers the hang guard: a dump that outlives
// checkpoint.timeoutSeconds must end as a terminal CheckpointTimeout rather than holding its queue
// worker until the agent restarts.
func TestRunCheckpoint_TimeoutFailsTheWorkOrder(t *testing.T) {
	content := makeWorkOrder("podsnapshotcontent-abc", "node-a", "abc")
	fc := &fakeCheckpointer{}
	w := makeNodeController(t, fc, content)
	w.config.Checkpoint = snapshottypes.CheckpointSpec{TimeoutSeconds: ptr.To(1)}
	w.checkpointFn = func(ctx context.Context, _ CheckpointParams) (*pagebroker.PublishedArtifact, error) {
		<-ctx.Done() // a dump that honours cancellation, e.g. cuda-checkpoint
		return nil, ctx.Err()
	}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "worker-0", Namespace: "inference", UID: types.UID("pod-uid")}}

	require.NoError(t, w.runCheckpoint(context.Background(), content, pod, "main", "abc123", 7, false, string(content.UID), t.TempDir()))

	cond := meta.FindStatusCondition(getContent(t, w, content.Name).Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed)
	require.NotNil(t, cond, "a timed-out dump must reach a terminal status")
	assert.Equal(t, reasonCheckpointTimeout, cond.Reason)
}

// TestRunCheckpoint_OverrunButSuccessfulDumpIsStillReady is the CRIU case: ExecuteDump takes no
// context, so it can return success after the deadline. The artifact is committed and the source is
// already dead, so publishing it is the only outcome that does not throw away a usable checkpoint.
func TestRunCheckpoint_OverrunButSuccessfulDumpIsStillReady(t *testing.T) {
	content := makeWorkOrder("podsnapshotcontent-abc", "node-a", "abc")
	w := makeNodeController(t, &fakeCheckpointer{}, content)
	w.config.Checkpoint = snapshottypes.CheckpointSpec{TimeoutSeconds: ptr.To(1)}
	w.checkpointFn = func(context.Context, CheckpointParams) (*pagebroker.PublishedArtifact, error) {
		time.Sleep(1200 * time.Millisecond)
		return nil, nil // overran the deadline but reports success
	}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "worker-0", Namespace: "inference", UID: types.UID("pod-uid")}}

	require.NoError(t, w.runCheckpoint(context.Background(), content, pod, "main", "abc123", 7, false, string(content.UID), t.TempDir()))

	got := getContent(t, w, content.Name)
	assert.NotNil(t, meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionReady),
		"a committed artifact must be published even if the dump overran its deadline")
	assert.Nil(t, meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed))
}
