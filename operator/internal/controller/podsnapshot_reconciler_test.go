// SPDX-FileCopyrightText: Copyright (c) 2025 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/ai-dynamo/snapshot/operator/internal/maintenance"
)

func snapshotReconcilerScheme() *runtime.Scheme {
	s := runtime.NewScheme()
	_ = snapshotv1alpha1.AddToScheme(s)
	_ = corev1.AddToScheme(s)
	return s
}

func makeSnapshotReconciler(s *runtime.Scheme, objs ...client.Object) *PodSnapshotReconciler {
	return makeSnapshotReconcilerWithInterceptor(s, interceptor.Funcs{}, objs...)
}

// makeSnapshotReconcilerWithInterceptor builds a reconciler whose fake client routes calls through
// interceptor.Funcs, letting tests inject API errors or count calls on specific code paths.
func makeSnapshotReconcilerWithInterceptor(s *runtime.Scheme, funcs interceptor.Funcs, objs ...client.Object) *PodSnapshotReconciler {
	testClient := fake.NewClientBuilder().WithScheme(s).WithObjects(objs...).
		WithIndex(&snapshotv1alpha1.PodSnapshot{}, podSnapshotSourcePodNameField, podSnapshotSourcePodIndexValues).
		WithIndex(&snapshotv1alpha1.PodSnapshot{}, podSnapshotBoundContentField, podSnapshotBoundContentIndexValues).
		WithStatusSubresource(&snapshotv1alpha1.PodSnapshot{}, &snapshotv1alpha1.PodSnapshotContent{}).
		WithInterceptorFuncs(funcs).Build()
	return &PodSnapshotReconciler{
		Client:             testClient,
		NonCacheReadClient: testClient,
		Recorder:           record.NewFakeRecorder(10),
	}
}

func makeSnapshotForReconcile() *snapshotv1alpha1.PodSnapshot {
	return &snapshotv1alpha1.PodSnapshot{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "podsnapshot-abc123",
			Namespace:  "inference",
			UID:        types.UID("snap-uid"),
			Finalizers: []string{podSnapshotFinalizer},
		},
		Spec: snapshotv1alpha1.PodSnapshotSpec{
			Source: snapshotv1alpha1.PodSnapshotSource{PodRef: &snapshotv1alpha1.PodReference{Name: "worker-0"}},
		},
	}
}

// scheduledPod builds a scheduled source pod named "worker-0" on node "node-a".
func scheduledPod() *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "worker-0", Namespace: "inference", UID: types.UID("pod-uid-9")},
		Spec:       corev1.PodSpec{NodeName: "node-a"},
	}
}

func pendingBoundSnapshotContent() (*snapshotv1alpha1.PodSnapshot, *snapshotv1alpha1.PodSnapshotContent) {
	snap := makeSnapshotForReconcile()
	snap.Status.BoundPodSnapshotContentName = ptr.To("podsnapshotcontent-snap-uid")
	content := &snapshotv1alpha1.PodSnapshotContent{
		ObjectMeta: metav1.ObjectMeta{Name: "podsnapshotcontent-snap-uid"},
		Spec: snapshotv1alpha1.PodSnapshotContentSpec{
			PodSnapshotRef: &snapshotv1alpha1.PodSnapshotReference{Namespace: "inference", Name: snap.Name, UID: "snap-uid"},
			Source: &snapshotv1alpha1.PodSnapshotContentSource{
				PodRef: snapshotv1alpha1.PodReference{Name: "worker-0", UID: "pod-uid-9"}, NodeName: "node-a",
			},
		},
	}
	return snap, content
}

func reconcileSnapshot(t *testing.T, r *PodSnapshotReconciler, name string) ctrl.Result {
	t.Helper()
	res, err := r.Reconcile(context.Background(),
		ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "inference", Name: name}})
	require.NoError(t, err)
	return res
}

func TestSnapshotReconciler_PodUnscheduledWaitsPending(t *testing.T) {
	s := snapshotReconcilerScheme()
	snap := makeSnapshotForReconcile()
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "worker-0", Namespace: "inference", UID: types.UID("pod-uid-9")}}
	r := makeSnapshotReconciler(s, snap, pod)
	key := types.NamespacedName{Namespace: "inference", Name: snap.Name}

	// Unscheduled is expected pending state: no error, no requeue (the pod watch wakes it on
	// scheduling), no content, and a visible Pending reason.
	res := reconcileSnapshot(t, r, snap.Name)
	assert.Zero(t, res.RequeueAfter)

	updated := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(context.Background(), key, updated))
	ready := meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionReady)
	require.NotNil(t, ready)
	assert.Equal(t, metav1.ConditionFalse, ready.Status)
	assert.Equal(t, snapshotv1alpha1.ReasonSourcePodUnscheduled, ready.Reason)
	assert.Nil(t, meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed))
	var contents snapshotv1alpha1.PodSnapshotContentList
	require.NoError(t, r.List(context.Background(), &contents))
	assert.Empty(t, contents.Items)

	// Re-reconciling with nothing changed writes nothing.
	reconcileSnapshot(t, r, snap.Name)
	second := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(context.Background(), key, second))
	assert.Equal(t, updated.ResourceVersion, second.ResourceVersion)

	// The pod watch is the only wake-up on this path, so the scheduling update must pass the
	// predicate and map to this snapshot; reconciling that mapped request completes binding.
	scheduled := pod.DeepCopy()
	scheduled.Spec.NodeName = "node-a"
	require.NoError(t, r.Update(context.Background(), scheduled))
	require.True(t, sourcePodCapturePredicate().Update(event.UpdateEvent{ObjectOld: pod, ObjectNew: scheduled}))
	requests := r.sourcePodToPodSnapshots(context.Background(), scheduled)
	require.Equal(t, []reconcile.Request{{NamespacedName: key}}, requests)
	_, err := r.Reconcile(context.Background(), requests[0])
	require.NoError(t, err)
	bound := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(context.Background(), key, bound))
	assert.Equal(t, "podsnapshotcontent-snap-uid", ptr.Deref(bound.Status.BoundPodSnapshotContentName, ""))
}

// A PodSnapshot that names a SharedSnapshot has no source Pod. The capture path
// must not read source.podRef for it.
func TestSnapshotReconciler_SkipsAPodSnapshotWithNoSourcePod(t *testing.T) {
	s := snapshotReconcilerScheme()
	snap := makeSnapshotForReconcile()
	snap.Spec.Source = snapshotv1alpha1.PodSnapshotSource{
		SharedSnapshotRef: &snapshotv1alpha1.SharedSnapshotReference{Name: "shared"},
	}
	r := makeSnapshotReconciler(s, snap)

	// The first pass can add the finalizer. The second pass reaches the capture path.
	reconcileSnapshot(t, r, snap.Name)
	reconcileSnapshot(t, r, snap.Name)

	var contents snapshotv1alpha1.PodSnapshotContentList
	require.NoError(t, r.List(context.Background(), &contents))
	assert.Empty(t, contents.Items)
	updated := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(context.Background(), types.NamespacedName{Namespace: "inference", Name: snap.Name}, updated))
	assert.Nil(t, meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed))
}

func TestVerifyContentBacklinkRefusesContentWithNoBacklink(t *testing.T) {
	snap := makeSnapshotForReconcile()
	content := &snapshotv1alpha1.PodSnapshotContent{ObjectMeta: metav1.ObjectMeta{Name: "imported"}}
	require.ErrorContains(t, verifyContentBacklink(snap, content), "does not list PodSnapshot")
	require.ErrorContains(t, verifyCheckpointContent(snap, content), "holds the snapshot of")
}

func TestSnapshotReconciler_BuildsWorkOrderAndBinds(t *testing.T) {
	s := snapshotReconcilerScheme()
	snap := makeSnapshotForReconcile()
	snap.Spec.Source.PodRef.Containers = []string{"main"}
	snap.Spec.CheckpointRetryLimit = ptr.To(int32(3))
	r := makeSnapshotReconciler(s, snap, scheduledPod())

	// Creation path records the binding and returns without a requeue; conditions are mirrored on the
	// next (bound-path) reconcile that the content watch drives.
	res := reconcileSnapshot(t, r, snap.Name)
	assert.Zero(t, res.RequeueAfter)

	content := &snapshotv1alpha1.PodSnapshotContent{}
	require.NoError(t, r.Get(context.Background(), types.NamespacedName{Name: "podsnapshotcontent-snap-uid"}, content))
	assert.Equal(t, "worker-0", content.Spec.Source.PodRef.Name)
	assert.Equal(t, types.UID("pod-uid-9"), content.Spec.Source.PodRef.UID)
	assert.Equal(t, "node-a", content.Spec.Source.NodeName)
	assert.Equal(t, "node-a", content.Labels[snapshotv1alpha1.SnapshotNodeLabel])
	assert.Empty(t, content.Annotations)
	assert.Equal(t, []string{maintenance.PodSnapshotContentArtifactCleanupFinalizer}, content.Finalizers)
	assert.Equal(t, "inference", content.Spec.PodSnapshotRef.Namespace)
	assert.Equal(t, snap.Name, content.Spec.PodSnapshotRef.Name)
	assert.Equal(t, []string{"main"}, content.Spec.Source.PodRef.Containers,
		"target containers propagate from PodSnapshot to PodSnapshotContent")
	// Saved on the work order so the agent acts on what the request asked for
	// without reading the request, which it has no cached client for.
	require.NotNil(t, content.Spec.CheckpointRetryLimit,
		"the request's retry limit propagates to PodSnapshotContent")
	assert.Equal(t, int32(3), *content.Spec.CheckpointRetryLimit)
	assert.Equal(t, []snapshotv1alpha1.BoundPodSnapshot{{Namespace: "inference", Name: snap.Name, UID: "snap-uid"}},
		content.Status.BoundPodSnapshots, "the content lists the PodSnapshot that asked for the checkpoint")

	updated := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(context.Background(), types.NamespacedName{Namespace: "inference", Name: snap.Name}, updated))
	require.NotNil(t, updated.Status.BoundPodSnapshotContentName)
	assert.Equal(t, "podsnapshotcontent-snap-uid", *updated.Status.BoundPodSnapshotContentName)
	// Bound but not yet mirrored: no conditions written on the create pass (Ready not True, Failed
	// absent — don't deref a nil condition); conditions appear on the next bound-path reconcile.
	assert.False(t, meta.IsStatusConditionTrue(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionReady))
	assert.Nil(t, meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed))
}

func TestSnapshotReconciler_TestFailureWaitsForTargetReady(t *testing.T) {
	s := snapshotReconcilerScheme()
	snap := makeSnapshotForReconcile()
	snap.Spec.Source.PodRef.Containers = []string{"main"}
	pod := scheduledPod()
	pod.Annotations = map[string]string{"snapshot-e2e.nvidia.com/fail-capture": "true"}
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "main"}}
	r := makeSnapshotReconciler(s, snap, pod)
	r.TestFailureAnnotation = "snapshot-e2e.nvidia.com/fail-capture"

	res := reconcileSnapshot(t, r, snap.Name)
	assert.Equal(t, testCaptureFailureReadyRequeue, res.RequeueAfter)

	var contents snapshotv1alpha1.PodSnapshotContentList
	require.NoError(t, r.List(context.Background(), &contents))
	assert.Empty(t, contents.Items)

	updated := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(context.Background(), client.ObjectKeyFromObject(snap), updated))
	assert.Nil(t, meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed))

	storedPod := &corev1.Pod{}
	require.NoError(t, r.Get(context.Background(), client.ObjectKeyFromObject(pod), storedPod))
	storedPod.Status.ContainerStatuses[0].Ready = true
	require.NoError(t, r.Status().Update(context.Background(), storedPod))

	reconcileSnapshot(t, r, snap.Name)
	require.NoError(t, r.Get(context.Background(), client.ObjectKeyFromObject(snap), updated))
	failed := meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed)
	require.NotNil(t, failed)
	assert.Equal(t, metav1.ConditionTrue, failed.Status)
	assert.Equal(t, "TestCaptureFailure", failed.Reason)
}

func TestSnapshotReconciler_BuildPodSnapshotContentCopiesContainersVerbatim(t *testing.T) {
	s := snapshotReconcilerScheme()
	r := makeSnapshotReconciler(s)
	snap := makeSnapshotForReconcile()
	snap.Spec.Source.PodRef.Containers = []string{"engine-0"}
	pod := scheduledPod()

	content := r.buildPodSnapshotContent(snap, "content-x", pod, nil)
	assert.Equal(t, []string{"engine-0"}, content.Spec.Source.PodRef.Containers,
		"containers are copied verbatim, never defaulted to main")
}

func readyStore(name string) *snapshotv1alpha1.SnapshotStore {
	return &snapshotv1alpha1.SnapshotStore{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       snapshotv1alpha1.SnapshotStoreSpec{ReclaimPolicy: snapshotv1alpha1.ReclaimPolicyDelete},
		Status: snapshotv1alpha1.SnapshotStoreStatus{
			StoreID: "store-v1-" + strings.Repeat("a", 64),
			Conditions: []metav1.Condition{{
				Type: snapshotv1alpha1.PodSnapshotConditionReady, Status: metav1.ConditionTrue, Reason: ReasonStoreReachable,
			}},
		},
	}
}

func bindingReconciler(r *PodSnapshotReconciler) *PodSnapshotReconciler {
	r.BindNewContents = true
	r.DefaultStoreName = "default"
	return r
}

func TestSnapshotReconciler_BuildPodSnapshotContentBindsTheStore(t *testing.T) {
	s := snapshotReconcilerScheme()
	snap := makeSnapshotForReconcile()
	pod := scheduledPod()
	r := makeSnapshotReconciler(s)

	legacy := r.buildPodSnapshotContent(snap, "content-x", pod, nil)
	assert.Nil(t, legacy.Spec.Storage, "no store keeps producing legacy content")
	assert.NotContains(t, legacy.Labels, snapshotv1alpha1.SnapshotStoreLabel)

	store := readyStore("gold")
	content := r.buildPodSnapshotContent(snap, "content-x", pod, store)
	require.NotNil(t, content.Spec.Storage)
	assert.Equal(t, store.Status.StoreID, content.Spec.Storage.StoreID)
	assert.Equal(t, "gold", content.Spec.Storage.SnapshotStoreName)
	assert.Equal(t, snapshotv1alpha1.ReclaimPolicyDelete, content.Spec.Storage.ReclaimPolicy)
	assert.Equal(t, "gold", content.Labels[snapshotv1alpha1.SnapshotStoreLabel])
	assert.Equal(t, "node-a", content.Labels[snapshotv1alpha1.SnapshotNodeLabel])
}

func boundContentOf(t *testing.T, r *PodSnapshotReconciler, snapName string) *snapshotv1alpha1.PodSnapshotContent {
	t.Helper()
	updated := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(context.Background(), types.NamespacedName{Namespace: "inference", Name: snapName}, updated))
	require.NotNil(t, updated.Status.BoundPodSnapshotContentName)
	content := &snapshotv1alpha1.PodSnapshotContent{}
	require.NoError(t, r.Get(context.Background(), types.NamespacedName{Name: *updated.Status.BoundPodSnapshotContentName}, content))
	return content
}

func readyReasonOf(t *testing.T, r *PodSnapshotReconciler, snapName string) string {
	t.Helper()
	snap := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(context.Background(), types.NamespacedName{Namespace: "inference", Name: snapName}, snap))
	cond := meta.FindStatusCondition(snap.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionReady)
	require.NotNil(t, cond)
	return cond.Reason
}

func TestSnapshotReconciler_UnnamedRequestBindsToTheDefaultStore(t *testing.T) {
	s := snapshotReconcilerScheme()
	snap := makeSnapshotForReconcile()
	r := bindingReconciler(makeSnapshotReconciler(s, snap, scheduledPod(), readyStore("default")))

	reconcileSnapshot(t, r, snap.Name)

	content := boundContentOf(t, r, snap.Name)
	require.NotNil(t, content.Spec.Storage)
	assert.Equal(t, "default", content.Spec.Storage.SnapshotStoreName)
	assert.Equal(t, snapshotv1alpha1.ReclaimPolicyDelete, content.Spec.Storage.ReclaimPolicy)
}

func TestSnapshotReconciler_NamedRequestBindsToThatStore(t *testing.T) {
	s := snapshotReconcilerScheme()
	snap := makeSnapshotForReconcile()
	snap.Spec.SnapshotStoreName = "gold"
	r := bindingReconciler(makeSnapshotReconciler(s, snap, scheduledPod(), readyStore("default"), readyStore("gold")))

	reconcileSnapshot(t, r, snap.Name)

	assert.Equal(t, "gold", boundContentOf(t, r, snap.Name).Spec.Storage.SnapshotStoreName)
}

func TestSnapshotReconciler_BindsThroughAStoreAtAnotherLocationAndKeepsItsReclaimPolicy(t *testing.T) {
	elsewhere := readyStore("gold")
	elsewhere.Status.StoreID = "store-v1-" + strings.Repeat("b", 64)
	elsewhere.Spec.ReclaimPolicy = snapshotv1alpha1.ReclaimPolicyRetain
	s := snapshotReconcilerScheme()
	snap := makeSnapshotForReconcile()
	snap.Spec.SnapshotStoreName = "gold"
	r := bindingReconciler(makeSnapshotReconciler(s, snap, scheduledPod(), readyStore("default"), elsewhere))

	reconcileSnapshot(t, r, snap.Name)

	binding := boundContentOf(t, r, snap.Name).Spec.Storage
	assert.Equal(t, "gold", binding.SnapshotStoreName)
	assert.Equal(t, elsewhere.Status.StoreID, binding.StoreID)
	assert.Equal(t, snapshotv1alpha1.ReclaimPolicyRetain, binding.ReclaimPolicy)
}

func TestSnapshotReconciler_WaitsForAStoreThatCannotBeUsed(t *testing.T) {
	notReady := readyStore("default")
	notReady.Status.Conditions[0].Status = metav1.ConditionFalse
	notReady.Status.Conditions[0].Reason = ReasonStoreUnreachable
	notReady.Status.Conditions[0].Message = "write: denied"
	terminating := readyStore("default")
	terminating.DeletionTimestamp = &metav1.Time{Time: time.Now()}
	terminating.Finalizers = []string{SnapshotStoreProtectionFinalizer}

	for _, tc := range []struct {
		name    string
		store   *snapshotv1alpha1.SnapshotStore
		reason  string
		message string
	}{
		{"missing", nil, ReasonStoreNotFound, `store "default" does not exist`},
		{"not ready", notReady, ReasonStoreNotReady, "StoreUnreachable: write: denied"},
		{"terminating", terminating, ReasonStoreTerminating, "is being deleted"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := snapshotReconcilerScheme()
			snap := makeSnapshotForReconcile()
			objects := []client.Object{snap, scheduledPod()}
			if tc.store != nil {
				objects = append(objects, tc.store)
			}
			r := bindingReconciler(makeSnapshotReconciler(s, objects...))

			reconcileSnapshot(t, r, snap.Name)

			assert.Equal(t, tc.reason, readyReasonOf(t, r, snap.Name))
			updated := &snapshotv1alpha1.PodSnapshot{}
			require.NoError(t, r.Get(context.Background(), types.NamespacedName{Namespace: "inference", Name: snap.Name}, updated))
			assert.Contains(t, meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionReady).Message, tc.message)
			assert.Nil(t, updated.Status.BoundPodSnapshotContentName)
			assert.False(t, snapshotv1alpha1.IsPodSnapshotFailed(updated), "waiting for a store is not a failure")
			contents := &snapshotv1alpha1.PodSnapshotContentList{}
			require.NoError(t, r.List(context.Background(), contents))
			assert.Empty(t, contents.Items)
		})
	}
}

func TestSnapshotReconciler_StoreCheckKeepsContentThatChangedAfterItWasCreated(t *testing.T) {
	s := snapshotReconcilerScheme()
	snap := makeSnapshotForReconcile()
	terminating := readyStore("default")
	terminating.DeletionTimestamp = &metav1.Time{Time: time.Now()}
	terminating.Finalizers = []string{SnapshotStoreProtectionFinalizer}
	r := bindingReconciler(makeSnapshotReconciler(s, snap, scheduledPod(), terminating))
	r.NonCacheReadClient = r.Client

	created, _, err := r.ensurePodSnapshotContent(context.Background(), snap, podSnapshotContentName(snap), scheduledPod(), readyStore("default"))
	require.NoError(t, err)

	// The agent finishes the capture after the content was created.
	stored := &snapshotv1alpha1.PodSnapshotContent{}
	require.NoError(t, r.Get(context.Background(), client.ObjectKey{Name: created.Name}, stored))
	meta.SetStatusCondition(&stored.Status.Conditions, metav1.Condition{
		Type: snapshotv1alpha1.PodSnapshotConditionReady, Status: metav1.ConditionTrue, Reason: "CheckpointReady",
	})
	require.NoError(t, r.Status().Update(context.Background(), stored))

	require.NoError(t, r.confirmStoreStillUsable(context.Background(), "default", created))
	require.NoError(t, r.Get(context.Background(), client.ObjectKey{Name: created.Name}, &snapshotv1alpha1.PodSnapshotContent{}),
		"content with a result is kept")
}

func TestSnapshotReconciler_StoreCheckDeletesContentThatIsUnchanged(t *testing.T) {
	s := snapshotReconcilerScheme()
	snap := makeSnapshotForReconcile()
	terminating := readyStore("default")
	terminating.DeletionTimestamp = &metav1.Time{Time: time.Now()}
	terminating.Finalizers = []string{SnapshotStoreProtectionFinalizer}
	r := bindingReconciler(makeSnapshotReconciler(s, snap, scheduledPod(), terminating))
	r.NonCacheReadClient = r.Client

	created, _, err := r.ensurePodSnapshotContent(context.Background(), snap, podSnapshotContentName(snap), scheduledPod(), readyStore("default"))
	require.NoError(t, err)

	err = r.confirmStoreStillUsable(context.Background(), "default", created)
	require.ErrorIs(t, err, errStoreTerminating)
	stored := &snapshotv1alpha1.PodSnapshotContent{}
	err = r.Get(context.Background(), client.ObjectKey{Name: created.Name}, stored)
	assert.True(t, apierrors.IsNotFound(err) || !stored.DeletionTimestamp.IsZero(), "unchanged content is deleted")
}

func TestSnapshotReconciler_BindingOffKeepsTheLegacyFlowForTheDefaultStore(t *testing.T) {
	s := snapshotReconcilerScheme()
	snap := makeSnapshotForReconcile()
	r := makeSnapshotReconciler(s, snap, scheduledPod())
	r.DefaultStoreName = "default"

	reconcileSnapshot(t, r, snap.Name)

	assert.Nil(t, boundContentOf(t, r, snap.Name).Spec.Storage, "no store object is needed while binding is off")
}

func TestSnapshotReconciler_BindingOffWaitsForAnotherStore(t *testing.T) {
	s := snapshotReconcilerScheme()
	snap := makeSnapshotForReconcile()
	snap.Spec.SnapshotStoreName = "gold"
	r := makeSnapshotReconciler(s, snap, scheduledPod(), readyStore("gold"))
	r.DefaultStoreName = "default"

	reconcileSnapshot(t, r, snap.Name)

	assert.Equal(t, ReasonStoreNotReady, readyReasonOf(t, r, snap.Name))
	updated := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(context.Background(), types.NamespacedName{Namespace: "inference", Name: snap.Name}, updated))
	assert.Contains(t, meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionReady).Message,
		"not bound to a store")
}

func TestSnapshotReconciler_StoreThatTerminatesDuringBindingMakesTheSnapshotWaitAndDropsTheContent(t *testing.T) {
	s := snapshotReconcilerScheme()
	snap := makeSnapshotForReconcile()
	cached := makeSnapshotReconciler(s, snap, scheduledPod(), readyStore("default"))
	terminating := readyStore("default")
	terminating.DeletionTimestamp = &metav1.Time{Time: time.Now()}
	terminating.Finalizers = []string{SnapshotStoreProtectionFinalizer}
	live := fake.NewClientBuilder().WithScheme(s).WithObjects(terminating).Build()
	r := bindingReconciler(cached)
	r.NonCacheReadClient = live

	reconcileSnapshot(t, r, snap.Name)

	assert.Equal(t, ReasonStoreTerminating, readyReasonOf(t, r, snap.Name))
	updated := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(context.Background(), types.NamespacedName{Namespace: "inference", Name: snap.Name}, updated))
	assert.False(t, snapshotv1alpha1.IsPodSnapshotFailed(updated), "the snapshot waits for a usable store")
	contents := &snapshotv1alpha1.PodSnapshotContentList{}
	require.NoError(t, r.List(context.Background(), contents))
	require.Len(t, contents.Items, 1, "the content carries a cleanup finalizer, so it stays until maintenance removes it")
	assert.False(t, contents.Items[0].DeletionTimestamp.IsZero(), "the content that was created is being deleted")
}

func TestSnapshotReconciler_StoreThatIsGoneDuringBindingMakesTheSnapshotWait(t *testing.T) {
	s := snapshotReconcilerScheme()
	snap := makeSnapshotForReconcile()
	r := bindingReconciler(makeSnapshotReconciler(s, snap, scheduledPod(), readyStore("default")))
	r.NonCacheReadClient = fake.NewClientBuilder().WithScheme(s).Build()

	reconcileSnapshot(t, r, snap.Name)

	assert.Equal(t, ReasonStoreNotFound, readyReasonOf(t, r, snap.Name))
}

func TestSnapshotReconciler_StoreReplacedDuringBindingMakesTheSnapshotWaitAndDropsTheContent(t *testing.T) {
	s := snapshotReconcilerScheme()
	snap := makeSnapshotForReconcile()
	r := bindingReconciler(makeSnapshotReconciler(s, snap, scheduledPod(), readyStore("default")))
	replaced := readyStore("default")
	replaced.Status.StoreID = "store-v1-" + strings.Repeat("b", 64)
	r.NonCacheReadClient = fake.NewClientBuilder().WithScheme(s).WithObjects(replaced).Build()

	reconcileSnapshot(t, r, snap.Name)

	assert.Equal(t, ReasonStoreNotFound, readyReasonOf(t, r, snap.Name))
	updated := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(context.Background(), types.NamespacedName{Namespace: "inference", Name: snap.Name}, updated))
	assert.False(t, snapshotv1alpha1.IsPodSnapshotFailed(updated), "the snapshot waits for a usable store")
	assert.Nil(t, updated.Status.BoundPodSnapshotContentName)
	contents := &snapshotv1alpha1.PodSnapshotContentList{}
	require.NoError(t, r.List(context.Background(), contents))
	require.Len(t, contents.Items, 1)
	assert.False(t, contents.Items[0].DeletionTimestamp.IsZero(), "the content that was created is being deleted")
}

func TestSnapshotReconciler_AdoptedContentIsBoundWithoutTheStoreRead(t *testing.T) {
	s := snapshotReconcilerScheme()
	snap := makeSnapshotForReconcile()
	r := bindingReconciler(makeSnapshotReconciler(s, snap, scheduledPod(), readyStore("default")))
	live := r.NonCacheReadClient
	r.NonCacheReadClient = fake.NewClientBuilder().WithScheme(s).WithInterceptorFuncs(interceptor.Funcs{
		Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
			return errors.New("the API server is unavailable")
		},
	}).Build()
	request := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "inference", Name: snap.Name}}

	_, err := r.Reconcile(context.Background(), request)
	require.ErrorContains(t, err, "re-read SnapshotStore")
	contents := &snapshotv1alpha1.PodSnapshotContentList{}
	require.NoError(t, r.List(context.Background(), contents))
	require.Len(t, contents.Items, 1, "the content was created before the read failed")

	storeReads := 0
	r.NonCacheReadClient = interceptor.NewClient(live.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*snapshotv1alpha1.SnapshotStore); ok {
				storeReads++
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	reconcileSnapshot(t, r, snap.Name)

	updated := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(context.Background(), request.NamespacedName, updated))
	require.NotNil(t, updated.Status.BoundPodSnapshotContentName, "the agent may have started on the content, so it is bound")
	assert.Equal(t, contents.Items[0].Name, *updated.Status.BoundPodSnapshotContentName)
	assert.Zero(t, storeReads, "the store is read again only for content created in the same reconcile")
}

func TestSnapshotReconciler_LeftoverContentIsBoundWhenItsStoreStartsTerminating(t *testing.T) {
	s := snapshotReconcilerScheme()
	snap := makeSnapshotForReconcile()
	store := readyStore("default")
	store.Finalizers = []string{SnapshotStoreProtectionFinalizer}
	r := bindingReconciler(makeSnapshotReconciler(s, snap, scheduledPod(), store))
	live := r.NonCacheReadClient
	r.NonCacheReadClient = fake.NewClientBuilder().WithScheme(s).WithInterceptorFuncs(interceptor.Funcs{
		Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
			return errors.New("the API server is unavailable")
		},
	}).Build()
	request := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "inference", Name: snap.Name}}
	_, err := r.Reconcile(context.Background(), request)
	require.ErrorContains(t, err, "re-read SnapshotStore")
	r.NonCacheReadClient = live
	require.NoError(t, r.Delete(context.Background(), store))

	reconcileSnapshot(t, r, snap.Name)

	updated := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(context.Background(), request.NamespacedName, updated))
	require.NotNil(t, updated.Status.BoundPodSnapshotContentName, "the agent may have started on the content, so it is bound")
	contents := &snapshotv1alpha1.PodSnapshotContentList{}
	require.NoError(t, r.List(context.Background(), contents))
	require.Len(t, contents.Items, 1)
	assert.True(t, contents.Items[0].DeletionTimestamp.IsZero(), "content that may be under a checkpoint is not deleted")
}

func TestSnapshotReconciler_LeftoverContentIsBoundWhenTheSourcePodIsGone(t *testing.T) {
	s := snapshotReconcilerScheme()
	snap := makeSnapshotForReconcile()
	pod := scheduledPod()
	r := bindingReconciler(makeSnapshotReconciler(s, snap, pod, readyStore("default")))
	live := r.NonCacheReadClient
	r.NonCacheReadClient = fake.NewClientBuilder().WithScheme(s).WithInterceptorFuncs(interceptor.Funcs{
		Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
			return errors.New("the API server is unavailable")
		},
	}).Build()
	request := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "inference", Name: snap.Name}}
	_, err := r.Reconcile(context.Background(), request)
	require.ErrorContains(t, err, "re-read SnapshotStore")
	r.NonCacheReadClient = live
	require.NoError(t, r.Delete(context.Background(), pod))

	reconcileSnapshot(t, r, snap.Name)

	updated := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(context.Background(), request.NamespacedName, updated))
	assert.False(t, snapshotv1alpha1.IsPodSnapshotFailed(updated), "the content holds the result of the checkpoint")
	require.NotNil(t, updated.Status.BoundPodSnapshotContentName)
}

func TestSnapshotReconciler_LeftoverContentThatIsBeingDeletedIsNotBound(t *testing.T) {
	s := snapshotReconcilerScheme()
	snap := makeSnapshotForReconcile()
	r := bindingReconciler(makeSnapshotReconciler(s, snap, scheduledPod(), readyStore("default")))
	live := r.NonCacheReadClient
	r.NonCacheReadClient = fake.NewClientBuilder().WithScheme(s).Build()
	reconcileSnapshot(t, r, snap.Name)
	require.Equal(t, ReasonStoreNotFound, readyReasonOf(t, r, snap.Name))
	r.NonCacheReadClient = live
	store := &snapshotv1alpha1.SnapshotStore{}
	require.NoError(t, r.Get(context.Background(), client.ObjectKey{Name: "default"}, store))
	store.Status.Conditions[0].Status = metav1.ConditionFalse
	require.NoError(t, r.Update(context.Background(), store))

	reconcileSnapshot(t, r, snap.Name)

	assert.Equal(t, ReasonStoreNotReady, readyReasonOf(t, r, snap.Name))
	updated := &snapshotv1alpha1.PodSnapshot{}
	key := types.NamespacedName{Namespace: "inference", Name: snap.Name}
	require.NoError(t, r.Get(context.Background(), key, updated))
	assert.Nil(t, updated.Status.BoundPodSnapshotContentName, "content that is being deleted is not bound")
}

func TestSnapshotReconciler_SnapshotBindsNewContentWhenTheStoreIsUsableAgain(t *testing.T) {
	s := snapshotReconcilerScheme()
	snap := makeSnapshotForReconcile()
	r := bindingReconciler(makeSnapshotReconciler(s, snap, scheduledPod(), readyStore("default")))
	live := r.NonCacheReadClient
	r.NonCacheReadClient = fake.NewClientBuilder().WithScheme(s).Build()
	reconcileSnapshot(t, r, snap.Name)
	require.Equal(t, ReasonStoreNotFound, readyReasonOf(t, r, snap.Name))
	r.NonCacheReadClient = live
	request := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "inference", Name: snap.Name}}

	result, err := r.Reconcile(context.Background(), request)
	require.NoError(t, err)
	assert.Equal(t, deletedContentRequeue, result.RequeueAfter, "content that is being deleted is not bound")
	updated := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(context.Background(), request.NamespacedName, updated))
	assert.Nil(t, updated.Status.BoundPodSnapshotContentName)

	contents := &snapshotv1alpha1.PodSnapshotContentList{}
	require.NoError(t, r.List(context.Background(), contents))
	require.Len(t, contents.Items, 1)
	contents.Items[0].Finalizers = nil
	require.NoError(t, r.Update(context.Background(), &contents.Items[0]))
	reconcileSnapshot(t, r, snap.Name)

	require.NoError(t, r.Get(context.Background(), request.NamespacedName, updated))
	assert.NotNil(t, updated.Status.BoundPodSnapshotContentName, "new content is bound when the old content is gone")
}

func TestSnapshotReconciler_StoreAdmitsOnlyTheListedNamespaces(t *testing.T) {
	s := snapshotReconcilerScheme()
	snap := makeSnapshotForReconcile()
	store := readyStore("default")
	store.Spec.AllowedNamespaces = &snapshotv1alpha1.AllowedNamespaces{From: snapshotv1alpha1.NamespacesFromList, Names: []string{"team-b"}}
	r := bindingReconciler(makeSnapshotReconciler(s, snap, scheduledPod(), store))

	reconcileSnapshot(t, r, snap.Name)

	assert.Equal(t, ReasonNamespaceNotAllowed, readyReasonOf(t, r, snap.Name))
	updated := &snapshotv1alpha1.PodSnapshot{}
	key := types.NamespacedName{Namespace: "inference", Name: snap.Name}
	require.NoError(t, r.Get(context.Background(), key, updated))
	assert.False(t, snapshotv1alpha1.IsPodSnapshotFailed(updated))
	assert.Nil(t, updated.Status.BoundPodSnapshotContentName)

	require.NoError(t, r.Get(context.Background(), types.NamespacedName{Name: "default"}, store))
	store.Spec.AllowedNamespaces.Names = []string{"team-b", "inference"}
	require.NoError(t, r.Update(context.Background(), store))
	reconcileSnapshot(t, r, snap.Name)

	require.NoError(t, r.Get(context.Background(), key, updated))
	assert.NotNil(t, updated.Status.BoundPodSnapshotContentName, "the snapshot binds when its namespace is added")
}

func TestSnapshotReconciler_EmptyNamespaceListAdmitsNone(t *testing.T) {
	s := snapshotReconcilerScheme()
	snap := makeSnapshotForReconcile()
	store := readyStore("default")
	store.Spec.AllowedNamespaces = &snapshotv1alpha1.AllowedNamespaces{From: snapshotv1alpha1.NamespacesFromList}
	r := bindingReconciler(makeSnapshotReconciler(s, snap, scheduledPod(), store))

	reconcileSnapshot(t, r, snap.Name)

	assert.Equal(t, ReasonNamespaceNotAllowed, readyReasonOf(t, r, snap.Name))
}

func TestSnapshotReconciler_LeftoverContentIsBoundWhileItsStoreIsNotReady(t *testing.T) {
	s := snapshotReconcilerScheme()
	snap := makeSnapshotForReconcile()
	store := readyStore("default")
	r := bindingReconciler(makeSnapshotReconciler(s, snap, scheduledPod(), store))
	live := r.NonCacheReadClient
	r.NonCacheReadClient = fake.NewClientBuilder().WithScheme(s).WithInterceptorFuncs(interceptor.Funcs{
		Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
			return errors.New("the API server is unavailable")
		},
	}).Build()
	request := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "inference", Name: snap.Name}}
	_, err := r.Reconcile(context.Background(), request)
	require.ErrorContains(t, err, "re-read SnapshotStore")
	r.NonCacheReadClient = live
	current := &snapshotv1alpha1.SnapshotStore{}
	require.NoError(t, r.Get(context.Background(), client.ObjectKey{Name: "default"}, current))
	current.Status.Conditions[0].Status = metav1.ConditionFalse
	require.NoError(t, r.Update(context.Background(), current))

	reconcileSnapshot(t, r, snap.Name)

	updated := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(context.Background(), request.NamespacedName, updated))
	require.NotNil(t, updated.Status.BoundPodSnapshotContentName)
	contents := &snapshotv1alpha1.PodSnapshotContentList{}
	require.NoError(t, r.List(context.Background(), contents))
	require.Len(t, contents.Items, 1)
	assert.True(t, contents.Items[0].DeletionTimestamp.IsZero())
}

func TestSnapshotReconciler_StoreChangeWakesOnlyTheSnapshotsWaitingForIt(t *testing.T) {
	s := snapshotReconcilerScheme()
	unnamed := makeSnapshotForReconcile()
	named := makeSnapshotForReconcile()
	named.Name, named.UID, named.Spec.SnapshotStoreName = "named", "named-uid", "gold"
	other := makeSnapshotForReconcile()
	other.Name, other.UID, other.Spec.SnapshotStoreName = "other", "other-uid", "silver"
	bound := makeSnapshotForReconcile()
	bound.Name, bound.UID = "bound", "bound-uid"
	bound.Status.BoundPodSnapshotContentName = ptr.To("content-bound")
	failed := makeSnapshotForReconcile()
	failed.Name, failed.UID = "failed", "failed-uid"
	failed.Status.Conditions = []metav1.Condition{{
		Type: snapshotv1alpha1.PodSnapshotConditionFailed, Status: metav1.ConditionTrue, Reason: "x",
	}}
	r := bindingReconciler(makeSnapshotReconciler(s, unnamed, named, other, bound, failed))

	byDefault := r.storeToWaitingPodSnapshots(context.Background(), readyStore("default"))
	byName := r.storeToWaitingPodSnapshots(context.Background(), readyStore("gold"))

	require.Len(t, byDefault, 1)
	assert.Equal(t, unnamed.Name, byDefault[0].Name)
	require.Len(t, byName, 1)
	assert.Equal(t, "named", byName[0].Name)
	assert.Empty(t, r.storeToWaitingPodSnapshots(context.Background(), &corev1.Pod{}))
}

func TestSnapshotReconciler_StalePodReferenceFails(t *testing.T) {
	s := snapshotReconcilerScheme()
	// The PodSnapshot pins a source pod UID that does not match the live pod (pod-uid-9): a same-named
	// recreation must not be captured as the wrong workload, whether or not it has been scheduled yet.
	for name, nodeName := range map[string]string{"scheduled": "node-a", "unscheduled": ""} {
		t.Run(name, func(t *testing.T) {
			snap := makeSnapshotForReconcile()
			snap.Spec.Source.PodRef.UID = types.UID("old-pod-uid")
			pod := scheduledPod()
			pod.Spec.NodeName = nodeName
			r := makeSnapshotReconciler(s, snap, pod)

			reconcileSnapshot(t, r, snap.Name)

			updated := &snapshotv1alpha1.PodSnapshot{}
			require.NoError(t, r.Get(context.Background(), types.NamespacedName{Namespace: "inference", Name: snap.Name}, updated))
			cond := meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed)
			require.NotNil(t, cond)
			assert.Equal(t, "StalePodReference", cond.Reason)

			var contents snapshotv1alpha1.PodSnapshotContentList
			require.NoError(t, r.List(context.Background(), &contents))
			assert.Empty(t, contents.Items)
		})
	}
}

func TestSnapshotReconciler_MissingSourcePodFails(t *testing.T) {
	s := snapshotReconcilerScheme()
	snap := makeSnapshotForReconcile()
	// No source pod registered: a PodSnapshot is tied to its live pod, so it must fail terminally
	// rather than loop on NotFound.
	r := makeSnapshotReconciler(s, snap)

	res := reconcileSnapshot(t, r, snap.Name)
	assert.Zero(t, res.RequeueAfter)

	updated := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(context.Background(), types.NamespacedName{Namespace: "inference", Name: snap.Name}, updated))
	failed := meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed)
	require.NotNil(t, failed)
	assert.Equal(t, metav1.ConditionTrue, failed.Status)
	assert.Equal(t, "SourcePodNotFound", failed.Reason)
	assert.False(t, meta.IsStatusConditionTrue(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionReady))
}

func TestSnapshotReconciler_UnboundCacheMissWithScheduledSource(t *testing.T) {
	s := snapshotReconcilerScheme()
	snap := makeSnapshotForReconcile()
	r := makeSnapshotReconciler(s, snap)
	r.NonCacheReadClient = fake.NewClientBuilder().WithScheme(s).WithObjects(scheduledPod()).Build()

	reconcileSnapshot(t, r, snap.Name)
	require.NoError(t, r.Get(t.Context(), client.ObjectKeyFromObject(snap), snap))
	assert.False(t, snapshotv1alpha1.IsPodSnapshotFailed(snap))
	assert.Equal(t, podSnapshotContentName(snap), ptr.Deref(snap.Status.BoundPodSnapshotContentName, ""))
}

func TestSnapshotReconciler_ReadySnapReMirrorsViaBoundContent(t *testing.T) {
	s := snapshotReconcilerScheme()
	snap := makeSnapshotForReconcile()
	// Ready is NOT terminal: a bound, already-Ready snapshot keeps reconciling. With its content still
	// Ready it stays Ready via the bound path — no source pod resolved, no flip to Failed.
	meta.SetStatusCondition(&snap.Status.Conditions, metav1.Condition{
		Type: snapshotv1alpha1.PodSnapshotConditionReady, Status: metav1.ConditionTrue, Reason: "Captured", Message: "done"})
	snap.Status.BoundPodSnapshotContentName = ptr.To("podsnapshotcontent-snap-uid")
	content := &snapshotv1alpha1.PodSnapshotContent{
		ObjectMeta: metav1.ObjectMeta{Name: "podsnapshotcontent-snap-uid"},
		Spec: snapshotv1alpha1.PodSnapshotContentSpec{
			PodSnapshotRef: &snapshotv1alpha1.PodSnapshotReference{Namespace: "inference", Name: snap.Name, UID: "snap-uid"},
			Source:         &snapshotv1alpha1.PodSnapshotContentSource{PodRef: snapshotv1alpha1.PodReference{Name: "worker-0", UID: "pod-uid-9"}, NodeName: "node-a"},
		},
		Status: snapshotv1alpha1.PodSnapshotContentStatus{
			Conditions: []metav1.Condition{{Type: snapshotv1alpha1.PodSnapshotConditionReady, Status: metav1.ConditionTrue, Reason: "Agent", Message: "done"}},
		},
	}
	r := makeSnapshotReconciler(s, snap, content) // no source pod

	reconcileSnapshot(t, r, snap.Name)

	updated := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(context.Background(), types.NamespacedName{Namespace: "inference", Name: snap.Name}, updated))
	assert.True(t, meta.IsStatusConditionTrue(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionReady))
	assert.False(t, meta.IsStatusConditionTrue(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed))
}

func TestSnapshotReconciler_ReadySnapRevertsToPendingWhenContentPending(t *testing.T) {
	s := snapshotReconcilerScheme()
	snap := makeSnapshotForReconcile()
	// Ready is not terminal and may change: a bound Ready snapshot whose content has reverted to no
	// conditions (Pending) re-mirrors back to Ready=False, Failed absent.
	meta.SetStatusCondition(&snap.Status.Conditions, metav1.Condition{
		Type: snapshotv1alpha1.PodSnapshotConditionReady, Status: metav1.ConditionTrue, Reason: "Captured", Message: "done"})
	snap.Status.BoundPodSnapshotContentName = ptr.To("podsnapshotcontent-snap-uid")
	content := &snapshotv1alpha1.PodSnapshotContent{
		ObjectMeta: metav1.ObjectMeta{Name: "podsnapshotcontent-snap-uid"},
		Spec: snapshotv1alpha1.PodSnapshotContentSpec{
			PodSnapshotRef: &snapshotv1alpha1.PodSnapshotReference{Namespace: "inference", Name: snap.Name, UID: "snap-uid"},
			Source:         &snapshotv1alpha1.PodSnapshotContentSource{PodRef: snapshotv1alpha1.PodReference{Name: "worker-0", UID: "pod-uid-9"}, NodeName: "node-a"},
		},
	}
	r := makeSnapshotReconciler(s, snap, content, scheduledPod())

	reconcileSnapshot(t, r, snap.Name)

	updated := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(context.Background(), types.NamespacedName{Namespace: "inference", Name: snap.Name}, updated))
	assert.False(t, meta.IsStatusConditionTrue(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionReady))
	assert.False(t, meta.IsStatusConditionTrue(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed))
}

func TestSnapshotReconciler_AlreadyFailedShortCircuits(t *testing.T) {
	s := snapshotReconcilerScheme()
	snap := makeSnapshotForReconcile()
	meta.SetStatusCondition(&snap.Status.Conditions, metav1.Condition{
		Type: snapshotv1alpha1.PodSnapshotConditionFailed, Status: metav1.ConditionTrue, Reason: "SourcePodNotFound", Message: "gone"})
	// Failed is terminal & sticky: even with a (now) live pod present, it never becomes Ready.
	r := makeSnapshotReconciler(s, snap, scheduledPod())

	reconcileSnapshot(t, r, snap.Name)

	updated := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(context.Background(), types.NamespacedName{Namespace: "inference", Name: snap.Name}, updated))
	assert.True(t, meta.IsStatusConditionTrue(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed))
	assert.False(t, meta.IsStatusConditionTrue(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionReady))
}

func TestSnapshotReconciler_BoundContentMissingRequeuesError(t *testing.T) {
	s := snapshotReconcilerScheme()
	snap := makeSnapshotForReconcile()
	// Content already created (recorded in status) but absent from the client — most likely a stale
	// cache read right after creation. The reconcile returns an error (requeue with backoff); it
	// does NOT fail the snapshot, which stays Pending.
	snap.Status.BoundPodSnapshotContentName = ptr.To("podsnapshotcontent-snap-uid")
	r := makeSnapshotReconciler(s, snap) // no content, no pod

	_, err := r.Reconcile(context.Background(),
		ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "inference", Name: snap.Name}})
	require.Error(t, err)

	updated := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(context.Background(), types.NamespacedName{Namespace: "inference", Name: snap.Name}, updated))
	assert.False(t, meta.IsStatusConditionTrue(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed))
	assert.False(t, meta.IsStatusConditionTrue(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionReady))
}

func TestSnapshotReconciler_BoundContentPendingNoRequeue(t *testing.T) {
	s := snapshotReconcilerScheme()
	snap, content := pendingBoundSnapshotContent()
	// Bound content exists but the agent hasn't written a result yet (no conditions): the dominant
	// live steady-state. A live cached source keeps the capture Pending without an API-server read.
	r := makeSnapshotReconciler(s, snap, content, scheduledPod())
	apiReads := 0
	r.NonCacheReadClient = fake.NewClientBuilder().WithScheme(s).WithInterceptorFuncs(interceptor.Funcs{
		Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
			apiReads++
			return errors.New("unexpected API-reader call")
		},
	}).Build()

	res := reconcileSnapshot(t, r, snap.Name)
	assert.Zero(t, res.RequeueAfter)
	assert.Zero(t, apiReads)

	updated := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(context.Background(), types.NamespacedName{Namespace: "inference", Name: snap.Name}, updated))
	assert.False(t, meta.IsStatusConditionTrue(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionReady))
	assert.Nil(t, meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed))
}

func TestSnapshotReconciler_SourceCompletesWithoutCaptureResult(t *testing.T) {
	s := snapshotReconcilerScheme()
	snap, content := pendingBoundSnapshotContent()
	pod := scheduledPod()
	pod.Status.Phase = corev1.PodSucceeded
	r := makeSnapshotReconciler(s, snap, content, pod)

	res := reconcileSnapshot(t, r, snap.Name)
	assert.Zero(t, res.RequeueAfter)

	updated := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(context.Background(), client.ObjectKeyFromObject(snap), updated))
	failed := meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed)
	require.NotNil(t, failed)
	assert.Equal(t, metav1.ConditionTrue, failed.Status)
	assert.Equal(t, snapshotv1alpha1.ReasonSourceCompletedWithoutCapture, failed.Reason)
	assert.Contains(t, failed.Message, "completed before")
	assert.False(t, meta.IsStatusConditionTrue(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionReady))
}

func TestSnapshotReconciler_FailedSourcePodWaitsForCaptureResultWithinGrace(t *testing.T) {
	s := snapshotReconcilerScheme()
	snap, content := pendingBoundSnapshotContent()
	pod := scheduledPod()
	pod.Status.Phase = corev1.PodFailed
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: "main",
		State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			ExitCode: 137, FinishedAt: metav1.Now(),
		}},
	}}
	r := makeSnapshotReconciler(s, snap, content, pod)

	// The checkpoint terminates the source process before the agent writes
	// content Ready, so a freshly failed pod with a pending capture must wait
	// out the grace window instead of racing the agent's Ready write.
	res := reconcileSnapshot(t, r, snap.Name)
	assert.Greater(t, res.RequeueAfter, time.Duration(0))
	assert.LessOrEqual(t, res.RequeueAfter, sourcePodTerminalGrace)

	updated := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(context.Background(), client.ObjectKeyFromObject(snap), updated))
	assert.Nil(t, meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed))

	// The agent then publishes the committed artifact: the capture becomes
	// Ready even though the source pod stays Failed.
	storedContent := &snapshotv1alpha1.PodSnapshotContent{}
	require.NoError(t, r.Get(context.Background(), client.ObjectKeyFromObject(content), storedContent))
	meta.SetStatusCondition(&storedContent.Status.Conditions, metav1.Condition{
		Type: snapshotv1alpha1.PodSnapshotConditionReady, Status: metav1.ConditionTrue, Reason: "Captured", Message: "done"})
	require.NoError(t, r.Status().Update(context.Background(), storedContent))

	reconcileSnapshot(t, r, snap.Name)
	require.NoError(t, r.Get(context.Background(), client.ObjectKeyFromObject(snap), updated))
	assert.True(t, meta.IsStatusConditionTrue(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionReady))
	assert.False(t, meta.IsStatusConditionTrue(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed))
}

func TestSnapshotReconciler_FailedSourcePodFailsCaptureAfterGraceExpires(t *testing.T) {
	s := snapshotReconcilerScheme()
	snap, content := pendingBoundSnapshotContent()
	pod := scheduledPod()
	pod.Status.Phase = corev1.PodFailed
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: "main",
		State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			ExitCode: 137, FinishedAt: metav1.NewTime(time.Now().Add(-sourcePodTerminalGrace - time.Minute)),
		}},
	}}
	r := makeSnapshotReconciler(s, snap, content, pod)

	res := reconcileSnapshot(t, r, snap.Name)
	assert.Zero(t, res.RequeueAfter)

	updated := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(context.Background(), client.ObjectKeyFromObject(snap), updated))
	failed := meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed)
	require.NotNil(t, failed, "an agent that never publishes a result must not hold the capture pending forever")
	assert.Equal(t, podSnapshotReasonSourcePodGone, failed.Reason)
}

func TestSnapshotReconciler_FailedSourcePodWithoutTerminalTimeFailsImmediately(t *testing.T) {
	s := snapshotReconcilerScheme()
	snap, content := pendingBoundSnapshotContent()
	pod := scheduledPod()
	pod.Status.Phase = corev1.PodFailed // no container statuses, no deletion stamp

	r := makeSnapshotReconciler(s, snap, content, pod)
	res := reconcileSnapshot(t, r, snap.Name)
	assert.Zero(t, res.RequeueAfter, "an unknown terminal time must not requeue on a clock that can never expire")

	updated := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(context.Background(), client.ObjectKeyFromObject(snap), updated))
	failed := meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed)
	require.NotNil(t, failed)
	assert.Equal(t, podSnapshotReasonSourcePodGone, failed.Reason)
}

func TestSnapshotReconciler_PendingContentWithMissingSourceFails(t *testing.T) {
	s := snapshotReconcilerScheme()
	snap, content := pendingBoundSnapshotContent()
	r := makeSnapshotReconciler(s, snap, content)

	reconcileSnapshot(t, r, snap.Name)

	updated := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(context.Background(), client.ObjectKeyFromObject(snap), updated))
	failed := meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed)
	require.NotNil(t, failed)
	assert.Equal(t, "SourcePodNotFound", failed.Reason)
}

func TestSnapshotReconciler_CachedSourceMissingAuthoritativeSourceLiveRemainsPending(t *testing.T) {
	s := snapshotReconcilerScheme()
	snap, content := pendingBoundSnapshotContent()
	r := makeSnapshotReconciler(s, snap, content) // source pod is absent from the cache
	r.NonCacheReadClient = fake.NewClientBuilder().WithScheme(s).WithObjects(content, scheduledPod()).Build()

	reconcileSnapshot(t, r, snap.Name)

	updated := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(context.Background(), client.ObjectKeyFromObject(snap), updated))
	assert.Nil(t, meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed))
	assert.False(t, meta.IsStatusConditionTrue(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionReady))
}

func TestSnapshotReconciler_AuthoritativeReadyWinsSourceTerminalRace(t *testing.T) {
	s := snapshotReconcilerScheme()
	snap, pendingContent := pendingBoundSnapshotContent()
	readyContent := pendingContent.DeepCopy()
	meta.SetStatusCondition(&readyContent.Status.Conditions, metav1.Condition{
		Type: snapshotv1alpha1.PodSnapshotConditionReady, Status: metav1.ConditionTrue,
		Reason: "Captured", Message: "checkpoint is durable",
	})
	pod := scheduledPod()
	pod.Status.Phase = corev1.PodSucceeded
	r := makeSnapshotReconciler(s, snap, pendingContent, pod)
	r.NonCacheReadClient = fake.NewClientBuilder().WithScheme(s).WithObjects(readyContent, pod).Build()

	reconcileSnapshot(t, r, snap.Name)

	updated := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(context.Background(), client.ObjectKeyFromObject(snap), updated))
	ready := meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionReady)
	require.NotNil(t, ready)
	assert.Equal(t, metav1.ConditionTrue, ready.Status)
	assert.Equal(t, "Captured", ready.Reason)
	assert.False(t, meta.IsStatusConditionTrue(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed))
}

func TestSnapshotReconciler_TerminalPodReadBeforeContentReadKeepsRacedCapture(t *testing.T) {
	s := snapshotReconcilerScheme()
	snap, pendingContent := pendingBoundSnapshotContent()
	pod := scheduledPod()
	pod.Status.Phase = corev1.PodSucceeded
	r := makeSnapshotReconciler(s, snap, pendingContent, pod)

	// The agent commits content Ready between the two authoritative reads. Ready is
	// persisted before the source process is released, so a pod observed terminal
	// guarantees the Ready write is already visible — but only when the pod is read
	// first. This interceptor makes Ready visible only after the pod read; reading
	// the content first would see a pending capture and fail it as abandoned.
	podObserved := false
	authoritative := fake.NewClientBuilder().WithScheme(s).WithObjects(pendingContent, pod).Build()
	r.NonCacheReadClient = fake.NewClientBuilder().WithScheme(s).WithInterceptorFuncs(interceptor.Funcs{
		Get: func(ctx context.Context, _ client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if err := authoritative.Get(ctx, key, obj, opts...); err != nil {
				return err
			}
			switch typed := obj.(type) {
			case *corev1.Pod:
				podObserved = true
			case *snapshotv1alpha1.PodSnapshotContent:
				if podObserved {
					meta.SetStatusCondition(&typed.Status.Conditions, metav1.Condition{
						Type: snapshotv1alpha1.PodSnapshotConditionReady, Status: metav1.ConditionTrue,
						Reason: "Captured", Message: "checkpoint is durable",
					})
				}
			}
			return nil
		},
	}).Build()

	reconcileSnapshot(t, r, snap.Name)

	updated := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(context.Background(), client.ObjectKeyFromObject(snap), updated))
	assert.True(t, meta.IsStatusConditionTrue(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionReady),
		"a capture committed between the authoritative reads must be propagated, not failed as abandoned")
	assert.False(t, meta.IsStatusConditionTrue(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed))
}

func TestSourcePodToPodSnapshotsUsesNamespaceAndSourceIndex(t *testing.T) {
	s := snapshotReconcilerScheme()
	matching := makeSnapshotForReconcile()
	otherSource := makeSnapshotForReconcile()
	otherSource.Name = "other-source"
	otherSource.UID = "other-source-uid"
	otherSource.Spec.Source.PodRef.Name = "worker-1"
	otherNamespace := makeSnapshotForReconcile()
	otherNamespace.Namespace = "other"
	otherNamespace.UID = "other-namespace-uid"
	r := makeSnapshotReconciler(s, matching, otherSource, otherNamespace)

	requests := r.sourcePodToPodSnapshots(context.Background(), scheduledPod())
	require.Len(t, requests, 1)
	assert.Equal(t, client.ObjectKeyFromObject(matching), requests[0].NamespacedName)
	assert.Empty(t, r.sourcePodToPodSnapshots(context.Background(), &snapshotv1alpha1.PodSnapshot{}))
}

func TestSnapshotReconciler_ContentConflictFails(t *testing.T) {
	s := snapshotReconcilerScheme()
	snap := makeSnapshotForReconcile()
	// An existing content at this snapshot's name but bound to a different PodSnapshot UID must not
	// be adopted (CSI claimRef model).
	content := &snapshotv1alpha1.PodSnapshotContent{
		ObjectMeta: metav1.ObjectMeta{Name: "podsnapshotcontent-snap-uid"},
		Spec: snapshotv1alpha1.PodSnapshotContentSpec{
			PodSnapshotRef: &snapshotv1alpha1.PodSnapshotReference{Namespace: "inference", Name: snap.Name, UID: "other-snap-uid"},
			Source:         &snapshotv1alpha1.PodSnapshotContentSource{PodRef: snapshotv1alpha1.PodReference{Name: "worker-0", UID: "pod-uid-9"}, NodeName: "node-a"},
		},
	}
	r := makeSnapshotReconciler(s, snap, content, scheduledPod())

	reconcileSnapshot(t, r, snap.Name)

	updated := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(context.Background(), types.NamespacedName{Namespace: "inference", Name: snap.Name}, updated))
	failed := meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed)
	require.NotNil(t, failed)
	assert.Equal(t, "ContentConflict", failed.Reason)
}

func TestSnapshotReconciler_AdoptsExistingContentAndMirrors(t *testing.T) {
	s := snapshotReconcilerScheme()
	snap := makeSnapshotForReconcile()
	// Crash-recovery adopt: the content was created on a prior reconcile but the binding was never
	// recorded (BoundPodSnapshotContentName unset). The first pass adopts (Create→AlreadyExists→Get→
	// backlink OK) and records the binding; the second pass (bound path) mirrors the agent's status.
	content := &snapshotv1alpha1.PodSnapshotContent{
		ObjectMeta: metav1.ObjectMeta{Name: "podsnapshotcontent-snap-uid"},
		Spec: snapshotv1alpha1.PodSnapshotContentSpec{
			PodSnapshotRef: &snapshotv1alpha1.PodSnapshotReference{Namespace: "inference", Name: snap.Name, UID: "snap-uid"},
			Source:         &snapshotv1alpha1.PodSnapshotContentSource{PodRef: snapshotv1alpha1.PodReference{Name: "worker-0", UID: "pod-uid-9"}, NodeName: "node-a"},
		},
		Status: snapshotv1alpha1.PodSnapshotContentStatus{
			Conditions: []metav1.Condition{{Type: snapshotv1alpha1.PodSnapshotConditionReady, Status: metav1.ConditionTrue, Reason: "Agent", Message: "done"}},
		},
	}
	r := makeSnapshotReconciler(s, snap, content, scheduledPod())

	// First pass: adopt and bind, no mirroring yet (no ContentConflict).
	reconcileSnapshot(t, r, snap.Name)
	bound := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(context.Background(), types.NamespacedName{Namespace: "inference", Name: snap.Name}, bound))
	require.NotNil(t, bound.Status.BoundPodSnapshotContentName)
	assert.Equal(t, "podsnapshotcontent-snap-uid", *bound.Status.BoundPodSnapshotContentName)
	assert.Nil(t, meta.FindStatusCondition(bound.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed))

	// Second pass (bound path): mirror the content's Ready status.
	reconcileSnapshot(t, r, snap.Name)
	updated := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(context.Background(), types.NamespacedName{Namespace: "inference", Name: snap.Name}, updated))
	assert.True(t, meta.IsStatusConditionTrue(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionReady))
	// markReady keeps the pair coherent (Failed=False), so Failed is present-but-False, never True.
	assert.False(t, meta.IsStatusConditionTrue(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed))
}

func TestSnapshotReconciler_AdoptsExistingContentOfAnEndedSourcePod(t *testing.T) {
	// The content was created before the source pod ended, but the binding was never recorded. The
	// first pass adopts it whatever the pod's state; the second mirrors the agent's Ready.
	s := snapshotReconcilerScheme()
	for name, mutate := range map[string]func(pod *corev1.Pod){
		"succeeded": func(pod *corev1.Pod) { pod.Status.Phase = corev1.PodSucceeded },
		"failed":    func(pod *corev1.Pod) { pod.Status.Phase = corev1.PodFailed },
		"being deleted": func(pod *corev1.Pod) {
			pod.DeletionTimestamp = ptr.To(metav1.Now())
			pod.Finalizers = []string{"test/hold"}
		},
	} {
		t.Run(name, func(t *testing.T) {
			snap, content := pendingBoundSnapshotContent()
			snap.Status.BoundPodSnapshotContentName = nil
			content.Status.Conditions = []metav1.Condition{{Type: snapshotv1alpha1.PodSnapshotConditionReady,
				Status: metav1.ConditionTrue, Reason: "Agent", Message: "done"}}
			pod := scheduledPod()
			mutate(pod)
			r := makeSnapshotReconciler(s, snap, content, pod)

			reconcileSnapshot(t, r, snap.Name)
			bound := &snapshotv1alpha1.PodSnapshot{}
			require.NoError(t, r.Get(context.Background(), client.ObjectKeyFromObject(snap), bound))
			require.NotNil(t, bound.Status.BoundPodSnapshotContentName)
			assert.Equal(t, content.Name, *bound.Status.BoundPodSnapshotContentName)
			assert.Nil(t, meta.FindStatusCondition(bound.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed))

			reconcileSnapshot(t, r, snap.Name)
			updated := &snapshotv1alpha1.PodSnapshot{}
			require.NoError(t, r.Get(context.Background(), client.ObjectKeyFromObject(snap), updated))
			assert.True(t, meta.IsStatusConditionTrue(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionReady))
		})
	}
}

func TestSnapshotReconciler_MirrorsReadyAndFailed(t *testing.T) {
	for _, tc := range []struct {
		name      string
		condType  string
		wantReady metav1.ConditionStatus
	}{
		{name: "ready", condType: snapshotv1alpha1.PodSnapshotConditionReady},
		{name: "failed", condType: snapshotv1alpha1.PodSnapshotConditionFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := snapshotReconcilerScheme()
			snap := makeSnapshotForReconcile()
			// Bound path: the binding is already recorded, so mirroring happens from the content
			// with NO source pod resolved.
			snap.Status.BoundPodSnapshotContentName = ptr.To("podsnapshotcontent-snap-uid")
			content := &snapshotv1alpha1.PodSnapshotContent{
				ObjectMeta: metav1.ObjectMeta{Name: "podsnapshotcontent-snap-uid"},
				Spec: snapshotv1alpha1.PodSnapshotContentSpec{
					PodSnapshotRef: &snapshotv1alpha1.PodSnapshotReference{Namespace: "inference", Name: snap.Name, UID: "snap-uid"},
					Source: &snapshotv1alpha1.PodSnapshotContentSource{
						PodRef: snapshotv1alpha1.PodReference{Name: "worker-0", UID: "pod-uid-9"}, NodeName: "node-a",
					},
				},
				Status: snapshotv1alpha1.PodSnapshotContentStatus{
					Conditions: []metav1.Condition{{Type: tc.condType, Status: metav1.ConditionTrue, Reason: "Agent", Message: "done"}},
				},
			}
			r := makeSnapshotReconciler(s, snap, content) // no source pod needed on the bound path

			reconcileSnapshot(t, r, snap.Name)

			updated := &snapshotv1alpha1.PodSnapshot{}
			require.NoError(t, r.Get(context.Background(), types.NamespacedName{Namespace: "inference", Name: snap.Name}, updated))
			cond := meta.FindStatusCondition(updated.Status.Conditions, tc.condType)
			require.NotNil(t, cond)
			assert.Equal(t, metav1.ConditionTrue, cond.Status)
			// Mutual exclusion is written, not merely absent: markReady/markFailed set the opposite
			// condition to present-and-False (a dropped paired setCondition would leave it absent).
			opposite := snapshotv1alpha1.PodSnapshotConditionFailed
			if tc.condType == snapshotv1alpha1.PodSnapshotConditionFailed {
				opposite = snapshotv1alpha1.PodSnapshotConditionReady
			}
			oppCond := meta.FindStatusCondition(updated.Status.Conditions, opposite)
			require.NotNil(t, oppCond)
			assert.Equal(t, metav1.ConditionFalse, oppCond.Status)
		})
	}
}

func TestSnapshotReconciler_ProceedsWithoutCaptureAnnotations(t *testing.T) {
	s := snapshotReconcilerScheme()
	snap := makeSnapshotForReconcile()
	// Capture identity and target selection come entirely from the snapshot API.
	r := makeSnapshotReconciler(s, snap, scheduledPod())

	reconcileSnapshot(t, r, snap.Name)

	content := &snapshotv1alpha1.PodSnapshotContent{}
	require.NoError(t, r.Get(context.Background(), types.NamespacedName{Name: "podsnapshotcontent-snap-uid"}, content))

	updated := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(context.Background(), types.NamespacedName{Namespace: "inference", Name: snap.Name}, updated))
	require.NotNil(t, updated.Status.BoundPodSnapshotContentName)
	assert.Equal(t, "podsnapshotcontent-snap-uid", *updated.Status.BoundPodSnapshotContentName)
	assert.Nil(t, meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed))
}

func TestSnapshotReconciler_DeleteWithNilBoundDropsFinalizer(t *testing.T) {
	s := snapshotReconcilerScheme()
	now := metav1.Now()
	snap := makeSnapshotForReconcile()
	snap.DeletionTimestamp = &now
	// status.BoundPodSnapshotContentName is unset → nothing was bound → finalizer is dropped.
	r := makeSnapshotReconciler(s, snap)

	reconcileSnapshot(t, r, snap.Name)

	gone := &snapshotv1alpha1.PodSnapshot{}
	err := r.Get(context.Background(), types.NamespacedName{Namespace: "inference", Name: snap.Name}, gone)
	if err == nil {
		assert.False(t, controllerutil.ContainsFinalizer(gone, podSnapshotFinalizer))
	} else {
		assert.True(t, apierrors.IsNotFound(err))
	}
}

func TestSnapshotReconciler_CascadeDelete(t *testing.T) {
	s := snapshotReconcilerScheme()
	now := metav1.Now()
	snap := makeSnapshotForReconcile()
	snap.DeletionTimestamp = &now
	snap.Status.BoundPodSnapshotContentName = ptr.To("podsnapshotcontent-snap-uid")
	content := &snapshotv1alpha1.PodSnapshotContent{
		ObjectMeta: metav1.ObjectMeta{Name: "podsnapshotcontent-snap-uid"},
		Spec: snapshotv1alpha1.PodSnapshotContentSpec{
			PodSnapshotRef: &snapshotv1alpha1.PodSnapshotReference{Namespace: "inference", Name: snap.Name},
			Source:         &snapshotv1alpha1.PodSnapshotContentSource{PodRef: snapshotv1alpha1.PodReference{Name: "worker-0"}, NodeName: "node-a"},
		},
	}
	r := makeSnapshotReconciler(s, snap, content)

	// The content carries no finalizer, so it is deleted immediately; one pass deletes
	// the content and, once confirmed gone, drops the PodSnapshot finalizer.
	reconcileSnapshot(t, r, snap.Name)
	err := r.Get(context.Background(), types.NamespacedName{Name: "podsnapshotcontent-snap-uid"}, &snapshotv1alpha1.PodSnapshotContent{})
	assert.True(t, apierrors.IsNotFound(err))

	gone := &snapshotv1alpha1.PodSnapshot{}
	err = r.Get(context.Background(), types.NamespacedName{Namespace: "inference", Name: snap.Name}, gone)
	if err == nil {
		assert.False(t, controllerutil.ContainsFinalizer(gone, podSnapshotFinalizer))
	} else {
		assert.True(t, apierrors.IsNotFound(err))
	}
}

func TestSnapshotContentToSnapshot_UnwrapsTombstone(t *testing.T) {
	content := &snapshotv1alpha1.PodSnapshotContent{
		ObjectMeta: metav1.ObjectMeta{Name: "podsnapshotcontent-abc123"},
		Spec: snapshotv1alpha1.PodSnapshotContentSpec{
			PodSnapshotRef: &snapshotv1alpha1.PodSnapshotReference{Namespace: "inference", Name: "podsnapshot-abc123"},
		},
	}

	direct := podSnapshotContentToPodSnapshot(context.Background(), content)
	require.Len(t, direct, 1)
	assert.Equal(t, "podsnapshot-abc123", direct[0].Name)

	tombstone := cache.DeletedFinalStateUnknown{Key: "podsnapshotcontent-abc123", Obj: content}
	unwrapped, err := podSnapshotContentFromObj(tombstone)
	require.NoError(t, err)
	assert.Equal(t, "podsnapshot-abc123", unwrapped.Spec.PodSnapshotRef.Name)
	assert.Equal(t, "inference", unwrapped.Spec.PodSnapshotRef.Namespace)

	// A non-PodSnapshotContent object is a malformed watch event, surfaced as an error.
	_, err = podSnapshotContentFromObj(&corev1.Pod{})
	require.Error(t, err)
	assert.Empty(t, podSnapshotContentToPodSnapshot(context.Background(), &corev1.Pod{}))

	// A content with an empty backref name (malformed/partial) maps to no requests.
	emptyRef := &snapshotv1alpha1.PodSnapshotContent{ObjectMeta: metav1.ObjectMeta{Name: "orphan"}}
	assert.Empty(t, podSnapshotContentToPodSnapshot(context.Background(), emptyRef))
}

func TestSnapshotReconciler_EnsureFinalizerAddsThenProceeds(t *testing.T) {
	s := snapshotReconcilerScheme()
	// A fresh snapshot with no finalizer: the first reconcile only adds the finalizer and short-circuits
	// (the watch re-enqueues), so no content is created yet; the second reconcile does the real work.
	snap := &snapshotv1alpha1.PodSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "podsnapshot-abc123", Namespace: "inference", UID: types.UID("snap-uid")},
		Spec: snapshotv1alpha1.PodSnapshotSpec{
			Source: snapshotv1alpha1.PodSnapshotSource{PodRef: &snapshotv1alpha1.PodReference{Name: "worker-0"}},
		},
	}
	r := makeSnapshotReconciler(s, snap, scheduledPod())

	res := reconcileSnapshot(t, r, snap.Name)
	assert.Zero(t, res.RequeueAfter)

	withFinalizer := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(context.Background(), types.NamespacedName{Namespace: "inference", Name: snap.Name}, withFinalizer))
	assert.True(t, controllerutil.ContainsFinalizer(withFinalizer, podSnapshotFinalizer))
	assert.Nil(t, meta.FindStatusCondition(withFinalizer.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed))
	var contents snapshotv1alpha1.PodSnapshotContentList
	require.NoError(t, r.List(context.Background(), &contents))
	assert.Empty(t, contents.Items)

	// Second pass: finalizer present, so reconcile proceeds to create the content and bind.
	reconcileSnapshot(t, r, snap.Name)
	require.NoError(t, r.Get(context.Background(), types.NamespacedName{Name: "podsnapshotcontent-snap-uid"}, &snapshotv1alpha1.PodSnapshotContent{}))
	bound := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(context.Background(), types.NamespacedName{Namespace: "inference", Name: snap.Name}, bound))
	require.NotNil(t, bound.Status.BoundPodSnapshotContentName)
	assert.Equal(t, "podsnapshotcontent-snap-uid", *bound.Status.BoundPodSnapshotContentName)
}

// The PodSnapshot spec is immutable, and a typed Update drops an explicit empty snapshotStoreName
// from the body, so the API server would refuse the write. The finalizer is written with a patch
// that never carries the spec.
func TestSnapshotReconciler_FinalizerIsWrittenWithoutTheSpec(t *testing.T) {
	s := snapshotReconcilerScheme()
	now := metav1.Now()
	var bodies []string
	funcs := interceptor.Funcs{
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if _, ok := obj.(*snapshotv1alpha1.PodSnapshot); ok {
				return errors.New("a PodSnapshot must be patched, not updated")
			}
			return c.Update(ctx, obj, opts...)
		},
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if _, ok := obj.(*snapshotv1alpha1.PodSnapshot); ok {
				body, err := patch.Data(obj)
				require.NoError(t, err)
				bodies = append(bodies, string(body))
			}
			return c.Patch(ctx, obj, patch, opts...)
		},
	}

	add := &snapshotv1alpha1.PodSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "podsnapshot-abc123", Namespace: "inference", UID: types.UID("snap-uid")},
		Spec: snapshotv1alpha1.PodSnapshotSpec{
			Source: snapshotv1alpha1.PodSnapshotSource{PodRef: &snapshotv1alpha1.PodReference{Name: "worker-0"}},
		},
	}
	r := makeSnapshotReconcilerWithInterceptor(s, funcs, add, scheduledPod())
	reconcileSnapshot(t, r, add.Name)

	drop := makeSnapshotForReconcile()
	drop.DeletionTimestamp = &now
	r = makeSnapshotReconcilerWithInterceptor(s, funcs, drop)
	reconcileSnapshot(t, r, drop.Name)

	require.Len(t, bodies, 2)
	for _, body := range bodies {
		assert.Contains(t, body, "finalizers")
		assert.NotContains(t, body, "spec")
	}
}

func TestSnapshotReconciler_DeleteWithNoFinalizerIsNoop(t *testing.T) {
	s := snapshotReconcilerScheme()
	now := metav1.Now()
	// handleDelete must return immediately when the finalizer is already gone and never touch any
	// content. The fake client refuses to persist a deleting object without a finalizer, so the snap is
	// passed in-memory straight to handleDelete; the client holds only the content.
	content := &snapshotv1alpha1.PodSnapshotContent{
		ObjectMeta: metav1.ObjectMeta{Name: "podsnapshotcontent-snap-uid"},
		Spec: snapshotv1alpha1.PodSnapshotContentSpec{
			PodSnapshotRef: &snapshotv1alpha1.PodSnapshotReference{Namespace: "inference", Name: "podsnapshot-abc123", UID: "snap-uid"},
		},
	}
	r := makeSnapshotReconciler(s, content)
	snap := &snapshotv1alpha1.PodSnapshot{
		ObjectMeta: metav1.ObjectMeta{Name: "podsnapshot-abc123", Namespace: "inference", UID: types.UID("snap-uid"), DeletionTimestamp: &now},
	}

	res, err := r.handleDelete(context.Background(), snap)
	require.NoError(t, err)
	assert.Zero(t, res.RequeueAfter)

	assert.NoError(t, r.Get(context.Background(), types.NamespacedName{Name: "podsnapshotcontent-snap-uid"}, &snapshotv1alpha1.PodSnapshotContent{}))
}

func TestSnapshotReconciler_BoundContentConflictFails(t *testing.T) {
	s := snapshotReconcilerScheme()
	snap := makeSnapshotForReconcile()
	snap.Status.BoundPodSnapshotContentName = ptr.To("podsnapshotcontent-snap-uid")
	// The bound content's namespace/name match this snapshot but its UID does not — the UID arm of
	// verifyContentBacklink must fail it on the bound path (not the namespace arm).
	content := &snapshotv1alpha1.PodSnapshotContent{
		ObjectMeta: metav1.ObjectMeta{Name: "podsnapshotcontent-snap-uid"},
		Spec: snapshotv1alpha1.PodSnapshotContentSpec{
			PodSnapshotRef: &snapshotv1alpha1.PodSnapshotReference{Namespace: "inference", Name: "podsnapshot-abc123", UID: "other-snap-uid"},
		},
	}
	r := makeSnapshotReconciler(s, snap, content) // no source pod: the bound path must not need it

	reconcileSnapshot(t, r, snap.Name)

	updated := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(context.Background(), types.NamespacedName{Namespace: "inference", Name: snap.Name}, updated))
	failed := meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed)
	require.NotNil(t, failed)
	assert.Equal(t, "ContentConflict", failed.Reason)
}

// boundContentFor returns content that records snap as the PodSnapshot that
// asked for the checkpoint, with an empty status.boundPodSnapshots.
func boundContentFor(snap *snapshotv1alpha1.PodSnapshot) *snapshotv1alpha1.PodSnapshotContent {
	return &snapshotv1alpha1.PodSnapshotContent{
		ObjectMeta: metav1.ObjectMeta{Name: "podsnapshotcontent-snap-uid"},
		Spec: snapshotv1alpha1.PodSnapshotContentSpec{
			PodSnapshotRef: &snapshotv1alpha1.PodSnapshotReference{Namespace: snap.Namespace, Name: snap.Name, UID: snap.UID},
			Source:         &snapshotv1alpha1.PodSnapshotContentSource{PodRef: snapshotv1alpha1.PodReference{Name: "worker-0"}},
		},
	}
}

// Content from before status.boundPodSnapshots existed has an empty list. The
// bound path fills it from spec.snapshotRef.
func TestSnapshotReconciler_FillsTheListOfContentFromBeforeTheList(t *testing.T) {
	s := snapshotReconcilerScheme()
	snap := makeSnapshotForReconcile()
	snap.Status.BoundPodSnapshotContentName = ptr.To("podsnapshotcontent-snap-uid")
	r := makeSnapshotReconciler(s, snap, boundContentFor(snap), scheduledPod())

	reconcileSnapshot(t, r, snap.Name)

	content := &snapshotv1alpha1.PodSnapshotContent{}
	require.NoError(t, r.Get(context.Background(), types.NamespacedName{Name: "podsnapshotcontent-snap-uid"}, content))
	assert.Equal(t, []snapshotv1alpha1.BoundPodSnapshot{{Namespace: snap.Namespace, Name: snap.Name, UID: snap.UID}},
		content.Status.BoundPodSnapshots)

	// A second pass writes nothing to the content.
	reconcileSnapshot(t, r, snap.Name)
	second := &snapshotv1alpha1.PodSnapshotContent{}
	require.NoError(t, r.Get(context.Background(), types.NamespacedName{Name: content.Name}, second))
	assert.Equal(t, content.ResourceVersion, second.ResourceVersion)
}

// The status of a PodSnapshot is not proof. A PodSnapshot whose status names
// the content of another PodSnapshot fails, and the content does not list it.
func TestSnapshotReconciler_ForgedBindingDoesNotEnterTheList(t *testing.T) {
	owner := makeSnapshotForReconcile()
	listed := boundContentFor(owner)
	listed.Status.BoundPodSnapshots = []snapshotv1alpha1.BoundPodSnapshot{
		{Namespace: owner.Namespace, Name: owner.Name, UID: owner.UID},
	}
	for _, tc := range []struct {
		name    string
		content *snapshotv1alpha1.PodSnapshotContent
	}{
		{name: "content with an empty list", content: boundContentFor(owner)},
		{name: "content that lists its owner", content: listed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := snapshotReconcilerScheme()
			forged := makeSnapshotForReconcile()
			forged.Name, forged.UID = "forged", "forged-uid"
			forged.Status.BoundPodSnapshotContentName = ptr.To(tc.content.Name)
			r := makeSnapshotReconciler(s, forged, tc.content.DeepCopy())

			reconcileSnapshot(t, r, forged.Name)

			updated := &snapshotv1alpha1.PodSnapshot{}
			require.NoError(t, r.Get(context.Background(), types.NamespacedName{Namespace: forged.Namespace, Name: forged.Name}, updated))
			failed := meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed)
			require.NotNil(t, failed)
			assert.Equal(t, "ContentConflict", failed.Reason)
			content := &snapshotv1alpha1.PodSnapshotContent{}
			require.NoError(t, r.Get(context.Background(), types.NamespacedName{Name: tc.content.Name}, content))
			assert.Equal(t, tc.content.Status.BoundPodSnapshots, content.Status.BoundPodSnapshots)
		})
	}
}

// The PodSnapshot that asked for the checkpoint is added to a list that
// already names another PodSnapshot. Its binding stays valid.
func TestSnapshotReconciler_AddsTheCheckpointOwnerToAListWithOtherEntries(t *testing.T) {
	s := snapshotReconcilerScheme()
	snap := makeSnapshotForReconcile()
	snap.Status.BoundPodSnapshotContentName = ptr.To("podsnapshotcontent-snap-uid")
	content := boundContentFor(snap)
	consumer := snapshotv1alpha1.BoundPodSnapshot{Namespace: "team-b", Name: "consumer", UID: "uid-2"}
	content.Status.BoundPodSnapshots = []snapshotv1alpha1.BoundPodSnapshot{consumer}
	r := makeSnapshotReconciler(s, snap, content, scheduledPod())

	reconcileSnapshot(t, r, snap.Name)

	updated := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(context.Background(), types.NamespacedName{Namespace: snap.Namespace, Name: snap.Name}, updated))
	assert.Nil(t, meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed))
	listed := &snapshotv1alpha1.PodSnapshotContent{}
	require.NoError(t, r.Get(context.Background(), types.NamespacedName{Name: content.Name}, listed))
	assert.Equal(t, []snapshotv1alpha1.BoundPodSnapshot{
		consumer, {Namespace: snap.Namespace, Name: snap.Name, UID: snap.UID},
	}, listed.Status.BoundPodSnapshots)
}

// A failed write of the list of older content does not stop the pass. The
// content still admits the PodSnapshot, and its status is mirrored.
func TestSnapshotReconciler_MirrorsStatusWhenTheListWriteFails(t *testing.T) {
	s := snapshotReconcilerScheme()
	snap := makeSnapshotForReconcile()
	snap.Status.BoundPodSnapshotContentName = ptr.To("podsnapshotcontent-snap-uid")
	content := boundContentFor(snap)
	content.Status.Conditions = []metav1.Condition{{
		Type: snapshotv1alpha1.PodSnapshotConditionReady, Status: metav1.ConditionTrue,
		Reason: "Published", Message: "done", LastTransitionTime: metav1.Now(),
	}}
	r := makeSnapshotReconcilerWithInterceptor(s, interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			if _, isContent := obj.(*snapshotv1alpha1.PodSnapshotContent); isContent {
				return apierrors.NewConflict(snapshotv1alpha1.GroupVersion.WithResource("podsnapshotcontents").GroupResource(), obj.GetName(), nil)
			}
			return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
		},
	}, snap, content)

	reconcileSnapshot(t, r, snap.Name)

	updated := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(context.Background(), types.NamespacedName{Namespace: snap.Namespace, Name: snap.Name}, updated))
	assert.True(t, meta.IsStatusConditionTrue(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionReady))
	// The failed write leaves the list empty, and the content still admits the
	// PodSnapshot through spec.snapshotRef.
	unlisted := &snapshotv1alpha1.PodSnapshotContent{}
	require.NoError(t, r.Get(context.Background(), types.NamespacedName{Name: content.Name}, unlisted))
	assert.Empty(t, unlisted.Status.BoundPodSnapshots)
}

// A conflict brings a watch event, and any other error does not. After such an
// error the reconcile asks for another pass, so the list is filled later.
func TestSnapshotReconciler_AsksForAnotherPassWhenTheListWriteFailsWithoutAConflict(t *testing.T) {
	s := snapshotReconcilerScheme()
	snap := makeSnapshotForReconcile()
	snap.Status.BoundPodSnapshotContentName = ptr.To("podsnapshotcontent-snap-uid")
	content := boundContentFor(snap)
	content.Status.Conditions = []metav1.Condition{{
		Type: snapshotv1alpha1.PodSnapshotConditionReady, Status: metav1.ConditionTrue,
		Reason: "Published", Message: "done", LastTransitionTime: metav1.Now(),
	}}
	r := makeSnapshotReconcilerWithInterceptor(s, interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			if _, isContent := obj.(*snapshotv1alpha1.PodSnapshotContent); isContent {
				return apierrors.NewServiceUnavailable("try again")
			}
			return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
		},
	}, snap, content)
	key := types.NamespacedName{Namespace: snap.Namespace, Name: snap.Name}

	result, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key})
	require.NoError(t, err)
	assert.Equal(t, contentListRetryRequeue, result.RequeueAfter)

	updated := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(context.Background(), key, updated))
	assert.True(t, meta.IsStatusConditionTrue(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionReady))
}

// A list with other entries does not admit the checkpoint owner until the
// owner is added. A failed write returns an error, so the reconcile runs
// again, and the PodSnapshot is not failed.
func TestSnapshotReconciler_RetriesWhenTheOwnerIsNotAddedToAListWithOtherEntries(t *testing.T) {
	s := snapshotReconcilerScheme()
	snap := makeSnapshotForReconcile()
	snap.Status.BoundPodSnapshotContentName = ptr.To("podsnapshotcontent-snap-uid")
	content := boundContentFor(snap)
	content.Status.BoundPodSnapshots = []snapshotv1alpha1.BoundPodSnapshot{
		{Namespace: "team-b", Name: "consumer", UID: "uid-2"},
	}
	r := makeSnapshotReconcilerWithInterceptor(s, interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			if _, isContent := obj.(*snapshotv1alpha1.PodSnapshotContent); isContent {
				return apierrors.NewConflict(snapshotv1alpha1.GroupVersion.WithResource("podsnapshotcontents").GroupResource(), obj.GetName(), nil)
			}
			return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
		},
	}, snap, content)
	key := types.NamespacedName{Namespace: snap.Namespace, Name: snap.Name}

	_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key})
	require.Error(t, err)

	updated := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(context.Background(), key, updated))
	assert.Nil(t, meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed))
}

// The content is written before the PodSnapshot. A failed write to the content
// leaves the PodSnapshot unbound, and the next reconcile completes both.
func TestSnapshotReconciler_AddsToTheContentListBeforeItBinds(t *testing.T) {
	s := snapshotReconcilerScheme()
	snap := makeSnapshotForReconcile()
	fail := true
	r := makeSnapshotReconcilerWithInterceptor(s, interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			if _, isContent := obj.(*snapshotv1alpha1.PodSnapshotContent); isContent && fail {
				return apierrors.NewConflict(snapshotv1alpha1.GroupVersion.WithResource("podsnapshotcontents").GroupResource(), obj.GetName(), nil)
			}
			return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
		},
	}, snap, scheduledPod())
	key := types.NamespacedName{Namespace: snap.Namespace, Name: snap.Name}

	_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: key})
	require.Error(t, err)
	unbound := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(context.Background(), key, unbound))
	assert.Nil(t, unbound.Status.BoundPodSnapshotContentName)

	fail = false
	reconcileSnapshot(t, r, snap.Name)
	bound := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(context.Background(), key, bound))
	require.NotNil(t, bound.Status.BoundPodSnapshotContentName)
	content := &snapshotv1alpha1.PodSnapshotContent{}
	require.NoError(t, r.Get(context.Background(), types.NamespacedName{Name: *bound.Status.BoundPodSnapshotContentName}, content))
	assert.Len(t, content.Status.BoundPodSnapshots, 1)
}

func TestSnapshotReconciler_BoundContentMissingBacklinkUIDFails(t *testing.T) {
	s := snapshotReconcilerScheme()
	snap := makeSnapshotForReconcile()
	snap.Status.BoundPodSnapshotContentName = ptr.To("podsnapshotcontent-snap-uid")
	content := &snapshotv1alpha1.PodSnapshotContent{
		ObjectMeta: metav1.ObjectMeta{Name: "podsnapshotcontent-snap-uid"},
		Spec: snapshotv1alpha1.PodSnapshotContentSpec{
			PodSnapshotRef: &snapshotv1alpha1.PodSnapshotReference{Namespace: snap.Namespace, Name: snap.Name},
		},
	}
	r := makeSnapshotReconciler(s, snap, content)

	reconcileSnapshot(t, r, snap.Name)

	updated := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(context.Background(), types.NamespacedName{Namespace: snap.Namespace, Name: snap.Name}, updated))
	failed := meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed)
	require.NotNil(t, failed)
	assert.Equal(t, "ContentConflict", failed.Reason)
	assert.Contains(t, failed.Message, "does not list PodSnapshot")
}

func TestSnapshotReconciler_PropagateStatusIsIdempotent(t *testing.T) {
	boundContent := func(reason string) *snapshotv1alpha1.PodSnapshotContent {
		return &snapshotv1alpha1.PodSnapshotContent{
			ObjectMeta: metav1.ObjectMeta{Name: "podsnapshotcontent-snap-uid"},
			Spec: snapshotv1alpha1.PodSnapshotContentSpec{
				PodSnapshotRef: &snapshotv1alpha1.PodSnapshotReference{Namespace: "inference", Name: "podsnapshot-abc123", UID: "snap-uid"},
			},
			Status: snapshotv1alpha1.PodSnapshotContentStatus{
				Conditions: []metav1.Condition{{Type: snapshotv1alpha1.PodSnapshotConditionReady, Status: metav1.ConditionTrue, Reason: reason, Message: "done"}},
			},
		}
	}

	t.Run("no-op when already mirrored", func(t *testing.T) {
		s := snapshotReconcilerScheme()
		snap := makeSnapshotForReconcile()
		snap.Status.BoundPodSnapshotContentName = ptr.To("podsnapshotcontent-snap-uid")
		// Snapshot already carries the exact conditions markReady would write, so propagateStatus must
		// detect no change and skip the status write entirely.
		meta.SetStatusCondition(&snap.Status.Conditions, metav1.Condition{Type: snapshotv1alpha1.PodSnapshotConditionReady, Status: metav1.ConditionTrue, Reason: "Agent", Message: "done"})
		meta.SetStatusCondition(&snap.Status.Conditions, metav1.Condition{Type: snapshotv1alpha1.PodSnapshotConditionFailed, Status: metav1.ConditionFalse, Reason: "Agent", Message: "done"})

		count := 0
		funcs := interceptor.Funcs{SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			if sub == "status" {
				count++
			}
			return c.SubResource(sub).Update(ctx, obj, opts...)
		}}
		r := makeSnapshotReconcilerWithInterceptor(s, funcs, snap, boundContent("Agent"))

		reconcileSnapshot(t, r, snap.Name)
		assert.Zero(t, count, "no status write expected when conditions are unchanged")
	})

	t.Run("writes when a condition changed", func(t *testing.T) {
		s := snapshotReconcilerScheme()
		snap := makeSnapshotForReconcile()
		snap.Status.BoundPodSnapshotContentName = ptr.To("podsnapshotcontent-snap-uid")
		meta.SetStatusCondition(&snap.Status.Conditions, metav1.Condition{Type: snapshotv1alpha1.PodSnapshotConditionReady, Status: metav1.ConditionTrue, Reason: "Old", Message: "done"})

		count := 0
		funcs := interceptor.Funcs{SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			if sub == "status" {
				count++
			}
			return c.SubResource(sub).Update(ctx, obj, opts...)
		}}
		r := makeSnapshotReconcilerWithInterceptor(s, funcs, snap, boundContent("New"))

		reconcileSnapshot(t, r, snap.Name)
		assert.Equal(t, 1, count)
		updated := &snapshotv1alpha1.PodSnapshot{}
		require.NoError(t, r.Get(context.Background(), types.NamespacedName{Namespace: "inference", Name: snap.Name}, updated))
		assert.Equal(t, "New", meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionReady).Reason)
	})
}

func TestSnapshotReconciler_SourcePodGetErrorRequeues(t *testing.T) {
	s := snapshotReconcilerScheme()
	snap := makeSnapshotForReconcile() // finalizer pre-seeded so reconcile reaches getSourcePod
	// A non-NotFound error resolving the source pod must requeue (returned error), never fail the
	// snapshot terminally. The interceptor errors only for the pod Get, not the snapshot Get.
	funcs := interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if _, ok := obj.(*corev1.Pod); ok {
			return errors.New("transient API error")
		}
		return c.Get(ctx, key, obj, opts...)
	}}
	r := makeSnapshotReconcilerWithInterceptor(s, funcs, snap, scheduledPod())

	_, err := r.Reconcile(context.Background(),
		ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "inference", Name: snap.Name}})
	require.Error(t, err)

	updated := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(context.Background(), types.NamespacedName{Namespace: "inference", Name: snap.Name}, updated))
	assert.Nil(t, meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed))
}

func TestSnapshotReconciler_ContentCreateErrorEmitsEventAndRequeues(t *testing.T) {
	s := snapshotReconcilerScheme()
	snap := makeSnapshotForReconcile()
	key := client.ObjectKeyFromObject(snap)
	// A non-AlreadyExists Create error must requeue (returned error), record a warning event, and not
	// fail the snapshot terminally.
	funcs := interceptor.Funcs{Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
		if _, ok := obj.(*snapshotv1alpha1.PodSnapshotContent); ok {
			return errors.New("apiserver rejected create")
		}
		return c.Create(ctx, obj, opts...)
	}}
	pod := scheduledPod()
	pod.Spec.NodeName = ""
	r := makeSnapshotReconcilerWithInterceptor(s, funcs, snap, pod)
	reconcileSnapshot(t, r, snap.Name)

	pod.Spec.NodeName = "node-a"
	require.NoError(t, r.Update(t.Context(), pod))
	_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
	require.ErrorContains(t, err, "apiserver rejected create")

	updated := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(t.Context(), key, updated))
	assert.Nil(t, meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed))

	recorder := r.Recorder.(*record.FakeRecorder)
	select {
	case ev := <-recorder.Events:
		assert.Contains(t, ev, "SnapshotContentCreateFailed")
	default:
		t.Fatal("expected a SnapshotContentCreateFailed warning event")
	}

	require.NoError(t, r.Delete(t.Context(), pod))
	reconcileSnapshot(t, r, snap.Name)
	require.NoError(t, r.Get(t.Context(), key, updated))
	failed := meta.FindStatusCondition(updated.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionFailed)
	require.NotNil(t, failed)
	const missing = `source pod "worker-0" no longer exists`
	assert.Equal(t, missing, failed.Message)

	job := &batchv1.Job{}
	setJobFailureCondition(job, batchv1.JobFailed, batchv1.JobReasonDeadlineExceeded, "deadline expired")
	failure := snapshotJobTerminalFailure(job, updated)
	require.NotNil(t, failure)
	assert.Equal(t, snapshotv1alpha1.ReasonDeadlineExceeded, failure.reason)
	assert.EqualError(t, failure.cause, missing+": source Job exceeded activeDeadlineSeconds: deadline expired")
}

func TestSnapshotReconciler_CascadeDeleteRequeuesUntilContentGone(t *testing.T) {
	s := snapshotReconcilerScheme()
	now := metav1.Now()
	snap := makeSnapshotForReconcile()
	snap.DeletionTimestamp = &now
	snap.Status.BoundPodSnapshotContentName = ptr.To("podsnapshotcontent-snap-uid")
	content := &snapshotv1alpha1.PodSnapshotContent{
		ObjectMeta: metav1.ObjectMeta{Name: "podsnapshotcontent-snap-uid"},
		Spec: snapshotv1alpha1.PodSnapshotContentSpec{
			PodSnapshotRef: &snapshotv1alpha1.PodSnapshotReference{Namespace: "inference", Name: snap.Name},
		},
	}
	// No-op the FIRST Delete only, so the content survives one pass and the requeue-while-present arm
	// fires; subsequent Deletes pass through. handleDelete calls Delete exactly once per pass — adjust
	// the threshold if that ever changes.
	deleteCalls := 0
	funcs := interceptor.Funcs{Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
		if _, ok := obj.(*snapshotv1alpha1.PodSnapshotContent); ok {
			deleteCalls++
			if deleteCalls == 1 {
				return nil // swallow the first delete: content remains present
			}
		}
		return c.Delete(ctx, obj, opts...)
	}}
	r := makeSnapshotReconcilerWithInterceptor(s, funcs, snap, content)

	// Pass 1: content still present → requeue, finalizer retained.
	res, err := r.Reconcile(context.Background(),
		ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "inference", Name: snap.Name}})
	require.NoError(t, err)
	assert.Equal(t, 1, deleteCalls)
	assert.Equal(t, snapshotContentDeleteRequeue, res.RequeueAfter)
	require.NoError(t, r.Get(context.Background(), types.NamespacedName{Name: "podsnapshotcontent-snap-uid"}, &snapshotv1alpha1.PodSnapshotContent{}))
	stillDeleting := &snapshotv1alpha1.PodSnapshot{}
	require.NoError(t, r.Get(context.Background(), types.NamespacedName{Namespace: "inference", Name: snap.Name}, stillDeleting))
	assert.True(t, controllerutil.ContainsFinalizer(stillDeleting, podSnapshotFinalizer))

	// Pass 2: real delete removes the content → finalizer dropped (snapshot gone).
	reconcileSnapshot(t, r, snap.Name)
	assert.True(t, apierrors.IsNotFound(r.Get(context.Background(), types.NamespacedName{Name: "podsnapshotcontent-snap-uid"}, &snapshotv1alpha1.PodSnapshotContent{})))
	gone := &snapshotv1alpha1.PodSnapshot{}
	err = r.Get(context.Background(), types.NamespacedName{Namespace: "inference", Name: snap.Name}, gone)
	if err == nil {
		assert.False(t, controllerutil.ContainsFinalizer(gone, podSnapshotFinalizer))
	} else {
		assert.True(t, apierrors.IsNotFound(err))
	}
}

func TestSnapshotReconcilerBuildContentCopiesPodGroup(t *testing.T) {
	for _, tc := range []struct {
		name       string
		membership *snapshotv1alpha1.PodGroupSnapshotMembership
	}{
		{name: "standalone"},
		{name: "member", membership: &snapshotv1alpha1.PodGroupSnapshotMembership{ObjectIdentity: snapshotv1alpha1.ObjectIdentity{Name: "group", UID: "group-uid"}, MemberID: "worker-0"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snap := makeSnapshotForReconcile()
			snap.Spec.PodGroup = tc.membership
			r := makeSnapshotReconciler(snapshotReconcilerScheme())
			content := r.buildPodSnapshotContent(snap, "content", scheduledPod(), nil)
			assert.Equal(t, tc.membership, content.Spec.PodGroup)
			if tc.membership != nil {
				content.Spec.PodGroup.MemberID = "other"
				assert.Equal(t, "worker-0", tc.membership.MemberID)
			}
		})
	}
}
