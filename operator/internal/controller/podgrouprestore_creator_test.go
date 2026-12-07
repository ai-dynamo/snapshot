// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

const firstPodAttemptName = "group-1e4c82adfcc9abb8ded3"

// makeRestoreCreator adds the shared index and simulates API server UID assignment.
func makeRestoreCreator(objs ...client.Object) (*PodGroupRestoreCreator, *record.FakeRecorder) {
	var serial atomic.Int64
	c := fake.NewClientBuilder().WithScheme(snapshotReconcilerScheme()).WithObjects(objs...).
		WithIndex(&corev1.Pod{}, podGroupRestoreSourceField, podGroupRestoreSourceIndex).
		WithStatusSubresource(&snapshotv1alpha1.PodGroupRestore{}).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if _, ok := obj.(*snapshotv1alpha1.PodGroupRestore); ok && obj.GetUID() == "" {
					obj.SetUID(types.UID(fmt.Sprintf("attempt-%d", serial.Add(1))))
				}
				return c.Create(ctx, obj, opts...)
			},
		}).Build()
	recorder := record.NewFakeRecorder(10)
	return &PodGroupRestoreCreator{
		Client: c, NonCacheReadClient: c, Recorder: recorder,
		RestoreDeadline: 2 * time.Hour, FormationTimeout: 45 * time.Minute,
	}, recorder
}

// declaredRestorePod returns an unscheduled Pod whose declaration identifies one member.
func declaredRestorePod(id string) *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name:      "restore-" + id,
		Namespace: pgNamespace,
		Labels:    map[string]string{"app": "decode", "replica": "one", "member": id, "extra": "kept-on-pod"},
		Annotations: map[string]string{
			podcontract.RestoreFromGroupAnnotation:   "group",
			podcontract.RestoreGroupLabelsAnnotation: "replica,app",
			podcontract.RestoreMemberLabelAnnotation: "member",
		},
	}}
}

// restoreAttempts reads the attempts created by the test.
func restoreAttempts(t *testing.T, r *PodGroupRestoreCreator) []snapshotv1alpha1.PodGroupRestore {
	t.Helper()
	var list snapshotv1alpha1.PodGroupRestoreList
	require.NoError(t, r.List(t.Context(), &list))
	return list.Items
}

// TestPodGroupRestoreCreatorFirstPod checks the attempt from either arrival order.
func TestPodGroupRestoreCreatorFirstPod(t *testing.T) {
	for _, first := range []string{"a", "b"} {
		t.Run(first, func(t *testing.T) {
			snapshot, a, b := pgGroup("a", "b"), declaredRestorePod("a"), declaredRestorePod("b")
			b.Annotations[podcontract.RestoreGroupLabelsAnnotation] = "app, replica"
			firstPod, laterPod := a, b
			if first == "b" {
				firstPod, laterPod = b, a
			}
			r, recorder := makeRestoreCreator(snapshot, firstPod)

			_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(firstPod)})
			require.NoError(t, err)
			attempts := restoreAttempts(t, r)
			require.Len(t, attempts, 1)
			got := attempts[0]
			assert.Equal(t, firstPodAttemptName, got.Name)
			assert.Equal(t, pgNamespace, got.Namespace)
			assert.Equal(t, map[string]string{"app": "decode", "replica": "one", snapshotv1alpha1.PodGroupSnapshotLabel: "group"}, got.Labels)
			assert.Equal(t, []string{snapshotv1alpha1.PodGroupInUseFinalizer}, got.Finalizers)
			assert.Empty(t, got.OwnerReferences)
			assert.Equal(t, snapshotv1alpha1.PodGroupRestoreSpec{
				SnapshotRef:             snapshotv1alpha1.ObjectIdentity{Name: snapshot.Name, UID: snapshot.UID},
				Selector:                metav1.LabelSelector{MatchLabels: map[string]string{"app": "decode", "replica": "one"}},
				FormationTimeoutSeconds: 2700,
				DeadlineSeconds:         7200,
			}, got.Spec)

			require.NoError(t, r.Create(t.Context(), laterPod))
			for _, pod := range []*corev1.Pod{a, b} {
				_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(pod)})
				require.NoError(t, err)
			}
			assert.Equal(t, attempts, restoreAttempts(t, r), "label order and retries keep the same attempt")
			assert.Empty(t, drainEvents(recorder))
		})
	}
	assert.Equal(t, "group-84e5274843cd4ed01163", podGroupRestoreName("group", "replacement-uid", "app=decode,replica=one"))
}

// TestPodGroupRestoreCreatorExistingAttemptUsesCache forbids direct reads
// when the cache already contains the attempt.
func TestPodGroupRestoreCreatorExistingAttemptUsesCache(t *testing.T) {
	pod := declaredRestorePod("a")
	r, recorder := makeRestoreCreator(pgGroup("a"), pod)
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(pod)}
	_, err := r.Reconcile(t.Context(), req)
	require.NoError(t, err)

	attempts := restoreAttempts(t, r)
	require.Len(t, attempts, 1)
	r.NonCacheReadClient = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
		Get: func(_ context.Context, _ client.WithWatch, key client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
			t.Fatalf("unexpected live GET of %T %v", obj, key)
			return nil
		},
		List: func(_ context.Context, _ client.WithWatch, list client.ObjectList, _ ...client.ListOption) error {
			t.Fatalf("unexpected live LIST of %T", list)
			return nil
		},
	})
	_, err = r.Reconcile(t.Context(), req)
	require.NoError(t, err)
	assert.Equal(t, attempts, restoreAttempts(t, r))
	assert.Empty(t, drainEvents(recorder))
}

// TestPodGroupRestoreCreatorCacheMissUsesLiveSnapshot checks that creation
// uses the replacement snapshot's UID even if the cache holds the old UID.
func TestPodGroupRestoreCreatorCacheMissUsesLiveSnapshot(t *testing.T) {
	pod, snapshot := declaredRestorePod("a"), pgGroup("a")
	r, _ := makeRestoreCreator(snapshot, pod)
	replacement := snapshot.DeepCopy()
	replacement.UID = "replacement-uid"
	live, _ := makeRestoreCreator(replacement, pod)
	r.NonCacheReadClient = live.Client

	_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(pod)})
	require.NoError(t, err)
	attempts := restoreAttempts(t, r)
	require.Len(t, attempts, 1)
	assert.Equal(t, "group-84e5274843cd4ed01163", attempts[0].Name)
	assert.Equal(t, replacement.UID, attempts[0].Spec.SnapshotRef.UID)
}

// TestPodGroupRestoreCreatorConcurrent checks that concurrent creates share one name.
func TestPodGroupRestoreCreatorConcurrent(t *testing.T) {
	a, b := declaredRestorePod("a"), declaredRestorePod("b")
	r, recorder := makeRestoreCreator(pgGroup("a", "b"), a, b)

	var workers sync.WaitGroup
	errs := make(chan error, 2)
	creating := make(chan struct{}, 2)
	ready := make(chan struct{})
	r.Client = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			creating <- struct{}{}
			<-ready
			return c.Create(ctx, obj, opts...)
		},
	})
	for _, pod := range []*corev1.Pod{a, b} {
		workers.Go(func() {
			_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(pod)})
			errs <- err
		})
	}
	for range 2 {
		select {
		case <-creating:
		case <-time.After(5 * time.Second):
			close(ready)
			workers.Wait()
			t.Fatal("both Pods must try to create the attempt")
		}
	}
	close(ready)
	workers.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	attempts := restoreAttempts(t, r)
	require.Len(t, attempts, 1)
	assert.Equal(t, firstPodAttemptName, attempts[0].Name)
	assert.Empty(t, drainEvents(recorder))
}

// TestPodGroupRestoreCreatorSkips checks that invalid or terminating Pods
// are ignored.
func TestPodGroupRestoreCreatorSkips(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*corev1.Pod, *snapshotv1alpha1.PodGroupSnapshot) []client.Object
	}{
		{"malformed", func(pod *corev1.Pod, snapshot *snapshotv1alpha1.PodGroupSnapshot) []client.Object {
			delete(pod.Labels, "member")
			return []client.Object{pod, snapshot}
		}},
		{"terminating Pod", func(pod *corev1.Pod, snapshot *snapshotv1alpha1.PodGroupSnapshot) []client.Object {
			now := metav1.Now()
			pod.Finalizers = []string{"example.com/hold"}
			pod.DeletionTimestamp = &now
			return []client.Object{pod, snapshot}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pod, snapshot := declaredRestorePod("a"), pgGroup("a")
			r, recorder := makeRestoreCreator(tc.change(pod, snapshot)...)

			result, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(pod)})
			require.NoError(t, err)
			assert.Equal(t, ctrl.Result{}, result)
			assert.Empty(t, restoreAttempts(t, r))
			assert.Empty(t, drainEvents(recorder))
		})
	}
}

// TestPodGroupRestoreCreatorReportsUnavailableSnapshot checks the pending
// diagnostic and confirms that it depends on the live Pod and snapshot.
func TestPodGroupRestoreCreatorReportsUnavailableSnapshot(t *testing.T) {
	pod, snapshot := declaredRestorePod("a"), pgGroup("a")
	deleting := snapshot.DeepCopy()
	now := metav1.Now()
	deleting.DeletionTimestamp = &now
	claimed := pod.DeepCopy()
	claimed.Annotations[podcontract.RestoreGroupUIDAnnotation] = "existing-attempt"
	pendingEvent := fmt.Sprintf("Normal SnapshotPending Waiting for PodGroupSnapshot %s/%s", snapshot.Namespace, snapshot.Name)

	for _, tc := range []struct {
		name         string
		cached, live []client.Object
		wantEvent    string
		wantAttempts int
	}{
		{
			name: "missing snapshot", cached: []client.Object{pod}, live: []client.Object{pod},
			wantEvent: pendingEvent,
		},
		{
			name: "deleting snapshot", cached: []client.Object{pod, deleting}, live: []client.Object{pod, deleting},
			wantEvent: pendingEvent + ", which is being deleted",
		},
		{
			name: "snapshot gone after cache read", cached: []client.Object{pod, snapshot}, live: []client.Object{pod},
			wantEvent: pendingEvent,
		},
		{
			name: "snapshot missing only in cache", cached: []client.Object{pod}, live: []client.Object{pod, snapshot},
			wantAttempts: 1,
		},
		{
			name: "Pod claimed after cache read", cached: []client.Object{pod}, live: []client.Object{claimed},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, recorder := makeRestoreCreator(tc.cached...)
			live, _ := makeRestoreCreator(tc.live...)
			r.NonCacheReadClient = live.Client

			result, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(pod)})
			require.NoError(t, err)
			assert.Len(t, restoreAttempts(t, r), tc.wantAttempts)
			events := drainEvents(recorder)
			if tc.wantEvent == "" {
				assert.Equal(t, ctrl.Result{}, result)
				assert.Empty(t, events)
			} else {
				assert.Equal(t, ctrl.Result{RequeueAfter: 10 * time.Minute}, result)
				assert.Equal(t, []string{tc.wantEvent}, events)
			}
		})
	}
}

// TestPodGroupRestoreCreatorSkipsClaimedPod keeps a Pod claimed for an older
// snapshot incarnation from creating an attempt, even when cleanup wakes it.
func TestPodGroupRestoreCreatorSkipsClaimedPod(t *testing.T) {
	for _, claimInCache := range []bool{false, true} {
		t.Run(fmt.Sprintf("ClaimInCache=%t", claimInCache), func(t *testing.T) {
			pod, snapshot := declaredRestorePod("a"), pgGroup("a")
			snapshot.UID = "replacement-uid"
			const previousUID = "previous-attempt"
			if claimInCache {
				pod.Annotations[podcontract.RestoreGroupUIDAnnotation] = previousUID
			}
			r, recorder := makeRestoreCreator(snapshot, pod)
			if !claimInCache {
				claimed := pod.DeepCopy()
				claimed.Annotations[podcontract.RestoreGroupUIDAnnotation] = previousUID
				live, _ := makeRestoreCreator(snapshot, claimed)
				r.NonCacheReadClient = live.Client
			}
			declaration, err := podcontract.ParseGroupRestoreDeclaration(pod.Annotations, pod.Labels)
			require.NoError(t, err)
			oldSnapshot := pgGroup("a")
			previous := r.newRestore(oldSnapshot, declaration)
			previous.UID, previous.Finalizers = previousUID, nil

			ctx := t.Context()
			require.NoError(t, r.Create(ctx, previous))
			req := reconcile.Request{NamespacedName: client.ObjectKeyFromObject(pod)}
			_, err = r.Reconcile(ctx, req)
			require.NoError(t, err)
			assert.Equal(t, []snapshotv1alpha1.PodGroupRestore{*previous}, restoreAttempts(t, r))

			require.NoError(t, r.Delete(ctx, previous))
			require.Equal(t, []reconcile.Request{req}, r.restoreDeleted(ctx, previous))
			_, err = r.Reconcile(ctx, req)
			require.NoError(t, err)
			assert.Empty(t, restoreAttempts(t, r))
			assert.Empty(t, drainEvents(recorder))
		})
	}
}

// TestPodGroupRestoreCreatorCollision checks both parts of the attempt's identity.
func TestPodGroupRestoreCreatorCollision(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*snapshotv1alpha1.PodGroupRestore)
	}{
		{"snapshot UID", func(r *snapshotv1alpha1.PodGroupRestore) { r.Spec.SnapshotRef.UID = "other" }},
		{"group key", func(r *snapshotv1alpha1.PodGroupRestore) { r.Spec.Selector.MatchLabels["replica"] = "other" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pod, snapshot := declaredRestorePod("a"), pgGroup("a")
			r, recorder := makeRestoreCreator(pod, snapshot)
			declaration, err := podcontract.ParseGroupRestoreDeclaration(pod.Annotations, pod.Labels)
			require.NoError(t, err)
			existing := r.newRestore(snapshot, declaration)
			tc.change(existing)
			require.NoError(t, r.Create(t.Context(), existing))

			_, err = r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(pod)})
			require.NoError(t, err)
			assert.Equal(t, []snapshotv1alpha1.PodGroupRestore{*existing}, restoreAttempts(t, r))
			assert.Equal(t, []string{fmt.Sprintf("Warning PodGroupRestoreConflict PodGroupRestore %q already exists for a different snapshot or group key",
				existing.Name)}, drainEvents(recorder))
		})
	}
}

// TestPodGroupRestoreCreatorWakeups checks that snapshot creation and attempt
// deletion wake waiting Pods in the snapshot's namespace.
func TestPodGroupRestoreCreatorWakeups(t *testing.T) {
	pod, other, elsewhere := declaredRestorePod("a"), declaredRestorePod("b"), declaredRestorePod("c")
	pod.Annotations[podcontract.RestoreFromGroupAnnotation] = " group "
	pod.UID = "previous-pod"
	other.Annotations[podcontract.RestoreFromGroupAnnotation] = "another-group"
	elsewhere.Namespace = "another-namespace"
	r, recorder := makeRestoreCreator(pod, other, elsewhere)
	ctx := t.Context()
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(pod)}
	_, err := r.Reconcile(ctx, req)
	require.NoError(t, err)
	assert.Empty(t, restoreAttempts(t, r))
	assert.Len(t, drainEvents(recorder), 1)

	snapshot := pgGroup("a")
	require.NoError(t, r.Create(ctx, snapshot))
	assert.Equal(t, []reconcile.Request{req}, r.snapshotCreated(ctx, snapshot))
	_, err = r.Reconcile(ctx, req)
	require.NoError(t, err)

	attempts := restoreAttempts(t, r)
	require.Len(t, attempts, 1)
	finished := &attempts[0]
	finished.Status.Pods = []snapshotv1alpha1.PodGroupRestorePod{{Name: pod.Name, UID: pod.UID, MemberID: "a"}}
	finished.Status.Conditions = []metav1.Condition{{
		Type: snapshotv1alpha1.PodGroupConditionReady, Status: metav1.ConditionTrue,
		Reason: "Released", LastTransitionTime: metav1.Now(),
	}}
	require.NoError(t, r.Status().Update(ctx, finished))
	replacement := declaredRestorePod("a")
	replacement.Name, replacement.UID = "restore-a-next", "next-pod"
	require.NoError(t, r.Create(ctx, replacement))
	req = ctrl.Request{NamespacedName: client.ObjectKeyFromObject(replacement)}
	_, err = r.Reconcile(ctx, req)
	require.NoError(t, err)
	assert.Equal(t, attempts, restoreAttempts(t, r), "finished attempt holds its name")

	cleanup := &PodGroupRestoreReconciler{Client: r.Client, NonCacheReadClient: r.Client, Recorder: r.Recorder}
	got := reconcileRegistration(t, cleanup, finished)
	assert.True(t, got.DeletionTimestamp.IsZero(), "a recorded Pod still exists")
	require.NoError(t, r.Delete(ctx, pod))
	got = reconcileRegistration(t, cleanup, finished)
	require.False(t, got.DeletionTimestamp.IsZero())
	_, err = r.Reconcile(ctx, req)
	require.NoError(t, err)
	assert.Equal(t, []snapshotv1alpha1.PodGroupRestore{*got}, restoreAttempts(t, r), "deletion has not completed")

	_, err = cleanup.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(finished)})
	require.NoError(t, err)
	assert.Empty(t, restoreAttempts(t, r))
	assert.Equal(t, []reconcile.Request{req}, r.restoreDeleted(ctx, got))
	_, err = r.Reconcile(ctx, req)
	require.NoError(t, err)
	next := restoreAttempts(t, r)
	require.Len(t, next, 1)
	assert.Equal(t, finished.Name, next[0].Name)
	assert.NotEqual(t, finished.UID, next[0].UID)
	assert.Empty(t, drainEvents(recorder))
}

// TestGroupRestorePodPredicate checks that status churn does not wake creation.
func TestGroupRestorePodPredicate(t *testing.T) {
	pod := declaredRestorePod("a")
	predicate := groupRestorePodPredicate()
	assert.True(t, predicate.Create(event.CreateEvent{Object: pod}))
	statusOnly := pod.DeepCopy()
	statusOnly.Status.PodIP = "10.0.0.1"
	assert.False(t, predicate.Update(event.UpdateEvent{ObjectOld: pod, ObjectNew: statusOnly}))
	changed := pod.DeepCopy()
	changed.Labels["replica"] = "two"
	assert.True(t, predicate.Update(event.UpdateEvent{ObjectOld: pod, ObjectNew: changed}))
	delete(changed.Annotations, podcontract.RestoreFromGroupAnnotation)
	assert.False(t, predicate.Create(event.CreateEvent{Object: changed}))
	assert.False(t, predicate.Update(event.UpdateEvent{ObjectOld: pod, ObjectNew: changed}))
}
