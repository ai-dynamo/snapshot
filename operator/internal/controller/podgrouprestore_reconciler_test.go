// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr/funcr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// restoreTargetPod builds a valid unscheduled destination with a distinct UID.
func restoreTargetPod(t *testing.T, id string) *corev1.Pod {
	t.Helper()
	pod := declaredRestorePod(id)
	pod.Annotations = nil
	pod.UID = types.UID("uid-" + id)
	pod.Spec.Containers = []corev1.Container{{Name: "main", Image: "workload"}}
	shaped, err := podcontract.BuildGroupTarget(pod, podcontract.GroupTargetRequest{
		SnapshotName: "group", GroupLabelKeys: []string{"replica", "app"}, MemberLabelKey: "member", DestinationContainer: "main",
	}, podcontract.Options{})
	require.NoError(t, err)
	return shaped
}

// restoreStore builds a test cache with the same indexes as the manager.
func restoreStore(objects ...client.Object) client.WithWatch {
	return fake.NewClientBuilder().WithScheme(snapshotReconcilerScheme()).WithObjects(objects...).
		WithStatusSubresource(&snapshotv1alpha1.PodGroupRestore{}, &snapshotv1alpha1.PodGroupSnapshot{}).
		WithIndex(&corev1.Pod{}, podGroupRestoreSourceField, podGroupRestoreSourceIndex).
		WithIndex(&snapshotv1alpha1.PodGroupSnapshot{}, podGroupBoundContentField, podGroupBoundContentIndex).
		WithIndex(&snapshotv1alpha1.PodGroupRestore{}, podGroupAgentWaitField, podGroupRestoreAgentWaitIndex).
		WithIndex(&snapshotv1alpha1.PodGroupRestore{}, podGroupUIDField, podGroupUIDIndex).
		WithIndex(&snapshotv1alpha1.PodGroupRestore{}, podGroupRestoreSnapshotUIDField, podGroupRestoreSnapshotUIDIndex).
		WithIndex(&snapshotv1alpha1.PodGroupRestore{}, podGroupRestoreRecordedPodUIDField, podGroupRestoreRecordedPodUIDIndex).
		Build()
}

func restoreReconciler(objects ...client.Object) (*PodGroupRestoreReconciler, *record.FakeRecorder) {
	store := restoreStore(objects...)
	return restoreReconcilerWithClients(store, store)
}

func restoreReconcilerWithClients(cache client.Client, api client.Reader) (*PodGroupRestoreReconciler, *record.FakeRecorder) {
	recorder := record.NewFakeRecorder(10)
	return &PodGroupRestoreReconciler{
		Client: cache, NonCacheReadClient: api, Recorder: recorder,
		AgentNamespace: pgAgentNamespace, AgentSelector: labels.SelectorFromSet(testNodeAgentLabels()),
	}, recorder
}

// failLivePodRead makes the API server lookup of one Pod fail.
func failLivePodRead(api client.WithWatch, key client.ObjectKey, readErr error) client.WithWatch {
	return interceptor.NewClient(api, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, wanted client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*corev1.Pod); ok && wanted == key {
				return readErr
			}
			return c.Get(ctx, wanted, obj, opts...)
		},
	})
}

// reconcileRegistration runs the attempt and returns its stored state.
func reconcileRegistration(t *testing.T, r *PodGroupRestoreReconciler, attempt *snapshotv1alpha1.PodGroupRestore) *snapshotv1alpha1.PodGroupRestore {
	t.Helper()
	key := client.ObjectKeyFromObject(attempt)
	_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
	require.NoError(t, err)
	got := &snapshotv1alpha1.PodGroupRestore{}
	require.NoError(t, r.Get(t.Context(), key, got))
	return got
}

// requireFormationReason verifies a waiting condition and its diagnostic.
func requireFormationReason(t *testing.T, attempt *snapshotv1alpha1.PodGroupRestore, reason, message string) {
	t.Helper()
	formed := requirePodGroupCondition(t, attempt.Status.Conditions, snapshotv1alpha1.PodGroupConditionFormed)
	assert.Equal(t, metav1.ConditionFalse, formed.Status)
	assert.Equal(t, reason, formed.Reason)
	assert.Contains(t, formed.Message, message)
}

// TestRestoreRecordsBeforeClaim checks the write order and restart recovery.
func TestRestoreRecordsBeforeClaim(t *testing.T) {
	fixture := newRestoreFixture(t, []string{"a"})
	attempt := fixture.attempt
	objs := fixture.objects()
	pod := restoreTargetPod(t, "a")
	patches := 0
	store := restoreStore(append(objs, attempt, pod)...)
	observedCache := interceptor.NewClient(store, interceptor.Funcs{
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			patches++
			return c.Patch(ctx, obj, patch, opts...)
		},
	})
	r, _ := restoreReconcilerWithClients(observedCache, store)
	t.Log("Record the Pod and defer its claim")
	got := reconcileRegistration(t, r, attempt)
	require.Len(t, got.Status.Pods, 1)
	assert.Equal(t, snapshotv1alpha1.PodGroupRestorePod{
		Name: pod.Name, UID: pod.UID, MemberID: "a",
		ContainerMappings: []snapshotv1alpha1.PodGroupRestoreContainerMapping{{Source: "main", Destination: "main"}},
	}, got.Status.Pods[0])
	assert.False(t, got.Status.Pods[0].Claimed)
	claimed := &corev1.Pod{}
	require.NoError(t, r.Get(t.Context(), client.ObjectKeyFromObject(pod), claimed))
	assert.NotContains(t, claimed.Annotations, podcontract.RestoreGroupUIDAnnotation)
	assert.Zero(t, patches, "the recording pass defers the claim")

	t.Log("Claim the Pod on the next pass")
	reconcileRegistration(t, r, attempt)
	require.NoError(t, r.Get(t.Context(), client.ObjectKeyFromObject(pod), claimed))
	assert.Equal(t, string(attempt.UID), claimed.Annotations[podcontract.RestoreGroupUIDAnnotation])
	assert.Equal(t, pod.Spec, claimed.Spec)

	t.Log("Restart and recover the existing claim")
	restarted := &PodGroupRestoreReconciler{Client: r.Client, NonCacheReadClient: r.NonCacheReadClient, Recorder: r.Recorder}
	got = reconcileRegistration(t, restarted, attempt)
	require.Len(t, got.Status.Pods, 1)
	assert.True(t, got.Status.Pods[0].Claimed)
	assert.Equal(t, 1, patches, "recover from the annotation without another claim")
}

// TestRestoreClaimFenceRejectsStaleAttempt checks that a pass without a
// status write skips the claim if the attempt changed at the API server.
func TestRestoreClaimFenceRejectsStaleAttempt(t *testing.T) {
	for _, verbosity := range []int{0, 1} {
		t.Run(fmt.Sprintf("verbosity %d", verbosity), func(t *testing.T) {
			fixture := newRestoreFixture(t, []string{"a"})
			attempt := fixture.attempt
			objects := fixture.objects()
			pod := restoreTargetPod(t, "a")
			store := restoreStore(append(objects, attempt, pod)...)
			stale := false
			var attemptReads int
			api := interceptor.NewClient(store, interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if err := c.Get(ctx, key, obj, opts...); err != nil {
						return err
					}
					if _, ok := obj.(*snapshotv1alpha1.PodGroupRestore); ok && stale {
						attemptReads++
						obj.SetResourceVersion("newer")
					}
					return nil
				},
			})
			r, _ := restoreReconcilerWithClients(store, api)

			t.Log("Record the Pod before setting up the stale attempt read")
			saved := reconcileRegistration(t, r, attempt)
			require.Len(t, saved.Status.Pods, 1)
			require.False(t, saved.Status.Pods[0].Claimed)

			stale = true

			t.Log("Reconcile the saved status and check the live fence")
			var logs strings.Builder
			logger := funcr.New(func(_, line string) { logs.WriteString(line) }, funcr.Options{Verbosity: verbosity})
			key := client.ObjectKeyFromObject(attempt)
			_, err := r.Reconcile(log.IntoContext(t.Context(), logger), ctrl.Request{NamespacedName: key})
			require.NoError(t, err)
			assert.Equal(t, 1, attemptReads)
			var got snapshotv1alpha1.PodGroupRestore
			require.NoError(t, r.Get(t.Context(), key, &got))
			assert.Equal(t, saved.ResourceVersion, got.ResourceVersion, "the fence pass makes no status write")
			require.NoError(t, r.Get(t.Context(), client.ObjectKeyFromObject(pod), pod))
			assert.NotContains(t, pod.Annotations, podcontract.RestoreGroupUIDAnnotation)
			assert.Equal(t, verbosity == 1, strings.Contains(logs.String(), "group resourceVersion changed"))
		})
	}
}

// TestRestoreRegistrationRecoversClaim checks a restart after the Pod patch
// succeeded but before the attempt observed the claim.
func TestRestoreRegistrationRecoversClaim(t *testing.T) {
	fixture := newRestoreFixture(t, []string{"a"})
	attempt := fixture.attempt
	objs := fixture.objects()
	pod := restoreTargetPod(t, "a")
	pod.Annotations[podcontract.RestoreGroupUIDAnnotation] = string(attempt.UID)
	attempt.Status.Pods = []snapshotv1alpha1.PodGroupRestorePod{{
		Name: pod.Name, UID: pod.UID, MemberID: "a",
		ContainerMappings: []snapshotv1alpha1.PodGroupRestoreContainerMapping{{Source: "main", Destination: "main"}},
	}}
	var patches []client.ObjectKey
	store := restoreStore(append(objs, attempt, pod)...)
	observedCache := interceptor.NewClient(store, interceptor.Funcs{
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			patches = append(patches, client.ObjectKeyFromObject(obj))
			return c.Patch(ctx, obj, patch, opts...)
		},
	})
	r, recorder := restoreReconcilerWithClients(observedCache, store)
	got := reconcileRegistration(t, r, attempt)
	assert.Empty(t, patches, "recovering a claim does not patch the Pod again")
	require.Len(t, got.Status.Pods, 1)
	assert.True(t, got.Status.Pods[0].Claimed)
	assert.Empty(t, drainEvents(recorder))
}

// TestRestoreRegistrationExactKeys checks a composite key, different member
// label names, and the two incomplete attempts created by different key lists.
func TestRestoreRegistrationExactKeys(t *testing.T) {
	fixture := newRestoreFixture(t, []string{"a", "b"})
	attempt := fixture.attempt
	objs := fixture.objects()
	a, b := restoreTargetPod(t, "a"), restoreTargetPod(t, "b")
	b.Annotations[podcontract.RestoreGroupLabelsAnnotation] = "app,replica,extra"
	b.Annotations[podcontract.RestoreMemberLabelAnnotation] = "role"
	delete(b.Labels, "member")
	b.Labels["role"] = "b"
	snapshot := fixture.snapshot
	declaration, err := podcontract.ParseGroupRestoreDeclaration(b.Annotations, b.Labels)
	require.NoError(t, err)
	creator := PodGroupRestoreCreator{RestoreDeadline: time.Hour, FormationTimeout: 30 * time.Minute}
	other := creator.newRestore(snapshot, declaration)
	other.UID = "extra-key-attempt"
	r, _ := restoreReconciler(append(objs, attempt, other, a, b)...)

	reconcileRegistration(t, r, attempt)
	reconcileRegistration(t, r, other)
	reconcileRegistration(t, r, attempt)
	reconcileRegistration(t, r, other)
	main := reconcileRegistration(t, r, attempt)
	extra := reconcileRegistration(t, r, other)
	require.Len(t, main.Status.Pods, 1)
	assert.Equal(t, a.UID, main.Status.Pods[0].UID, "extra labels on the Pod do not change its declared key")
	requireFormationReason(t, main, snapshotv1alpha1.PodGroupReasonMembersMissing, "waiting for members to join: b")
	require.Len(t, extra.Status.Pods, 1)
	assert.Equal(t, b.UID, extra.Status.Pods[0].UID, "a selector match alone cannot join the first attempt")
	requireFormationReason(t, extra, snapshotv1alpha1.PodGroupReasonMembersMissing, "waiting for members to join: a")
}

// TestRestoreRegistrationMemberLabels checks that the member ID comes from each Pod's own label.
func TestRestoreRegistrationMemberLabels(t *testing.T) {
	fixture := newRestoreFixture(t, []string{"a", "b"})
	attempt := fixture.attempt
	objs := fixture.objects()
	a, b := restoreTargetPod(t, "a"), restoreTargetPod(t, "b")
	b.Annotations[podcontract.RestoreMemberLabelAnnotation] = "role"
	delete(b.Labels, "member")
	b.Labels["role"] = "b"
	r, _ := restoreReconciler(append(objs, attempt, a, b)...)
	reconcileRegistration(t, r, attempt)
	reconcileRegistration(t, r, attempt)
	got := reconcileRegistration(t, r, attempt)
	require.Len(t, got.Status.Pods, 2)
	for i, id := range []string{"a", "b"} {
		assert.Equal(t, id, got.Status.Pods[i].MemberID)
		assert.True(t, got.Status.Pods[i].Claimed)
	}
}

func TestRestoreRegistrationUsesLiveMemberID(t *testing.T) {
	f := newRestoreFixture(t, []string{"a", "b"})
	cached := restoreTargetPod(t, "a")
	for _, replaced := range []bool{false, true} {
		t.Run(fmt.Sprintf("replaced=%t", replaced), func(t *testing.T) {
			live := cached.DeepCopy()
			live.Labels["member"] = "b"
			if replaced {
				live.UID = "replacement"
			}
			r, _ := restoreReconcilerWithAPIServer(append(f.objects(), f.attempt, cached), append(f.objects(), f.attempt, live))

			got := reconcileRegistration(t, r, f.attempt)
			if replaced {
				assert.Empty(t, got.Status.Pods)
			} else {
				require.Len(t, got.Status.Pods, 1)
				assert.Equal(t, live.UID, got.Status.Pods[0].UID)
				assert.Equal(t, "b", got.Status.Pods[0].MemberID)
			}
		})
	}
}

// TestRestoreRegistrationSkipsIneligiblePods checks the namespace, UID, and claim fences.
func TestRestoreRegistrationSkipsIneligiblePods(t *testing.T) {
	fixture := newRestoreFixture(t, []string{"a", "b", "c", "d"})
	attempt := fixture.attempt
	objs := fixture.objects()
	a, b := restoreTargetPod(t, "a"), restoreTargetPod(t, "b")
	c, d := restoreTargetPod(t, "c"), restoreTargetPod(t, "d")
	b.Annotations[podcontract.RestoreGroupUIDAnnotation] = "another-attempt"
	now := metav1.Now()
	c.DeletionTimestamp = &now
	c.Finalizers = []string{"example.com/hold"}
	d.Namespace = "elsewhere"
	r, _ := restoreReconciler(append(objs, attempt, a, b, c, d)...)
	got := reconcileRegistration(t, r, attempt)
	require.Len(t, got.Status.Pods, 1)
	assert.Equal(t, a.UID, got.Status.Pods[0].UID)

	stale := attempt.DeepCopy()
	stale.Name = "stale"
	stale.UID = "stale-uid"
	stale.ResourceVersion = ""
	stale.Spec.SnapshotRef.UID = "earlier-snapshot-uid"
	require.NoError(t, r.Create(t.Context(), stale))
	got = reconcileRegistration(t, r, stale)
	assert.Empty(t, got.Status.Pods)
	requireFormationReason(t, got, snapshotv1alpha1.PodGroupReasonSnapshotNotReady, "waiting for the PodGroupSnapshot")
}

// TestRestoreRegistrationConfirmsSnapshotUID checks that a stale cache cannot
// register or claim a Pod after its snapshot is replaced at the API server.
func TestRestoreRegistrationConfirmsSnapshotUID(t *testing.T) {
	fixture := newRestoreFixture(t, []string{"a"})
	attempt := fixture.attempt
	objs := fixture.objects()
	pod := restoreTargetPod(t, "a")
	replacement := fixture.snapshot.DeepCopy()
	replacement.UID = "replacement"
	cached, _ := restoreReconcilerWithAPIServer(append(objs, attempt, pod), []client.Object{replacement, pod})

	got := reconcileRegistration(t, cached, attempt)
	assert.Empty(t, got.Status.Pods)
	requireFormationReason(t, got, snapshotv1alpha1.PodGroupReasonSnapshotNotReady, "waiting for the PodGroupSnapshot")
	require.NoError(t, cached.Get(t.Context(), client.ObjectKeyFromObject(pod), pod))
	assert.NotContains(t, pod.Annotations, podcontract.RestoreGroupUIDAnnotation)
}

// TestRestoreRegistrationValidatesMapping checks that invalid destinations stay
// visible but unclaimed and that correcting the annotation picks up the Pod.
func TestRestoreRegistrationValidatesMapping(t *testing.T) {
	for _, tc := range []struct {
		name       string
		change     func(*corev1.Pod)
		want       string
		canCorrect bool
	}{
		{"without startup probe", func(p *corev1.Pod) { p.Spec.Containers[0].StartupProbe = nil }, "conflicting restore startup gate", false},
		{"with two destinations", func(p *corev1.Pod) {
			p.Annotations[podcontract.RestoreContainerMapAnnotation] = "main=main,main=extra"
		}, "names 2 destinations", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newRestoreFixture(t, []string{"a"})
			attempt := fixture.attempt
			objs := fixture.objects()
			pod := restoreTargetPod(t, "a")
			tc.change(pod)
			r, _ := restoreReconciler(append(objs, attempt, pod)...)
			got := reconcileRegistration(t, r, attempt)
			require.Len(t, got.Status.Pods, 1)
			assert.Equal(t, pod.UID, got.Status.Pods[0].UID)
			assert.Empty(t, got.Status.Pods[0].ContainerMappings)
			requireFormationReason(t, got, snapshotv1alpha1.PodGroupReasonPodContractInvalid, tc.want)
			require.NoError(t, r.Get(t.Context(), client.ObjectKeyFromObject(pod), pod))
			assert.NotContains(t, pod.Annotations, podcontract.RestoreGroupUIDAnnotation)

			if tc.canCorrect {
				pod.Annotations[podcontract.RestoreContainerMapAnnotation] = "main=main"
				require.NoError(t, r.Update(t.Context(), pod))
				reconcileRegistration(t, r, attempt)
				reconcileRegistration(t, r, attempt)
				got = reconcileRegistration(t, r, attempt)
				require.Len(t, got.Status.Pods, 1)
				assert.True(t, got.Status.Pods[0].Claimed)
				assert.Equal(t, []snapshotv1alpha1.PodGroupRestoreContainerMapping{{Source: "main", Destination: "main"}},
					got.Status.Pods[0].ContainerMappings)
			}
		})
	}
}

// TestRestoreRegistrationValidatesCachedPods covers a claim and a contract
// refusal without bypassing the Pod cache.
func TestRestoreRegistrationConfirmsNewPodOnce(t *testing.T) {
	for _, valid := range []bool{true, false} {
		t.Run(fmt.Sprintf("valid=%t", valid), func(t *testing.T) {
			fixture := newRestoreFixture(t, []string{"a"})
			attempt := fixture.attempt
			objects := fixture.objects()
			pod := restoreTargetPod(t, "a")
			if !valid {
				pod.Spec.Containers[0].StartupProbe = nil
			}
			obj, err := TrimPodForCache(pod.DeepCopy())
			require.NoError(t, err)
			var reads int
			store := restoreStore(append(objects, attempt, obj.(client.Object))...)
			observedAPI := interceptor.NewClient(store, interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if _, ok := obj.(*corev1.Pod); ok {
						reads++
					}
					return c.Get(ctx, key, obj, opts...)
				},
			})
			r, _ := restoreReconcilerWithClients(store, observedAPI)

			t.Log("Confirm the new Pod, then use the cache for claim and progress")
			reconcileRegistration(t, r, attempt)
			reconcileRegistration(t, r, attempt)
			got := reconcileRegistration(t, r, attempt)
			require.NoError(t, r.Get(t.Context(), client.ObjectKeyFromObject(pod), pod))
			_, claimed := pod.Annotations[podcontract.RestoreGroupUIDAnnotation]
			assert.Equal(t, valid, claimed)
			if !valid {
				requireFormationReason(t, got, snapshotv1alpha1.PodGroupReasonPodContractInvalid, "startup gate")
			}
			assert.Equal(t, 1, reads)
		})
	}
}

// TestRestoreRegistrationPreservesSavedMapping checks that a conflict is retried
// after observing the newer Pod and annotation edits cannot change a saved mapping.
func TestRestoreRegistrationPreservesSavedMapping(t *testing.T) {
	fixture := newRestoreFixture(t, []string{"a"})
	attempt := fixture.attempt
	objs := fixture.objects()
	pod := restoreTargetPod(t, "a")
	patched := false
	store := restoreStore(append(objs, attempt, pod)...)
	observedCache := interceptor.NewClient(store, interceptor.Funcs{
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if !patched {
				patched = true
				current := &corev1.Pod{}
				if err := c.Get(ctx, client.ObjectKeyFromObject(obj), current); err != nil {
					return err
				}
				current.Status.Phase = corev1.PodRunning
				if err := c.Status().Update(ctx, current); err != nil {
					return err
				}
				current.Annotations[podcontract.RestoreContainerMapAnnotation] = "main=other"
				if err := c.Update(ctx, current); err != nil {
					return err
				}
			}
			return c.Patch(ctx, obj, patch, opts...)
		},
	})
	r, recorder := restoreReconcilerWithClients(observedCache, store)
	reconcileRegistration(t, r, attempt)
	_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(attempt)})
	require.NoError(t, err)
	assert.Empty(t, drainEvents(recorder), "the Pod watch retries a claim conflict")
	got := reconcileRegistration(t, r, attempt)
	require.Len(t, got.Status.Pods, 1)
	assert.Equal(t, []snapshotv1alpha1.PodGroupRestoreContainerMapping{{Source: "main", Destination: "main"}}, got.Status.Pods[0].ContainerMappings)
	require.NoError(t, r.Get(t.Context(), client.ObjectKeyFromObject(pod), pod))
	assert.Equal(t, string(attempt.UID), pod.Annotations[podcontract.RestoreGroupUIDAnnotation])
	assert.Equal(t, "main=other", pod.Annotations[podcontract.RestoreContainerMapAnnotation])
	assert.Equal(t, corev1.PodRunning, pod.Status.Phase)
}

func TestRestoreRegistrationPrunesPodDeletedDuringClaim(t *testing.T) {
	fixture := newRestoreFixture(t, []string{"a"})
	attempt := fixture.attempt
	objs := fixture.objects()
	pod := restoreTargetPod(t, "a")
	pod.Spec.NodeName = "node-a"
	var patchKey client.ObjectKey
	store := restoreStore(append(objs, attempt, pod)...)
	observedCache := interceptor.NewClient(store, interceptor.Funcs{
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			patchKey = client.ObjectKeyFromObject(obj)
			if err := c.Delete(ctx, pod); err != nil {
				return err
			}
			return c.Patch(ctx, obj, patch, opts...)
		},
	})
	r, recorder := restoreReconcilerWithClients(observedCache, store)
	key := client.ObjectKeyFromObject(attempt)
	reconcileRegistration(t, r, attempt)
	_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})

	require.NoError(t, err)
	assert.Equal(t, client.ObjectKeyFromObject(pod), patchKey)
	assert.Empty(t, drainEvents(recorder))
	recorded := &snapshotv1alpha1.PodGroupRestore{}
	require.NoError(t, r.Get(t.Context(), key, recorded))
	require.Len(t, recorded.Status.Pods, 1)
	assert.Equal(t, pod.UID, recorded.Status.Pods[0].UID)
	assert.False(t, recorded.Status.Pods[0].Claimed)

	got := reconcileRegistration(t, r, attempt)
	assert.Empty(t, got.Status.Pods)
	requireFormationReason(t, got, snapshotv1alpha1.PodGroupReasonMembersMissing, "waiting for members to join: a")
	assert.Empty(t, drainEvents(recorder))
}

// TestRestoreRegistrationReportsClaimRefusal checks the error returned for a
// forbidden claim patch.
func TestRestoreRegistrationReportsClaimRefusal(t *testing.T) {
	fixture := newRestoreFixture(t, []string{"a"})
	attempt := fixture.attempt
	objs := fixture.objects()
	pod := restoreTargetPod(t, "a")
	store := restoreStore(append(objs, attempt, pod)...)
	observedCache := interceptor.NewClient(store, interceptor.Funcs{
		Patch: func(_ context.Context, _ client.WithWatch, obj client.Object, _ client.Patch, _ ...client.PatchOption) error {
			return apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, obj.GetName(), errors.New("claim denied"))
		},
	})
	r, recorder := restoreReconcilerWithClients(observedCache, store)
	reconcileRegistration(t, r, attempt)
	_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(attempt)})
	require.True(t, apierrors.IsForbidden(err), "%v", err)
	assert.ErrorContains(t, err, "claim denied")
	assert.Empty(t, drainEvents(recorder), "the controller logs the returned API error")
}

// TestRestoreRegistrationPrunesOnlyLiveLoss checks a cache miss and then
// removal of the recorded UID at the API server.
func TestRestoreRegistrationPrunesOnlyLiveLoss(t *testing.T) {
	fixture := newRestoreFixture(t, []string{"a"})
	attempt := fixture.attempt
	objs := fixture.objects()
	started := metav1.Now()
	attempt.Status.FormationStartTime = &started
	pod := restoreTargetPod(t, "a")
	pod.Annotations[podcontract.RestoreGroupUIDAnnotation] = string(attempt.UID)
	attempt.Status.Pods = []snapshotv1alpha1.PodGroupRestorePod{
		{Name: pod.Name, UID: pod.UID, MemberID: "a", ContainerMappings: []snapshotv1alpha1.PodGroupRestoreContainerMapping{{Source: "main", Destination: "main"}}},
	}
	cache, live := restoreClients(append(objs, attempt), append(objs, attempt, pod))
	r, _ := restoreReconcilerWithClients(cache, live)

	got := reconcileRegistration(t, r, attempt)
	require.Len(t, got.Status.Pods, 1)
	assert.Equal(t, pod.UID, got.Status.Pods[0].UID)
	assert.True(t, got.Status.Pods[0].Claimed, "claim is observed from the live Pod on a cache miss")

	require.NoError(t, live.Delete(t.Context(), pod))
	got = reconcileRegistration(t, r, attempt)
	assert.Empty(t, got.Status.Pods)
	requireFormationReason(t, got, snapshotv1alpha1.PodGroupReasonMembersMissing, "waiting for members to join: a")

	replacement := restoreTargetPod(t, "a")
	replacement.UID = "replacement-uid"
	require.NoError(t, r.Create(t.Context(), replacement))
	r, _ = restoreReconcilerWithClients(cache, cache)
	got = reconcileRegistration(t, r, attempt)
	require.Len(t, got.Status.Pods, 1)
	assert.Equal(t, replacement.UID, got.Status.Pods[0].UID)
	assert.Equal(t, "a", got.Status.Pods[0].MemberID)
}

// TestRestoreRegistrationPrunesFinishedOrDeleting checks that cleanup can
// still observe confirmed losses after new registration has stopped.
func TestRestoreRegistrationPrunesFinishedOrDeleting(t *testing.T) {
	for _, tc := range []struct {
		name     string
		deleting bool
	}{
		{name: snapshotv1alpha1.PodGroupConditionReady},
		{name: snapshotv1alpha1.PodGroupConditionFailed},
		{name: "Deleting", deleting: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newRestoreFixture(t, []string{"a", "b"})
			attempt := fixture.attempt
			pod, replacement := restoreTargetPod(t, "a"), restoreTargetPod(t, "b")
			if tc.deleting {
				now := metav1.Now()
				attempt.DeletionTimestamp = &now
				attempt.Finalizers = append(attempt.Finalizers, "example.com/hold")
			} else {
				attempt.Status.Conditions = []metav1.Condition{groupTestCondition(tc.name, "Terminal")}
			}
			attempt.Status.Pods = []snapshotv1alpha1.PodGroupRestorePod{{Name: pod.Name, UID: pod.UID, MemberID: "a"}}
			cached := append(fixture.objects(), attempt, replacement)
			r, _ := restoreReconcilerWithAPIServer(cached, append(slices.Concat(cached), pod))

			got := reconcileRegistration(t, r, attempt)
			assert.Equal(t, attempt.Status.Pods, got.Status.Pods, "the live unclaimed Pod survives a cache miss")
			assert.Equal(t, attempt.DeletionTimestamp.IsZero(), got.DeletionTimestamp.IsZero())
			assert.Equal(t, !tc.deleting, slices.Contains(got.Finalizers, snapshotv1alpha1.PodGroupInUseFinalizer))
			conditions := got.Status.Conditions
			require.NoError(t, r.NonCacheReadClient.(client.Client).Delete(t.Context(), pod))
			got = reconcileRegistration(t, r, attempt)
			assert.Empty(t, got.Status.Pods, "the gone record is pruned and the new Pod is skipped")
			assert.Equal(t, conditions, got.Status.Conditions)
			assert.False(t, got.DeletionTimestamp.IsZero(), "cleanup requests deletion once all recorded Pods are gone")
			if !tc.deleting {
				key := client.ObjectKeyFromObject(attempt)
				_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
				require.NoError(t, err)
				require.True(t, apierrors.IsNotFound(r.Get(t.Context(), key, got)))
			}
			require.NoError(t, r.Get(t.Context(), client.ObjectKeyFromObject(replacement), replacement))
			assert.NotContains(t, replacement.Annotations, podcontract.RestoreGroupUIDAnnotation)
		})
	}
}

// TestRestoreCleanupConfirmsLiveClaims checks the live Pod when the cached Pod
// and recorded status show no claim.
func TestRestoreCleanupConfirmsLiveClaims(t *testing.T) {
	readErr := errors.New("live Pod lookup failed")
	for _, tc := range []struct {
		name    string
		replace bool
		readErr error
		held    bool
	}{
		{name: "claim not yet in cache", held: true},
		{name: "same name with a different UID", replace: true},
		{name: "live lookup failed", readErr: readErr, held: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newRestoreFixture(t, []string{"a"})
			attempt := fixture.attempt
			now := metav1.Now()
			attempt.DeletionTimestamp = &now
			attempt.Finalizers = append(attempt.Finalizers, "example.com/hold")
			attempt.Status.Conditions = []metav1.Condition{
				groupTestCondition(snapshotv1alpha1.PodGroupConditionFailed, snapshotv1alpha1.PodGroupReasonFormationTimeout),
			}
			pod := restoreTargetPod(t, "a")
			attempt.Status.Pods = []snapshotv1alpha1.PodGroupRestorePod{{Name: pod.Name, UID: pod.UID, MemberID: "a"}}
			live := pod.DeepCopy()
			live.Annotations[podcontract.RestoreGroupUIDAnnotation] = string(attempt.UID)
			if tc.replace {
				live.UID = "replacement"
			}
			cache, api := restoreClients([]client.Object{attempt, pod}, []client.Object{live})
			if tc.readErr != nil {
				api = failLivePodRead(api, client.ObjectKeyFromObject(pod), tc.readErr)
			}
			r, _ := restoreReconcilerWithClients(cache, api)
			key := client.ObjectKeyFromObject(attempt)

			_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
			require.ErrorIs(t, err, tc.readErr)
			got := &snapshotv1alpha1.PodGroupRestore{}
			require.NoError(t, r.Get(t.Context(), key, got))
			assert.Equal(t, tc.held, slices.Contains(got.Finalizers, snapshotv1alpha1.PodGroupInUseFinalizer))
			assert.Contains(t, got.Finalizers, "example.com/hold")
		})
	}
}

func TestRestoreCleanupKeepsFinalizerWhenRecordedPodReadFails(t *testing.T) {
	fixture := newRestoreFixture(t, []string{"a"})
	attempt := fixture.attempt
	objects := fixture.objects()
	now := metav1.Now()
	attempt.DeletionTimestamp = &now
	attempt.Status.Pods = []snapshotv1alpha1.PodGroupRestorePod{{Name: "restore-a", UID: "uid-a", MemberID: "a"}}
	store := restoreStore(append(objects, attempt)...)
	readErr := errors.New("live Pod lookup failed")
	api := failLivePodRead(store, client.ObjectKey{Namespace: attempt.Namespace, Name: "restore-a"}, readErr)
	r, _ := restoreReconcilerWithClients(store, api)

	key := client.ObjectKeyFromObject(attempt)
	_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})

	require.ErrorIs(t, err, readErr)
	got := &snapshotv1alpha1.PodGroupRestore{}
	require.NoError(t, r.Get(t.Context(), key, got))
	requireFormationFailure(t, got, snapshotv1alpha1.PodGroupReasonCancelled, podGroupRestoreKind.cancelledMessage)
	assert.Equal(t, attempt.Status.Pods, got.Status.Pods)
	assert.Equal(t, attempt.Finalizers, got.Finalizers)
	assert.Contains(t, got.Finalizers, snapshotv1alpha1.PodGroupInUseFinalizer)
}

// TestRestoreCleanupAbandoned checks that a forming attempt with no remaining
// Pods can be deleted only before its clock starts.
func TestRestoreCleanupAbandoned(t *testing.T) {
	for _, started := range []bool{false, true} {
		t.Run(fmt.Sprintf("ClockStarted=%t", started), func(t *testing.T) {
			fixture := newRestoreFixture(t, []string{"a"})
			attempt := fixture.attempt
			objs := fixture.objects()
			pod := restoreTargetPod(t, "a")
			attempt.Status.Pods = []snapshotv1alpha1.PodGroupRestorePod{{Name: pod.Name, UID: pod.UID, MemberID: "a"}}
			if started {
				now := metav1.Now()
				attempt.Status.FormationStartTime = &now
			}
			r, recorder := restoreReconciler(append(objs, attempt)...)
			got := reconcileRegistration(t, r, attempt)
			assert.Empty(t, got.Status.Pods)
			requireFormationReason(t, got, snapshotv1alpha1.PodGroupReasonMembersMissing, "a")
			assert.False(t, meta.IsStatusConditionTrue(got.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed))
			if started {
				assert.True(t, got.DeletionTimestamp.IsZero(), "the clock keeps the attempt alive")
				return
			}

			require.False(t, got.DeletionTimestamp.IsZero(), "the abandoned attempt is being deleted")
			key := client.ObjectKeyFromObject(attempt)
			_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
			require.NoError(t, err)
			require.True(t, apierrors.IsNotFound(r.Get(t.Context(), key, got)))
			assert.Empty(t, drainEvents(recorder), "abandonment is not a failure")
		})
	}
}

// TestRestoreRegistrationCap checks that a full status reports and skips further candidates.
func TestRestoreRegistrationCap(t *testing.T) {
	for _, tc := range []struct {
		name, reason string
		keepMatching bool
	}{
		{"limit adds to the blocker", snapshotv1alpha1.PodGroupReasonDuplicateMember, true},
		{"limit is the only blocker", snapshotv1alpha1.PodGroupReasonMembersMissing, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Log("Fill the attempt's saved registry, then introduce another Pod")
			fixture := newRestoreFixture(t, []string{"a"}, withRunningRestorePods)
			attempt := fixture.attempt
			objects := fixture.objects()
			for i := 1; i < maxRestorePods; i++ {
				pod := restoreTargetPod(t, "a")
				pod.Name = fmt.Sprintf("existing-%d", i)
				pod.UID = types.UID(pod.Name)
				pod.Annotations[podcontract.RestoreGroupUIDAnnotation] = string(attempt.UID)
				if !tc.keepMatching {
					delete(pod.Annotations, podcontract.RestoreFromGroupAnnotation)
				}
				attempt.Status.Pods = append(attempt.Status.Pods, snapshotv1alpha1.PodGroupRestorePod{
					Name: pod.Name, UID: pod.UID, MemberID: "a", Claimed: true,
					ContainerMappings: []snapshotv1alpha1.PodGroupRestoreContainerMapping{{Source: "main", Destination: "main"}},
				})
				objects = append(objects, pod)
			}
			extra := restoreTargetPod(t, "a")
			extra.Name = "extra"
			extra.UID = "extra-uid"
			r, _ := restoreReconciler(append(objects, extra)...)

			t.Log("Keep the existing records and diagnose the cap without claiming the extra Pod")
			got := reconcileRegistration(t, r, attempt)
			require.Len(t, got.Status.Pods, maxRestorePods)
			requireFormationReason(t, got, tc.reason, "the attempt can record at most 512 Pods")
			require.NoError(t, r.Get(t.Context(), client.ObjectKeyFromObject(extra), extra))
			assert.NotContains(t, extra.Annotations, podcontract.RestoreGroupUIDAnnotation)
		})
	}
}

// TestRestoreRegistrationPodWatch checks that a patch can wake both the
// attempt that already knows the Pod and the one from its current labels.
func TestRestoreRegistrationPodWatch(t *testing.T) {
	f := newRestoreFixture(t, []string{"a"})
	pod := restoreTargetPod(t, "a")
	f.attempt.Status.Pods = []snapshotv1alpha1.PodGroupRestorePod{{Name: pod.Name, UID: pod.UID, MemberID: "a"}}
	f.includeAttempt = true
	r, _ := restoreReconciler(f.objects()...)
	first := reconcile.Request{NamespacedName: client.ObjectKeyFromObject(f.attempt)}
	assert.Equal(t, []reconcile.Request{first}, r.podToGroupRestores(t.Context(), pod))
	pod.Annotations[podcontract.RestoreGroupUIDAnnotation] = string(f.attempt.UID)
	assert.Equal(t, []reconcile.Request{first}, r.podToGroupRestores(t.Context(), pod))
	pod.Labels["replica"] = "two"
	second := reconcile.Request{NamespacedName: client.ObjectKey{Namespace: pod.Namespace,
		Name: podGroupRestoreName("group", f.attempt.Spec.SnapshotRef.UID, "app=decode,replica=two")}}
	assert.ElementsMatch(t, []reconcile.Request{first, second}, r.podToGroupRestores(t.Context(), pod))
}

func TestRestorePodWatchUsesRecordedUID(t *testing.T) {
	for _, snapshot := range []struct {
		name   string
		change func(*restoreFixture)
	}{
		{"source exists", func(*restoreFixture) {}},
		{"source gone", func(f *restoreFixture) { f.snapshot = nil }},
	} {
		t.Run(snapshot.name, func(t *testing.T) {
			f := newRestoreFixture(t, []string{"a"})
			snapshot.change(&f)
			pod := restoreTargetPod(t, "a")
			f.attempt.Status.Pods = []snapshotv1alpha1.PodGroupRestorePod{{Name: pod.Name, UID: pod.UID, MemberID: "a"}}
			f.includeAttempt = true
			r, _ := restoreReconciler(f.objects()...)
			want := []reconcile.Request{{NamespacedName: client.ObjectKeyFromObject(f.attempt)}}
			assert.Equal(t, want, r.podToGroupRestores(t.Context(), pod))
			pod.Annotations = nil
			assert.Equal(t, want, r.podToGroupRestores(t.Context(), pod), "the declaration was removed")
			pod.UID = "replacement"
			assert.Empty(t, r.podToGroupRestores(t.Context(), pod), "a same-name replacement has a different UID")
		})
	}
}

func TestRestorePodWatchStartsClockForRecordedPodWithoutDeclaration(t *testing.T) {
	fixture := newRestoreFixture(t, []string{"a"})
	attempt := fixture.attempt
	objects := fixture.objects()
	pod := restoreTargetPod(t, "a")
	attempt.Status.Pods = []snapshotv1alpha1.PodGroupRestorePod{{Name: pod.Name, UID: pod.UID, MemberID: "a"}}
	r, _ := restoreReconciler(append(objects, attempt, pod)...)
	require.NoError(t, r.Get(t.Context(), client.ObjectKeyFromObject(pod), pod))
	delete(pod.Annotations, podcontract.RestoreFromGroupAnnotation)
	require.NoError(t, r.Update(t.Context(), pod))
	assert.Nil(t, reconcileRegistration(t, r, attempt).Status.FormationStartTime)

	pod.Spec.NodeName = "node-a"
	require.NoError(t, r.Update(t.Context(), pod))
	requests := r.podToGroupRestores(t.Context(), pod)
	key := client.ObjectKeyFromObject(attempt)
	require.Equal(t, []reconcile.Request{{NamespacedName: key}}, requests)
	_, err := r.Reconcile(t.Context(), requests[0])
	require.NoError(t, err)

	got := &snapshotv1alpha1.PodGroupRestore{}
	require.NoError(t, r.Get(t.Context(), key, got))
	assert.NotNil(t, got.Status.FormationStartTime)
	assert.Nil(t, got.Status.FormedTime)
	assert.Equal(t, attempt.Status.Pods, got.Status.Pods)
}

// TestRestoreAbandonmentRecoversUnseenPod proves that deleting an empty
// attempt from the cache view leaves a live candidate free to join its successor.
func TestRestoreAbandonmentRecoversUnseenPod(t *testing.T) {
	fixture := newRestoreFixture(t, []string{"a"})
	attempt := fixture.attempt
	objects := fixture.objects()
	pod := restoreTargetPod(t, "a")
	key := client.ObjectKeyFromObject(attempt)
	podKey := client.ObjectKeyFromObject(pod)
	api := restoreStore(append(objects, attempt, pod)...)
	cache := restoreStore()
	observedCache := interceptor.NewClient(api, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*corev1.Pod); ok {
				return cache.Get(ctx, key, obj, opts...)
			}
			return c.Get(ctx, key, obj, opts...)
		},
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if _, ok := list.(*corev1.PodList); ok {
				return cache.List(ctx, list, opts...)
			}
			return c.List(ctx, list, opts...)
		},
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if next, ok := obj.(*snapshotv1alpha1.PodGroupRestore); ok {
				next.UID = "new-attempt-uid"
			}
			return c.Create(ctx, obj, opts...)
		},
	})
	r, recorder := restoreReconcilerWithClients(observedCache, api)
	creator := &PodGroupRestoreCreator{
		Client: observedCache, Recorder: recorder,
		RestoreDeadline: time.Hour, FormationTimeout: 30 * time.Minute,
	}

	t.Log("Observe the Pod through the API before the cache can list it")
	live := &corev1.Pod{}
	require.NoError(t, api.Get(t.Context(), podKey, live))
	require.True(t, apierrors.IsNotFound(r.Get(t.Context(), podKey, &corev1.Pod{})))
	assert.NotContains(t, live.Annotations, podcontract.RestoreGroupUIDAnnotation)
	require.NoError(t, api.Get(t.Context(), key, attempt))
	require.Empty(t, attempt.Status.Pods)

	t.Log("Reconcile the empty attempt and release its finalizer")
	deleting := reconcileRegistration(t, r, attempt)
	require.False(t, deleting.DeletionTimestamp.IsZero())
	_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
	require.NoError(t, err)
	require.True(t, apierrors.IsNotFound(api.Get(t.Context(), key, &snapshotv1alpha1.PodGroupRestore{})))
	require.NoError(t, api.Get(t.Context(), podKey, live))
	assert.Equal(t, pod.UID, live.UID)
	assert.NotContains(t, live.Annotations, podcontract.RestoreGroupUIDAnnotation)

	t.Log("Let the cache see the Pod and verify both watch paths")
	cachedPod := live.DeepCopy()
	cachedPod.ResourceVersion = ""
	require.NoError(t, cache.Create(t.Context(), cachedPod))
	req := ctrl.Request{NamespacedName: podKey}
	require.Equal(t, []reconcile.Request{req}, creator.restoreToPods(t.Context(), deleting))
	require.True(t, groupRestorePodPredicate().Create(event.CreateEvent{Object: live}))

	t.Log("Create the successor and record the Pod")
	_, err = creator.Reconcile(t.Context(), req)
	require.NoError(t, err)
	next := &snapshotv1alpha1.PodGroupRestore{}
	require.NoError(t, api.Get(t.Context(), key, next))
	require.NotEqual(t, attempt.UID, next.UID)
	next = reconcileRegistration(t, r, next)
	require.Len(t, next.Status.Pods, 1)
	assert.Equal(t, pod.UID, next.Status.Pods[0].UID)
}
