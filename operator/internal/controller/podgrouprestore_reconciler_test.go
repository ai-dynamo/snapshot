// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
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

// restoreRegistrationFixtures returns a Ready snapshot, its bound member
// contents, and an empty attempt that references that snapshot.
func restoreRegistrationFixtures(t *testing.T, ids ...string) (*snapshotv1alpha1.PodGroupRestore, []client.Object) {
	t.Helper()
	snapshot := pgGroup(ids...)
	record := pgGroupContent(snapshot)
	snapshot.Status.BoundGroupContentRef = &snapshotv1alpha1.ObjectIdentity{Name: record.Name, UID: record.UID}
	snapshot.Status.Conditions = []metav1.Condition{pgCondition(snapshotv1alpha1.PodGroupConditionReady, "Checkpointed")}
	objs := []client.Object{snapshot, record}
	for _, id := range ids {
		content := &snapshotv1alpha1.PodSnapshotContent{
			ObjectMeta: metav1.ObjectMeta{Name: "content-" + id, UID: types.UID("content-uid-" + id)},
			Spec: snapshotv1alpha1.PodSnapshotContentSpec{
				PodGroup: groupContentMembership(record, id),
				Source: snapshotv1alpha1.PodSnapshotContentSource{
					PodRef: snapshotv1alpha1.PodReference{Containers: []string{"main"}},
				},
			},
		}
		record.Status.Members = append(record.Status.Members, snapshotv1alpha1.PodGroupSnapshotContentMemberStatus{
			ID: id, Content: snapshotv1alpha1.ObjectIdentity{Name: content.Name, UID: content.UID},
		})
		objs = append(objs, content)
	}
	pod := declaredRestorePod("a")
	declaration, err := podcontract.ParseGroupRestoreDeclaration(pod.Annotations, pod.Labels)
	require.NoError(t, err)
	creator := PodGroupRestoreCreator{RestoreDeadline: time.Hour, FormationTimeout: 30 * time.Minute}
	attempt := creator.newRestore(snapshot, declaration)
	attempt.UID = "attempt-uid"
	return attempt, objs
}

// restoreRegistrationPod builds a valid unscheduled destination with a distinct UID.
func restoreRegistrationPod(t *testing.T, id string) *corev1.Pod {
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

// registrationReconciler builds a test cache with the same indexes as the manager.
func registrationReconciler(objs ...client.Object) (*PodGroupRestoreReconciler, *record.FakeRecorder) {
	c := fake.NewClientBuilder().WithScheme(snapshotReconcilerScheme()).WithObjects(objs...).
		WithStatusSubresource(&snapshotv1alpha1.PodGroupRestore{}, &snapshotv1alpha1.PodGroupSnapshot{}).
		WithIndex(&corev1.Pod{}, podGroupRestoreSourceField, podGroupRestoreSourceIndex).
		WithIndex(&snapshotv1alpha1.PodGroupSnapshot{}, podGroupBoundContentField, podGroupBoundContentIndex).
		WithIndex(&snapshotv1alpha1.PodGroupRestore{}, podGroupAgentWaitField, podGroupRestoreAgentWaitIndex).
		WithIndex(&snapshotv1alpha1.PodGroupRestore{}, podGroupRestoreUIDField, podGroupUIDIndex).
		WithIndex(&snapshotv1alpha1.PodGroupRestore{}, podGroupRestoreSnapshotUIDField, podGroupRestoreSnapshotUIDIndex).
		WithIndex(&snapshotv1alpha1.PodGroupRestore{}, podGroupRestoreRecordedPodUIDField, podGroupRestoreRecordedPodUIDIndex).
		Build()
	recorder := record.NewFakeRecorder(10)
	return &PodGroupRestoreReconciler{
		Client: c, NonCacheReadClient: c, Recorder: recorder,
		AgentNamespace: pgAgentNamespace, AgentSelector: labels.SelectorFromSet(pgAgentLabels),
	}, recorder
}

// failLivePodRead makes the API server lookup of one Pod fail.
func failLivePodRead(r *PodGroupRestoreReconciler, key client.ObjectKey, readErr error) {
	r.NonCacheReadClient = interceptor.NewClient(r.NonCacheReadClient.(client.WithWatch), interceptor.Funcs{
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
	formed := meta.FindStatusCondition(attempt.Status.Conditions, snapshotv1alpha1.PodGroupConditionFormed)
	require.NotNil(t, formed)
	assert.Equal(t, metav1.ConditionFalse, formed.Status)
	assert.Equal(t, reason, formed.Reason)
	assert.Contains(t, formed.Message, message)
}

// TestRestoreRecordsBeforeClaim checks the write order and restart recovery.
func TestRestoreRecordsBeforeClaim(t *testing.T) {
	attempt, objs := restoreRegistrationFixtures(t, "a")
	pod := restoreRegistrationPod(t, "a")
	r, _ := registrationReconciler(append(objs, attempt, pod)...)
	patches := 0
	r.Client = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			patches++
			saved := &snapshotv1alpha1.PodGroupRestore{}
			require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(attempt), saved))
			require.Len(t, saved.Status.Pods, 1)
			assert.Equal(t, snapshotv1alpha1.PodGroupRestorePod{
				Name: pod.Name, UID: pod.UID, MemberID: "a",
				ContainerMappings: []snapshotv1alpha1.PodGroupRestoreContainerMapping{{Source: "main", Destination: "main"}},
			}, saved.Status.Pods[0])
			return c.Patch(ctx, obj, patch, opts...)
		},
	})
	t.Log("Record the Pod and defer its claim")
	got := reconcileRegistration(t, r, attempt)
	require.Len(t, got.Status.Pods, 1)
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
			attempt, objects := restoreRegistrationFixtures(t, "a")
			pod := restoreRegistrationPod(t, "a")
			r, _ := registrationReconciler(append(objects, attempt, pod)...)

			t.Log("Record the Pod before setting up the stale attempt read")
			saved := reconcileRegistration(t, r, attempt)
			require.Len(t, saved.Status.Pods, 1)
			require.False(t, saved.Status.Pods[0].Claimed)

			var attemptReads int
			r.NonCacheReadClient = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if err := c.Get(ctx, key, obj, opts...); err != nil {
						return err
					}
					if _, ok := obj.(*snapshotv1alpha1.PodGroupRestore); ok {
						attemptReads++
						obj.SetResourceVersion("newer")
					}
					return nil
				},
			})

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
	attempt, objs := restoreRegistrationFixtures(t, "a")
	pod := restoreRegistrationPod(t, "a")
	pod.Annotations[podcontract.RestoreGroupUIDAnnotation] = string(attempt.UID)
	attempt.Status.Pods = []snapshotv1alpha1.PodGroupRestorePod{{
		Name: pod.Name, UID: pod.UID, MemberID: "a",
		ContainerMappings: []snapshotv1alpha1.PodGroupRestoreContainerMapping{{Source: "main", Destination: "main"}},
	}}
	r, recorder := registrationReconciler(append(objs, attempt, pod)...)
	r.Client = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
		Patch: func(_ context.Context, _ client.WithWatch, obj client.Object, _ client.Patch, _ ...client.PatchOption) error {
			t.Fatalf("unexpected second patch of %T %q", obj, obj.GetName())
			return nil
		},
	})
	got := reconcileRegistration(t, r, attempt)
	require.Len(t, got.Status.Pods, 1)
	assert.True(t, got.Status.Pods[0].Claimed)
	assert.Empty(t, drainEvents(recorder))
}

// TestRestoreRegistrationExactKeys checks a composite key, different member
// label names, and the two incomplete attempts created by different key lists.
func TestRestoreRegistrationExactKeys(t *testing.T) {
	attempt, objs := restoreRegistrationFixtures(t, "a", "b")
	a, b := restoreRegistrationPod(t, "a"), restoreRegistrationPod(t, "b")
	b.Annotations[podcontract.RestoreGroupLabelsAnnotation] = "app,replica,extra"
	b.Annotations[podcontract.RestoreMemberLabelAnnotation] = "role"
	delete(b.Labels, "member")
	b.Labels["role"] = "b"
	snapshot := objs[0].(*snapshotv1alpha1.PodGroupSnapshot)
	declaration, err := podcontract.ParseGroupRestoreDeclaration(b.Annotations, b.Labels)
	require.NoError(t, err)
	creator := PodGroupRestoreCreator{RestoreDeadline: time.Hour, FormationTimeout: 30 * time.Minute}
	other := creator.newRestore(snapshot, declaration)
	other.UID = "extra-key-attempt"
	r, _ := registrationReconciler(append(objs, attempt, other, a, b)...)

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
	attempt, objs := restoreRegistrationFixtures(t, "a", "b")
	a, b := restoreRegistrationPod(t, "a"), restoreRegistrationPod(t, "b")
	b.Annotations[podcontract.RestoreMemberLabelAnnotation] = "role"
	delete(b.Labels, "member")
	b.Labels["role"] = "b"
	r, _ := registrationReconciler(append(objs, attempt, a, b)...)
	reconcileRegistration(t, r, attempt)
	reconcileRegistration(t, r, attempt)
	got := reconcileRegistration(t, r, attempt)
	require.Len(t, got.Status.Pods, 2)
	for i, id := range []string{"a", "b"} {
		assert.Equal(t, id, got.Status.Pods[i].MemberID)
		assert.True(t, got.Status.Pods[i].Claimed)
	}
}

// TestRestoreRegistrationSkipsIneligiblePods checks the namespace, UID, and claim fences.
func TestRestoreRegistrationSkipsIneligiblePods(t *testing.T) {
	attempt, objs := restoreRegistrationFixtures(t, "a", "b", "c", "d")
	a, b := restoreRegistrationPod(t, "a"), restoreRegistrationPod(t, "b")
	c, d := restoreRegistrationPod(t, "c"), restoreRegistrationPod(t, "d")
	b.Annotations[podcontract.RestoreGroupUIDAnnotation] = "another-attempt"
	now := metav1.Now()
	c.DeletionTimestamp = &now
	c.Finalizers = []string{"example.com/hold"}
	d.Namespace = "elsewhere"
	r, _ := registrationReconciler(append(objs, attempt, a, b, c, d)...)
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
	attempt, objs := restoreRegistrationFixtures(t, "a")
	pod := restoreRegistrationPod(t, "a")
	cached, _ := registrationReconciler(append(objs, attempt, pod)...)
	replacement := objs[0].(*snapshotv1alpha1.PodGroupSnapshot).DeepCopy()
	replacement.UID = "replacement"
	live, _ := registrationReconciler(replacement, pod)
	cached.NonCacheReadClient = live.Client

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
		name   string
		change func(*corev1.Pod)
		want   string
	}{
		{"without startup probe", func(p *corev1.Pod) { p.Spec.Containers[0].StartupProbe = nil }, "conflicting restore startup gate"},
		{"with two destinations", func(p *corev1.Pod) {
			p.Annotations[podcontract.RestoreContainerMapAnnotation] = "main=main,main=extra"
		}, "names 2 destinations"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			attempt, objs := restoreRegistrationFixtures(t, "a")
			pod := restoreRegistrationPod(t, "a")
			tc.change(pod)
			r, _ := registrationReconciler(append(objs, attempt, pod)...)
			got := reconcileRegistration(t, r, attempt)
			require.Len(t, got.Status.Pods, 1)
			assert.Equal(t, pod.UID, got.Status.Pods[0].UID)
			assert.Empty(t, got.Status.Pods[0].ContainerMappings)
			requireFormationReason(t, got, snapshotv1alpha1.PodGroupReasonPodContractInvalid, tc.want)
			require.NoError(t, r.Get(t.Context(), client.ObjectKeyFromObject(pod), pod))
			assert.NotContains(t, pod.Annotations, podcontract.RestoreGroupUIDAnnotation)

			if tc.name == "with two destinations" {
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
func TestRestoreRegistrationValidatesCachedPods(t *testing.T) {
	for _, valid := range []bool{true, false} {
		t.Run(fmt.Sprintf("valid=%t", valid), func(t *testing.T) {
			attempt, objects := restoreRegistrationFixtures(t, "a")
			pod := restoreRegistrationPod(t, "a")
			if !valid {
				pod.Spec.Containers[0].StartupProbe = nil
			}
			obj, err := TrimPodForCache(pod.DeepCopy())
			require.NoError(t, err)
			r, _ := registrationReconciler(append(objects, attempt, obj.(client.Object))...)
			var reads int
			r.NonCacheReadClient = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if _, ok := obj.(*corev1.Pod); ok {
						reads++
					}
					return c.Get(ctx, key, obj, opts...)
				},
			})

			t.Log("Record and validate the cached Pod, then let the claim pass run")
			reconcileRegistration(t, r, attempt)
			reconcileRegistration(t, r, attempt)
			got := reconcileRegistration(t, r, attempt)
			require.NoError(t, r.Get(t.Context(), client.ObjectKeyFromObject(pod), pod))
			_, claimed := pod.Annotations[podcontract.RestoreGroupUIDAnnotation]
			assert.Equal(t, valid, claimed)
			if !valid {
				requireFormationReason(t, got, snapshotv1alpha1.PodGroupReasonPodContractInvalid, "startup gate")
			}
			assert.Zero(t, reads)
		})
	}
}

// TestRestoreRegistrationPreservesSavedMapping checks that a conflict is retried
// after observing the newer Pod and annotation edits cannot change a saved mapping.
func TestRestoreRegistrationPreservesSavedMapping(t *testing.T) {
	attempt, objs := restoreRegistrationFixtures(t, "a")
	pod := restoreRegistrationPod(t, "a")
	r, recorder := registrationReconciler(append(objs, attempt, pod)...)
	patched := false
	r.Client = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if !patched {
				patched = true
				current := &corev1.Pod{}
				require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(obj), current))
				current.Status.Phase = corev1.PodRunning
				require.NoError(t, c.Status().Update(ctx, current))
				current.Annotations[podcontract.RestoreContainerMapAnnotation] = "main=other"
				require.NoError(t, c.Update(ctx, current))
			}
			return c.Patch(ctx, obj, patch, opts...)
		},
	})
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
	attempt, objs := restoreRegistrationFixtures(t, "a")
	pod := restoreRegistrationPod(t, "a")
	pod.Spec.NodeName = "node-a"
	r, recorder := registrationReconciler(append(objs, attempt, pod)...)
	r.Client = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			require.Equal(t, client.ObjectKeyFromObject(pod), client.ObjectKeyFromObject(obj))
			require.NoError(t, c.Delete(ctx, pod))
			return c.Patch(ctx, obj, patch, opts...)
		},
	})
	key := client.ObjectKeyFromObject(attempt)
	reconcileRegistration(t, r, attempt)
	_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})

	require.True(t, apierrors.IsNotFound(err), "%v", err)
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
	attempt, objs := restoreRegistrationFixtures(t, "a")
	pod := restoreRegistrationPod(t, "a")
	r, recorder := registrationReconciler(append(objs, attempt, pod)...)
	r.Client = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
		Patch: func(_ context.Context, _ client.WithWatch, obj client.Object, _ client.Patch, _ ...client.PatchOption) error {
			return apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, obj.GetName(), errors.New("claim denied"))
		},
	})
	reconcileRegistration(t, r, attempt)
	_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(attempt)})
	require.True(t, apierrors.IsForbidden(err), "%v", err)
	assert.ErrorContains(t, err, "claim denied")
	assert.Empty(t, drainEvents(recorder), "the controller logs the returned API error")
}

// TestRestoreRegistrationPrunesOnlyLiveLoss checks a cache miss and then
// removal of the recorded UID at the API server.
func TestRestoreRegistrationPrunesOnlyLiveLoss(t *testing.T) {
	attempt, objs := restoreRegistrationFixtures(t, "a")
	started := metav1.Now()
	attempt.Status.FormationStartTime = &started
	pod := restoreRegistrationPod(t, "a")
	pod.Annotations[podcontract.RestoreGroupUIDAnnotation] = string(attempt.UID)
	attempt.Status.Pods = []snapshotv1alpha1.PodGroupRestorePod{
		{Name: pod.Name, UID: pod.UID, MemberID: "a", ContainerMappings: []snapshotv1alpha1.PodGroupRestoreContainerMapping{{Source: "main", Destination: "main"}}},
	}
	r, _ := registrationReconciler(append(objs, attempt)...)
	live, _ := registrationReconciler(append(objs, attempt, pod)...)
	r.NonCacheReadClient = live.Client

	got := reconcileRegistration(t, r, attempt)
	require.Len(t, got.Status.Pods, 1)
	assert.Equal(t, pod.UID, got.Status.Pods[0].UID)
	assert.True(t, got.Status.Pods[0].Claimed, "claim is observed from the live Pod on a cache miss")

	require.NoError(t, live.Delete(t.Context(), pod))
	got = reconcileRegistration(t, r, attempt)
	assert.Empty(t, got.Status.Pods)
	requireFormationReason(t, got, snapshotv1alpha1.PodGroupReasonMembersMissing, "waiting for members to join: a")

	replacement := restoreRegistrationPod(t, "a")
	replacement.UID = "replacement-uid"
	require.NoError(t, r.Create(t.Context(), replacement))
	r.NonCacheReadClient = r.Client
	got = reconcileRegistration(t, r, attempt)
	require.Len(t, got.Status.Pods, 1)
	assert.Equal(t, replacement.UID, got.Status.Pods[0].UID)
	assert.Equal(t, "a", got.Status.Pods[0].MemberID)
}

// TestRestoreRegistrationPrunesFinishedOrDeleting checks that cleanup can
// still observe confirmed losses after new registration has stopped.
func TestRestoreRegistrationPrunesFinishedOrDeleting(t *testing.T) {
	for _, state := range []string{snapshotv1alpha1.PodGroupConditionReady, snapshotv1alpha1.PodGroupConditionFailed, "Deleting"} {
		t.Run(state, func(t *testing.T) {
			attempt, objs := restoreRegistrationFixtures(t, "a", "b")
			pod, replacement := restoreRegistrationPod(t, "a"), restoreRegistrationPod(t, "b")
			if state == "Deleting" {
				now := metav1.Now()
				attempt.DeletionTimestamp = &now
				attempt.Finalizers = append(attempt.Finalizers, "example.com/hold")
			} else {
				attempt.Status.Conditions = []metav1.Condition{pgCondition(state, "Terminal")}
			}
			attempt.Status.Pods = []snapshotv1alpha1.PodGroupRestorePod{{Name: pod.Name, UID: pod.UID, MemberID: "a"}}
			r, _ := registrationReconciler(append(objs, attempt, replacement)...)
			live, _ := registrationReconciler(append(objs, attempt, replacement, pod)...)
			r.NonCacheReadClient = live.Client

			got := reconcileRegistration(t, r, attempt)
			assert.Equal(t, attempt.Status.Pods, got.Status.Pods, "the live unclaimed Pod survives a cache miss")
			assert.Equal(t, attempt.DeletionTimestamp.IsZero(), got.DeletionTimestamp.IsZero())
			conditions := got.Status.Conditions
			require.NoError(t, live.Delete(t.Context(), pod))
			got = reconcileRegistration(t, r, attempt)
			assert.Empty(t, got.Status.Pods, "the gone record is pruned and the new Pod is skipped")
			assert.Equal(t, conditions, got.Status.Conditions)
			assert.False(t, got.DeletionTimestamp.IsZero(), "cleanup requests deletion once all recorded Pods are gone")
			if state != "Deleting" {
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

func TestRestoreCleanupKeepsFinalizerWhenRecordedPodReadFails(t *testing.T) {
	attempt, objects := restoreRegistrationFixtures(t, "a")
	now := metav1.Now()
	attempt.DeletionTimestamp = &now
	attempt.Status.Pods = []snapshotv1alpha1.PodGroupRestorePod{{Name: "restore-a", UID: "uid-a", MemberID: "a"}}
	r, _ := registrationReconciler(append(objects, attempt)...)
	readErr := errors.New("live Pod lookup failed")
	failLivePodRead(r, client.ObjectKey{Namespace: attempt.Namespace, Name: "restore-a"}, readErr)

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
			attempt, objs := restoreRegistrationFixtures(t, "a")
			pod := restoreRegistrationPod(t, "a")
			attempt.Status.Pods = []snapshotv1alpha1.PodGroupRestorePod{{Name: pod.Name, UID: pod.UID, MemberID: "a"}}
			if started {
				now := metav1.Now()
				attempt.Status.FormationStartTime = &now
			}
			r, recorder := registrationReconciler(append(objs, attempt)...)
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
	attempt, objs := restoreRegistrationFixtures(t, "a")
	for i := range maxRestorePods {
		pod := declaredRestorePod("a")
		pod.Name = fmt.Sprintf("existing-%d", i)
		pod.UID = types.UID(pod.Name)
		pod.Annotations[podcontract.RestoreGroupUIDAnnotation] = string(attempt.UID)
		attempt.Status.Pods = append(attempt.Status.Pods, snapshotv1alpha1.PodGroupRestorePod{
			Name: pod.Name, UID: pod.UID, MemberID: "a", Claimed: true,
			ContainerMappings: []snapshotv1alpha1.PodGroupRestoreContainerMapping{{Source: "main", Destination: "main"}},
		})
		objs = append(objs, pod)
	}
	extra := restoreRegistrationPod(t, "a")
	r, _ := registrationReconciler(append(objs, attempt, extra)...)
	got := reconcileRegistration(t, r, attempt)
	require.Len(t, got.Status.Pods, maxRestorePods)
	requireFormationReason(t, got, snapshotv1alpha1.PodGroupReasonDuplicateMember, "the attempt can record at most 512 Pods")
	require.NoError(t, r.Get(t.Context(), client.ObjectKeyFromObject(extra), extra))
	assert.NotContains(t, extra.Annotations, podcontract.RestoreGroupUIDAnnotation)
}

// TestRestoreRegistrationPodWatch checks all three ways a Pod event maps to an attempt.
func TestRestoreRegistrationPodWatch(t *testing.T) {
	attempt, objs := restoreRegistrationFixtures(t, "a")
	pod := restoreRegistrationPod(t, "a")
	attempt.Status.Pods = []snapshotv1alpha1.PodGroupRestorePod{{Name: pod.Name, UID: pod.UID, MemberID: "a"}}
	r, _ := registrationReconciler(append(objs, attempt, pod)...)
	first := reconcile.Request{NamespacedName: client.ObjectKeyFromObject(attempt)}
	assert.Equal(t, []reconcile.Request{first}, r.podToGroupRestores(t.Context(), pod))
	pod.Annotations[podcontract.RestoreGroupUIDAnnotation] = string(attempt.UID)
	assert.Equal(t, []reconcile.Request{first}, r.podToGroupRestores(t.Context(), pod))
	pod.Labels["replica"] = "two"
	second := reconcile.Request{NamespacedName: client.ObjectKey{Namespace: pod.Namespace,
		Name: podGroupRestoreName("group", attempt.Spec.SnapshotRef.UID, "app=decode,replica=two")}}
	assert.ElementsMatch(t, []reconcile.Request{first, second}, r.podToGroupRestores(t.Context(), pod))
}

func TestRestorePodWatchUsesRecordedUID(t *testing.T) {
	attempt, _ := restoreRegistrationFixtures(t, "a")
	pod := restoreRegistrationPod(t, "a")
	attempt.Status.Pods = []snapshotv1alpha1.PodGroupRestorePod{{Name: pod.Name, UID: pod.UID, MemberID: "a"}}
	r, _ := registrationReconciler(attempt)
	want := []reconcile.Request{{NamespacedName: client.ObjectKeyFromObject(attempt)}}
	assert.Equal(t, want, r.podToGroupRestores(t.Context(), pod), "the snapshot is gone")
	pod.Annotations = nil
	assert.Equal(t, want, r.podToGroupRestores(t.Context(), pod), "the declaration was removed")
	pod.UID = "replacement"
	assert.Empty(t, r.podToGroupRestores(t.Context(), pod), "a same-name replacement has a different UID")
}

func TestRestorePodWatchStartsClockForRecordedPodWithoutDeclaration(t *testing.T) {
	attempt, objects := restoreRegistrationFixtures(t, "a")
	pod := restoreRegistrationPod(t, "a")
	attempt.Status.Pods = []snapshotv1alpha1.PodGroupRestorePod{{Name: pod.Name, UID: pod.UID, MemberID: "a"}}
	r, _ := registrationReconciler(append(objects, attempt, pod)...)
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
	attempt, objects := restoreRegistrationFixtures(t, "a")
	pod := restoreRegistrationPod(t, "a")
	key := client.ObjectKeyFromObject(attempt)
	podKey := client.ObjectKeyFromObject(pod)
	r, recorder := registrationReconciler(append(objects, attempt, pod)...)
	api := r.Client
	cache, _ := registrationReconciler()
	r.Client = interceptor.NewClient(api.(client.WithWatch), interceptor.Funcs{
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
	creator := &PodGroupRestoreCreator{
		Client: r.Client, NonCacheReadClient: api, Recorder: recorder,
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
	require.Equal(t, []reconcile.Request{req}, creator.restoreDeleted(t.Context(), deleting))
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
