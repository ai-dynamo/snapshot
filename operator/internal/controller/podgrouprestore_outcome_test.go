// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// writeRestoreReport updates the member's conditions on the status subresource.
func writeRestoreReport(t *testing.T, c client.Client, pod *corev1.Pod, conditions ...corev1.PodCondition) {
	t.Helper()
	require.NoError(t, c.Get(t.Context(), client.ObjectKeyFromObject(pod), pod))
	pod.Status.Conditions = conditions
	require.NoError(t, c.Status().Update(t.Context(), pod))
}

// requireRestoreOutcome checks a recorded group condition.
func requireRestoreOutcome(t *testing.T, restore *snapshotv1alpha1.PodGroupRestore, kind, reason string) {
	t.Helper()
	cond := requirePodGroupCondition(t, restore.Status.Conditions, kind)
	assert.Equal(t, metav1.ConditionTrue, cond.Status)
	assert.Equal(t, reason, cond.Reason)
}

// TestRestorePinsAllMembersInOneWrite verifies all pins come from the live
// Pods and appear together in one status patch.
func TestRestorePinsAllMembersInOneWrite(t *testing.T) {
	fixture := newRestoreFixture(t, []string{"b", "a"}, withRunningRestorePods)
	restore := fixture.attempt
	objects := fixture.objects()
	forming, _ := restoreReconciler(objects...)
	formed := reconcileRegistration(t, forming, restore)

	// Use an independent live reader with different addresses and IDs.
	liveFixture := newRestoreFixture(t, []string{"b", "a"}, withFormedRestore)
	liveRestore := liveFixture.attempt
	liveObjects := liveFixture.objects()
	livePods := liveFixture.pods
	for i, pod := range livePods {
		pod.Status.PodIP = fmt.Sprintf("192.0.2.%d", i+1)
		pod.Status.ContainerStatuses[0].ContainerID = "containerd://live-" + pod.Name
	}
	require.Equal(t, formed.UID, liveRestore.UID)
	require.Len(t, formed.Status.Members, len(livePods))

	checkPins := func(members []snapshotv1alpha1.PodGroupRestoreMemberStatus) {
		t.Helper()
		require.Len(t, members, len(livePods))
		for i, member := range members {
			pod := livePods[i]
			assert.Equal(t, formed.Status.Members[i].ID, member.ID)
			assert.Equal(t, snapshotv1alpha1.ObjectIdentity{Name: pod.Name, UID: pod.UID}, member.Pod)
			assert.Equal(t, snapshotv1alpha1.RestorePhaseAdmitted, member.Phase)
			assert.Equal(t, pod.Spec.NodeName, member.NodeName)
			assert.Equal(t, pod.Status.PodIP, member.TargetPodIP)
			assert.Equal(t, []snapshotv1alpha1.PodGroupRestoreContainerStatus{{
				Name: "main", ContainerID: pod.Status.ContainerStatuses[0].ContainerID,
			}}, member.Containers)
		}
	}

	api := restoreStore(liveObjects...)
	var statusWrites [][]byte
	var subresources []string
	cache := interceptor.NewClient(forming.Client.(client.WithWatch), interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, subresource string, obj client.Object,
			patch client.Patch, opts ...client.SubResourcePatchOption,
		) error {
			data, err := patch.Data(obj)
			if err != nil {
				return err
			}
			statusWrites = append(statusWrites, data)
			subresources = append(subresources, subresource)
			return c.SubResource(subresource).Patch(ctx, obj, patch, opts...)
		},
	})
	r, _ := restoreReconcilerWithClients(cache, api)
	pinned := reconcileRegistration(t, r, formed)
	require.Equal(t, []string{"status"}, subresources)
	require.Len(t, statusWrites, 1)
	var write snapshotv1alpha1.PodGroupRestore
	require.NoError(t, json.Unmarshal(statusWrites[0], &write))
	checkPins(write.Status.Members)
	checkPins(pinned.Status.Members)
	assert.Equal(t, formed.Status.FormedTime, pinned.Status.FormedTime)
	cond := requirePodGroupCondition(t, pinned.Status.Conditions, snapshotv1alpha1.PodGroupConditionAdmitted)
	assert.Equal(t, metav1.ConditionFalse, cond.Status)
	assert.Equal(t, snapshotv1alpha1.PodGroupReasonAdmitting, cond.Reason)
}

func TestRestoreFirstPinsRefusedWhenLiveReadCrossesDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fixture := newRestoreFixture(t, []string{"a", "b"}, withFormedRestore)
		restore := fixture.attempt
		objects := fixture.objects()
		pods := fixture.pods
		deadline := time.Now().Truncate(time.Second).Add(3 * time.Second)
		formed := metav1.NewTime(deadline.Add(-time.Duration(restore.Spec.DeadlineSeconds) * time.Second))
		restore.Status.FormationStartTime, restore.Status.FormedTime = &formed, &formed
		podReads := 0
		var firstRead time.Time
		store := restoreStore(objects...)
		observedAPI := interceptor.NewClient(store, interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*corev1.Pod); ok {
					podReads++
					if podReads == 1 {
						firstRead = time.Now()
					}
					if key.Name == pods[1].Name {
						time.Sleep(time.Until(deadline.Add(20 * time.Millisecond)))
					}
				}
				return c.Get(ctx, key, obj, opts...)
			},
		})
		r, _ := restoreReconcilerWithClients(store, observedAPI)

		got := reconcileRegistration(t, r, restore)

		require.Equal(t, len(pods), podReads)
		assert.True(t, firstRead.Before(deadline), "live confirmation starts before expiry")
		require.False(t, time.Now().Before(deadline), "live confirmation crosses the deadline")
		for _, member := range got.Status.Members {
			assert.Empty(t, member.NodeName)
			assert.Empty(t, member.Containers)
			assert.Empty(t, member.TargetPodIP)
			assert.Equal(t, snapshotv1alpha1.RestorePhaseFailed, member.Phase)
			assert.Equal(t, snapshotv1alpha1.PodGroupReasonDeadlineExceeded, member.Reason)
		}
		requireRestoreOutcome(t, got, snapshotv1alpha1.PodGroupConditionFailed, snapshotv1alpha1.PodGroupReasonDeadlineExceeded)
	})
}

// TestRestoreSnapshotCheckedBeforePins covers missing, replaced, unready and
// deleting snapshots at the pinning boundary.
func TestRestoreSnapshotCheckedBeforePins(t *testing.T) {
	lateRecord := snapshotv1alpha1.PodGroupRestorePod{
		Name: "restore-a-late", UID: "late-uid", MemberID: "a",
		ContainerMappings: []snapshotv1alpha1.PodGroupRestoreContainerMapping{{Source: "main", Destination: "main"}},
	}
	for _, tc := range []struct {
		name, reason          string
		change                func(*restoreFixture)
		cacheUnready, latePod bool
		wantLatePods          []snapshotv1alpha1.PodGroupRestorePod
	}{
		{name: "gone", reason: snapshotv1alpha1.PodGroupReasonRefused, change: func(f *restoreFixture) { f.snapshot = nil }},
		{name: "replaced", reason: snapshotv1alpha1.PodGroupReasonRefused, change: func(f *restoreFixture) { f.snapshot.UID = "replacement" }},
		{name: "unready", reason: snapshotv1alpha1.PodGroupReasonArtifactUnavailable, change: func(f *restoreFixture) { f.snapshot.Status.Conditions = nil }},
		{name: "deleting but held", reason: "", change: func(f *restoreFixture) { f.snapshot.DeletionTimestamp = ptr.To(metav1.Now()) }},
		{name: "cached refusal clears", cacheUnready: true},
		{name: "reuse registration identity", latePod: true, wantLatePods: []snapshotv1alpha1.PodGroupRestorePod{lateRecord}},
		{name: "deleting source with late registration", latePod: true,
			change: func(f *restoreFixture) { f.snapshot.DeletionTimestamp = ptr.To(metav1.Now()) }},
		{name: "missing source with late registration", latePod: true, reason: snapshotv1alpha1.PodGroupReasonRefused,
			change: func(f *restoreFixture) { f.snapshot = nil }},
		{name: "replaced source with late registration", latePod: true, reason: snapshotv1alpha1.PodGroupReasonRefused,
			change: func(f *restoreFixture) { f.snapshot.UID = "replacement" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Log("Compare a formed restore with the current source snapshot before pinning")
			cached := newRestoreFixture(t, []string{"a"}, withFormedRestore)
			live := newRestoreFixture(t, []string{"a"}, withFormedRestore)
			if tc.change != nil {
				tc.change(&live)
			}
			if tc.cacheUnready {
				cached.snapshot.Status.Conditions = nil
			}
			restore := cached.attempt
			cachedObjects, liveObjects := cached.objects(), live.objects()
			if tc.latePod {
				late := restoreTargetPod(t, "a")
				late.Name, late.UID = lateRecord.Name, lateRecord.UID
				cachedObjects = append(cachedObjects, late)
				liveObjects = append(liveObjects, late.DeepCopy())
			}
			reads := 0
			cache, api := restoreClients(cachedObjects, liveObjects)
			observedAPI := interceptor.NewClient(api, interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if _, ok := obj.(*snapshotv1alpha1.PodGroupSnapshot); ok {
						reads++
					}
					return c.Get(ctx, key, obj, opts...)
				},
			})
			r, _ := restoreReconcilerWithClients(cache, observedAPI)

			got := reconcileRegistration(t, r, restore)
			assert.Equal(t, 1, reads, "one current snapshot is enough before pins")
			wantPods := slices.Concat(restore.Status.Pods, tc.wantLatePods)
			assert.ElementsMatch(t, wantPods, got.Status.Pods)
			require.Len(t, got.Status.Members, 1)
			if tc.reason == "" {
				assert.True(t, restoreHasPins(&got.Status))
				assert.Equal(t, snapshotv1alpha1.RestorePhaseAdmitted, got.Status.Members[0].Phase)
			} else {
				requireRestoreOutcome(t, got, snapshotv1alpha1.PodGroupConditionFailed, tc.reason)
				assert.Equal(t, tc.reason, got.Status.Members[0].Reason)
				assert.False(t, restoreHasPins(&got.Status))
			}
		})
	}
}

// TestRestoreOutcomeAfterPinsUsesMemberReports exercises a late source change
// and a member that starts and fails before either report is observed.
func TestRestoreOutcomeAfterPinsUsesMemberReports(t *testing.T) {
	fixture := newRestoreFixture(t, []string{"a"}, withFormedRestore)
	restore := fixture.attempt
	objects := fixture.objects()
	pods := fixture.pods
	store := restoreStore(objects...)
	var sourceReads []client.ObjectKey
	cache := interceptor.NewClient(store, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			switch obj.(type) {
			case *snapshotv1alpha1.PodGroupSnapshot, *snapshotv1alpha1.PodGroupSnapshotContent:
				sourceReads = append(sourceReads, key)
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	r, _ := restoreReconcilerWithClients(cache, cache)
	pinned := reconcileRegistration(t, r, restore)
	require.True(t, restoreHasPins(&pinned.Status))
	snapshot := fixture.snapshot
	require.NoError(t, r.Get(t.Context(), client.ObjectKeyFromObject(snapshot), snapshot))
	snapshot.Status.Conditions = nil
	require.NoError(t, r.Status().Update(t.Context(), snapshot))

	sourceReads = nil
	got := reconcileRegistration(t, r, restore)
	assert.Nil(t, meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed))
	assert.Equal(t, pinned.Status.Members, got.Status.Members)

	writeRestoreReport(t, r.Client, pods[0], restoreStartedReport(), restoreFailedReport())
	got = reconcileRegistration(t, r, restore)
	requireRestoreOutcome(t, got, snapshotv1alpha1.PodGroupConditionAdmitted, snapshotv1alpha1.PodGroupReasonCommitted)
	requireRestoreOutcome(t, got, snapshotv1alpha1.PodGroupConditionFailed, snapshotv1alpha1.PodGroupReasonMemberFailed)
	assert.Equal(t, snapshotv1alpha1.RestorePhaseFailed, got.Status.Members[0].Phase)
	assert.Equal(t, podcontract.RestoreReasonFailed, got.Status.Members[0].Reason)
	require.NotNil(t, got.Status.Members[0].StartedAt)
	assert.True(t, ptr.To(testMemberStartTime()).Equal(got.Status.Members[0].StartedAt))
	assert.Empty(t, sourceReads, "status is derived from member reports after pins")
}

// TestRestoreLosesBoundPod checks loss before pins and eviction after pins.
func TestRestoreLosesBoundPod(t *testing.T) {
	for _, tc := range []struct {
		name        string
		replacement bool
	}{
		{name: "lost"},
		{name: "replaced", replacement: true},
	} {
		t.Run(tc.name+" before pinning", func(t *testing.T) {
			fixture := newRestoreFixture(t, []string{"a", "b"}, withFormedRestore)
			restore := fixture.attempt
			objects := fixture.objects()
			pods := fixture.pods
			r, _ := restoreReconciler(objects...)
			require.NoError(t, r.Delete(t.Context(), pods[0]))
			if tc.replacement {
				replacement := pods[0].DeepCopy()
				replacement.UID, replacement.ResourceVersion = "replacement", ""
				delete(replacement.Annotations, podcontract.RestoreGroupUIDAnnotation)
				require.NoError(t, r.Create(t.Context(), replacement))
			}
			got := reconcileRegistration(t, r, restore)
			requireRestoreOutcome(t, got, snapshotv1alpha1.PodGroupConditionFailed, snapshotv1alpha1.PodGroupReasonTargetPodDeleted)
			assert.Equal(t, snapshotv1alpha1.PodGroupReasonTargetPodDeleted, got.Status.Members[0].Reason)
			assert.Equal(t, pods[0].UID, got.Status.Members[0].Pod.UID)
			assert.False(t, restoreHasPins(&got.Status))
		})
	}
	t.Run("evicted after pinning", func(t *testing.T) {
		fixture := newRestoreFixture(t, []string{"a", "b"}, withFormedRestore)
		restore := fixture.attempt
		objects := fixture.objects()
		pods := fixture.pods
		r, _ := restoreReconciler(objects...)
		pinned := reconcileRegistration(t, r, restore)
		require.True(t, restoreHasPins(&pinned.Status))
		writeRestoreReport(t, r.Client, pods[1], restoreStartedReport())
		require.NoError(t, r.Get(t.Context(), client.ObjectKeyFromObject(pods[0]), pods[0]))
		pods[0].Status.Phase, pods[0].Status.Reason = corev1.PodFailed, "Evicted"
		require.NoError(t, r.Status().Update(t.Context(), pods[0]))

		got := reconcileRegistration(t, r, restore)
		requireRestoreOutcome(t, got, snapshotv1alpha1.PodGroupConditionFailed, snapshotv1alpha1.PodGroupReasonMemberFailed)
		assert.Equal(t, snapshotv1alpha1.PodGroupReasonTargetPodDeleted, got.Status.Members[0].Reason)
		assert.Equal(t, snapshotv1alpha1.RestorePhaseRestoring, got.Status.Members[1].Phase)
		assert.Nil(t, got.Status.Members[0].StartedAt, "a lost Pod can hide a start")
	})
}

// TestRestoreOutcomeConfirmsLiveReport checks that a cache miss cannot
// discard the release already reported by the bound Pod at the API server.
func TestRestoreOutcomeConfirmsLiveReport(t *testing.T) {
	fixture := newRestoreFixture(t, []string{"a"}, withFormedRestore)
	restore := fixture.attempt
	objects := fixture.objects()
	pods := fixture.pods
	live, _ := restoreReconciler(objects...)
	pinned := reconcileRegistration(t, live, restore)
	require.True(t, restoreHasPins(&pinned.Status))
	writeRestoreReport(t, live.Client, pods[0], restoreStartedReport(), restoreReleasedReport())
	cache, _ := restoreReconcilerWithClients(restoreStore(pinned), live.Client)

	got := reconcileRegistration(t, cache, restore)
	requireRestoreOutcome(t, got, snapshotv1alpha1.PodGroupConditionReady, string(snapshotv1alpha1.RestorePhaseReleased))
	require.Len(t, got.Status.Pods, 1)
	assert.Equal(t, pods[0].UID, got.Status.Pods[0].UID)
	require.NotNil(t, got.Status.Members[0].StartedAt)
	assert.True(t, ptr.To(testMemberStartTime()).Equal(got.Status.Members[0].StartedAt))
}

func TestRestoreOutcomeLiveReadCrossesDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fixture := newRestoreFixture(t, []string{"a", "b"}, withFormedRestore)
		attempt := fixture.attempt
		objects := fixture.objects()
		pods := fixture.pods
		r, _ := restoreReconciler(objects...)
		pinned := reconcileRegistration(t, r, attempt)
		require.True(t, restoreHasPins(&pinned.Status))
		// The cache misses both fixed Pods, so the loss confirmation reads their reports.
		writeRestoreReport(t, r.Client, pods[1], restoreStartedReport(), restoreReleasedReport())
		deadline := time.Now().Truncate(time.Second).Add(3 * time.Second)
		formed := metav1.NewTime(deadline.Add(-time.Duration(pinned.Spec.DeadlineSeconds) * time.Second))
		pinned.Status.FormationStartTime, pinned.Status.FormedTime = &formed, &formed
		require.NoError(t, r.Status().Update(t.Context(), pinned))
		cache := r.Client
		podReads := make(map[string]int)
		var releasedAt time.Time
		observedCache := interceptor.NewClient(cache.(client.WithWatch), interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*corev1.Pod); ok {
					podReads[key.Name]++
					if podReads[key.Name] > 1 {
						return apierrors.NewNotFound(corev1.Resource("pods"), key.Name)
					}
				}
				return c.Get(ctx, key, obj, opts...)
			},
		})
		observedAPI := interceptor.NewClient(cache.(client.WithWatch), interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if err := c.Get(ctx, key, obj, opts...); err != nil {
					return err
				}
				if _, ok := obj.(*corev1.Pod); ok {
					switch key.Name {
					case pods[0].Name:
						// A releases after its report was read, but before the deadline.
						released := obj.(*corev1.Pod).DeepCopy()
						released.Status.Conditions = []corev1.PodCondition{restoreStartedReport(), restoreReleasedReport()}
						if err := c.Status().Update(ctx, released); err != nil {
							return err
						}
						releasedAt = time.Now()
					case pods[1].Name:
						time.Sleep(time.Until(deadline.Add(20 * time.Millisecond)))
					}
				}
				return nil
			},
		})
		r, _ = restoreReconcilerWithClients(observedCache, observedAPI)

		key := client.ObjectKeyFromObject(attempt)
		result, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
		require.NoError(t, err)
		assert.Equal(t, time.Nanosecond, result.RequeueAfter, "the next pass can observe the release immediately")
		got := &snapshotv1alpha1.PodGroupRestore{}
		require.NoError(t, r.Get(t.Context(), key, got))

		require.False(t, releasedAt.IsZero())
		require.True(t, releasedAt.Before(deadline), "A's release lands before the deadline")
		require.False(t, time.Now().Before(deadline), "the live confirmation crossed the deadline")
		assert.Nil(t, meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed))
		assert.Equal(t, snapshotv1alpha1.RestorePhaseAdmitted, got.Status.Members[0].Phase)
		assert.Equal(t, snapshotv1alpha1.RestorePhaseReleased, got.Status.Members[1].Phase)

		r, _ = restoreReconcilerWithClients(cache, cache)
		got = reconcileRegistration(t, r, attempt)
		assert.Equal(t, snapshotv1alpha1.RestorePhaseReleased, got.Status.Members[0].Phase)
		requireRestoreOutcome(t, got, snapshotv1alpha1.PodGroupConditionReady, string(snapshotv1alpha1.RestorePhaseReleased))
	})
}

func TestRestoreOutcomeSurvivesRegistrationReadErrors(t *testing.T) {
	for _, tc := range []struct {
		name                                                          string
		expired, latePod, snapshotRead, retiredPodRead, candidateList bool
	}{
		{name: "late registration snapshot read", latePod: true, snapshotRead: true},
		{name: "late registration snapshot read at deadline", expired: true, latePod: true, snapshotRead: true},
		{name: "recorded Pod read at deadline", expired: true, retiredPodRead: true},
		{name: "recorded Pod read with a new candidate at deadline", expired: true, latePod: true, retiredPodRead: true},
		{name: "candidate list at deadline", expired: true, latePod: true, candidateList: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Log("Pin two members and report that the first member has released")
			fixture := newRestoreFixture(t, []string{"a", "b"}, withFormedRestore)
			restore := fixture.attempt
			store := restoreStore(fixture.objects()...)
			retired := snapshotv1alpha1.PodGroupRestorePod{Name: "restore-b-retired", UID: "uid-b-retired", MemberID: "b"}
			readErr := errors.New("registration read unavailable")
			inject := false
			api := interceptor.NewClient(store, interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if _, ok := obj.(*corev1.Pod); ok && inject && tc.retiredPodRead && key.Name == retired.Name {
						return readErr
					}
					return c.Get(ctx, key, obj, opts...)
				},
			})
			cache := interceptor.NewClient(store, interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if _, ok := obj.(*snapshotv1alpha1.PodGroupSnapshot); ok && inject && tc.snapshotRead {
						return readErr
					}
					return c.Get(ctx, key, obj, opts...)
				},
				List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
					if _, ok := list.(*corev1.PodList); ok && inject && tc.candidateList {
						return readErr
					}
					return c.List(ctx, list, opts...)
				},
			})
			r, _ := restoreReconcilerWithClients(cache, api)
			pinned := reconcileRegistration(t, r, restore)
			require.True(t, restoreHasPins(&pinned.Status))
			writeRestoreReport(t, r.Client, fixture.pods[0], restoreStartedReport(), restoreReleasedReport())

			if tc.expired {
				past := metav1.NewTime(time.Now().Add(-2 * time.Hour))
				pinned.Status.FormationStartTime, pinned.Status.FormedTime = &past, &past
			}
			if tc.retiredPodRead {
				pinned.Status.Pods = append(pinned.Status.Pods, retired)
			}
			require.NoError(t, r.Status().Update(t.Context(), pinned))
			late := restoreTargetPod(t, "b")
			late.Name, late.UID = "restore-b-late", "uid-b-late"
			if tc.latePod {
				require.NoError(t, r.Create(t.Context(), late))
			}
			inject = true

			t.Log("Preserve registrations and record the fixed members' outcomes despite the error")
			key := client.ObjectKeyFromObject(restore)
			_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
			require.ErrorIs(t, err, readErr)
			got := &snapshotv1alpha1.PodGroupRestore{}
			require.NoError(t, r.Get(t.Context(), key, got))
			assert.Equal(t, pinned.Status.Pods, got.Status.Pods)
			require.Len(t, got.Status.Members, 2)
			assert.Equal(t, snapshotv1alpha1.RestorePhaseReleased, got.Status.Members[0].Phase)
			assert.Equal(t, ptr.To(int32(1)), got.Status.ReleasedMembers)
			if tc.expired {
				requireRestoreOutcome(t, got, snapshotv1alpha1.PodGroupConditionFailed, snapshotv1alpha1.PodGroupReasonDeadlineExceeded)
				assert.Equal(t, snapshotv1alpha1.RestorePhaseFailed, got.Status.Members[1].Phase)
				assert.Equal(t, snapshotv1alpha1.PodGroupReasonDeadlineExceeded, got.Status.Members[1].Reason)
			} else {
				assert.Nil(t, meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed))
				assert.Equal(t, snapshotv1alpha1.RestorePhaseAdmitted, got.Status.Members[1].Phase)
			}
			if tc.latePod {
				require.NoError(t, r.Get(t.Context(), client.ObjectKeyFromObject(late), late))
				assert.NotContains(t, late.Annotations, podcontract.RestoreGroupUIDAnnotation)
			}
		})
	}
}

func TestRestoreOutcomeRequiresAllFixedMemberReads(t *testing.T) {
	fixture := newRestoreFixture(t, []string{"a", "b"}, withFormedRestore)
	attempt := fixture.attempt
	objects := fixture.objects()
	pods := fixture.pods
	store := restoreStore(objects...)
	readErr := errors.New("read fixed member from API server")
	inject := false
	api := interceptor.NewClient(store, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*corev1.Pod); ok && inject && key == client.ObjectKeyFromObject(pods[1]) {
				return readErr
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	r, _ := restoreReconcilerWithClients(store, api)
	pinned := reconcileRegistration(t, r, attempt)
	require.True(t, restoreHasPins(&pinned.Status))
	past := metav1.NewTime(time.Now().Add(-2 * time.Hour).Truncate(time.Second))
	pinned.Status.FormationStartTime, pinned.Status.FormedTime = &past, &past
	require.NoError(t, r.Status().Update(t.Context(), pinned))
	writeRestoreReport(t, r.Client, pods[0], restoreStartedReport(), restoreReleasedReport())
	inject = true

	key := client.ObjectKeyFromObject(attempt)
	_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})

	require.ErrorIs(t, err, readErr)
	got := &snapshotv1alpha1.PodGroupRestore{}
	require.NoError(t, r.Get(t.Context(), key, got))
	assert.Equal(t, pinned.ResourceVersion, got.ResourceVersion, "the failed live confirmation leaves status as saved")
	assert.Equal(t, pinned.Status, got.Status)
}

// TestRestoreTerminalOutcomeSurvivesScaleDown keeps Ready or the first
// failure when members disappear, including a peer released before failure.
func TestRestoreTerminalOutcomeSurvivesScaleDown(t *testing.T) {
	for _, peerFails := range []bool{false, true} {
		name := "Ready"
		if peerFails {
			name = "Failed"
		}
		t.Run(name, func(t *testing.T) {
			fixture := newRestoreFixture(t, []string{"a", "b"}, withFormedRestore)
			restore := fixture.attempt
			objects := fixture.objects()
			pods := fixture.pods
			r, _ := restoreReconciler(objects...)
			pinned := reconcileRegistration(t, r, restore)
			require.True(t, restoreHasPins(&pinned.Status))
			writeRestoreReport(t, r.Client, pods[0], restoreStartedReport(), restoreReleasedReport())
			partial := reconcileRegistration(t, r, restore)
			assert.Equal(t, int32(2), partial.Status.TotalMembers)
			assert.Equal(t, ptr.To(int32(2)), partial.Status.JoinedMembers)
			assert.Equal(t, ptr.To(int32(1)), partial.Status.ReleasedMembers)
			assert.False(t, podGroupRestoreFinished(&partial.Status))

			peer := restoreReleasedReport()
			if peerFails {
				peer = restoreFailedReport()
			}
			writeRestoreReport(t, r.Client, pods[1], restoreStartedReport(), peer)
			finished := reconcileRegistration(t, r, restore)
			assert.True(t, podGroupRestoreFinished(&finished.Status))
			assert.Equal(t, snapshotv1alpha1.RestorePhaseReleased, finished.Status.Members[0].Phase)
			assert.Nil(t, meta.FindStatusCondition(finished.Status.Conditions, "Released"))
			if peerFails {
				requireRestoreOutcome(t, finished, snapshotv1alpha1.PodGroupConditionFailed, snapshotv1alpha1.PodGroupReasonMemberFailed)
				assert.Equal(t, snapshotv1alpha1.RestorePhaseFailed, finished.Status.Members[1].Phase)
				assert.Equal(t, ptr.To(int32(1)), finished.Status.ReleasedMembers)
			} else {
				requireRestoreOutcome(t, finished, snapshotv1alpha1.PodGroupConditionReady, string(snapshotv1alpha1.RestorePhaseReleased))
				assert.Equal(t, ptr.To(int32(2)), finished.Status.ReleasedMembers)
			}

			for _, pod := range pods {
				require.NoError(t, r.Delete(t.Context(), pod))
			}
			got := reconcileRegistration(t, r, restore)
			assert.Empty(t, got.Status.Pods)
			assert.Equal(t, finished.Status.Members, got.Status.Members)
			assert.Equal(t, finished.Status.Conditions, got.Status.Conditions)
			assert.Equal(t, finished.Status.TotalMembers, got.Status.TotalMembers)
			assert.Equal(t, finished.Status.JoinedMembers, got.Status.JoinedMembers)
			assert.Equal(t, finished.Status.ReleasedMembers, got.Status.ReleasedMembers)
		})
	}
}

// TestRestoreDeadlineStartsAtFormation uses an old creation time and
// verifies that expiry is governed solely by the persisted formedTime.
func TestRestoreDeadlineStartsAtFormation(t *testing.T) {
	for _, expired := range []bool{false, true} {
		fixture := newRestoreFixture(t, []string{"a"}, withFormedRestore)
		restore := fixture.attempt
		objects := fixture.objects()
		restore.CreationTimestamp = metav1.NewTime(time.Now().Add(-24 * time.Hour))
		restore.Spec.DeadlineSeconds = 60
		if expired {
			*restore.Status.FormedTime = metav1.NewTime(time.Now().Add(-time.Minute))
		}
		r, _ := restoreReconciler(objects...)
		res, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(restore)})
		require.NoError(t, err)
		require.NoError(t, r.Get(t.Context(), client.ObjectKeyFromObject(restore), restore))
		if expired {
			requireRestoreOutcome(t, restore, snapshotv1alpha1.PodGroupConditionFailed, snapshotv1alpha1.PodGroupReasonDeadlineExceeded)
			assert.Equal(t, snapshotv1alpha1.PodGroupReasonDeadlineExceeded, restore.Status.Members[0].Reason)
			assert.False(t, restoreHasPins(&restore.Status))
			assert.Zero(t, res.RequeueAfter)
		} else {
			assert.True(t, restoreHasPins(&restore.Status))
			assert.Greater(t, res.RequeueAfter, time.Duration(0))
			assert.LessOrEqual(t, res.RequeueAfter, time.Minute)
		}
	}
}

// TestRestoreDeletionFinalizer waits for active members to finish and holds
// pinned and unpinned attempts until their recorded Pods are gone.
func TestRestoreDeletionFinalizer(t *testing.T) {
	for _, pin := range []bool{false, true} {
		fixture := newRestoreFixture(t, []string{"a", "b"}, withFormedRestore)
		restore := fixture.attempt
		objects := fixture.objects()
		pods := fixture.pods
		restore.Finalizers = append(restore.Finalizers, "example.com/hold")
		r, _ := restoreReconciler(objects...)
		if pin {
			pinned := reconcileRegistration(t, r, restore)
			require.True(t, restoreHasPins(&pinned.Status))
			writeRestoreReport(t, r.Client, pods[0], restoreStartedReport(), restoreFailedReport())
			writeRestoreReport(t, r.Client, pods[1], restoreStartedReport())
			failed := reconcileRegistration(t, r, restore)
			requireRestoreOutcome(t, failed, snapshotv1alpha1.PodGroupConditionFailed, snapshotv1alpha1.PodGroupReasonMemberFailed)
			assert.False(t, podGroupRestoreFinished(&failed.Status))
		}
		t.Log("Mark the attempt for deletion while its Pods remain")
		require.NoError(t, r.Delete(t.Context(), restore))
		got := reconcileRegistration(t, r, restore)
		if pin {
			assert.Contains(t, got.Finalizers, snapshotv1alpha1.PodGroupInUseFinalizer)
			assert.Equal(t, snapshotv1alpha1.RestorePhaseRestoring, got.Status.Members[1].Phase)
			writeRestoreReport(t, r.Client, pods[1], restoreStartedReport(), restoreFailedReport())
			got = reconcileRegistration(t, r, restore)
			requireRestoreOutcome(t, got, snapshotv1alpha1.PodGroupConditionFailed, snapshotv1alpha1.PodGroupReasonMemberFailed)
		} else {
			requireRestoreOutcome(t, got, snapshotv1alpha1.PodGroupConditionFailed, snapshotv1alpha1.PodGroupReasonCancelled)
			assert.False(t, restoreHasPins(&got.Status))
		}
		t.Log("Verify the finalizer stays until the recorded Pods are deleted")
		assert.Contains(t, got.Finalizers, snapshotv1alpha1.PodGroupInUseFinalizer)
		for _, pod := range pods {
			require.NoError(t, r.Delete(t.Context(), pod))
		}
		got = reconcileRegistration(t, r, restore)
		assert.Equal(t, []string{"example.com/hold"}, got.Finalizers)
	}
}

// TestRestoreMemberTable checks the reports that advance or end a member.
func TestRestoreMemberTable(t *testing.T) {
	const (
		pending   = snapshotv1alpha1.RestorePhasePending
		admitted  = snapshotv1alpha1.RestorePhaseAdmitted
		restoring = snapshotv1alpha1.RestorePhaseRestoring
		released  = snapshotv1alpha1.RestorePhaseReleased
		failed    = snapshotv1alpha1.RestorePhaseFailed
	)
	restored := func(reason string) []corev1.PodCondition {
		return []corev1.PodCondition{{
			Type: podcontract.RestoredCondition, Status: corev1.ConditionFalse,
			Reason: reason, Message: "agent report",
		}}
	}
	groupFailure := corev1.PodCondition{Type: podcontract.GroupRestoreFailedCondition,
		Status: corev1.ConditionTrue, Reason: snapshotv1alpha1.PodGroupReasonCoordinatorLost, Message: "coordinator"}
	for _, tc := range []struct {
		name           string
		previous, want snapshotv1alpha1.RestorePhase
		conditions     []corev1.PodCondition
		gone           bool
		reason         string
		message        string
	}{
		{name: "waiting for pins", previous: pending, want: pending},
		{name: "no report", previous: admitted, want: admitted},
		{name: "start", previous: admitted, conditions: []corev1.PodCondition{restoreStartedReport()}, want: restoring},
		{name: "release", previous: restoring, conditions: []corev1.PodCondition{restoreReleasedReport()}, want: released},
		{name: "failure", previous: admitted, conditions: []corev1.PodCondition{restoreFailedReport()},
			want: failed, reason: podcontract.RestoreReasonFailed},
		{name: "incompatible", previous: admitted, conditions: []corev1.PodCondition{{
			Type: podcontract.RestoredCondition, Status: corev1.ConditionFalse, Reason: podcontract.RestoreReasonIncompatible,
		}}, want: failed, reason: podcontract.RestoreReasonIncompatible},
		{name: "group failure detail", previous: admitted, conditions: []corev1.PodCondition{restoreFailedReport(), groupFailure},
			want: failed, reason: groupFailure.Reason},
		{name: "group detail alone", previous: admitted, conditions: []corev1.PodCondition{groupFailure}, want: admitted},
		{name: "waiting report", previous: admitted, conditions: []corev1.PodCondition{{
			Type: podcontract.RestoredCondition, Status: corev1.ConditionFalse, Reason: podcontract.RestoreReasonGroupPending,
		}, groupFailure}, want: admitted},
		{name: "in progress", previous: admitted, conditions: append(restored(podcontract.RestoreReasonInProgress), restoreStartedReport()), want: restoring},
		{name: "snapshot pending", previous: admitted, conditions: restored(podcontract.RestoreReasonSnapshotPending), want: admitted},
		{name: "content pending", previous: admitted, conditions: restored(podcontract.RestoreReasonContentPending), want: admitted},
		{name: "partial success", previous: admitted, conditions: restored(podcontract.RestoreReasonPartiallySucceeded),
			want: failed, reason: podcontract.RestoreReasonPartiallySucceeded},
		{name: "unrecognized reason", previous: admitted, conditions: restored("FutureReason"), want: admitted, message: "FutureReason: agent report"},
		{name: "unknown condition status", previous: admitted, conditions: []corev1.PodCondition{{
			Type: podcontract.RestoredCondition, Status: corev1.ConditionUnknown,
			Reason: podcontract.RestoreReasonFailed, Message: "inconclusive report",
		}}, want: admitted, message: "unrecognized restore report (Unknown) RestoreFailed: inconclusive report"},
		{name: "target gone", previous: admitted, gone: true, want: failed, reason: snapshotv1alpha1.PodGroupReasonTargetPodDeleted},
		{name: "already released", previous: released, gone: true, want: released},
	} {
		t.Run(tc.name, func(t *testing.T) {
			member := snapshotv1alpha1.PodGroupRestoreMemberStatus{Phase: tc.previous, Pod: snapshotv1alpha1.ObjectIdentity{Name: "pod"}}
			if tc.previous != pending {
				member.NodeName, member.TargetPodIP = "node", "192.0.2.1"
				member.Containers = []snapshotv1alpha1.PodGroupRestoreContainerStatus{{Name: "main", ContainerID: "containerd://main"}}
			}
			report := podGroupRestoreReportOf(&corev1.Pod{Status: corev1.PodStatus{Conditions: tc.conditions}})
			derivePodGroupRestoreMemberStatus(&member, podGroupRestoreMemberObservation{report: report, podDeleted: tc.gone})
			assert.Equal(t, tc.want, member.Phase)
			assert.Equal(t, tc.reason, member.Reason)
			if tc.message != "" {
				assert.Contains(t, member.Message, tc.message)
			}
		})
	}
}

// TestRestoreMemberClearsUnknownReport verifies that a known pending report
// clears the diagnostic left by an earlier unrecognized condition.
func TestRestoreMemberClearsUnknownReport(t *testing.T) {
	member := snapshotv1alpha1.PodGroupRestoreMemberStatus{
		Phase: snapshotv1alpha1.RestorePhaseAdmitted, NodeName: "node", TargetPodIP: "192.0.2.1",
		Containers: []snapshotv1alpha1.PodGroupRestoreContainerStatus{{Name: "main", ContainerID: "containerd://main"}},
	}
	condition := corev1.PodCondition{
		Type: podcontract.RestoredCondition, Status: corev1.ConditionFalse,
		Reason: "FutureReason", Message: "agent report",
	}
	observed := podGroupRestoreMemberObservation{report: podGroupRestoreReport{restored: &condition}}

	t.Log("Record the diagnostic from an unrecognized report")
	derivePodGroupRestoreMemberStatus(&member, observed)
	require.Contains(t, member.Message, "FutureReason: agent report")

	t.Log("Observe a known pending reason and clear the diagnostic")
	condition.Reason = podcontract.RestoreReasonGroupPending
	derivePodGroupRestoreMemberStatus(&member, observed)
	assert.Equal(t, snapshotv1alpha1.RestorePhaseAdmitted, member.Phase)
	assert.Empty(t, member.Message)
}

// TestRestoreMemberCleanupWithGroupReasonRemainsPending checks both parts of
// the report before and after the agent finishes stopping the container.
func TestRestoreMemberCleanupWithGroupReasonRemainsPending(t *testing.T) {
	member := snapshotv1alpha1.PodGroupRestoreMemberStatus{Phase: snapshotv1alpha1.RestorePhaseRestoring}
	started := &corev1.PodCondition{Type: podcontract.RestoreStartedCondition, Status: corev1.ConditionTrue, LastTransitionTime: metav1.Now()}
	restored := corev1.PodCondition{Type: podcontract.RestoredCondition, Status: corev1.ConditionFalse,
		Reason: podcontract.RestoreReasonPostRestoreCleanupPending}
	group := corev1.PodCondition{Type: podcontract.GroupRestoreFailedCondition, Status: corev1.ConditionTrue,
		Reason: snapshotv1alpha1.PodGroupReasonPodIPChanged}
	observed := podGroupRestoreMemberObservation{report: podGroupRestoreReport{started: started, restored: &restored, groupFailed: &group}}

	t.Log("The published reason does not end the member while cleanup is pending")
	derivePodGroupRestoreMemberStatus(&member, observed)
	assert.Equal(t, snapshotv1alpha1.RestorePhaseRestoring, member.Phase)
	assert.Empty(t, member.Reason)

	t.Log("The agent finishes cleanup and the operator records the group reason")
	restored.Reason = podcontract.RestoreReasonFailed
	derivePodGroupRestoreMemberStatus(&member, observed)
	assert.Equal(t, snapshotv1alpha1.RestorePhaseFailed, member.Phase)
	assert.Equal(t, snapshotv1alpha1.PodGroupReasonPodIPChanged, member.Reason)
}

// TestRestoreMemberReportFitsCRD verifies a disallowed agent reason falls
// back to the public reason and a long message is bounded.
func TestRestoreMemberReportFitsCRD(t *testing.T) {
	report := podGroupRestoreReport{
		restored: ptr.To(restoreFailedReport()),
		groupFailed: &corev1.PodCondition{Status: corev1.ConditionTrue,
			Reason: "invalid reason", Message: strings.Repeat("a", 2*maxMemberMessageLength)},
	}
	var member snapshotv1alpha1.PodGroupRestoreMemberStatus
	derivePodGroupRestoreMemberStatus(&member, podGroupRestoreMemberObservation{report: report})
	assert.Equal(t, snapshotv1alpha1.RestorePhaseFailed, member.Phase)
	assert.Equal(t, podcontract.RestoreReasonFailed, member.Reason)
	assert.Contains(t, member.Message, "agent reason \"invalid reason\"")
	assert.Len(t, member.Message, maxMemberMessageLength)
}

func TestRestoreSourceRefusalDoesNotFailMemberFromCacheMiss(t *testing.T) {
	f := newRestoreFixture(t, []string{"a"}, withFormedRestore)
	live := newRestoreFixture(t, []string{"a"}, withFormedRestore)
	f.snapshot.Status.Conditions = nil
	live.snapshot.Status.Conditions = nil
	f.pods, f.agents = nil, nil
	r, _ := restoreReconcilerWithAPIServer(f.objects(), live.objects())

	got := reconcileRegistration(t, r, f.attempt)

	requireRestoreOutcome(t, got, snapshotv1alpha1.PodGroupConditionFailed, snapshotv1alpha1.PodGroupReasonArtifactUnavailable)
	require.Len(t, got.Status.Members, 1)
	assert.Equal(t, snapshotv1alpha1.PodGroupReasonArtifactUnavailable, got.Status.Members[0].Reason)
	assert.False(t, restoreHasPins(&got.Status))
}

// TestRestorePrePinLossConfirmsSource checks that target loss alone triggers
// the live snapshot read before the attempt's immutable refusal is recorded.
func TestRestorePrePinLossConfirmsSource(t *testing.T) {
	cached := newRestoreFixture(t, []string{"a"}, withFormedRestore)
	live := newRestoreFixture(t, []string{"a"}, withFormedRestore)
	cached.pods, cached.agents = nil, nil
	live.pods, live.agents = nil, nil
	live.snapshot.Status.Conditions = nil
	r, _ := restoreReconcilerWithAPIServer(cached.objects(), live.objects())

	got := reconcileRegistration(t, r, cached.attempt)

	requireRestoreOutcome(t, got, snapshotv1alpha1.PodGroupConditionFailed, snapshotv1alpha1.PodGroupReasonArtifactUnavailable)
	assert.False(t, restoreHasPins(&got.Status))
}

func TestRestoreSharesFailedSnapshotReadBeforePins(t *testing.T) {
	f := newRestoreFixture(t, []string{"a"}, withFormedRestore)
	late := restoreTargetPod(t, "a")
	late.Name, late.UID = "restore-a-late", "late-uid"
	store := restoreStore(append(f.objects(), late)...)
	readErr := errors.New("snapshot confirmation unavailable")
	reads := 0
	api := interceptor.NewClient(store, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*snapshotv1alpha1.PodGroupSnapshot); ok {
				reads++
				return readErr
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	r, _ := restoreReconcilerWithClients(store, api)

	key := client.ObjectKeyFromObject(f.attempt)
	_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})

	require.ErrorIs(t, err, readErr)
	assert.Equal(t, 1, reads, "late registration and first pins share one snapshot lookup")
	var got snapshotv1alpha1.PodGroupRestore
	require.NoError(t, r.Get(t.Context(), key, &got))
	assert.Equal(t, f.attempt.Status.Pods, got.Status.Pods)
	assert.False(t, restoreHasPins(&got.Status))
	require.NoError(t, r.Get(t.Context(), client.ObjectKeyFromObject(late), late))
	assert.NotContains(t, late.Annotations, podcontract.RestoreGroupUIDAnnotation)
}

func TestRestorePrePinLossKeepsItsRefusalAcrossReadError(t *testing.T) {
	f := newRestoreFixture(t, []string{"a"}, withFormedRestore)
	replacement := restoreTargetPod(t, "a")
	replacement.Name, replacement.UID = "restore-a-replacement", "replacement-uid"
	f.pods, f.agents = nil, nil
	objects := append(f.objects(), replacement)
	clean, _ := restoreReconciler(objects...)
	want := reconcileRegistration(t, clean, f.attempt)
	requireRestoreOutcome(t, want, snapshotv1alpha1.PodGroupConditionFailed, snapshotv1alpha1.PodGroupReasonTargetPodDeleted)
	wantFailure := requirePodGroupCondition(t, want.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed)

	store := restoreStore(objects...)
	readErr := errors.New("snapshot confirmation unavailable")
	failRead := true
	api := interceptor.NewClient(store, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*snapshotv1alpha1.PodGroupSnapshot); ok && failRead {
				return readErr
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	r, _ := restoreReconcilerWithClients(store, api)

	t.Log("The failed snapshot read leaves the pre-pin loss undecided")
	key := client.ObjectKeyFromObject(f.attempt)
	_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
	require.ErrorIs(t, err, readErr)
	var partial snapshotv1alpha1.PodGroupRestore
	require.NoError(t, r.Get(t.Context(), key, &partial))
	require.Len(t, partial.Status.Members, 1)
	assert.Equal(t, snapshotv1alpha1.RestorePhasePending, partial.Status.Members[0].Phase)
	assert.Nil(t, meta.FindStatusCondition(partial.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed))

	t.Log("The retry records the same reason and message as a clean pass")
	failRead = false
	got := reconcileRegistration(t, r, f.attempt)
	failure := requirePodGroupCondition(t, got.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed)
	assert.Equal(t, wantFailure.Reason, failure.Reason)
	assert.Equal(t, wantFailure.Message, failure.Message)
}
