// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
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
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// formationFixtures provides claimed, running Pods and a capable agent on
// each of their nodes. The returned objects share these fixture pointers.
func formationFixtures(
	t *testing.T, ids ...string,
) (*snapshotv1alpha1.PodGroupRestore, []client.Object, []*corev1.Pod, []*corev1.Pod) {
	t.Helper()
	attempt, objects := restoreRegistrationFixtures(t, ids...)
	objects = append(objects, attempt)
	pods, agents := make([]*corev1.Pod, 0, len(ids)), make([]*corev1.Pod, 0, len(ids))
	for i, id := range ids {
		pod := restoreRegistrationPod(t, id)
		pod.Spec.NodeName = "node-" + id
		pod.Status.PodIP = fmt.Sprintf("10.0.0.%d", i+1)
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name: "main", ContainerID: "containerd://" + id,
			State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
		}}
		pod.Annotations[podcontract.RestoreGroupUIDAnnotation] = string(attempt.UID)
		attempt.Status.Pods = append(attempt.Status.Pods, snapshotv1alpha1.PodGroupRestorePod{
			Name: pod.Name, UID: pod.UID, MemberID: id, Claimed: true,
			ContainerMappings: []snapshotv1alpha1.PodGroupRestoreContainerMapping{{Source: "main", Destination: "main"}},
		})
		agent := pgAgent(pod.Spec.NodeName, true, ptr.To("v1"))
		objects = append(objects, pod, agent)
		pods, agents = append(pods, pod), append(agents, agent)
	}
	return attempt, objects, pods, agents
}

// TestRestoreFormationBlockers checks the first blocker for each condition,
// and a primary IPv6 address even when the Pod has another IPv4 address.
func TestRestoreFormationBlockers(t *testing.T) {
	for _, tc := range []struct {
		name, reason, message string
		change                func(*snapshotv1alpha1.PodGroupRestore, *snapshotv1alpha1.PodGroupSnapshot, *corev1.Pod, *corev1.Pod)
	}{
		{"snapshot not ready", snapshotv1alpha1.PodGroupReasonSnapshotNotReady, "waiting for the PodGroupSnapshot",
			func(a *snapshotv1alpha1.PodGroupRestore, s *snapshotv1alpha1.PodGroupSnapshot, p, _ *corev1.Pod) {
				s.Status.Conditions = nil
				a.Status.Pods[1].MemberID, p.Labels["member"] = "unknown", "unknown"
			}},
		{"member not captured", snapshotv1alpha1.PodGroupReasonMemberNotCaptured, "unknown",
			func(a *snapshotv1alpha1.PodGroupRestore, _ *snapshotv1alpha1.PodGroupSnapshot, p, _ *corev1.Pod) {
				a.Status.Pods[1].MemberID, p.Labels["member"] = "unknown", "unknown"
				p.Spec.NodeName = ""
			}},
		{"duplicate member", snapshotv1alpha1.PodGroupReasonDuplicateMember, "both name member",
			func(a *snapshotv1alpha1.PodGroupRestore, _ *snapshotv1alpha1.PodGroupSnapshot, p, _ *corev1.Pod) {
				a.Status.Pods[1].MemberID, p.Labels["member"] = "a", "a"
			}},
		{"invalid Pod contract", snapshotv1alpha1.PodGroupReasonPodContractInvalid, "conflicting restore startup gate",
			func(a *snapshotv1alpha1.PodGroupRestore, _ *snapshotv1alpha1.PodGroupSnapshot, p, _ *corev1.Pod) {
				a.Status.Pods[1].ContainerMappings, a.Status.Pods[1].Claimed = nil, false
				p.Spec.Containers[0].StartupProbe = nil
				delete(p.Annotations, podcontract.RestoreGroupUIDAnnotation)
			}},
		{"missing member", snapshotv1alpha1.PodGroupReasonMembersMissing, "waiting for members to join: b",
			func(_ *snapshotv1alpha1.PodGroupRestore, _ *snapshotv1alpha1.PodGroupSnapshot, p, _ *corev1.Pod) {
				p.Annotations[podcontract.RestoreGroupUIDAnnotation] = "another-attempt"
			}},
		{"unclaimed before destination check", snapshotv1alpha1.PodGroupReasonMembersMissing, "waiting for members to join: b",
			func(_ *snapshotv1alpha1.PodGroupRestore, _ *snapshotv1alpha1.PodGroupSnapshot, p, _ *corev1.Pod) {
				delete(p.Annotations, podcontract.RestoreGroupUIDAnnotation)
				p.Status.ContainerStatuses = nil
			}},
		{"unscheduled", snapshotv1alpha1.PodGroupReasonPodNotScheduled, "Pod \"restore-b\" for member \"b\"",
			func(_ *snapshotv1alpha1.PodGroupRestore, _ *snapshotv1alpha1.PodGroupSnapshot, p, agent *corev1.Pod) {
				p.Spec.NodeName = ""
				delete(agent.Annotations, snapshotv1alpha1.PodGroupProtocolsAnnotation)
			}},
		{"agent unavailable", snapshotv1alpha1.PodGroupReasonNodeNotGroupCapable, "node-b",
			func(_ *snapshotv1alpha1.PodGroupRestore, _ *snapshotv1alpha1.PodGroupSnapshot, p, agent *corev1.Pod) {
				delete(agent.Annotations, snapshotv1alpha1.PodGroupProtocolsAnnotation)
				p.Status.PodIP = ""
			}},
		{"container not running", snapshotv1alpha1.PodGroupReasonDestinationNotRunning, "destination container \"main\"",
			func(_ *snapshotv1alpha1.PodGroupRestore, _ *snapshotv1alpha1.PodGroupSnapshot, p, _ *corev1.Pod) {
				p.Status.ContainerStatuses[0].State = corev1.ContainerState{}
			}},
		{"no Pod IP", snapshotv1alpha1.PodGroupReasonDestinationNotRunning, "IPv4 primary Pod IP",
			func(_ *snapshotv1alpha1.PodGroupRestore, _ *snapshotv1alpha1.PodGroupSnapshot, p, _ *corev1.Pod) {
				p.Status.PodIP = ""
			}},
		{"IPv6 primary", snapshotv1alpha1.PodGroupReasonDestinationNotRunning, "IPv4 primary Pod IP",
			func(_ *snapshotv1alpha1.PodGroupRestore, _ *snapshotv1alpha1.PodGroupSnapshot, p, _ *corev1.Pod) {
				p.Status.PodIPs = []corev1.PodIP{{IP: "2001:db8::1"}, {IP: p.Status.PodIP}}
				p.Status.PodIP = p.Status.PodIPs[0].IP
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			restore, objects, pods, agents := formationFixtures(t, "a", "b")
			tc.change(restore, objects[0].(*snapshotv1alpha1.PodGroupSnapshot), pods[1], agents[1])
			r, _ := registrationReconciler(objects...)
			res, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(restore)})
			require.NoError(t, err)
			require.NoError(t, r.Get(t.Context(), client.ObjectKeyFromObject(restore), restore))

			requireFormationReason(t, restore, tc.reason, tc.message)
			assert.Nil(t, restore.Status.FormedTime)
			assert.Empty(t, restore.Status.Members)
			assert.Nil(t, meta.FindStatusCondition(restore.Status.Conditions, snapshotv1alpha1.PodGroupConditionAdmitted))
			if tc.reason == snapshotv1alpha1.PodGroupReasonNodeNotGroupCapable {
				assert.Equal(t, podGroupAdmissionRequeue, res.RequeueAfter)
			} else {
				assert.Greater(t, res.RequeueAfter, podGroupAdmissionRequeue)
				assert.LessOrEqual(t, res.RequeueAfter, 30*time.Minute)
			}
		})
	}
}

// TestRestoreFormationUndeclaredMemberPrecedesUnscheduled gives the two
// blockers to distinct Pods and checks that registration wins.
func TestRestoreFormationUndeclaredMemberPrecedesUnscheduled(t *testing.T) {
	restore, objects, pods, _ := formationFixtures(t, "a", "b")
	restore.Status.Pods[0].MemberID = "unknown"
	pods[0].Labels["member"] = "unknown"
	pods[1].Spec.NodeName = ""
	r, _ := registrationReconciler(objects...)

	got := reconcileRegistration(t, r, restore)
	requireFormationReason(t, got, snapshotv1alpha1.PodGroupReasonMemberNotCaptured, "Pod \"restore-a\" names member \"unknown\"")
	assert.Nil(t, got.Status.FormedTime)
	assert.Equal(t, ptr.To(int32(1)), got.Status.JoinedMembers, "an undeclared ID does not count")
}

// TestRestoreFormationCountsUniqueClaims checks that two Pods claiming the
// same declared ID count as one, while the duplicate still blocks formation.
func TestRestoreFormationCountsUniqueClaims(t *testing.T) {
	restore, objects, pods, _ := formationFixtures(t, "a", "b")
	restore.Status.Pods[1].MemberID, pods[1].Labels["member"] = "a", "a"
	r, _ := registrationReconciler(objects...)

	got := reconcileRegistration(t, r, restore)
	requireFormationReason(t, got, snapshotv1alpha1.PodGroupReasonDuplicateMember, "both name member")
	assert.Equal(t, int32(2), got.Status.TotalMembers)
	assert.Equal(t, ptr.To(int32(1)), got.Status.JoinedMembers)
	assert.Nil(t, got.Status.ReleasedMembers)
}

// TestRestoreFormationCountsBeforeContent checks that the total comes from
// the snapshot even before it binds its group content.
func TestRestoreFormationCountsBeforeContent(t *testing.T) {
	restore, objects := restoreRegistrationFixtures(t, "a", "b")
	snapshot := objects[0].(*snapshotv1alpha1.PodGroupSnapshot)
	snapshot.Status = snapshotv1alpha1.PodGroupSnapshotStatus{}
	r, _ := registrationReconciler(snapshot, restore, restoreRegistrationPod(t, "a"))

	got := reconcileRegistration(t, r, restore)
	requireFormationReason(t, got, snapshotv1alpha1.PodGroupReasonSnapshotNotReady, "waiting for the PodGroupSnapshot")
	require.Len(t, got.Status.Pods, 1)
	assert.Equal(t, int32(2), got.Status.TotalMembers)
	assert.Equal(t, ptr.To(int32(0)), got.Status.JoinedMembers)
	assert.Nil(t, got.Status.ReleasedMembers)
}

func TestRestoreFormationIgnoresReplacementGroupContent(t *testing.T) {
	restore, objects, pods, _ := formationFixtures(t, "a")
	restore.Status.Pods = nil
	pod := pods[0]
	delete(pod.Annotations, podcontract.RestoreGroupUIDAnnotation)
	replacement := objects[1].(*snapshotv1alpha1.PodGroupSnapshotContent)
	replacement.UID = "replacement-record-uid"
	content := objects[2].(*snapshotv1alpha1.PodSnapshotContent)
	content.Spec.PodGroup = groupContentMembership(replacement, "a")
	r, _ := registrationReconciler(objects...)

	reconcileRegistration(t, r, restore)
	got := reconcileRegistration(t, r, restore)

	requireFormationReason(t, got, snapshotv1alpha1.PodGroupReasonSnapshotNotReady,
		"waiting for the PodGroupSnapshot and its bound content")
	assert.Nil(t, got.Status.FormedTime)
	assert.Nil(t, got.Status.GroupContentRef)
	assert.Empty(t, got.Status.Members)
	require.Len(t, got.Status.Pods, 1)
	assert.Equal(t, pod.UID, got.Status.Pods[0].UID)
	assert.Empty(t, got.Status.Pods[0].ContainerMappings)
	assert.False(t, got.Status.Pods[0].Claimed)
	require.NoError(t, r.Get(t.Context(), client.ObjectKeyFromObject(pod), pod))
	assert.NotContains(t, pod.Annotations, podcontract.RestoreGroupUIDAnnotation)
}

// TestRestoreFormationBindsOnce checks the capture's rank order and the
// stability of formation once later Pod events arrive.
func TestRestoreFormationBindsOnce(t *testing.T) {
	restore, objects, pods, _ := formationFixtures(t, "b", "a")
	slices.Reverse(restore.Status.Pods)
	r, _ := registrationReconciler(objects...)

	formed := reconcileRegistration(t, r, restore)
	require.NotNil(t, formed.Status.FormationStartTime)
	require.NotNil(t, formed.Status.FormedTime)
	content := objects[1].(*snapshotv1alpha1.PodGroupSnapshotContent)
	assert.Equal(t, &snapshotv1alpha1.ObjectIdentity{Name: content.Name, UID: content.UID}, formed.Status.GroupContentRef)
	require.Len(t, formed.Status.Members, 2)
	for i, pod := range pods {
		assert.Equal(t, snapshotv1alpha1.PodGroupRestoreMemberStatus{
			ID: pod.Labels["member"], Phase: snapshotv1alpha1.RestorePhasePending,
			Pod:               snapshotv1alpha1.ObjectIdentity{Name: pod.Name, UID: pod.UID},
			ContainerMappings: []snapshotv1alpha1.PodGroupRestoreContainerMapping{{Source: "main", Destination: "main"}},
		}, formed.Status.Members[i])
	}
	cond := meta.FindStatusCondition(formed.Status.Conditions, snapshotv1alpha1.PodGroupConditionFormed)
	require.NotNil(t, cond)
	assert.Equal(t, metav1.ConditionTrue, cond.Status)
	assert.Equal(t, snapshotv1alpha1.PodGroupReasonGroupFormed, cond.Reason)
	assert.Nil(t, meta.FindStatusCondition(formed.Status.Conditions, snapshotv1alpha1.PodGroupConditionAdmitted))

	require.NoError(t, r.Delete(t.Context(), pods[0]))
	got := reconcileRegistration(t, r, restore)
	require.Len(t, got.Status.Members, len(formed.Status.Members))
	for i, member := range got.Status.Members {
		assert.Equal(t, formed.Status.Members[i].ID, member.ID)
		assert.Equal(t, formed.Status.Members[i].Pod, member.Pod)
		assert.Equal(t, formed.Status.Members[i].ContainerMappings, member.ContainerMappings)
	}
	assert.Equal(t, formed.Status.FormedTime, got.Status.FormedTime)
	assert.Equal(t, formed.Status.GroupContentRef, got.Status.GroupContentRef)
	assert.Equal(t, cond, meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodGroupConditionFormed))
}

// TestRestoreFormationClockSurvivesScaleDown checks that queued and
// replacement Pods cannot start or reset the clock before a member has a node.
func TestRestoreFormationClockSurvivesScaleDown(t *testing.T) {
	restore, objects, pods, _ := formationFixtures(t, "a", "b")
	pods[0].Spec.NodeName, pods[1].Spec.NodeName = "", ""
	r, _ := registrationReconciler(objects...)
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(restore)}
	res, err := r.Reconcile(t.Context(), req)
	require.NoError(t, err)
	assert.Zero(t, res.RequeueAfter, "queued Pods do not start the clock")
	queued := &snapshotv1alpha1.PodGroupRestore{}
	require.NoError(t, r.Get(t.Context(), req.NamespacedName, queued))
	assert.Nil(t, queued.Status.FormationStartTime)

	pod := pods[0]
	require.NoError(t, r.Get(t.Context(), client.ObjectKeyFromObject(pod), pod))
	pod.Spec.NodeName = "node-a"
	require.NoError(t, r.Update(t.Context(), pod))
	started := reconcileRegistration(t, r, restore)
	require.NotNil(t, started.Status.FormationStartTime)
	assert.Nil(t, started.Status.FormedTime)

	for _, pod := range pods {
		require.NoError(t, r.Delete(t.Context(), pod))
	}
	empty := reconcileRegistration(t, r, restore)
	assert.Equal(t, restore.UID, empty.UID)
	assert.Empty(t, empty.Status.Pods)
	assert.Equal(t, started.Status.FormationStartTime, empty.Status.FormationStartTime)

	replacement := restoreRegistrationPod(t, "a")
	replacement.UID = "replacement-uid"
	require.NoError(t, r.Create(t.Context(), replacement))
	got := reconcileRegistration(t, r, restore)
	require.Len(t, got.Status.Pods, 1)
	assert.Equal(t, replacement.UID, got.Status.Pods[0].UID)
	assert.Equal(t, started.Status.FormationStartTime, got.Status.FormationStartTime)
	assert.Nil(t, got.Status.FormedTime)
}

// requireFormationFailure checks that a failed attempt remains unformed.
func requireFormationFailure(t *testing.T, restore *snapshotv1alpha1.PodGroupRestore, reason, msg string) {
	t.Helper()
	failed := meta.FindStatusCondition(restore.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed)
	require.NotNil(t, failed)
	assert.Equal(t, metav1.ConditionTrue, failed.Status)
	assert.Equal(t, reason, failed.Reason)
	assert.Contains(t, failed.Message, msg)
	assert.Empty(t, restore.Status.Members)
	assert.Nil(t, restore.Status.FormedTime)
	assert.Nil(t, meta.FindStatusCondition(restore.Status.Conditions, snapshotv1alpha1.PodGroupConditionAdmitted))
}

// TestRestoreFormationTimesOut checks that a ready group cannot form at or
// after its deadline and later Pod events preserve the failure.
func TestRestoreFormationTimesOut(t *testing.T) {
	restore, objects, pods, _ := formationFixtures(t, "a")
	restore.Spec.FormationTimeoutSeconds = 30
	start := metav1.NewTime(time.Now().Add(-time.Minute))
	restore.Status.FormationStartTime = &start
	assert.True(t, formationExpired(restore, start.Add(30*time.Second)), "the exact deadline is already expired")
	r, _ := registrationReconciler(objects...)
	got := reconcileRegistration(t, r, restore)
	requireFormationFailure(t, got, snapshotv1alpha1.PodGroupReasonFormationTimeout, "within 30 seconds")

	require.NoError(t, r.Delete(t.Context(), pods[0]))
	later := reconcileRegistration(t, r, restore)
	assert.Empty(t, later.Status.Pods)
	assert.Equal(t, got.Status.Conditions, later.Status.Conditions)
	assert.Equal(t, got.Status.FormationStartTime, later.Status.FormationStartTime)
}

func TestRestoreFormationKeepsRecordWhenPodLookupFails(t *testing.T) {
	for _, clockStarted := range []bool{false, true} {
		t.Run(fmt.Sprintf("ClockStarted=%t", clockStarted), func(t *testing.T) {
			attempt, objects := restoreRegistrationFixtures(t, "a")
			entry := snapshotv1alpha1.PodGroupRestorePod{
				Name: "restore-a", UID: "uid-a", MemberID: "a", Claimed: true,
				ContainerMappings: []snapshotv1alpha1.PodGroupRestoreContainerMapping{{Source: "main", Destination: "main"}},
			}
			attempt.Status.Pods = []snapshotv1alpha1.PodGroupRestorePod{entry}
			if clockStarted {
				start := metav1.NewTime(time.Now().Add(-time.Hour).Truncate(time.Second))
				attempt.Status.FormationStartTime = &start
			}
			r, _ := registrationReconciler(append(objects, attempt)...)
			readErr := errors.New("live Pod lookup failed")
			failLivePodRead(r, client.ObjectKey{Namespace: attempt.Namespace, Name: entry.Name}, readErr)

			key := client.ObjectKeyFromObject(attempt)
			_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})

			require.ErrorIs(t, err, readErr)
			got := &snapshotv1alpha1.PodGroupRestore{}
			require.NoError(t, r.Get(t.Context(), key, got))
			assert.Equal(t, attempt.Status.Pods, got.Status.Pods)
			assert.Equal(t, attempt.Status.FormationStartTime, got.Status.FormationStartTime)
			if clockStarted {
				requireFormationFailure(t, got, snapshotv1alpha1.PodGroupReasonFormationTimeout, "within 1800 seconds")
			} else {
				assert.Equal(t, attempt.Status.Conditions, got.Status.Conditions)
				assert.Nil(t, got.Status.FormedTime)
			}
		})
	}
}

func TestRestoreFormationStartsClockWhenLiveAgentListFails(t *testing.T) {
	attempt, objects, _, _ := formationFixtures(t, "a")
	setPodGroupCondition(&attempt.Status.Conditions, snapshotv1alpha1.PodGroupConditionFormed, metav1.ConditionFalse,
		podGroupCause{snapshotv1alpha1.PodGroupReasonPodNotScheduled, "waiting for the Pod to be scheduled"},
		time.Now().Truncate(time.Second))
	r, _ := registrationReconciler(objects...)
	readErr := errors.New("agent list unavailable")
	r.NonCacheReadClient = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			options := (&client.ListOptions{}).ApplyOptions(opts)
			if _, ok := list.(*corev1.PodList); ok && options.Namespace == r.AgentNamespace {
				return readErr
			}
			return c.List(ctx, list, opts...)
		},
	})
	r.Client = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if _, ok := obj.(*corev1.Pod); ok {
				t.Error("an incomplete observation must not patch a Pod")
			}
			return c.Patch(ctx, obj, patch, opts...)
		},
	})

	key := client.ObjectKeyFromObject(attempt)
	_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})

	require.ErrorIs(t, err, readErr)
	got := &snapshotv1alpha1.PodGroupRestore{}
	require.NoError(t, r.Get(t.Context(), key, got))
	require.NotNil(t, got.Status.FormationStartTime)
	assert.Equal(t, attempt.Status.Conditions, got.Status.Conditions)
	assert.Equal(t, attempt.Status.Pods, got.Status.Pods)
	assert.Nil(t, got.Status.FormedTime)
	assert.Nil(t, got.Status.GroupContentRef)
	assert.Empty(t, got.Status.Members)
}

func TestRestoreFormationRegistrationError(t *testing.T) {
	for _, tc := range []struct {
		name         string
		expired      bool
		groupContent bool
	}{
		{name: "start the clock without forming"},
		{name: "record the formation timeout", expired: true},
		{name: "record the formation timeout when the live group content read fails", expired: true, groupContent: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			restore, objects, _, _ := formationFixtures(t, "a", "b")
			restore.Status.Pods[0].Claimed = false // The claim is visible on the Pod only.
			if tc.expired {
				start := metav1.NewTime(time.Now().Add(-time.Hour).Truncate(time.Second))
				restore.Status.FormationStartTime = &start
			}
			extra := restoreRegistrationPod(t, "b")
			extra.Name, extra.UID = "restore-b-extra", "uid-b-extra"
			r, _ := registrationReconciler(append(objects, extra)...)
			readErr := errors.New("read content for the extra Pod")
			r.NonCacheReadClient = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					switch obj.(type) {
					case *snapshotv1alpha1.PodGroupSnapshotContent:
						if tc.groupContent {
							return readErr
						}
					case *snapshotv1alpha1.PodSnapshotContent:
						if key.Name == "content-b" {
							if !tc.expired {
								// The live set can form once the extra Pod disappears.
								require.NoError(t, c.Delete(ctx, extra))
							}
							return readErr
						}
					}
					return c.Get(ctx, key, obj, opts...)
				},
			})

			key := client.ObjectKeyFromObject(restore)
			_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})

			require.ErrorIs(t, err, readErr)
			got := &snapshotv1alpha1.PodGroupRestore{}
			require.NoError(t, r.Get(t.Context(), key, got))
			want := restore.Status.Pods
			if tc.expired {
				want = append(slices.Clone(want), snapshotv1alpha1.PodGroupRestorePod{
					Name: extra.Name, UID: extra.UID, MemberID: "b",
				})
			}
			assert.Equal(t, want, got.Status.Pods)
			require.NotNil(t, got.Status.FormationStartTime)
			assert.Nil(t, got.Status.FormedTime)
			assert.Nil(t, got.Status.GroupContentRef)
			if tc.expired {
				assert.True(t, restore.Status.FormationStartTime.Equal(got.Status.FormationStartTime))
				requireFormationFailure(t, got, snapshotv1alpha1.PodGroupReasonFormationTimeout, "within 1800 seconds")
				require.NoError(t, r.Get(t.Context(), client.ObjectKeyFromObject(extra), extra))
				assert.NotContains(t, extra.Annotations, podcontract.RestoreGroupUIDAnnotation)
			} else {
				assert.Nil(t, meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed))
				formed := reconcileRegistration(t, r, restore)
				require.NotNil(t, formed.Status.FormedTime, "the remaining members can form on retry")
			}
		})
	}
}

func TestRestoreFormationStartsClockForNewPodDespiteRegistrationError(t *testing.T) {
	for _, failing := range []int{0, 1} {
		t.Run(fmt.Sprintf("member %d fails", failing), func(t *testing.T) {
			restore, objects, pods, _ := formationFixtures(t, "a", "b")
			restore.Status.Pods = nil
			for _, pod := range pods {
				delete(pod.Annotations, podcontract.RestoreGroupUIDAnnotation)
			}
			r, _ := registrationReconciler(objects...)
			readErr := errors.New("read member content")
			failingContent := "content-" + pods[failing].Labels["member"]
			r.NonCacheReadClient = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if _, ok := obj.(*snapshotv1alpha1.PodSnapshotContent); ok && key.Name == failingContent {
						return readErr
					}
					return c.Get(ctx, key, obj, opts...)
				},
			})

			key := client.ObjectKeyFromObject(restore)
			_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})

			require.ErrorIs(t, err, readErr)
			got := &snapshotv1alpha1.PodGroupRestore{}
			require.NoError(t, r.Get(t.Context(), key, got))
			require.NotNil(t, got.Status.FormationStartTime)
			assert.Nil(t, got.Status.FormedTime)
			require.Len(t, got.Status.Pods, len(pods))
			for i, pod := range pods {
				assert.Equal(t, snapshotv1alpha1.PodGroupRestorePod{
					Name: pod.Name, UID: pod.UID, MemberID: pod.Labels["member"],
				}, got.Status.Pods[i])
				require.NoError(t, r.Get(t.Context(), client.ObjectKeyFromObject(pod), pod))
				assert.NotContains(t, pod.Annotations, podcontract.RestoreGroupUIDAnnotation)
			}
		})
	}
}

func TestRestoreFormationTimesOutWhenArtifactReadKeepsFailing(t *testing.T) {
	for _, tc := range []struct {
		name         string
		groupContent bool
	}{
		{name: "member content"},
		{name: "group content", groupContent: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			restore, objects, pods, _ := formationFixtures(t, "a")
			pod := pods[0]
			restore.Status.Pods = nil
			delete(pod.Annotations, podcontract.RestoreGroupUIDAnnotation)
			now := time.Now().Truncate(time.Second)
			setPodGroupCondition(&restore.Status.Conditions, snapshotv1alpha1.PodGroupConditionFormed, metav1.ConditionFalse,
				podGroupCause{snapshotv1alpha1.PodGroupReasonMembersMissing, "waiting for a"}, now)
			r, _ := registrationReconciler(objects...)
			readErr := errors.New("artifact read unavailable")
			r.NonCacheReadClient = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					_, groupContent := obj.(*snapshotv1alpha1.PodGroupSnapshotContent)
					_, memberContent := obj.(*snapshotv1alpha1.PodSnapshotContent)
					if (tc.groupContent && groupContent) || (!tc.groupContent && memberContent) {
						return readErr
					}
					return c.Get(ctx, key, obj, opts...)
				},
			})

			key := client.ObjectKeyFromObject(restore)
			_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
			require.ErrorIs(t, err, readErr)
			got := &snapshotv1alpha1.PodGroupRestore{}
			require.NoError(t, r.Get(t.Context(), key, got))
			require.NotNil(t, got.Status.FormationStartTime)
			assert.Nil(t, got.Status.FormedTime)
			requireFormationReason(t, got, snapshotv1alpha1.PodGroupReasonMembersMissing, "waiting for a")
			want := []snapshotv1alpha1.PodGroupRestorePod{{Name: pod.Name, UID: pod.UID, MemberID: "a"}}
			assert.Equal(t, want, got.Status.Pods)
			require.NoError(t, r.Get(t.Context(), client.ObjectKeyFromObject(pod), pod))
			assert.NotContains(t, pod.Annotations, podcontract.RestoreGroupUIDAnnotation)

			start := metav1.NewTime(now.Add(-time.Hour))
			got.Status.FormationStartTime = &start
			require.NoError(t, r.Status().Update(t.Context(), got))
			_, err = r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
			require.ErrorIs(t, err, readErr)
			require.NoError(t, r.Get(t.Context(), key, got))
			requireFormationFailure(t, got, snapshotv1alpha1.PodGroupReasonFormationTimeout, "within 1800 seconds")
			requireFormationReason(t, got, snapshotv1alpha1.PodGroupReasonMembersMissing, "waiting for a")
			assert.Equal(t, want, got.Status.Pods)
		})
	}
}

func TestRestoreFormationKeepsSavedIdentityWhenPodVerificationFails(t *testing.T) {
	for _, tc := range []struct {
		name       string
		recorded   bool
		sourceRead bool
	}{
		{name: "live Pod read fails for a new Pod"},
		{name: "live Pod read fails for a recorded Pod", recorded: true},
		{name: "live snapshot read fails for a new Pod", sourceRead: true},
		{name: "live snapshot read fails for a recorded Pod", recorded: true, sourceRead: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			restore, objects, pods, _ := formationFixtures(t, "a")
			if tc.recorded {
				start := metav1.NewTime(time.Now().Truncate(time.Second))
				restore.Status.FormationStartTime = &start
			} else {
				restore.Status.Pods = nil
			}
			pod := pods[0]
			delete(pod.Annotations, podcontract.RestoreGroupUIDAnnotation)
			r, _ := registrationReconciler(objects...)
			readErr := errors.New("Pod verification unavailable")
			r.NonCacheReadClient = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					_, podRead := obj.(*corev1.Pod)
					_, snapshotRead := obj.(*snapshotv1alpha1.PodGroupSnapshot)
					if (!tc.sourceRead && podRead) || (tc.sourceRead && snapshotRead) {
						return readErr
					}
					return c.Get(ctx, key, obj, opts...)
				},
				List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
					t.Error("an incomplete observation alone must not force live confirmation")
					return c.List(ctx, list, opts...)
				},
			})

			key := client.ObjectKeyFromObject(restore)
			_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
			require.ErrorIs(t, err, readErr)
			got := &snapshotv1alpha1.PodGroupRestore{}
			require.NoError(t, r.Get(t.Context(), key, got))
			assert.True(t, got.DeletionTimestamp.IsZero(), "cleanup is deferred on error")
			assert.Equal(t, restore.Status.Pods, got.Status.Pods)
			assert.Equal(t, restore.Status.FormationStartTime, got.Status.FormationStartTime)
			assert.Nil(t, got.Status.FormedTime)
			require.NoError(t, r.Get(t.Context(), client.ObjectKeyFromObject(pod), pod))
			assert.NotContains(t, pod.Annotations, podcontract.RestoreGroupUIDAnnotation)
		})
	}
}

func TestRestoreFormationCancelsAfterRegistrationError(t *testing.T) {
	restore, objects, _, _ := formationFixtures(t, "a")
	start := metav1.NewTime(time.Now().Add(-time.Hour))
	restore.Status.FormationStartTime = &start
	extra := restoreRegistrationPod(t, "a")
	extra.Name, extra.UID = "restore-a-extra", "uid-a-extra"
	r, _ := registrationReconciler(append(objects, extra)...)
	readErr := errors.New("read group content")
	snapshotReads := 0
	r.NonCacheReadClient = interceptor.NewClient(r.Client.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			switch obj.(type) {
			case *snapshotv1alpha1.PodGroupSnapshot:
				snapshotReads++
				if snapshotReads > 1 {
					resource := snapshotv1alpha1.GroupVersion.WithResource("podgroupsnapshots").GroupResource()
					return apierrors.NewNotFound(resource, key.Name)
				}
			case *snapshotv1alpha1.PodGroupSnapshotContent:
				return readErr
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})

	key := client.ObjectKeyFromObject(restore)
	_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})

	require.ErrorIs(t, err, readErr)
	assert.Equal(t, 2, snapshotReads, "confirmation sees that the snapshot disappeared")
	got := &snapshotv1alpha1.PodGroupRestore{}
	require.NoError(t, r.Get(t.Context(), key, got))
	requireFormationFailure(t, got, snapshotv1alpha1.PodGroupReasonCancelled, `PodGroupSnapshot "group" is gone`)
	assert.Equal(t, restore.Status.Pods, got.Status.Pods)
}

// TestRestoreFormationConfirmsLiveState checks the API server confirmation
// when the cache could form or cancel using stale information.
func TestRestoreFormationConfirmsLiveState(t *testing.T) {
	for _, state := range []string{"destination stopped", "agent loses protocol", "snapshot gone", "snapshot replaced", "snapshot deleting", "snapshot cache miss"} {
		t.Run(state, func(t *testing.T) {
			restore, objects, pods, agents := formationFixtures(t, "a")
			cache, _ := registrationReconciler(objects...)
			liveObjects := slices.Clone(objects)
			snapshot := objects[0].(*snapshotv1alpha1.PodGroupSnapshot)
			switch state {
			case "destination stopped":
				pod := pods[0].DeepCopy()
				pod.Status.ContainerStatuses[0].State = corev1.ContainerState{}
				liveObjects[len(liveObjects)-2] = pod
			case "agent loses protocol":
				agent := agents[0].DeepCopy()
				delete(agent.Annotations, snapshotv1alpha1.PodGroupProtocolsAnnotation)
				liveObjects[len(liveObjects)-1] = agent
			case "snapshot gone":
				liveObjects = liveObjects[1:]
			case "snapshot replaced":
				snapshot := snapshot.DeepCopy()
				snapshot.UID = "replacement"
				liveObjects[0] = snapshot
			case "snapshot deleting":
				snapshot := snapshot.DeepCopy()
				now := metav1.Now()
				snapshot.DeletionTimestamp = &now
				liveObjects[0] = snapshot
			case "snapshot cache miss":
				cache, _ = registrationReconciler(objects[1:]...)
			}
			live, _ := registrationReconciler(liveObjects...)
			cache.NonCacheReadClient = live.Client
			got := reconcileRegistration(t, cache, restore)
			switch state {
			case "destination stopped":
				requireFormationReason(t, got, snapshotv1alpha1.PodGroupReasonDestinationNotRunning, "not running")
				assert.Nil(t, got.Status.FormedTime)
			case "agent loses protocol":
				requireFormationReason(t, got, snapshotv1alpha1.PodGroupReasonNodeNotGroupCapable, "does not support pod groups")
				assert.Nil(t, got.Status.FormedTime)
			case "snapshot cache miss":
				require.NotNil(t, got.Status.FormedTime)
				assert.Nil(t, meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed))
			default:
				requireFormationFailure(t, got, snapshotv1alpha1.PodGroupReasonCancelled, "PodGroupSnapshot \"group\"")
			}
		})
	}
}

// TestRestoreFormationConfirmsCandidateSet checks for a duplicate Pod that
// exists on the API server before the cache observes its creation.
func TestRestoreFormationConfirmsCandidateSet(t *testing.T) {
	restore, objects, _, _ := formationFixtures(t, "a", "b")
	restore.Status.FormationStartTime = ptr.To(metav1.Now())
	duplicate := restoreRegistrationPod(t, "a")
	duplicate.Name, duplicate.UID = "restore-a-duplicate", "duplicate-uid"
	cache, _ := registrationReconciler(objects...)
	live, _ := registrationReconciler(pgObjects(objects, []client.Object{duplicate})...)
	cache.NonCacheReadClient = live.Client

	got := reconcileRegistration(t, cache, restore)
	requireFormationReason(t, got, snapshotv1alpha1.PodGroupReasonDuplicateMember, "restore-a-duplicate")
	assert.Nil(t, got.Status.FormedTime)
	assert.Empty(t, got.Status.Members)
	require.Len(t, got.Status.Pods, 3)
	assert.Equal(t, duplicate.UID, got.Status.Pods[2].UID)
}

// TestRestoreFormationReadySnapshotWithLaggingContent covers a Ready event
// that reaches the snapshot cache before the bound content update.
func TestRestoreFormationReadySnapshotWithLaggingContent(t *testing.T) {
	restore, objects, pods, _ := formationFixtures(t, "a")
	restore.Status.Pods[0].Claimed = false
	restore.Status.Pods[0].ContainerMappings = nil
	delete(pods[0].Annotations, podcontract.RestoreGroupUIDAnnotation)
	for _, state := range []string{"missing", "bindings not cached"} {
		t.Run(state, func(t *testing.T) {
			cacheObjects := slices.Clone(objects)
			if state == "missing" {
				cacheObjects = slices.Delete(cacheObjects, 1, 2)
			} else {
				content := cacheObjects[1].(*snapshotv1alpha1.PodGroupSnapshotContent).DeepCopy()
				content.Status.Members = nil
				cacheObjects[1] = content
			}
			cache, _ := registrationReconciler(cacheObjects...)
			live, _ := registrationReconciler(objects...)
			cache.NonCacheReadClient = live.Client

			observed, err := cache.observeFormation(t.Context(), restore, false, nil)
			require.NoError(t, err)
			require.Len(t, observed.pods, 1)
			assert.Equal(t, []snapshotv1alpha1.PodGroupRestoreContainerMapping{{Source: "main", Destination: "main"}},
				observed.pods[0].entry.ContainerMappings)
			require.NotNil(t, observed.pods[0].claim)
			assert.Equal(t, string(restore.UID), observed.pods[0].claim.Annotations[podcontract.RestoreGroupUIDAnnotation])
		})
	}
}

// TestRestoreFormationSnapshotWatch checks that an older same-name snapshot's
// attempts are excluded from this snapshot's event.
func TestRestoreFormationSnapshotWatch(t *testing.T) {
	restore, objects, _, _ := formationFixtures(t, "a")
	snapshot := objects[0].(*snapshotv1alpha1.PodGroupSnapshot)
	old := restore.DeepCopy()
	old.Name, old.Spec.SnapshotRef.UID = "old", "old-uid"
	r, _ := registrationReconciler(append(objects, old)...)
	assert.Equal(t, []reconcile.Request{{NamespacedName: client.ObjectKeyFromObject(restore)}},
		r.snapshotToGroupRestores(t.Context(), snapshot))
}
