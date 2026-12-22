// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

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
		{"one old agent during a rolling upgrade", snapshotv1alpha1.PodGroupReasonNodeNotGroupCapable, `supports group protocols "v2"`,
			func(_ *snapshotv1alpha1.PodGroupRestore, _ *snapshotv1alpha1.PodGroupSnapshot, _ *corev1.Pod, agent *corev1.Pod) {
				agent.Annotations[snapshotv1alpha1.PodGroupProtocolsAnnotation] = "v2"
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
			fixture := newRestoreFixture(t, []string{"a", "b"}, withRunningRestorePods)
			restore := fixture.attempt
			objects := fixture.objects()
			pods := fixture.pods
			agents := fixture.agents
			tc.change(restore, fixture.snapshot, pods[1], agents[1])
			r, _ := restoreReconciler(objects...)
			res, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(restore)})
			require.NoError(t, err)
			require.NoError(t, r.Get(t.Context(), client.ObjectKeyFromObject(restore), restore))

			requireFormationReason(t, restore, tc.reason, tc.message)
			assert.Nil(t, restore.Status.FormedTime)
			assert.Empty(t, restore.Status.Members)
			assert.Nil(t, meta.FindStatusCondition(restore.Status.Conditions, snapshotv1alpha1.PodGroupConditionAdmitted))
			assert.Greater(t, res.RequeueAfter, 10*time.Second)
			assert.LessOrEqual(t, res.RequeueAfter, 30*time.Minute)
		})
	}
}

// TestRestoreFormationBlockerOrder verifies that each blocker wins over the next one.
func TestRestoreFormationBlockerOrder(t *testing.T) {
	notReady := func(f *restoreFixture) {
		f.snapshot.Status.Conditions = nil
	}
	unavailable := func(f *restoreFixture) {
		f.attempt.Status.Pods[0].ContainerMappings = nil
		f.memberContents = f.memberContents[1:]
	}
	unknown := func(f *restoreFixture) {
		f.attempt.Status.Pods[2].MemberID = "unknown"
		f.pods[2].Labels["member"] = "unknown"
	}
	duplicate := func(f *restoreFixture) {
		f.attempt.Status.Pods[1].MemberID = "a"
		f.pods[1].Labels["member"] = "a"
	}
	invalid := func(f *restoreFixture) {
		f.attempt.Status.Pods[0].ContainerMappings = nil
		f.pods[0].Spec.Containers[0].StartupProbe = nil
		delete(f.pods[0].Annotations, podcontract.RestoreGroupUIDAnnotation)
	}
	missing := func(f *restoreFixture) {
		f.pods[1].Annotations[podcontract.RestoreGroupUIDAnnotation] = "another-attempt"
	}
	unscheduled := func(f *restoreFixture) { f.pods[2].Spec.NodeName = "" }
	unscheduledPeer := func(f *restoreFixture) { f.pods[1].Spec.NodeName = "" }
	agent := func(f *restoreFixture) { delete(f.agents[1].Annotations, snapshotv1alpha1.PodGroupProtocolsAnnotation) }
	destination := func(f *restoreFixture) { f.pods[2].Status.PodIP = "" }
	for _, tc := range []struct {
		name, reason, message string
		first, second         func(*restoreFixture)
		wantJoined            int32
	}{
		{"source before artifacts", snapshotv1alpha1.PodGroupReasonSnapshotNotReady, "waiting for the PodGroupSnapshot", notReady, unavailable, 3},
		{"artifacts before undeclared member", snapshotv1alpha1.PodGroupReasonSnapshotNotReady, "member \"a\"", unavailable, unknown, 2},
		{"undeclared member before duplicate", snapshotv1alpha1.PodGroupReasonMemberNotCaptured, "unknown", unknown, duplicate, 1},
		{"duplicate before invalid", snapshotv1alpha1.PodGroupReasonDuplicateMember, "both name member", duplicate, invalid, 2},
		{"invalid before missing", snapshotv1alpha1.PodGroupReasonPodContractInvalid, "startup gate", invalid, missing, 1},
		{"missing before unscheduled", snapshotv1alpha1.PodGroupReasonMembersMissing, "b", missing, unscheduled, 2},
		{"unscheduled before agent", snapshotv1alpha1.PodGroupReasonPodNotScheduled, "restore-c", unscheduled, agent, 3},
		{"agent before destination", snapshotv1alpha1.PodGroupReasonNodeNotGroupCapable, "node-b", agent, destination, 3},
		{"undeclared member before unscheduled peer", snapshotv1alpha1.PodGroupReasonMemberNotCaptured, "unknown", unknown, unscheduledPeer, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Log("Introduce two independent blockers and check which one controls formation")
			fixture := newRestoreFixture(t, []string{"a", "b", "c"}, withRunningRestorePods)
			tc.first(&fixture)
			tc.second(&fixture)
			r, _ := restoreReconciler(fixture.objects()...)
			got := reconcileRegistration(t, r, fixture.attempt)
			requireFormationReason(t, got, tc.reason, tc.message)
			assert.Nil(t, got.Status.FormedTime)
			assert.Equal(t, int32(3), got.Status.TotalMembers)
			assert.Nil(t, got.Status.ReleasedMembers)
			assert.Equal(t, ptr.To(tc.wantJoined), got.Status.JoinedMembers, "only distinct declared IDs count")
		})
	}
}

// TestRestoreFormationCountsBeforeContent checks that the total comes from
// the snapshot even before it binds its group content.
func TestRestoreFormationCountsBeforeContent(t *testing.T) {
	fixture := newRestoreFixture(t, []string{"a", "b"})
	restore := fixture.attempt
	snapshot := fixture.snapshot
	snapshot.Status = snapshotv1alpha1.PodGroupSnapshotStatus{}
	r, _ := restoreReconciler(snapshot, restore, restoreTargetPod(t, "a"))

	got := reconcileRegistration(t, r, restore)
	requireFormationReason(t, got, snapshotv1alpha1.PodGroupReasonSnapshotNotReady, "waiting for the PodGroupSnapshot")
	require.Len(t, got.Status.Pods, 1)
	assert.Equal(t, int32(2), got.Status.TotalMembers)
	assert.Equal(t, ptr.To(int32(0)), got.Status.JoinedMembers)
	assert.Nil(t, got.Status.ReleasedMembers)
}

func TestRestoreFormationIgnoresReplacementGroupContent(t *testing.T) {
	fixture := newRestoreFixture(t, []string{"a"}, withRunningRestorePods)
	restore := fixture.attempt
	objects := fixture.objects()
	pods := fixture.pods
	restore.Status.Pods = nil
	pod := pods[0]
	delete(pod.Annotations, podcontract.RestoreGroupUIDAnnotation)
	replacement := fixture.content
	replacement.UID = "replacement-record-uid"
	content := fixture.memberContents[0]
	content.Spec.PodGroup = groupContentMembership(replacement, "a")
	r, _ := restoreReconciler(objects...)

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
	fixture := newRestoreFixture(t, []string{"b", "a"}, withRunningRestorePods)
	restore := fixture.attempt
	objects := fixture.objects()
	pods := fixture.pods
	slices.Reverse(restore.Status.Pods)
	r, _ := restoreReconciler(objects...)

	formed := reconcileRegistration(t, r, restore)
	require.NotNil(t, formed.Status.FormationStartTime)
	require.NotNil(t, formed.Status.FormedTime)
	content := fixture.content
	assert.Equal(t, &snapshotv1alpha1.ObjectIdentity{Name: content.Name, UID: content.UID}, formed.Status.GroupContentRef)
	require.Len(t, formed.Status.Members, 2)
	for i, pod := range pods {
		assert.Equal(t, snapshotv1alpha1.PodGroupRestoreMemberStatus{
			ID: pod.Labels["member"], Phase: snapshotv1alpha1.RestorePhasePending,
			Pod:               snapshotv1alpha1.ObjectIdentity{Name: pod.Name, UID: pod.UID},
			ContainerMappings: []snapshotv1alpha1.PodGroupRestoreContainerMapping{{Source: "main", Destination: "main"}},
		}, formed.Status.Members[i])
	}
	cond := requirePodGroupCondition(t, formed.Status.Conditions, snapshotv1alpha1.PodGroupConditionFormed)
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
	fixture := newRestoreFixture(t, []string{"a", "b"}, withRunningRestorePods)
	restore := fixture.attempt
	objects := fixture.objects()
	pods := fixture.pods
	pods[0].Spec.NodeName, pods[1].Spec.NodeName = "", ""
	r, _ := restoreReconciler(objects...)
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

	replacement := restoreTargetPod(t, "a")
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
	failed := requirePodGroupCondition(t, restore.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed)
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
	fixture := newRestoreFixture(t, []string{"a"}, withRunningRestorePods)
	restore := fixture.attempt
	objects := fixture.objects()
	pods := fixture.pods
	restore.Spec.FormationTimeoutSeconds = 30
	start := metav1.NewTime(time.Now().Add(-time.Minute))
	restore.Status.FormationStartTime = &start
	assert.True(t, formationExpired(restore, start.Add(30*time.Second)), "the exact deadline is already expired")
	r, _ := restoreReconciler(objects...)
	got := reconcileRegistration(t, r, restore)
	requireFormationFailure(t, got, snapshotv1alpha1.PodGroupReasonFormationTimeout, "within 30 seconds")

	require.NoError(t, r.Delete(t.Context(), pods[0]))
	later := reconcileRegistration(t, r, restore)
	assert.Empty(t, later.Status.Pods)
	assert.Equal(t, got.Status.Conditions, later.Status.Conditions)
	assert.Equal(t, got.Status.FormationStartTime, later.Status.FormationStartTime)
}

func TestRestoreFormationReadFailures(t *testing.T) {
	type readPoint int
	const (
		recordedPod readPoint = iota
		agents
		groupContent
		memberContent
		snapshot
		candidates
	)
	for _, tc := range []struct {
		name                          string
		point                         readPoint
		newPod, clockRunning, expired bool
	}{
		{name: "recorded Pod lookup before the clock", point: recordedPod},
		{name: "recorded Pod lookup at timeout", point: recordedPod, expired: true},
		{name: "agent list starts the clock", point: agents},
		{name: "member content starts the clock", point: memberContent, newPod: true},
		{name: "member content at timeout", point: memberContent, newPod: true, expired: true},
		{name: "group content starts the clock", point: groupContent, newPod: true},
		{name: "group content at timeout", point: groupContent, newPod: true, expired: true},
		{name: "snapshot identity for a new Pod", point: snapshot, newPod: true},
		{name: "snapshot identity for a recorded Pod", point: snapshot, clockRunning: true},
		{name: "snapshot identity leaves the outcome undecided at timeout", point: snapshot, expired: true},
		{name: "candidate list at timeout", point: candidates, expired: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Log("Seed the attempt and choose the one read that will fail")
			f := newRestoreFixture(t, []string{"a"}, withRunningRestorePods)
			attempt, pod := f.attempt, f.pods[0]
			if tc.newPod || tc.point == snapshot {
				delete(pod.Annotations, podcontract.RestoreGroupUIDAnnotation)
			}
			if tc.newPod {
				attempt.Status.Pods = nil
			}
			if tc.point == recordedPod {
				f.pods, f.agents = nil, nil
			}
			now := time.Now().Truncate(time.Second)
			if tc.expired {
				attempt.Status.FormationStartTime = ptr.To(metav1.NewTime(now.Add(-time.Hour)))
			} else if tc.clockRunning {
				attempt.Status.FormationStartTime = ptr.To(metav1.NewTime(now))
			}
			setPodGroupCondition(&attempt.Status.Conditions, snapshotv1alpha1.PodGroupConditionFormed, metav1.ConditionFalse,
				podGroupCause{snapshotv1alpha1.PodGroupReasonMembersMissing, "waiting for a"}, now)
			readErr := errors.New("formation input unavailable")
			podPatches, liveLists := 0, 0
			store := restoreStore(f.objects()...)
			observedCache := interceptor.NewClient(store, interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					_, isGroupContent := obj.(*snapshotv1alpha1.PodGroupSnapshotContent)
					_, isMemberContent := obj.(*snapshotv1alpha1.PodSnapshotContent)
					if (tc.point == groupContent && isGroupContent) || (tc.point == memberContent && isMemberContent) {
						return readErr
					}
					return c.Get(ctx, key, obj, opts...)
				},
				List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
					options := (&client.ListOptions{}).ApplyOptions(opts)
					if tc.point == candidates && options.Namespace == attempt.Namespace {
						return readErr
					}
					return c.List(ctx, list, opts...)
				},
				Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
					if _, ok := obj.(*corev1.Pod); ok {
						podPatches++
					}
					return c.Patch(ctx, obj, patch, opts...)
				},
			})
			observedAPI := interceptor.NewClient(store, interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					_, isPod := obj.(*corev1.Pod)
					_, isSnapshot := obj.(*snapshotv1alpha1.PodGroupSnapshot)
					if (tc.point == recordedPod && isPod && key.Name == pod.Name) || (tc.point == snapshot && isSnapshot) {
						return readErr
					}
					return c.Get(ctx, key, obj, opts...)
				},
				List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
					liveLists++
					options := (&client.ListOptions{}).ApplyOptions(opts)
					if tc.point == agents && options.Namespace == pgAgentNamespace {
						return readErr
					}
					return c.List(ctx, list, opts...)
				},
			})
			r, _ := restoreReconcilerWithClients(observedCache, observedAPI)

			t.Log("Keep recorded identities and advance only the state supported by the reads")
			key := client.ObjectKeyFromObject(attempt)
			_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
			require.ErrorIs(t, err, readErr)
			got := &snapshotv1alpha1.PodGroupRestore{}
			require.NoError(t, r.Get(t.Context(), key, got))
			wantPods := attempt.Status.Pods
			if tc.newPod {
				wantPods = []snapshotv1alpha1.PodGroupRestorePod{{Name: pod.Name, UID: pod.UID, MemberID: "a"}}
				require.NoError(t, r.Get(t.Context(), client.ObjectKeyFromObject(pod), pod))
				assert.NotContains(t, pod.Annotations, podcontract.RestoreGroupUIDAnnotation)
			}
			assert.Equal(t, wantPods, got.Status.Pods)
			assert.Nil(t, got.Status.GroupContentRef)
			assert.Nil(t, got.Status.FormedTime)
			assert.Empty(t, got.Status.Members)
			assert.Zero(t, podPatches)
			assert.True(t, got.DeletionTimestamp.IsZero(), "cleanup waits for a complete pass")
			requireFormationReason(t, got, snapshotv1alpha1.PodGroupReasonMembersMissing, "waiting for a")
			if tc.point != agents {
				assert.Zero(t, liveLists, "the incomplete pass does not try to form the group")
			}
			switch {
			case attempt.Status.FormationStartTime != nil:
				assert.Equal(t, attempt.Status.FormationStartTime, got.Status.FormationStartTime)
			case tc.point == recordedPod:
				assert.Nil(t, got.Status.FormationStartTime)
			default:
				require.NotNil(t, got.Status.FormationStartTime)
			}
			if tc.expired && tc.point != snapshot {
				requireFormationFailure(t, got, snapshotv1alpha1.PodGroupReasonFormationTimeout, "within 1800 seconds")
			} else {
				assert.Nil(t, meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed))
			}
		})
	}
}

func TestRestoreFormationCancelsAfterRegistrationError(t *testing.T) {
	fixture := newRestoreFixture(t, []string{"a"}, withRunningRestorePods)
	restore := fixture.attempt
	objects := fixture.objects()
	start := metav1.NewTime(time.Now().Add(-time.Hour))
	restore.Status.FormationStartTime = &start
	extra := restoreTargetPod(t, "a")
	extra.Name, extra.UID = "restore-a-extra", "uid-a-extra"
	readErr := errors.New("read group content")
	snapshotReads := 0
	store := restoreStore(append(objects, extra)...)
	observedCache := interceptor.NewClient(store, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*snapshotv1alpha1.PodGroupSnapshotContent); ok {
				return readErr
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	observedAPI := interceptor.NewClient(store, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*snapshotv1alpha1.PodGroupSnapshot); ok {
				snapshotReads++
				resource := snapshotv1alpha1.GroupVersion.WithResource("podgroupsnapshots").GroupResource()
				return apierrors.NewNotFound(resource, key.Name)
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	r, _ := restoreReconcilerWithClients(observedCache, observedAPI)

	key := client.ObjectKeyFromObject(restore)
	_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})

	require.ErrorIs(t, err, readErr)
	assert.Equal(t, 1, snapshotReads, "confirmation sees that the snapshot disappeared")
	got := &snapshotv1alpha1.PodGroupRestore{}
	require.NoError(t, r.Get(t.Context(), key, got))
	requireFormationFailure(t, got, snapshotv1alpha1.PodGroupReasonCancelled, `PodGroupSnapshot "group" is gone`)
	assert.Equal(t, restore.Status.Pods, got.Status.Pods)
}

func TestRestoreFormationFullRegistrySurvivesReadError(t *testing.T) {
	for _, tc := range []struct {
		name    string
		expired bool
	}{
		{name: "do not start the clock for an unrecorded Pod"},
		{name: "record the already running clock's timeout", expired: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Log("Fill the saved registry with gone Pods and fail an artifact read for a new scheduled Pod")
			fixture := newRestoreFixture(t, []string{"a"}, withRunningRestorePods)
			restore := fixture.attempt
			delete(fixture.pods[0].Annotations, podcontract.RestoreGroupUIDAnnotation)
			restore.Status.Pods = nil
			for i := range maxRestorePods {
				name := fmt.Sprintf("gone-%d", i)
				restore.Status.Pods = append(restore.Status.Pods, snapshotv1alpha1.PodGroupRestorePod{
					Name: name, UID: types.UID(name), MemberID: "a",
				})
			}
			if tc.expired {
				restore.Status.FormationStartTime = ptr.To(metav1.NewTime(time.Now().Add(-time.Hour)))
			}
			readErr := errors.New("member content unavailable")
			store := restoreStore(fixture.objects()...)
			observedCache := interceptor.NewClient(store, interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if _, ok := obj.(*snapshotv1alpha1.PodSnapshotContent); ok {
						return readErr
					}
					return c.Get(ctx, key, obj, opts...)
				},
			})
			r, _ := restoreReconcilerWithClients(observedCache, store)

			t.Log("Preserve saved records and keep the timeout independent of the read error")
			key := client.ObjectKeyFromObject(restore)
			_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
			require.ErrorIs(t, err, readErr)
			got := &snapshotv1alpha1.PodGroupRestore{}
			require.NoError(t, r.Get(t.Context(), key, got))
			assert.Equal(t, restore.Status.Pods, got.Status.Pods)
			assert.Nil(t, got.Status.FormedTime)
			if tc.expired {
				requireFormationFailure(t, got, snapshotv1alpha1.PodGroupReasonFormationTimeout, "within 1800 seconds")
			} else {
				assert.Nil(t, got.Status.FormationStartTime)
			}
		})
	}
}

func TestRestoreFormationConfirmationCrossesDeadline(t *testing.T) {
	for _, tc := range []struct {
		name           string
		agentReadError error
		forms          bool
	}{
		{name: "a complete group"},
		{name: "confirmation completes within budget", forms: true},
		{name: "agent list fails", agentReadError: errors.New("agent list unavailable")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				t.Log("Confirm a fully scheduled group just before the formation deadline")
				fixture := newRestoreFixture(t, []string{"a"}, withRunningRestorePods)
				restore := fixture.attempt
				deadline := time.Now().Truncate(time.Second).Add(3 * time.Second)
				start := metav1.NewTime(deadline.Add(-time.Duration(restore.Spec.FormationTimeoutSeconds) * time.Second))
				restore.Status.FormationStartTime = &start
				var firstAgentRead time.Time
				store := restoreStore(fixture.objects()...)
				observedAPI := interceptor.NewClient(store, interceptor.Funcs{
					List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
						options := (&client.ListOptions{}).ApplyOptions(opts)
						if _, ok := list.(*corev1.PodList); ok && options.Namespace == pgAgentNamespace {
							firstAgentRead = time.Now()
							delay := time.Until(deadline) + time.Millisecond
							if tc.forms {
								delay = 2 * time.Second
							}
							time.Sleep(delay)
							if tc.agentReadError != nil {
								return tc.agentReadError
							}
						}
						return c.List(ctx, list, opts...)
					},
				})
				r, _ := restoreReconcilerWithClients(store, observedAPI)

				key := client.ObjectKeyFromObject(restore)
				_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
				if tc.agentReadError == nil {
					require.NoError(t, err)
				} else {
					require.ErrorIs(t, err, tc.agentReadError)
				}
				require.False(t, firstAgentRead.IsZero())
				assert.True(t, firstAgentRead.Before(deadline))

				t.Log("Measure the restore budget from completed confirmation")
				got := &snapshotv1alpha1.PodGroupRestore{}
				require.NoError(t, r.Get(t.Context(), key, got))
				if tc.forms {
					require.NotNil(t, got.Status.FormedTime)
					assert.Equal(t, time.Now().Truncate(time.Second), got.Status.FormedTime.Time)
					assert.Greater(t, int64(got.Status.FormedTime.Sub(firstAgentRead)/time.Second), int64(1))
					return
				}
				requireFormationFailure(t, got, snapshotv1alpha1.PodGroupReasonFormationTimeout, "within 1800 seconds")
				assert.Nil(t, got.Status.FormedTime)
				assert.Empty(t, got.Status.Members)
				assert.Equal(t, restore.Status.Pods, got.Status.Pods)
			})
		})
	}
}

// TestRestoreFormationConfirmsLiveState checks the API server confirmation
// when the cache could form using stale information.
func TestRestoreFormationConfirmsLiveState(t *testing.T) {
	for _, tc := range []struct {
		name, condition, reason, message string
		status                           metav1.ConditionStatus
		change                           func(*restoreFixture)
	}{
		{"destination stopped", snapshotv1alpha1.PodGroupConditionFormed, snapshotv1alpha1.PodGroupReasonDestinationNotRunning,
			"not running", metav1.ConditionFalse,
			func(f *restoreFixture) { f.pods[0].Status.ContainerStatuses[0].State = corev1.ContainerState{} }},
		{"agent loses protocol", snapshotv1alpha1.PodGroupConditionFormed, snapshotv1alpha1.PodGroupReasonNodeNotGroupCapable,
			"does not support pod groups", metav1.ConditionFalse,
			func(f *restoreFixture) { delete(f.agents[0].Annotations, snapshotv1alpha1.PodGroupProtocolsAnnotation) }},
		{"snapshot gone", snapshotv1alpha1.PodGroupConditionFailed, snapshotv1alpha1.PodGroupReasonCancelled,
			`PodGroupSnapshot "group"`, metav1.ConditionTrue, func(f *restoreFixture) { f.snapshot = nil }},
		{"snapshot replaced", snapshotv1alpha1.PodGroupConditionFailed, snapshotv1alpha1.PodGroupReasonCancelled,
			`PodGroupSnapshot "group"`, metav1.ConditionTrue, func(f *restoreFixture) { f.snapshot.UID = "replacement" }},
		{"snapshot deleting", snapshotv1alpha1.PodGroupConditionFailed, snapshotv1alpha1.PodGroupReasonCancelled,
			`PodGroupSnapshot "group"`, metav1.ConditionTrue, func(f *restoreFixture) { f.snapshot.DeletionTimestamp = ptr.To(metav1.Now()) }},
		{"record gone", snapshotv1alpha1.PodGroupConditionFormed, snapshotv1alpha1.PodGroupReasonSnapshotNotReady,
			"bound content", metav1.ConditionFalse, func(f *restoreFixture) { f.content = nil }},
		{"record replaced", snapshotv1alpha1.PodGroupConditionFormed, snapshotv1alpha1.PodGroupReasonSnapshotNotReady,
			"bound content", metav1.ConditionFalse, func(f *restoreFixture) { f.content.UID = "replacement" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cached := newRestoreFixture(t, []string{"a"}, withRunningRestorePods)
			live := newRestoreFixture(t, []string{"a"}, withRunningRestorePods)
			tc.change(&live)
			r, _ := restoreReconcilerWithAPIServer(cached.objects(), live.objects())

			got := reconcileRegistration(t, r, cached.attempt)

			condition := requirePodGroupCondition(t, got.Status.Conditions, tc.condition)
			assert.Equal(t, tc.status, condition.Status)
			assert.Equal(t, tc.reason, condition.Reason)
			assert.Contains(t, condition.Message, tc.message)
			assert.Nil(t, got.Status.FormedTime)
			assert.Empty(t, got.Status.Members)
			assert.Nil(t, meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodGroupConditionAdmitted))
		})
	}
}

func TestRestoreFormationWaitsForSnapshotWatch(t *testing.T) {
	cached := newRestoreFixture(t, []string{"a"}, withRunningRestorePods)
	live := newRestoreFixture(t, []string{"a"}, withRunningRestorePods)
	cached.snapshot = nil
	r, _ := restoreReconcilerWithAPIServer(cached.objects(), live.objects())

	t.Log("A live snapshot prevents cancellation while its watch lags")
	got := reconcileRegistration(t, r, cached.attempt)
	assert.Nil(t, got.Status.FormedTime)
	requireFormationReason(t, got, snapshotv1alpha1.PodGroupReasonSnapshotNotReady, "waiting for")
	assert.Nil(t, meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed))

	t.Log("Deliver the snapshot watch before forming")
	watchSnapshot := live.snapshot.DeepCopy()
	watchSnapshot.ResourceVersion = ""
	require.NoError(t, r.Create(t.Context(), watchSnapshot))
	require.NotNil(t, reconcileRegistration(t, r, cached.attempt).Status.FormedTime)
}

// TestRestoreFormationConfirmsCandidateSet checks for a duplicate Pod that
// exists on the API server before the cache observes its creation.
func TestRestoreFormationConfirmsCandidateSet(t *testing.T) {
	fixture := newRestoreFixture(t, []string{"a", "b"}, withRunningRestorePods)
	restore := fixture.attempt
	objects := fixture.objects()
	restore.Status.FormationStartTime = ptr.To(metav1.Now())
	duplicate := restoreTargetPod(t, "a")
	duplicate.Name, duplicate.UID = "restore-a-duplicate", "duplicate-uid"
	cache, _ := restoreReconcilerWithAPIServer(objects, append(slices.Concat(objects), duplicate))

	got := reconcileRegistration(t, cache, restore)
	requireFormationReason(t, got, snapshotv1alpha1.PodGroupReasonDuplicateMember, "restore-a-duplicate")
	assert.Nil(t, got.Status.FormedTime)
	assert.Empty(t, got.Status.Members)
	require.Len(t, got.Status.Pods, 3)
	assert.Equal(t, duplicate.UID, got.Status.Pods[2].UID)
}

func TestRestoreFormationSnapshotWatch(t *testing.T) {
	fixture := newRestoreFixture(t, []string{"a"}, withRunningRestorePods)
	restore := fixture.attempt
	objects := fixture.objects()
	snapshot := fixture.snapshot
	old := restore.DeepCopy()
	old.Name, old.Spec.SnapshotRef.UID = "old", "old-uid"
	r, _ := restoreReconciler(append(objects, old)...)
	assert.Equal(t, []reconcile.Request{{NamespacedName: client.ObjectKeyFromObject(restore)}},
		r.snapshotToGroupRestores(t.Context(), snapshot))
}

func TestRestoreFormationConfirmsCacheMissAtTimeout(t *testing.T) {
	readErr := errors.New("snapshot read unavailable")
	for _, tc := range []struct {
		name, reason string
		missing      bool
		err          error
	}{
		{name: "active snapshot", reason: snapshotv1alpha1.PodGroupReasonFormationTimeout},
		{name: "gone snapshot", reason: snapshotv1alpha1.PodGroupReasonCancelled, missing: true},
		{name: "read fails", err: readErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cached := newRestoreFixture(t, []string{"a"}, withRunningRestorePods)
			live := newRestoreFixture(t, []string{"a"}, withRunningRestorePods)
			cached.attempt.Status.FormationStartTime = ptr.To(metav1.NewTime(time.Now().Add(-time.Hour)))
			cached.snapshot = nil
			if tc.missing {
				live.snapshot = nil
			}
			cache, api := restoreClients(cached.objects(), live.objects())
			api = interceptor.NewClient(api, interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if _, ok := obj.(*snapshotv1alpha1.PodGroupSnapshot); ok && tc.err != nil {
						return tc.err
					}
					return c.Get(ctx, key, obj, opts...)
				},
			})
			r, _ := restoreReconcilerWithClients(cache, api)

			got := &snapshotv1alpha1.PodGroupRestore{}
			key := client.ObjectKeyFromObject(cached.attempt)
			_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: key})
			require.ErrorIs(t, err, tc.err)
			require.NoError(t, r.Get(t.Context(), key, got))
			assert.Nil(t, got.Status.FormedTime)
			if tc.reason == "" {
				assert.Nil(t, meta.FindStatusCondition(got.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed))
			} else {
				requireRestoreOutcome(t, got, snapshotv1alpha1.PodGroupConditionFailed, tc.reason)
			}
		})
	}
}

// TestResolveCapturedContainerIgnoresContentWithNoSource covers content that
// replaced a member's content at the same name and has no source, such as
// imported content. It is not the member, so it has no captured container.
func TestResolveCapturedContainerIgnoresContentWithNoSource(t *testing.T) {
	fixture := newRestoreFixture(t, []string{"a"})
	member := fixture.memberContents[0]
	replacement := &snapshotv1alpha1.PodSnapshotContent{
		ObjectMeta: metav1.ObjectMeta{Name: member.Name, UID: "replacement-uid"},
	}
	reader := fake.NewClientBuilder().WithScheme(snapshotReconcilerScheme()).WithObjects(replacement).Build()
	source := restoreSource{
		snapshot: fixture.snapshot, content: fixture.content,
		bindings: map[string]snapshotv1alpha1.ObjectIdentity{"a": {Name: member.Name, UID: member.UID}},
	}

	captured, err := resolveCapturedContainer(t.Context(), reader, source, "a")
	require.NoError(t, err)
	assert.Empty(t, captured)
}
