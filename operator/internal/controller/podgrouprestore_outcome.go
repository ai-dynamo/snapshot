// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// podGroupRestoreObservation holds the fixed members' reports and the
// admission decision for an attempt whose members are not pinned yet.
type podGroupRestoreObservation struct {
	members   []podGroupRestoreMemberObservation
	pins      []restoreRuntimePin
	admission podGroupAdmission
	deadline  time.Time
}

// podGroupRestoreMemberObservation holds a bound Pod, its report, and any
// loss that prevents it from continuing as the same member.
type podGroupRestoreMemberObservation struct {
	pod        *corev1.Pod
	report     podGroupRestoreReport
	podDeleted bool
}

// reconcileFormedRestore advances the fixed members, even if Failed is
// already reported and peers are still finishing. Registration stops on
// failure or deletion, but records of Pods that still exist remain visible.
func (r *PodGroupRestoreReconciler) reconcileFormedRestore(
	ctx context.Context, restore *snapshotv1alpha1.PodGroupRestore,
) (ctrl.Result, error) {
	var pods restorePodsObservation
	var err error
	if restoreAcceptsPods(restore) {
		pods, err = r.observePods(ctx, restore, false)
	} else {
		pods = r.observeRecordedRestorePods(ctx, restore)
	}
	// Registration is independent of the fixed members' outcomes.
	incompleteErr := errors.Join(err, pods.incompleteErr)
	records := restore.Status.Pods
	if incompleteErr == nil {
		records = pods.podRecords(records)
	}
	// A read that crosses the deadline may miss an earlier member's release.
	now := time.Now()
	observed, err := observeRestoreMembers(ctx, r.Client, restore, now)
	if err != nil {
		return ctrl.Result{}, err
	}
	desired := derivePodGroupRestoreStatus(restore, records, observed, now)
	if podGroupRestoreChangeIsIrreversible(restore, &desired) {
		now = time.Now()
		observed, err = observeRestoreMembers(ctx, r.NonCacheReadClient, restore, now)
		if err != nil {
			return ctrl.Result{}, err
		}
		desired = derivePodGroupRestoreStatus(restore, records, observed, now)
	}
	if !restoreHasPins(&restore.Status) && restoreHasPins(&desired) {
		// With no saved pins, no member has started work or reported release.
		if pinTime := time.Now(); !pinTime.Before(observed.deadline) {
			desired = derivePodGroupRestoreStatus(restore, records, observed, pinTime)
		}
	}
	if err := r.recordStatus(ctx, restore, desired); err != nil {
		return ctrl.Result{}, err
	}
	if incompleteErr != nil {
		return ctrl.Result{}, incompleteErr
	}
	if err := r.cleanupRestore(ctx, restore); err != nil {
		return ctrl.Result{}, err
	}
	if restoreAcceptsPods(restore) {
		if err := r.claimPods(ctx, restore, pods.pods); err != nil {
			return ctrl.Result{}, err
		}
	}
	wait := podGroupRequeue(observed.admission, observed.deadline, now, podGroupRestoreMemberViews(restore.Status.Members))
	return ctrl.Result{RequeueAfter: wait}, nil
}

// observeRestoreMembers reads the fixed Pods by name and UID. Once the pins
// exist, only member reports and the attempt's own deadline decide outcomes.
func observeRestoreMembers(
	ctx context.Context, reader client.Reader, restore *snapshotv1alpha1.PodGroupRestore, now time.Time,
) (podGroupRestoreObservation, error) {
	out := podGroupRestoreObservation{
		members:  make([]podGroupRestoreMemberObservation, len(restore.Status.Members)),
		deadline: restore.Status.FormedTime.Add(time.Duration(restore.Spec.DeadlineSeconds) * time.Second),
	}
	pinned := restoreHasPins(&restore.Status)
	canPin := !pinned && restoreAcceptsPods(restore) && now.Before(out.deadline)
	if canPin {
		admission, err := restoreSourceRefusal(ctx, reader, restore)
		if err != nil {
			return out, err
		}
		if admission.state == podGroupAdmissionRefused {
			out.admission = admission
			return out, nil
		}
	}
	for i := range restore.Status.Members {
		member := &restore.Status.Members[i]
		if isRestorePhaseFinal(member.Phase) && (member.StartedAt != nil || !restoreMemberPinned(member)) {
			continue
		}
		pod, err := readRestorePod(ctx, reader, client.ObjectKey{Namespace: restore.Namespace, Name: member.Pod.Name})
		if err != nil {
			return out, fmt.Errorf("get Pod %q of member %q: %w", member.Pod.Name, member.ID, err)
		}
		if pod == nil || pod.UID != member.Pod.UID {
			out.members[i].podDeleted = true
			continue
		}
		observed := &out.members[i]
		observed.pod = pod
		uid, claimed, err := podcontract.RestoreGroupClaimOf(pod.Annotations)
		if restoreMemberPinned(member) && err == nil && claimed && uid == restore.UID {
			observed.report = podGroupRestoreReportOf(pod)
		}
		released := observed.report.restored != nil && observed.report.restored.Status == corev1.ConditionTrue
		observed.podDeleted = !released && (!pod.DeletionTimestamp.IsZero() ||
			pod.Status.Phase == corev1.PodFailed || pod.Status.Phase == corev1.PodSucceeded)
	}
	if canPin {
		out.admission, out.pins = restorePinAdmission(restore, out.members)
	}
	return out, nil
}

// restoreSourceRefusal checks the snapshot before the first pin. A deleting
// snapshot can still supply its artifacts while its finalizer holds them.
func restoreSourceRefusal(
	ctx context.Context, reader client.Reader, restore *snapshotv1alpha1.PodGroupRestore,
) (podGroupAdmission, error) {
	ref := restore.Spec.SnapshotRef
	snapshot := &snapshotv1alpha1.PodGroupSnapshot{}
	err := reader.Get(ctx, client.ObjectKey{Namespace: restore.Namespace, Name: ref.Name}, snapshot)
	if client.IgnoreNotFound(err) != nil {
		return podGroupAdmission{}, err
	}
	if apierrors.IsNotFound(err) || snapshot.UID != ref.UID {
		return podGroupRefusal(fmt.Sprintf("PodGroupSnapshot %q is gone or replaced", ref.Name)), nil
	}
	if !meta.IsStatusConditionTrue(snapshot.Status.Conditions, snapshotv1alpha1.PodGroupConditionReady) {
		return podGroupAdmission{podGroupAdmissionRefused, snapshotv1alpha1.PodGroupReasonArtifactUnavailable,
			fmt.Sprintf("PodGroupSnapshot %q is no longer Ready", ref.Name)}, nil
	}
	return podGroupAdmission{}, nil
}

// restoreRuntimePin holds the runtime values checked before the first pin.
type restoreRuntimePin struct {
	nodeName, podIP string
	container       snapshotv1alpha1.PodGroupRestoreContainerStatus
}

// restorePinAdmission checks every bound Pod before approving any pin.
// A confirmed loss before pinning prevents the fixed group from starting.
func restorePinAdmission(
	restore *snapshotv1alpha1.PodGroupRestore, observed []podGroupRestoreMemberObservation,
) (podGroupAdmission, []restoreRuntimePin) {
	pins := make([]restoreRuntimePin, 0, len(observed))
	for i, member := range restore.Status.Members {
		pod := observed[i]
		if pod.podDeleted {
			return podGroupAdmission{podGroupAdmissionRefused, snapshotv1alpha1.PodGroupReasonTargetPodDeleted,
				fmt.Sprintf("Pod %q for member %q was lost before it could be pinned", member.Pod.Name, member.ID)}, nil
		}
		if pin, ok := observeRuntimePin(restore, member, pod.pod); ok {
			pins = append(pins, pin)
		}
	}
	if len(pins) == len(observed) && len(pins) != 0 {
		return podGroupAdmission{state: podGroupAdmissionPassed}, pins
	}
	return podGroupAdmission{}, nil
}

// observeRuntimePin checks the claim and the values needed by a pin. A
// container can restart between formation and this observation.
func observeRuntimePin(
	restore *snapshotv1alpha1.PodGroupRestore, member snapshotv1alpha1.PodGroupRestoreMemberStatus, pod *corev1.Pod,
) (restoreRuntimePin, bool) {
	if pod == nil || pod.Spec.NodeName == "" || len(member.ContainerMappings) != 1 {
		return restoreRuntimePin{}, false
	}
	uid, claimed, err := podcontract.RestoreGroupClaimOf(pod.Annotations)
	if err != nil || !claimed || uid != restore.UID {
		return restoreRuntimePin{}, false
	}
	entry := snapshotv1alpha1.PodGroupRestorePod{
		Name: pod.Name, MemberID: member.ID, ContainerMappings: member.ContainerMappings,
	}
	container, blocker := restoreDestination(restorePodObservation{pod: pod, entry: entry})
	if blocker != nil || container.ContainerID == "" {
		return restoreRuntimePin{}, false
	}
	return restoreRuntimePin{
		nodeName: pod.Spec.NodeName, podIP: pod.Status.PodIP,
		container: snapshotv1alpha1.PodGroupRestoreContainerStatus{Name: container.Name, ContainerID: container.ContainerID},
	}, true
}
