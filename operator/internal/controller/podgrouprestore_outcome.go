// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"fmt"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// podGroupRestoreObservation holds the fixed members' reports, the complete
// runtime pins when available, and the restore deadline.
type podGroupRestoreObservation struct {
	members  []podGroupRestoreMemberObservation
	pins     []restoreRuntimePin
	deadline time.Time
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
	var registered restorePodsObservation
	var registrationErr error
	if restoreAcceptsPods(restore) {
		registered, registrationErr = r.resolveRestorePods(ctx, restore)
	} else {
		registered, registrationErr = r.resolveRecordedRestorePods(ctx, restore)
	}
	records := restore.Status.Pods
	var claims []restorePodObservation
	var confirmedSnapshot *restoreSnapshotConfirmation
	if registrationErr == nil {
		records = registered.podRecords()
		claims = registered.pods
		if restoreRegistrationNeedsConfirmation(restore.Status.Pods, registered) {
			current, err := confirmRestoreSnapshotIdentity(ctx, r.NonCacheReadClient, restore)
			registrationErr = err
			if err == nil {
				confirmedSnapshot = &current
			}
			if !current.active {
				records, claims = restore.Status.Pods, nil
			}
		}
	}
	// Sample the clock before observing reports. A read that crosses the
	// deadline may miss a release that happened during that read.
	now := time.Now()
	observed, err := resolveRestoreMembers(ctx, r.Client, restore)
	if err != nil {
		return ctrl.Result{}, err
	}
	var refusal podGroupAdmission
	if !now.Before(observed.deadline) {
		observed.members, err = confirmRestoreDeadline(ctx, r.NonCacheReadClient, restore, observed.members)
	} else {
		observed.members, err = confirmRestoreMemberLosses(ctx, r.NonCacheReadClient, restore, observed.members)
		if err == nil && !restoreHasPins(&restore.Status) && restoreAcceptsPods(restore) {
			observed, refusal, err = r.confirmRestorePinning(ctx, restore, observed, confirmedSnapshot)
		}
	}
	if err != nil {
		return ctrl.Result{}, err
	}

	// Before pins exist, no member can have reported a release. Recheck the
	// clock before admitting newly confirmed pins.
	if len(observed.pins) != 0 {
		if pinTime := time.Now(); !pinTime.Before(observed.deadline) {
			now = pinTime
		}
	}
	desired := derivePodGroupRestoreStatus(restore, records, observed, refusal, now)
	if registrationErr != nil {
		return ctrl.Result{}, r.recordRestoreReadError(ctx, restore, desired, registrationErr)
	}
	if err := r.applyRestoreProgress(ctx, restore, desired, claims); err != nil {
		return ctrl.Result{}, err
	}
	wait := podGroupRequeue(observed.deadline, now, podGroupRestoreMemberViews(restore.Status.Members))
	if wait > 0 {
		// Timers use time elapsed since observation, while outcomes use the
		// read-start time to avoid missing a concurrent release.
		wait = max(time.Nanosecond, time.Until(observed.deadline))
	}
	return ctrl.Result{RequeueAfter: wait}, nil
}

// resolveRestoreMembers reads the current reports of the fixed members.
func resolveRestoreMembers(ctx context.Context, reader client.Reader, restore *snapshotv1alpha1.PodGroupRestore) (podGroupRestoreObservation, error) {
	out := podGroupRestoreObservation{
		members:  make([]podGroupRestoreMemberObservation, len(restore.Status.Members)),
		deadline: restore.Status.FormedTime.Add(time.Duration(restore.Spec.DeadlineSeconds) * time.Second),
	}
	for i := range restore.Status.Members {
		member := &restore.Status.Members[i]
		if isRestorePhaseFinal(member.Phase) && (member.StartedAt != nil || !restoreMemberPinned(member)) {
			continue
		}
		facts, err := resolveRestoreMember(ctx, reader, restore, member)
		if err != nil {
			return out, err
		}
		out.members[i] = facts
	}
	return out, nil
}

// resolveRestoreMember checks the identity before using the agent's report.
func resolveRestoreMember(ctx context.Context, reader client.Reader, restore *snapshotv1alpha1.PodGroupRestore, member *snapshotv1alpha1.PodGroupRestoreMemberStatus) (podGroupRestoreMemberObservation, error) {
	pod, err := readRestorePod(ctx, reader, client.ObjectKey{Namespace: restore.Namespace, Name: member.Pod.Name})
	if err != nil {
		return podGroupRestoreMemberObservation{}, fmt.Errorf("get Pod %q of member %q: %w", member.Pod.Name, member.ID, err)
	}
	if pod == nil || pod.UID != member.Pod.UID {
		return podGroupRestoreMemberObservation{podDeleted: true}, nil
	}
	facts := podGroupRestoreMemberObservation{pod: pod}
	uid, claimed, err := podcontract.RestoreGroupClaimOf(pod.Annotations)
	if restoreMemberPinned(member) && err == nil && claimed && uid == restore.UID {
		facts.report = podGroupRestoreReportOf(pod)
	}
	released := facts.report.outcome() == podcontract.RestoreOutcomeSucceeded
	facts.podDeleted = !released && (!pod.DeletionTimestamp.IsZero() ||
		pod.Status.Phase == corev1.PodFailed || pod.Status.Phase == corev1.PodSucceeded)
	return facts, nil
}

// confirmRestoreMemberLosses checks absence or replacement before a pinned
// member fails. Terminal state on the same UID is monotonic and needs no GET.
func confirmRestoreMemberLosses(ctx context.Context, reader client.Reader, restore *snapshotv1alpha1.PodGroupRestore, members []podGroupRestoreMemberObservation) ([]podGroupRestoreMemberObservation, error) {
	confirmed := slices.Clone(members)
	for i, member := range members {
		if member.pod != nil || !member.podDeleted || isRestorePhaseFinal(restore.Status.Members[i].Phase) {
			continue
		}
		facts, err := resolveRestoreMember(ctx, reader, restore, &restore.Status.Members[i])
		if err != nil {
			return nil, err
		}
		confirmed[i] = facts
	}
	return confirmed, nil
}

// confirmRestoreDeadline refreshes unfinished reports before recording a
// deadline failure. The caller sampled the clock before the reads.
func confirmRestoreDeadline(ctx context.Context, reader client.Reader, restore *snapshotv1alpha1.PodGroupRestore, members []podGroupRestoreMemberObservation) ([]podGroupRestoreMemberObservation, error) {
	confirmed := slices.Clone(members)
	for i := range members {
		member := &restore.Status.Members[i]
		if isRestorePhaseFinal(member.Phase) {
			continue
		}
		facts, err := resolveRestoreMember(ctx, reader, restore, member)
		if err != nil {
			return nil, err
		}
		confirmed[i] = facts
	}
	return confirmed, nil
}

// confirmRestorePinning confirms a snapshot refusal, a lost member, or the
// first runtime pins. Ordinary waits rely on their watches.
func (r *PodGroupRestoreReconciler) confirmRestorePinning(ctx context.Context, restore *snapshotv1alpha1.PodGroupRestore, observed podGroupRestoreObservation,
	confirmed *restoreSnapshotConfirmation,
) (podGroupRestoreObservation, podGroupAdmission, error) {
	var refusal podGroupAdmission
	var err error
	if confirmed == nil {
		cached, err := readRestoreSnapshot(ctx, r.Client, restore)
		if err != nil {
			return observed, podGroupAdmission{}, err
		}
		if restoreSourceRefusal(restore, cached).state == podGroupAdmissionRefused {
			current, refusal, err := confirmRestorePinSource(ctx, r.NonCacheReadClient, restore)
			if err != nil || refusal.state == podGroupAdmissionRefused {
				return observed, refusal, err
			}
			confirmed = &restoreSnapshotConfirmation{snapshot: current}
		}
	} else if refusal := restoreSourceRefusal(restore, confirmed.snapshot); refusal.state == podGroupAdmissionRefused {
		return observed, refusal, nil
	}
	candidatePins, refusal := observeRestorePins(restore, observed.members)
	if refusal.state == podGroupAdmissionRefused || len(candidatePins) == 0 {
		return observed, refusal, nil
	}
	if confirmed == nil {
		_, refusal, err = confirmRestorePinSource(ctx, r.NonCacheReadClient, restore)
		if err != nil || refusal.state == podGroupAdmissionRefused {
			return observed, refusal, err
		}
	}
	current, refusal, err := confirmRestorePins(ctx, r.NonCacheReadClient, restore)
	if err == nil {
		observed.members, observed.pins = current.members, current.pins
	}
	return observed, refusal, err
}

// confirmRestorePinSource reads the snapshot before a source refusal or the first pins.
func confirmRestorePinSource(ctx context.Context, reader client.Reader, restore *snapshotv1alpha1.PodGroupRestore) (*snapshotv1alpha1.PodGroupSnapshot, podGroupAdmission, error) {
	snapshot, err := readRestoreSnapshot(ctx, reader, restore)
	if err != nil {
		return nil, podGroupAdmission{}, err
	}
	return snapshot, restoreSourceRefusal(restore, snapshot), nil
}

// confirmRestorePins reads the runtime identities that admission is about to pin.
func confirmRestorePins(ctx context.Context, reader client.Reader, restore *snapshotv1alpha1.PodGroupRestore) (podGroupRestoreObservation, podGroupAdmission, error) {
	observed, err := resolveRestoreMembers(ctx, reader, restore)
	if err != nil {
		return observed, podGroupAdmission{}, err
	}
	var refusal podGroupAdmission
	observed.pins, refusal = observeRestorePins(restore, observed.members)
	return observed, refusal, nil
}

// restoreSourceRefusal checks the snapshot before the first pin. A deleting
// snapshot can still supply its artifacts while its finalizer holds them.
func restoreSourceRefusal(restore *snapshotv1alpha1.PodGroupRestore, snapshot *snapshotv1alpha1.PodGroupSnapshot) podGroupAdmission {
	ref := restore.Spec.SnapshotRef
	if snapshot == nil || snapshot.UID != ref.UID {
		return podGroupRefusal(fmt.Sprintf("PodGroupSnapshot %q is gone or replaced", ref.Name))
	}
	if !meta.IsStatusConditionTrue(snapshot.Status.Conditions, snapshotv1alpha1.PodGroupConditionReady) {
		return podGroupAdmission{podGroupAdmissionRefused, snapshotv1alpha1.PodGroupReasonArtifactUnavailable,
			fmt.Sprintf("PodGroupSnapshot %q is no longer Ready", ref.Name)}
	}
	return podGroupAdmission{}
}

// restoreRuntimePin holds the runtime values checked before the first pin.
type restoreRuntimePin struct {
	nodeName, podIP string
	container       snapshotv1alpha1.PodGroupRestoreContainerStatus
}

// observeRestorePins returns pins only once every member can be pinned.
// A confirmed Pod loss refuses admission.
func observeRestorePins(
	restore *snapshotv1alpha1.PodGroupRestore, observed []podGroupRestoreMemberObservation,
) ([]restoreRuntimePin, podGroupAdmission) {
	pins := make([]restoreRuntimePin, 0, len(observed))
	for i, member := range restore.Status.Members {
		pod := observed[i]
		if pod.podDeleted {
			return nil, podGroupAdmission{podGroupAdmissionRefused, snapshotv1alpha1.PodGroupReasonTargetPodDeleted,
				fmt.Sprintf("Pod %q for member %q was lost before it could be pinned", member.Pod.Name, member.ID)}
		}
		if pin, ok := observeRuntimePin(restore, member, pod.pod); ok {
			pins = append(pins, pin)
		}
	}
	if len(pins) == len(observed) && len(pins) != 0 {
		return pins, podGroupAdmission{}
	}
	return nil, podGroupAdmission{}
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
