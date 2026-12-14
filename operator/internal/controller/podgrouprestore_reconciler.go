// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// +kubebuilder:rbac:groups=nvidia.com,resources=podgrouprestores,verbs=get;list;watch;patch;delete
// +kubebuilder:rbac:groups=nvidia.com,resources=podgrouprestores/status,verbs=patch
// +kubebuilder:rbac:groups=nvidia.com,resources=podgroupsnapshots;podgroupsnapshotcontents;podsnapshotcontents,verbs=get;list;watch
// +kubebuilder:rbac:groups=core,resources=pods,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups=core,resources=events,verbs=create;patch

// PodGroupRestoreReconciler tracks a group's registration, formation, and restore.
type PodGroupRestoreReconciler struct {
	client.Client
	NonCacheReadClient client.Reader
	Recorder           record.EventRecorder
	AgentNamespace     string
	AgentSelector      labels.Selector
}

// Reconcile observes the attempt and records any progress. Only a pass with
// unchanged status can claim Pods, after confirming the attempt still accepts work.
func (r *PodGroupRestoreReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	restore := &snapshotv1alpha1.PodGroupRestore{}
	if err := r.Get(ctx, req.NamespacedName, restore); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if podGroupRestoreFinished(&restore.Status) || (restore.Status.FormedTime == nil && !restoreAcceptsPods(restore)) {
		return ctrl.Result{}, r.reconcileInactiveRestore(ctx, restore)
	}
	if restore.Status.FormedTime != nil {
		return r.reconcileFormedRestore(ctx, restore)
	}

	return r.reconcileFormingRestore(ctx, restore)
}

// reconcileFormingRestore records candidates and confirms the facts needed to
// freeze membership or end formation.
func (r *PodGroupRestoreReconciler) reconcileFormingRestore(ctx context.Context, restore *snapshotv1alpha1.PodGroupRestore) (ctrl.Result, error) {
	snapshot, snapshotErr := resolveRestoreSnapshot(ctx, r.Client, restore)
	candidates, listErr := listRestoreCandidates(ctx, r.Client, restore,
		client.MatchingFields{podGroupRestoreSourceField: restore.Spec.SnapshotRef.Name})
	var observed restorePodsObservation
	var readErr error
	if listErr == nil {
		observed, readErr = r.resolveRestoreRegistrations(ctx, restore, snapshot, candidates)
	}
	readErr = errors.Join(snapshotErr, listErr, readErr)

	var members []restorePodObservation
	var blocker, failure *podGroupCause
	if readErr == nil && !formationExpired(restore, time.Now()) {
		members, blocker, readErr = r.resolveRestoreFormation(ctx, r.Client, observed)
	}

	// A single live read checks apparent loss and authorizes the transitions
	// that depend on the active snapshot. Cache lag alone cannot start work.
	var active *snapshotv1alpha1.PodGroupSnapshot
	if (snapshot == nil && snapshotErr == nil) || formationExpired(restore, time.Now()) ||
		(readErr == nil && (len(members) != 0 || restoreRegistrationNeedsConfirmation(restore.Status.Pods, observed))) {
		current, err := confirmRestoreSnapshotIdentity(ctx, r.NonCacheReadClient, restore)
		readErr = errors.Join(readErr, err)
		if current.active {
			active = current.snapshot
		}
		switch {
		case err != nil:
			// The read could not settle cancellation or expiry.
		case !current.active:
			observed.pods = nil
			failure = &podGroupCause{snapshotv1alpha1.PodGroupReasonCancelled,
				fmt.Sprintf("PodGroupSnapshot %q is gone, replaced, or being deleted", restore.Spec.SnapshotRef.Name)}
			blocker = &podGroupCause{snapshotv1alpha1.PodGroupReasonSnapshotNotReady, "waiting for the PodGroupSnapshot and its bound content"}
		case readErr == nil && len(members) != 0 && !formationExpired(restore, time.Now()):
			var discovered []restorePodObservation
			members, discovered, blocker, readErr = r.confirmRestoreFormation(ctx, restore, active, observed)
			observed.pods = append(observed.pods, discovered...)
		}
	}
	now := time.Now()
	// No member has work during formation. A confirmation that uses up the
	// placement budget cannot form the group, even if all members are ready.
	if active != nil && formationExpired(restore, now) {
		failure = &podGroupCause{snapshotv1alpha1.PodGroupReasonFormationTimeout,
			fmt.Sprintf("the group did not form within %d seconds", restore.Spec.FormationTimeoutSeconds)}
	}
	records := observed.podRecords()
	if failure != nil && failure.reason == snapshotv1alpha1.PodGroupReasonCancelled {
		records = restore.Status.Pods
	}

	if readErr != nil {
		records = restoreIdentitiesAfterReadError(restore.Status.Pods, observed)
		members, blocker = nil, nil
		// A nil snapshot skips recounting, so the status copy keeps the last counts.
		observed.source = restoreSource{}
	}
	desired := deriveRestoreFormationStatus(restore, records, observed, members, blocker, failure, now)
	if readErr != nil {
		return ctrl.Result{}, r.recordRestoreReadError(ctx, restore, desired, readErr)
	}
	if err := r.applyRestoreProgress(ctx, restore, desired, observed.pods); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: restoreFormationRequeue(restore)}, nil
}

// restoreSnapshotConfirmation retains the current object even if it cannot
// authorize new registrations. A formed attempt can still use a deleting source.
type restoreSnapshotConfirmation struct {
	snapshot *snapshotv1alpha1.PodGroupSnapshot
	active   bool
}

// confirmRestoreSnapshotIdentity checks the snapshot before forming, ending
// formation, recording mappings, claiming Pods or writing the first pins.
func confirmRestoreSnapshotIdentity(ctx context.Context, reader client.Reader, restore *snapshotv1alpha1.PodGroupRestore) (restoreSnapshotConfirmation, error) {
	key := client.ObjectKey{Namespace: restore.Namespace, Name: restore.Spec.SnapshotRef.Name}
	current, err := readRestoreSnapshot(ctx, reader, restore)
	var reason string
	switch {
	case err != nil:
		return restoreSnapshotConfirmation{}, fmt.Errorf("confirm PodGroupSnapshot %s for restore: %w", key, err)
	case current == nil:
		reason = "snapshot not found"
	case current.UID != restore.Spec.SnapshotRef.UID:
		reason = "snapshot UID changed"
	case !current.DeletionTimestamp.IsZero():
		reason = "snapshot is being deleted"
	default:
		return restoreSnapshotConfirmation{snapshot: current, active: true}, nil
	}
	log.FromContext(ctx).V(1).Info("PodGroupSnapshot is inactive", "restore", client.ObjectKeyFromObject(restore), "reason", reason)
	return restoreSnapshotConfirmation{snapshot: current}, nil
}

// reconcileInactiveRestore prunes recorded Pods and cleans up an ended attempt.
func (r *PodGroupRestoreReconciler) reconcileInactiveRestore(ctx context.Context, restore *snapshotv1alpha1.PodGroupRestore) error {
	observed, readErr := r.resolveRecordedRestorePods(ctx, restore)
	next := restore.Status.DeepCopy()
	next.Pods = observed.podRecords()
	if readErr != nil {
		next.Pods = restoreIdentitiesAfterReadError(restore.Status.Pods, observed)
	}
	if !restore.DeletionTimestamp.IsZero() && !podGroupRestoreFinished(next) && !restoreAbandoned(next) {
		setPodGroupCondition(&next.Conditions, snapshotv1alpha1.PodGroupConditionFailed, metav1.ConditionTrue,
			podGroupCause{snapshotv1alpha1.PodGroupReasonCancelled, podGroupRestoreKind.cancelledMessage}, time.Now())
	}
	if readErr != nil {
		return r.recordRestoreReadError(ctx, restore, *next, readErr)
	}
	return r.applyRestoreProgress(ctx, restore, *next, nil)
}

// cleanupRestore retains an attempt for diagnosis while any recorded Pod exists.
// During deletion, only live claims hold the finalizer.
func (r *PodGroupRestoreReconciler) cleanupRestore(ctx context.Context, restore *snapshotv1alpha1.PodGroupRestore) error {
	status := &restore.Status
	if !podGroupRestoreFinished(status) && !restoreAbandoned(status) {
		return nil
	}
	if !restore.DeletionTimestamp.IsZero() {
		if !controllerutil.ContainsFinalizer(restore, snapshotv1alpha1.PodGroupInUseFinalizer) {
			return nil
		}
		held, err := r.confirmRestoreClaims(ctx, restore)
		if err != nil || held {
			return err
		}
		return removePodGroupFinalizer(ctx, r.Client, restore)
	}
	if len(status.Pods) != 0 {
		return nil
	}
	return client.IgnoreNotFound(r.Delete(ctx, restore, client.Preconditions{
		UID: &restore.UID, ResourceVersion: &restore.ResourceVersion,
	}))
}

// confirmRestoreClaims checks the API server before treating an apparent lack of claims as final.
func (r *PodGroupRestoreReconciler) confirmRestoreClaims(ctx context.Context, restore *snapshotv1alpha1.PodGroupRestore) (bool, error) {
	for _, entry := range restore.Status.Pods {
		key := client.ObjectKey{Namespace: restore.Namespace, Name: entry.Name}
		pod, err := readRestorePod(ctx, r.Client, key)
		if err != nil {
			return false, err
		}
		if pod != nil && pod.UID == entry.UID && pod.Annotations[podcontract.RestoreGroupUIDAnnotation] == string(restore.UID) {
			return true, nil
		}
		live, err := confirmRestorePodUID(ctx, r.NonCacheReadClient, key, entry.UID)
		if err != nil {
			return false, fmt.Errorf("confirm claim of Pod %s: %w", key, err)
		}
		if live != nil && live.Annotations[podcontract.RestoreGroupUIDAnnotation] == string(restore.UID) {
			return true, nil
		}
	}
	return false, nil
}

// restoreAbandoned reports whether an empty attempt never formed or started its clock.
func restoreAbandoned(status *snapshotv1alpha1.PodGroupRestoreStatus) bool {
	return len(status.Pods) == 0 && status.FormedTime == nil && status.FormationStartTime == nil
}

// restoreAcceptsPods reports whether an attempt can still record and claim Pods.
func restoreAcceptsPods(restore *snapshotv1alpha1.PodGroupRestore) bool {
	return restore.DeletionTimestamp.IsZero() &&
		!meta.IsStatusConditionTrue(restore.Status.Conditions, snapshotv1alpha1.PodGroupConditionReady) &&
		!meta.IsStatusConditionTrue(restore.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed)
}

// applyRestoreProgress records the observation before handling errors or cleanup.
// Claims based on new status wait for the next pass through the watch.
func (r *PodGroupRestoreReconciler) applyRestoreProgress(
	ctx context.Context, restore *snapshotv1alpha1.PodGroupRestore, desired snapshotv1alpha1.PodGroupRestoreStatus,
	pods []restorePodObservation,
) error {
	wrote, err := r.recordStatus(ctx, restore, desired)
	if err != nil {
		if apierrors.IsConflict(err) {
			return nil
		}
		return err
	}
	if err := r.cleanupRestore(ctx, restore); err != nil {
		return err
	}
	if wrote || !restoreAcceptsPods(restore) {
		return nil
	}
	return r.claimPods(ctx, restore, pods)
}

// recordRestoreReadError saves status derived from verified information. An
// incomplete pass makes no claims or cleanup decisions.
func (r *PodGroupRestoreReconciler) recordRestoreReadError(ctx context.Context, restore *snapshotv1alpha1.PodGroupRestore,
	desired snapshotv1alpha1.PodGroupRestoreStatus, readErr error,
) error {
	if _, err := r.recordStatus(ctx, restore, desired); err != nil && !apierrors.IsConflict(err) {
		return errors.Join(readErr, err)
	}
	return readErr
}

// claimPods applies prepared patches after checking the attempt accepts work.
// A conflict is resolved when the Pod watch delivers the newer version.
func (r *PodGroupRestoreReconciler) claimPods(
	ctx context.Context, restore *snapshotv1alpha1.PodGroupRestore, pods []restorePodObservation,
) error {
	if !slices.ContainsFunc(pods, restorePodObservation.needsClaim) {
		return nil
	}
	live := &snapshotv1alpha1.PodGroupRestore{}
	confirmed, err := confirmPodGroupWork(ctx, r.NonCacheReadClient, restore, live, restoreAcceptsPods)
	if err != nil || !confirmed {
		return err
	}
	var deadline time.Time
	switch {
	case live.Status.FormedTime != nil:
		deadline = live.Status.FormedTime.Add(time.Duration(live.Spec.DeadlineSeconds) * time.Second)
	case live.Status.FormationStartTime != nil:
		deadline = formationDeadline(live.Status.FormationStartTime, live.Spec.FormationTimeoutSeconds)
	}
	var errs []error
	for _, pod := range pods {
		if !deadline.IsZero() && !time.Now().Before(deadline) {
			break
		}
		if !pod.needsClaim() {
			continue
		}
		claim, err := renderClaim(restore, pod)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		patch := client.MergeFromWithOptions(pod.pod, client.MergeFromWithOptimisticLock{})
		if err := r.Patch(ctx, claim, patch); err != nil && !apierrors.IsConflict(err) && !apierrors.IsNotFound(err) {
			errs = append(errs, fmt.Errorf("claim Pod %q: %w", pod.pod.Name, err))
		}
	}
	return errors.Join(errs...)
}

// recordStatus patches changed status with an optimistic lock and emits the
// shared transition events. A successful patch returns true and updates restore
// with the persisted object.
func (r *PodGroupRestoreReconciler) recordStatus(
	ctx context.Context, restore *snapshotv1alpha1.PodGroupRestore, desired snapshotv1alpha1.PodGroupRestoreStatus,
) (wrote bool, err error) {
	setPodGroupObservedGeneration(desired.Conditions, restore.Generation)
	if apiequality.Semantic.DeepEqual(restore.Status, desired) {
		return false, nil
	}
	original := restore.DeepCopy()
	restore.Status = desired
	err = patchPodGroupStatus(ctx, r.Status(), r.Recorder, original, restore, original.Status.Conditions, desired.Conditions)
	return err == nil, err
}

// SetupWithManager watches each attempt, the Pods it records, claims or matches,
// and the snapshot whose readiness or deletion affects formation.
func (r *PodGroupRestoreReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&snapshotv1alpha1.PodGroupRestore{}).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(r.podToGroupRestores)).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, _ client.Object) []reconcile.Request {
			return listRequests(ctx, r.Client, &snapshotv1alpha1.PodGroupRestoreList{}, client.MatchingFields{podGroupAgentWaitField: "true"})
		}), builder.WithPredicates(podGroupAgentEvents(r.AgentNamespace, r.AgentSelector))).
		Watches(&snapshotv1alpha1.PodGroupSnapshot{}, handler.EnqueueRequestsFromMapFunc(r.snapshotToGroupRestores)).
		Watches(&snapshotv1alpha1.PodGroupSnapshotContent{}, handler.EnqueueRequestsFromMapFunc(r.contentToGroupRestores)).
		Watches(&snapshotv1alpha1.PodSnapshotContent{}, handler.EnqueueRequestsFromMapFunc(r.contentToGroupRestores)).
		Complete(r)
}

// snapshotToGroupRestores wakes attempts of this snapshot incarnation.
func (r *PodGroupRestoreReconciler) snapshotToGroupRestores(ctx context.Context, obj client.Object) []reconcile.Request {
	return listRequests(ctx, r.Client, &snapshotv1alpha1.PodGroupRestoreList{}, client.InNamespace(obj.GetNamespace()),
		client.MatchingFields{podGroupRestoreSnapshotUIDField: string(obj.GetUID())})
}

// contentToGroupRestores wakes attempts when the group or a member's content changes.
func (r *PodGroupRestoreReconciler) contentToGroupRestores(ctx context.Context, obj client.Object) []reconcile.Request {
	name := obj.GetName()
	if member, ok := obj.(*snapshotv1alpha1.PodSnapshotContent); ok {
		if member.Spec.PodGroup == nil {
			return nil
		}
		name = member.Spec.PodGroup.Name
	}
	var groups snapshotv1alpha1.PodGroupSnapshotList
	if err := r.List(ctx, &groups, client.MatchingFields{podGroupBoundContentField: name}); err != nil {
		log.FromContext(ctx).Error(err, "List snapshots bound to record", "record", name)
		return nil
	}
	var requests []reconcile.Request
	for i := range groups.Items {
		requests = append(requests, r.snapshotToGroupRestores(ctx, &groups.Items[i])...)
	}
	return requests
}

// podToGroupRestores wakes attempts that recorded this Pod and those named by
// its claim or declaration. The recorded UID still works if either was removed.
func (r *PodGroupRestoreReconciler) podToGroupRestores(ctx context.Context, obj client.Object) []reconcile.Request {
	namespace := client.InNamespace(obj.GetNamespace())
	requests := listRequests(ctx, r.Client, &snapshotv1alpha1.PodGroupRestoreList{}, namespace,
		client.MatchingFields{podGroupRestoreRecordedPodUIDField: string(obj.GetUID())})
	if uid, claimed, err := podcontract.RestoreGroupClaimOf(obj.GetAnnotations()); claimed && err == nil {
		requests = appendDistinctRequests(requests, listRequests(ctx, r.Client, &snapshotv1alpha1.PodGroupRestoreList{}, namespace,
			client.MatchingFields{podGroupUIDField: string(uid)})...)
	}
	if obj.GetAnnotations()[podcontract.RestoreFromGroupAnnotation] == "" {
		return requests
	}
	declaration, err := podcontract.ParseGroupRestoreDeclaration(obj.GetAnnotations(), obj.GetLabels())
	if err != nil {
		return requests
	}
	key := client.ObjectKey{Namespace: obj.GetNamespace(), Name: declaration.SnapshotName}
	snapshot := &snapshotv1alpha1.PodGroupSnapshot{}
	if err := r.Get(ctx, key, snapshot); err != nil {
		if err := client.IgnoreNotFound(err); err != nil {
			log.FromContext(ctx).Error(err, "Get PodGroupSnapshot for a declared Pod", "snapshot", key)
		}
		return requests
	}
	req := reconcile.Request{NamespacedName: client.ObjectKey{
		Namespace: key.Namespace,
		Name:      podGroupRestoreName(snapshot.Name, snapshot.UID, declaration.GroupKey),
	}}
	return appendDistinctRequests(requests, req)
}
