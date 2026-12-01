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
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// +kubebuilder:rbac:groups=nvidia.com,resources=podgrouprestores,verbs=get;list;watch;update;patch;delete
// +kubebuilder:rbac:groups=nvidia.com,resources=podgrouprestores/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=nvidia.com,resources=podgrouprestores/finalizers,verbs=update
// +kubebuilder:rbac:groups=nvidia.com,resources=podgroupsnapshotcontents;podsnapshotcontents,verbs=get;list;watch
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

// Reconcile observes the attempt, confirms formation decisions live, records
// the result, then sends claims.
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

	observed, err := r.observeFormation(ctx, restore, false, nil)
	if err != nil {
		return ctrl.Result{}, err
	}
	desired := deriveRestoreFormationStatus(restore, observed, time.Now())
	if formationNeedsConfirmation(restore.Status, desired) {
		// A clean live read does not clear an error from this pass.
		observed, err = r.observeFormation(ctx, restore, true, observed.incompleteErr)
		if err != nil {
			return ctrl.Result{}, err
		}
		desired = deriveRestoreFormationStatus(restore, observed, time.Now())
	}
	if err := r.recordStatus(ctx, restore, desired); err != nil {
		return ctrl.Result{}, err
	}
	if observed.incompleteErr != nil {
		return ctrl.Result{}, observed.incompleteErr
	}
	if restoreAcceptsPods(restore) {
		if err := r.claimPods(ctx, restore, observed.pods); err != nil {
			return ctrl.Result{}, err
		}
	}
	if err := r.cleanupRestore(ctx, restore); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: restoreFormationRequeue(restore, time.Now())}, nil
}

// reconcileInactiveRestore prunes recorded Pods and cleans up an ended attempt.
func (r *PodGroupRestoreReconciler) reconcileInactiveRestore(ctx context.Context, restore *snapshotv1alpha1.PodGroupRestore) error {
	observed := r.observeRecordedRestorePods(ctx, restore)
	next := restore.Status.DeepCopy()
	next.Pods = observed.podRecords(restore.Status.Pods)
	if !restore.DeletionTimestamp.IsZero() && !podGroupRestoreFinished(next) && !restoreAbandoned(next) {
		setPodGroupCondition(&next.Conditions, snapshotv1alpha1.PodGroupConditionFailed, metav1.ConditionTrue,
			podGroupCause{snapshotv1alpha1.PodGroupReasonCancelled, podGroupRestoreKind.cancelledMessage}, time.Now())
	}
	if err := r.recordStatus(ctx, restore, *next); err != nil {
		return err
	}
	if observed.incompleteErr != nil {
		return observed.incompleteErr
	}
	return r.cleanupRestore(ctx, restore)
}

// cleanupRestore deletes an ended or abandoned attempt after its recorded Pods
// are confirmed gone. The preconditions protect records added since observation.
func (r *PodGroupRestoreReconciler) cleanupRestore(ctx context.Context, restore *snapshotv1alpha1.PodGroupRestore) error {
	status := &restore.Status
	finished := podGroupRestoreFinished(status)
	abandoned := restoreAbandoned(status)
	if !restore.DeletionTimestamp.IsZero() {
		if (finished || abandoned) && controllerutil.ContainsFinalizer(restore, snapshotv1alpha1.PodGroupInUseFinalizer) {
			return removePodGroupFinalizer(ctx, r.Client, restore)
		}
		return nil
	}
	if len(status.Pods) != 0 || (!finished && !abandoned) {
		return nil
	}
	return client.IgnoreNotFound(r.Delete(ctx, restore, client.Preconditions{
		UID: &restore.UID, ResourceVersion: &restore.ResourceVersion,
	}))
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

// claimPods applies each prepared patch after status is recorded. If the
// status needed no write, the live check still fences a claim on the current
// attempt. A conflict or a missing Pod requeues for a fresh observation.
func (r *PodGroupRestoreReconciler) claimPods(
	ctx context.Context, restore *snapshotv1alpha1.PodGroupRestore, pods []restorePodObservation,
) error {
	if !slices.ContainsFunc(pods, func(pod restorePodObservation) bool { return pod.claim != nil }) {
		return nil
	}
	live := &snapshotv1alpha1.PodGroupRestore{}
	if err := r.NonCacheReadClient.Get(ctx, client.ObjectKeyFromObject(restore), live); err != nil {
		return client.IgnoreNotFound(err)
	}
	if live.UID != restore.UID || live.ResourceVersion != restore.ResourceVersion || !restoreAcceptsPods(live) {
		return nil
	}
	var errs []error
	for _, pod := range pods {
		if pod.claim == nil {
			continue
		}
		patch := client.MergeFromWithOptions(pod.pod, client.MergeFromWithOptimisticLock{})
		if err := r.Patch(ctx, pod.claim, patch); err != nil {
			err = fmt.Errorf("claim Pod %q: %w", pod.pod.Name, err)
			if !apierrors.IsConflict(err) && !apierrors.IsNotFound(err) {
				r.Recorder.Event(restore, corev1.EventTypeWarning, "ClaimFailed", err.Error())
			}
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// recordStatus patches changed status with an optimistic lock and emits the
// shared transition events. On success restore holds the patched object.
func (r *PodGroupRestoreReconciler) recordStatus(
	ctx context.Context, restore *snapshotv1alpha1.PodGroupRestore, desired snapshotv1alpha1.PodGroupRestoreStatus,
) error {
	if apiequality.Semantic.DeepEqual(restore.Status, desired) {
		return nil
	}
	original := restore.DeepCopy()
	restore.Status = desired
	return patchPodGroupStatus(ctx, r.Client, r.Recorder, original, restore, original.Status.Conditions, desired.Conditions)
}

// SetupWithManager watches each attempt, the Pods that declare or claim it,
// and the snapshot whose readiness or deletion affects formation.
func (r *PodGroupRestoreReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := validatePodGroupAgents(r.AgentNamespace, r.AgentSelector); err != nil {
		return err
	}
	podEvents := handler.EnqueueRequestsFromMapFunc(r.podToGroupRestores)
	podDeletes := handler.EnqueueRequestsFromMapFunc(r.deletedPodToGroupRestores)
	return ctrl.NewControllerManagedBy(mgr).
		For(&snapshotv1alpha1.PodGroupRestore{}).
		Watches(&corev1.Pod{}, handler.Funcs{
			CreateFunc: podEvents.Create, UpdateFunc: podEvents.Update,
			DeleteFunc: podDeletes.Delete, GenericFunc: podEvents.Generic,
		}).
		Watches(&snapshotv1alpha1.PodGroupSnapshot{}, handler.EnqueueRequestsFromMapFunc(r.snapshotToGroupRestores)).
		Complete(r)
}

// snapshotToGroupRestores wakes attempts of this snapshot incarnation.
func (r *PodGroupRestoreReconciler) snapshotToGroupRestores(ctx context.Context, obj client.Object) []reconcile.Request {
	var list snapshotv1alpha1.PodGroupRestoreList
	if err := r.List(ctx, &list, client.InNamespace(obj.GetNamespace()),
		client.MatchingFields{podGroupRestoreSnapshotUIDField: string(obj.GetUID())}); err != nil {
		log.FromContext(ctx).Error(err, "List PodGroupRestores for PodGroupSnapshot", "snapshot", client.ObjectKeyFromObject(obj))
		return nil
	}
	requests := make([]reconcile.Request, 0, len(list.Items))
	for i := range list.Items {
		requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&list.Items[i])})
	}
	return requests
}

// podToGroupRestores wakes the attempt in the claim and the one computed from
// the declaration. Both may apply when the Pod's declaration changes.
func (r *PodGroupRestoreReconciler) podToGroupRestores(ctx context.Context, obj client.Object) []reconcile.Request {
	var requests []reconcile.Request
	if uid, claimed, err := podcontract.RestoreGroupClaimOf(obj.GetAnnotations()); claimed && err == nil {
		var list snapshotv1alpha1.PodGroupRestoreList
		if err := r.List(ctx, &list, client.InNamespace(obj.GetNamespace()),
			client.MatchingFields{podGroupRestoreUIDField: string(uid)}); err != nil {
			log.FromContext(ctx).Error(err, "List PodGroupRestores for a claimed Pod", "pod", client.ObjectKeyFromObject(obj))
		} else {
			for i := range list.Items {
				requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&list.Items[i])})
			}
		}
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
	if !slices.Contains(requests, req) {
		requests = append(requests, req)
	}
	return requests
}

// deletedPodToGroupRestores also wakes attempts that recorded this UID, even
// if the Pod's declaration has changed or its snapshot is gone.
func (r *PodGroupRestoreReconciler) deletedPodToGroupRestores(ctx context.Context, obj client.Object) []reconcile.Request {
	requests := r.podToGroupRestores(ctx, obj)
	var list snapshotv1alpha1.PodGroupRestoreList
	if err := r.List(ctx, &list, client.InNamespace(obj.GetNamespace()),
		client.MatchingFields{podGroupRestoreRecordedPodUIDField: string(obj.GetUID())}); err != nil {
		log.FromContext(ctx).Error(err, "List PodGroupRestores for a deleted Pod", "pod", client.ObjectKeyFromObject(obj))
		return requests
	}
	for i := range list.Items {
		req := reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&list.Items[i])}
		if !slices.Contains(requests, req) {
			requests = append(requests, req)
		}
	}
	return requests
}
