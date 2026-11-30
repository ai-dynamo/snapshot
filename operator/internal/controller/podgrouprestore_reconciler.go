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
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// +kubebuilder:rbac:groups=nvidia.com,resources=podgrouprestores,verbs=get;list;watch
// +kubebuilder:rbac:groups=nvidia.com,resources=podgrouprestores/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=nvidia.com,resources=podgroupsnapshotcontents;podsnapshotcontents,verbs=get;list;watch
// +kubebuilder:rbac:groups=core,resources=pods,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups=core,resources=events,verbs=create;patch

// PodGroupRestoreReconciler records and claims the Pods that join an attempt.
type PodGroupRestoreReconciler struct {
	client.Client
	NonCacheReadClient client.Reader
	Recorder           record.EventRecorder
}

// Reconcile observes the candidates, records their status, then sends claims.
func (r *PodGroupRestoreReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	restore := &snapshotv1alpha1.PodGroupRestore{}
	if err := r.Get(ctx, req.NamespacedName, restore); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !restoreAcceptsPods(restore) {
		return ctrl.Result{}, r.pruneRestorePods(ctx, restore)
	}

	observed, err := r.observePods(ctx, restore)
	if err != nil {
		return ctrl.Result{}, err
	}
	if err := r.recordStatus(ctx, restore, deriveRestorePodStatus(restore.Status, observed, time.Now())); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, r.claimPods(ctx, restore, observed.pods)
}

// restoreAcceptsPods reports whether an attempt can still record and claim Pods.
func restoreAcceptsPods(restore *snapshotv1alpha1.PodGroupRestore) bool {
	return restore.DeletionTimestamp.IsZero() &&
		!meta.IsStatusConditionTrue(restore.Status.Conditions, snapshotv1alpha1.PodGroupConditionReady) &&
		!meta.IsStatusConditionTrue(restore.Status.Conditions, snapshotv1alpha1.PodGroupConditionFailed)
}

// claimPods applies each prepared patch after status is recorded. If the
// status needed no write, the live check still fences a claim on the current
// attempt. A Pod conflict requeues for a fresh read and validation.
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
			if !apierrors.IsConflict(err) {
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

// SetupWithManager watches each attempt and the Pods that declare or claim it.
func (r *PodGroupRestoreReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&snapshotv1alpha1.PodGroupRestore{}).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(r.podToGroupRestores)).
		Complete(r)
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
