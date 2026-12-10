// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

const contentListPageSize = 500

func (r *SnapshotStoreReconciler) reconcileDeletion(ctx context.Context,
	store *snapshotv1alpha1.SnapshotStore,
) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(store, SnapshotStoreProtectionFinalizer) {
		return ctrl.Result{}, nil
	}
	storeID, _ := storeIDOf(store, r.Namespace)
	// Content that carries only a store ID belongs to the earliest store at
	// that location, so a refused duplicate counts only content that names it.
	countID := storeID
	if storeID != "" {
		duplicateOf, err := r.earlierStoreAtTheSameLocation(ctx, store, storeID)
		if err != nil {
			return ctrl.Result{}, err
		}
		if duplicateOf != "" {
			countID = ""
		}
	}
	users, err := r.contentUsing(ctx, store.Name, countID)
	if err != nil {
		return ctrl.Result{}, err
	}
	if users > 0 {
		message := usersMessage(users)
		previousReason := readyReason(store)
		if err := r.setReady(ctx, store, storeID, metav1.ConditionFalse, ReasonStoreTerminating, message); err != nil {
			return ctrl.Result{}, err
		}
		if previousReason != ReasonStoreTerminating {
			r.Recorder.Event(store, corev1.EventTypeWarning, ReasonStoreTerminating, message)
		}
		return ctrl.Result{RequeueAfter: storeTerminatingRecheck}, nil
	}
	base := store.DeepCopy()
	controllerutil.RemoveFinalizer(store, SnapshotStoreProtectionFinalizer)
	if err := r.Patch(ctx, store, client.MergeFrom(base)); err != nil && !apierrors.IsNotFound(err) {
		return ctrl.Result{}, err
	}
	r.forget(store.Name)
	return ctrl.Result{}, nil
}

func usersMessage(users int) string {
	if users == 1 {
		return "1 PodSnapshotContent object still uses this store"
	}
	return fmt.Sprintf("%d PodSnapshotContent objects still use this store", users)
}

// contentUsing counts content that names the store, or that names no store and
// carries the given store ID. It reads the spec fields without a cache, not
// the label, one page at a time.
func (r *SnapshotStoreReconciler) contentUsing(ctx context.Context, storeName, storeID string) (int, error) {
	users := 0
	continueToken := ""
	for {
		contents := &snapshotv1alpha1.PodSnapshotContentList{}
		if err := r.APIReader.List(ctx, contents, client.Limit(contentListPageSize), client.Continue(continueToken)); err != nil {
			return 0, err
		}
		for i := range contents.Items {
			binding := contents.Items[i].Spec.Storage
			if binding == nil {
				continue
			}
			if binding.SnapshotStoreName == storeName ||
				(binding.SnapshotStoreName == "" && storeID != "" && binding.StoreID == storeID) {
				users++
			}
		}
		continueToken = contents.Continue
		if continueToken == "" {
			return users, nil
		}
	}
}

// storesOfContent returns the terminating stores that a deleted content may
// have kept from being deleted.
func (r *SnapshotStoreReconciler) storesOfContent(ctx context.Context, obj client.Object) []reconcile.Request {
	content, ok := obj.(*snapshotv1alpha1.PodSnapshotContent)
	if !ok || content.Spec.Storage == nil {
		return nil
	}
	binding := content.Spec.Storage
	stores := &snapshotv1alpha1.SnapshotStoreList{}
	if err := r.List(ctx, stores); err != nil {
		log.FromContext(ctx).Error(err, "Failed to list SnapshotStores")
		return nil
	}
	var requests []reconcile.Request
	for i := range stores.Items {
		store := &stores.Items[i]
		if store.DeletionTimestamp.IsZero() {
			continue
		}
		if binding.SnapshotStoreName != "" {
			if store.Name != binding.SnapshotStoreName {
				continue
			}
		} else if storeID, err := storeIDOf(store, r.Namespace); err != nil || storeID != binding.StoreID {
			continue
		}
		requests = append(requests, reconcile.Request{NamespacedName: types.NamespacedName{Name: store.Name}})
	}
	return requests
}
