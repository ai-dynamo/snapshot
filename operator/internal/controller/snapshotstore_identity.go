// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"fmt"

	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/ai-dynamo/snapshot/api/storage"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// storeIDOf derives the store ID from the location fields of a store.
func storeIDOf(store *snapshotv1alpha1.SnapshotStore, namespace string) (string, error) {
	switch {
	case store.Spec.PVC != nil && store.Spec.S3 == nil:
		subPath := store.Spec.PVC.SubPath
		if subPath == "" {
			subPath = storage.PVCRoot
		}
		return storage.PVC{Namespace: namespace, ClaimName: store.Spec.PVC.ClaimName, BasePath: subPath}.StoreID()
	case store.Spec.S3 != nil && store.Spec.PVC == nil:
		return storage.S3{
			Endpoint: store.Spec.S3.Endpoint, Region: store.Spec.S3.Region,
			Bucket: store.Spec.S3.Bucket, Prefix: store.Spec.S3.Prefix,
		}.StoreID()
	default:
		return "", fmt.Errorf("exactly one of pvc or s3 must be set")
	}
}

func (r *SnapshotStoreReconciler) earlierStoreAtTheSameLocation(ctx context.Context,
	store *snapshotv1alpha1.SnapshotStore, storeID string,
) (string, error) {
	stores := &snapshotv1alpha1.SnapshotStoreList{}
	if err := r.List(ctx, stores); err != nil {
		return "", err
	}
	for i := range stores.Items {
		other := &stores.Items[i]
		if other.Name == store.Name {
			continue
		}
		otherID, err := storeIDOf(other, r.Namespace)
		if err != nil || otherID != storeID {
			continue
		}
		if createdBefore(other, store) {
			return other.Name, nil
		}
	}
	return "", nil
}

func createdBefore(a, b *snapshotv1alpha1.SnapshotStore) bool {
	if a.CreationTimestamp.Equal(&b.CreationTimestamp) {
		return a.Name < b.Name
	}
	return a.CreationTimestamp.Before(&b.CreationTimestamp)
}

func (r *SnapshotStoreReconciler) storesAtTheSameLocation(ctx context.Context, obj client.Object) []reconcile.Request {
	changed, ok := obj.(*snapshotv1alpha1.SnapshotStore)
	if !ok {
		return nil
	}
	storeID, err := storeIDOf(changed, r.Namespace)
	if err != nil {
		return nil
	}
	stores := &snapshotv1alpha1.SnapshotStoreList{}
	if err := r.List(ctx, stores); err != nil {
		log.FromContext(ctx).Error(err, "Failed to list SnapshotStores")
		return nil
	}
	var requests []reconcile.Request
	for i := range stores.Items {
		other := &stores.Items[i]
		if other.Name == changed.Name {
			continue
		}
		if otherID, err := storeIDOf(other, r.Namespace); err == nil && otherID == storeID {
			requests = append(requests, reconcile.Request{NamespacedName: types.NamespacedName{Name: other.Name}})
		}
	}
	return requests
}
