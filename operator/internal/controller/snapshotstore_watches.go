// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

type storeQueue = workqueue.TypedRateLimitingInterface[reconcile.Request]

// referenceHandler queues the stores that reference a Secret or ConfigMap. A
// created or changed object also resets their backoff; a deleted one does not.
func (r *SnapshotStoreReconciler) referenceHandler(
	stores func(context.Context, client.Object) []reconcile.Request,
) handler.EventHandler {
	enqueue := func(ctx context.Context, obj client.Object, q storeQueue, resetBackoff bool) {
		for _, request := range stores(ctx, obj) {
			if resetBackoff {
				r.forget(request.Name)
			}
			q.Add(request)
		}
	}
	return handler.Funcs{
		CreateFunc: func(ctx context.Context, e event.CreateEvent, q storeQueue) { enqueue(ctx, e.Object, q, true) },
		UpdateFunc: func(ctx context.Context, e event.UpdateEvent, q storeQueue) { enqueue(ctx, e.ObjectNew, q, true) },
		DeleteFunc: func(ctx context.Context, e event.DeleteEvent, q storeQueue) { enqueue(ctx, e.Object, q, false) },
	}
}

func (r *SnapshotStoreReconciler) storesUsingSecret(ctx context.Context, obj client.Object) []reconcile.Request {
	return r.storesReferencing(ctx, obj, func(spec *snapshotv1alpha1.S3StoreSpec) string {
		if spec.CredentialsSecretRef == nil {
			return ""
		}
		return spec.CredentialsSecretRef.Name
	})
}

func (r *SnapshotStoreReconciler) storesUsingConfigMap(ctx context.Context, obj client.Object) []reconcile.Request {
	return r.storesReferencing(ctx, obj, func(spec *snapshotv1alpha1.S3StoreSpec) string {
		if spec.CABundleConfigMapRef == nil {
			return ""
		}
		return spec.CABundleConfigMapRef.Name
	})
}

func (r *SnapshotStoreReconciler) storesReferencing(ctx context.Context, obj client.Object,
	referenced func(*snapshotv1alpha1.S3StoreSpec) string,
) []reconcile.Request {
	if obj.GetNamespace() != r.Namespace {
		return nil
	}
	stores := &snapshotv1alpha1.SnapshotStoreList{}
	if err := r.List(ctx, stores); err != nil {
		log.FromContext(ctx).Error(err, "Failed to list SnapshotStores")
		return nil
	}
	var requests []reconcile.Request
	for i := range stores.Items {
		store := &stores.Items[i]
		if store.Spec.S3 == nil || referenced(store.Spec.S3) != obj.GetName() {
			continue
		}
		requests = append(requests, reconcile.Request{NamespacedName: types.NamespacedName{Name: store.Name}})
	}
	return requests
}
