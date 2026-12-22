// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// SetupWithManager retains five Kubernetes watches. The queue source is
// installed before workers start, after which only the worker uses the handle.
// Controller-runtime waits for all five informers to sync before reconciliation.
func (r *SnapshotNodeCacheReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named(snapshotNodeCacheControllerName).
		WithOptions(controller.Options{MaxConcurrentReconciles: 1}).
		Watches(&snapshotv1alpha1.SnapshotNodeCache{}, nodeCacheEvents(), builder.WithPredicates(nodeCacheChanged(r.Now))).
		Watches(&snapshotv1alpha1.SnapshotCachePolicy{}, nodeCacheEvents(), builder.WithPredicates(cachePolicySelectionChanged())).
		Watches(&snapshotv1alpha1.PodSnapshot{}, nodeCacheEvents(), builder.WithPredicates(snapshotSelectionChanged())).
		Watches(&snapshotv1alpha1.PodSnapshotContent{}, nodeCacheEvents(), builder.WithPredicates(contentSelectionChanged())).
		Watches(&corev1.Node{}, nodeCacheEvents(), builder.WithPredicates(nodeSelectionChanged())).
		WatchesRawSource(source.Func(func(_ context.Context, queue workqueue.TypedRateLimitingInterface[reconcile.Request]) error {
			r.workQueue = queue
			queue.Add(nodeCachePass)
			return nil
		})).Complete(r)
}

func nodeCacheEvents() handler.EventHandler {
	return handler.Funcs{
		CreateFunc: func(_ context.Context, e event.CreateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			if e.IsInInitialList {
				q.Add(nodeCachePass)
				return
			}
			q.Add(nodeCacheObjectRequest(e.Object, false))
		},
		DeleteFunc: func(_ context.Context, e event.DeleteEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			q.Add(nodeCacheObjectRequest(e.Object, true))
		},
		GenericFunc: func(_ context.Context, e event.GenericEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			q.Add(nodeCacheObjectRequest(e.Object, true))
		},
		UpdateFunc: func(_ context.Context, e event.UpdateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			switch after := e.ObjectNew.(type) {
			case *corev1.Node:
				before, ok := e.ObjectOld.(*corev1.Node)
				if !ok || before.UID != after.UID || !apiequality.Semantic.DeepEqual(before.Labels, after.Labels) {
					q.Add(nodeCacheRequest(nodeCacheNodeWork, after.Name))
				} else {
					q.Add(nodeCacheRequest(nodeCacheSchedulingWork, after.Name))
				}
			case *snapshotv1alpha1.SnapshotNodeCache:
				before, ok := e.ObjectOld.(*snapshotv1alpha1.SnapshotNodeCache)
				kind := nodeCacheSchedulingWork
				if !ok || before.UID != after.UID || !apiequality.Semantic.DeepEqual(before.DeletionTimestamp, after.DeletionTimestamp) || nodeCacheRemovalChanged(before, after) {
					kind = nodeCacheNodeWork
				}
				q.Add(nodeCacheRequest(kind, after.Name))
			default:
				q.Add(nodeCachePass)
			}
		},
	}
}

func nodeCacheObjectRequest(obj client.Object, selection bool) reconcile.Request {
	switch obj.(type) {
	case *corev1.Node:
		return nodeCacheRequest(nodeCacheNodeWork, obj.GetName())
	case *snapshotv1alpha1.SnapshotNodeCache:
		kind := nodeCacheSchedulingWork
		if selection {
			kind = nodeCacheNodeWork
		}
		return nodeCacheRequest(kind, obj.GetName())
	default:
		return nodeCachePass
	}
}

func nodeCacheRemovalChanged(before, after *snapshotv1alpha1.SnapshotNodeCache) bool {
	selected := make(map[string]bool, len(before.Spec.Snapshots))
	for _, entry := range before.Spec.Snapshots {
		selected[entry.ContentUID] = true
	}
	rows := make(map[string]snapshotv1alpha1.NodeCacheSnapshotStatus, len(after.Status.Snapshots))
	for _, row := range after.Status.Snapshots {
		rows[row.ContentUID] = row
	}
	for _, row := range before.Status.Snapshots {
		if selected[row.ContentUID] {
			continue
		}
		next, exists := rows[row.ContentUID]
		if !exists || row.State != next.State || !apiequality.Semantic.DeepEqual(row.LastFailureTime, next.LastFailureTime) {
			return true
		}
	}
	return false
}
