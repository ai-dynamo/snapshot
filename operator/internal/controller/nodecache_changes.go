// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"cmp"
	"context"
	"fmt"
	"slices"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/priorityqueue"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	api "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

type nodeCacheQueue = workqueue.TypedRateLimitingInterface[reconcile.Request]

func (r *SnapshotNodeCacheReconciler) SetupWithManager(mgr ctrl.Manager) error {
	h := r.nodeCacheEvents()
	return ctrl.NewControllerManagedBy(mgr).
		Named(snapshotNodeCacheControllerName).
		WithOptions(controller.Options{MaxConcurrentReconciles: 1}).
		Watches(&api.SnapshotNodeCache{}, h).
		Watches(&api.SnapshotCachePolicy{}, h).
		Watches(&api.PodSnapshot{}, h).
		Watches(&api.PodSnapshotContent{}, h).
		Watches(&corev1.Node{}, h).
		WatchesRawSource(source.Func(func(_ context.Context, queue nodeCacheQueue) error {
			r.workQueue = queue
			queue.Add(nodeCachePass)
			return nil
		})).Complete(r)
}

// Handlers use the informer cache to queue affected nodes. Only the worker changes state.
func (r *SnapshotNodeCacheReconciler) nodeCacheEvents() handler.EventHandler {
	handle := func(ctx context.Context, before, after client.Object, created bool, q nodeCacheQueue) {
		if ctx.Err() != nil {
			return
		}
		var err error
		switch cmp.Or(after, before).(type) {
		case *corev1.Node:
			old, _ := before.(*corev1.Node)
			node, _ := after.(*corev1.Node)
			onNodeChange(old, node, q)
		case *api.SnapshotNodeCache:
			old, _ := before.(*api.SnapshotNodeCache)
			cache, _ := after.(*api.SnapshotNodeCache)
			onNodeCacheChange(old, cache, created, q)
		case *api.SnapshotCachePolicy:
			old, _ := before.(*api.SnapshotCachePolicy)
			policy, _ := after.(*api.SnapshotCachePolicy)
			err = r.onPolicyChange(ctx, old, policy, q)
		case *api.PodSnapshot, *api.PodSnapshotContent:
			err = r.onSnapshotChange(ctx, before, after, q)
		default:
			q.Add(nodeCachePass)
		}
		if err != nil && ctx.Err() == nil {
			log.FromContext(ctx).Error(err, "Failed to find affected nodes", "resource", fmt.Sprintf("%T", cmp.Or(after, before)))
			q.Add(nodeCachePass)
		}
	}
	return handler.Funcs{
		CreateFunc: func(ctx context.Context, e event.CreateEvent, q nodeCacheQueue) {
			if e.IsInInitialList {
				if content, ok := e.Object.(*api.PodSnapshotContent); ok {
					logUnresolvedImport(ctx, content)
				}
				q.Add(nodeCachePass)
				return
			}
			handle(ctx, nil, e.Object, true, q)
		},
		UpdateFunc: func(ctx context.Context, e event.UpdateEvent, q nodeCacheQueue) {
			// A missing old selector or binding can hide nodes that lost a match.
			switch e.ObjectNew.(type) {
			case *api.SnapshotCachePolicy:
				if old, _ := e.ObjectOld.(*api.SnapshotCachePolicy); old == nil {
					q.Add(nodeCachePass)
					return
				}
			case *api.PodSnapshot:
				if old, _ := e.ObjectOld.(*api.PodSnapshot); old == nil {
					q.Add(nodeCachePass)
					return
				}
			case *api.PodSnapshotContent:
				if old, _ := e.ObjectOld.(*api.PodSnapshotContent); old == nil {
					q.Add(nodeCachePass)
					return
				}
			}
			handle(ctx, e.ObjectOld, e.ObjectNew, false, q)
		},
		DeleteFunc: func(ctx context.Context, e event.DeleteEvent, q nodeCacheQueue) {
			handle(ctx, e.Object, nil, false, q)
		},
		GenericFunc: func(_ context.Context, _ event.GenericEvent, q nodeCacheQueue) {
			q.Add(nodeCachePass)
		},
	}
}

// onNodeChange queues selection for a node that is new, deleted or relabeled, and a
// scheduling check if only its readiness changed.
func onNodeChange(before, after *corev1.Node, q nodeCacheQueue) {
	node := cmp.Or(after, before)
	if node == nil {
		q.Add(nodeCachePass)
		return
	}
	if before == nil || after == nil || before.UID != after.UID || !apiequality.Semantic.DeepEqual(before.Labels, after.Labels) {
		q.Add(nodeCacheRequest(nodeCacheNodeWork, node.Name))
	} else if nodeIsReady(before) != nodeIsReady(after) {
		q.Add(nodeCacheRequest(nodeCacheSchedulingWork, node.Name))
	}
}

// A slot change can wake dispatch independently of work for the node.
func onNodeCacheChange(before, after *api.SnapshotNodeCache, created bool, q nodeCacheQueue) {
	cache := cmp.Or(after, before)
	if cache == nil {
		q.Add(nodeCachePass)
		return
	}

	lostGrant := before != nil && before.Spec.Source != nil && (after == nil || after.Spec.Source == nil || before.UID != after.UID)
	if lostGrant || fillFinished(before, after) {
		queueUrgentDispatch(q)
	} else if after != nil && after.Spec.Source != nil && (before == nil || before.Spec.Source == nil) {
		q.Add(nodeCacheDispatch)
	}
	if !created && cacheNeedsSelection(before, after) {
		q.Add(nodeCacheRequest(nodeCacheNodeWork, cache.Name))
	} else if created || schedulingChanged(before, after) {
		q.Add(nodeCacheRequest(nodeCacheSchedulingWork, cache.Name))
	}
}

// A completed fill should release its slot ahead of queued policy changes.
func queueUrgentDispatch(q nodeCacheQueue) {
	if pq, ok := q.(priorityqueue.PriorityQueue[reconcile.Request]); ok {
		pq.AddWithOpts(priorityqueue.AddOpts{Priority: new(1)}, nodeCacheDispatch)
	} else if q != nil {
		q.Add(nodeCacheDispatch)
	}
}

// Use a distinct timer key so its priority cannot promote ordinary dispatches.
func (r *SnapshotNodeCacheReconciler) scheduleGrantCheck() {
	if pq, ok := r.workQueue.(priorityqueue.PriorityQueue[reconcile.Request]); ok {
		pq.AddWithOpts(priorityqueue.AddOpts{After: nodeCacheQueueInterval, Priority: new(1)}, nodeCacheHolderCheck)
	} else if r.workQueue != nil {
		r.workQueue.AddAfter(nodeCacheHolderCheck, nodeCacheQueueInterval)
	}
}

// cacheNeedsSelection reports whether the cache was deleted or replaced, started deletion,
// lost its last copy after it was deselected, or arrived without its old object.
func cacheNeedsSelection(before, after *api.SnapshotNodeCache) bool {
	if before == nil || after == nil {
		return true
	}
	cleanupFinished := len(before.Status.Snapshots) > 0 && len(after.Status.Snapshots) == 0 && len(after.Spec.Snapshots) == 0
	return cleanupFinished || before.UID != after.UID || !apiequality.Semantic.DeepEqual(before.DeletionTimestamp, after.DeletionTimestamp)
}

// Dispatch promptly when the granted row finishes, starts removal, or loses room.
func fillFinished(before, after *api.SnapshotNodeCache) bool {
	if before == nil || after == nil || before.Spec.Source == nil || after.Spec.Source == nil {
		return false
	}
	return grantStillNeeded(before) && !grantStillNeeded(after)
}

// schedulingChanged reports whether the update can change a fill decision. It ignores
// storage totals and heartbeats.
func schedulingChanged(before, after *api.SnapshotNodeCache) bool {
	sameCopy := func(a, b api.NodeCacheSnapshotStatus) bool {
		return a.ContentUID == b.ContentUID && a.State == b.State && a.Attempts == b.Attempts && a.LastFailureTime.Equal(b.LastFailureTime)
	}
	return before.Status.Initialized != after.Status.Initialized ||
		before.Status.LastGrantUID != after.Status.LastGrantUID || !apiequality.Semantic.DeepEqual(before.Spec, after.Spec) ||
		!slices.EqualFunc(before.Status.Snapshots, after.Status.Snapshots, sameCopy)
}

// onPolicyChange queues the nodes that the policy selects or selected. It includes the old
// selector so nodes that lost the policy can withdraw their copies.
func (r *SnapshotNodeCacheReconciler) onPolicyChange(ctx context.Context, before, after *api.SnapshotCachePolicy, q nodeCacheQueue) error {
	if before != nil && after != nil && before.UID == after.UID && apiequality.Semantic.DeepEqual(before.Spec, after.Spec) {
		return nil
	}
	var selectors []labels.Selector
	if before != nil {
		selectors = append(selectors, labels.SelectorFromSet(before.Spec.NodeSelector))
	}
	if after != nil {
		selectors = append(selectors, labels.SelectorFromSet(after.Spec.NodeSelector))
	}
	return r.enqueueMatchingNodes(ctx, selectors, q)
}

// Log an invalid source once when the content changes, even if many nodes select it.
func logUnresolvedImport(ctx context.Context, content *api.PodSnapshotContent) {
	if content == nil || !content.IsImported() || !content.DeletionTimestamp.IsZero() || !api.IsPodSnapshotContentSucceeded(content) {
		return
	}
	if nodeCacheArtifactUID(content) == "" {
		log.FromContext(ctx).Info("Cannot resolve the source UID for imported content", "content", content.Name, "uid", content.UID)
	}
}

// onSnapshotChange queues the nodes of every policy that selects the changed snapshot. A
// content change counts for every snapshot bound to it.
func (r *SnapshotNodeCacheReconciler) onSnapshotChange(ctx context.Context, before, after client.Object, q nodeCacheQueue) error {
	old, _ := before.(*api.PodSnapshot)
	snapshot, _ := after.(*api.PodSnapshot)
	if old != nil && snapshot != nil && old.UID == snapshot.UID &&
		apiequality.Semantic.DeepEqual(old.Labels, snapshot.Labels) &&
		apiequality.Semantic.DeepEqual(old.Status.BoundPodSnapshotContentName, snapshot.Status.BoundPodSnapshotContentName) {
		return nil
	}
	oldContent, _ := before.(*api.PodSnapshotContent)
	content, _ := after.(*api.PodSnapshotContent)
	if oldContent != nil && content != nil && oldContent.UID == content.UID &&
		api.IsPodSnapshotContentSucceeded(oldContent) == api.IsPodSnapshotContentSucceeded(content) &&
		oldContent.DeletionTimestamp.IsZero() == content.DeletionTimestamp.IsZero() &&
		nodeCacheArtifactUID(oldContent) == nodeCacheArtifactUID(content) {
		return nil
	}
	logUnresolvedImport(ctx, content)

	var policies api.SnapshotCachePolicyList
	if err := r.List(ctx, &policies); err != nil || len(policies.Items) == 0 {
		return err
	}

	// A content change affects every snapshot bound to it.
	snapshots := []*api.PodSnapshot{old, snapshot}
	if changed := cmp.Or(content, oldContent); changed != nil {
		var bound api.PodSnapshotList
		if err := r.List(ctx, &bound); err != nil {
			return err
		}
		for i := range bound.Items {
			s := &bound.Items[i]
			if ref := s.Status.BoundPodSnapshotContentName; ref != nil && *ref == changed.Name {
				snapshots = append(snapshots, s)
			}
		}
	}
	var selectors []labels.Selector
	for i := range policies.Items {
		policy := &policies.Items[i]
		for _, s := range snapshots {
			if s != nil && policySelectsSnapshot(policy, s) {
				selectors = append(selectors, labels.SelectorFromSet(policy.Spec.NodeSelector))
				break
			}
		}
	}
	return r.enqueueMatchingNodes(ctx, selectors, q)
}

// enqueueMatchingNodes queues selection for every node that matches one of the selectors.
func (r *SnapshotNodeCacheReconciler) enqueueMatchingNodes(ctx context.Context, selectors []labels.Selector, q nodeCacheQueue) error {
	if len(selectors) == 0 {
		return nil
	}
	var nodes corev1.NodeList
	if err := r.List(ctx, &nodes); err != nil {
		return err
	}
	for i := range nodes.Items {
		if err := ctx.Err(); err != nil {
			return err
		}
		node := &nodes.Items[i]
		for _, selector := range selectors {
			if selector.Matches(labels.Set(node.Labels)) {
				q.Add(nodeCacheRequest(nodeCacheNodeWork, node.Name))
				break
			}
		}
	}
	return nil
}
