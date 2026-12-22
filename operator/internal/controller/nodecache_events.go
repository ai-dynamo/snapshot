// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"maps"
	"sync"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	api "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

var nodeCacheBatch = reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "changes"}}

// The queue coalesces wakeups. Keep the old matches too, since a later
// informer read cannot reconstruct a deleted policy or a previous label.
type nodeCacheChanges struct {
	nodes     sets.Set[string]
	selectors map[string]labels.Selector
	snapshots map[string]*api.PodSnapshot
	contents  sets.Set[string]
}

func newNodeCacheChanges() *nodeCacheChanges {
	return &nodeCacheChanges{
		nodes:     sets.New[string](),
		selectors: map[string]labels.Selector{},
		snapshots: map[string]*api.PodSnapshot{},
		contents:  sets.New[string](),
	}
}

type pendingNodeCacheChanges struct {
	mu      sync.Mutex
	changes *nodeCacheChanges
}

// Only the handlers and the handoff share this lock. The worker owns the
// detached batch while it reads the informers and writes cache objects.
func (p *pendingNodeCacheChanges) take() *nodeCacheChanges {
	p.mu.Lock()
	defer p.mu.Unlock()
	changes := p.changes
	p.changes = nil
	return changes
}

func (p *pendingNodeCacheChanges) restore(changes *nodeCacheChanges) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if next := p.changes; next != nil {
		maps.Copy(changes.nodes, next.nodes)
		maps.Copy(changes.selectors, next.selectors)
		maps.Copy(changes.snapshots, next.snapshots)
		maps.Copy(changes.contents, next.contents)
	}
	p.changes = changes
}

func (b *nodeCacheChanges) addSelector(selector map[string]string) {
	b.selectors[labels.Set(selector).String()] = labels.SelectorFromSet(maps.Clone(selector))
}

func (p *pendingNodeCacheChanges) recordNode(name string) reconcile.Request {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.changes == nil {
		p.changes = newNodeCacheChanges()
	}
	p.changes.nodes.Insert(name)
	return nodeCacheBatch
}

func (p *pendingNodeCacheChanges) record(objects ...client.Object) reconcile.Request {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.changes == nil {
		p.changes = newNodeCacheChanges()
	}
	b := p.changes
	for _, obj := range objects {
		switch o := obj.(type) {
		case *corev1.Node, *api.SnapshotNodeCache:
			b.nodes.Insert(obj.GetName())
		case *api.SnapshotCachePolicy:
			if o == nil {
				return nodeCachePass
			}
			b.addSelector(o.Spec.NodeSelector)
		case *api.PodSnapshot:
			if o == nil {
				return nodeCachePass
			}
			// Only these fields participate in policy matching, even on a rebind.
			key := client.ObjectKeyFromObject(o).String() + "?" + labels.Set(o.Labels).String()
			b.snapshots[key] = &api.PodSnapshot{ObjectMeta: metav1.ObjectMeta{Namespace: o.Namespace, Name: o.Name, Labels: maps.Clone(o.Labels)}}
		case *api.PodSnapshotContent:
			if o == nil {
				return nodeCachePass
			}
			b.contents.Insert(o.Name)
		default:
			return nodeCachePass
		}
	}
	return nodeCacheBatch
}

func (r *SnapshotNodeCacheReconciler) nodeCacheEvents() handler.EventHandler {
	return handler.Funcs{
		CreateFunc: func(_ context.Context, e event.CreateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			if e.IsInInitialList {
				q.Add(nodeCachePass)
				return
			}
			q.Add(r.pending.record(e.Object))
		},
		DeleteFunc: func(_ context.Context, e event.DeleteEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			q.Add(r.pending.record(e.Object))
		},
		GenericFunc: func(_ context.Context, e event.GenericEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			q.Add(nodeCachePass)
		},
		UpdateFunc: func(_ context.Context, e event.UpdateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			switch e.ObjectNew.(type) {
			case *corev1.Node, *api.SnapshotNodeCache:
				q.Add(r.pending.recordNode(e.ObjectNew.GetName()))
			default:
				q.Add(r.pending.record(e.ObjectOld, e.ObjectNew))
			}
		},
	}
}

func (r *SnapshotNodeCacheReconciler) SetupWithManager(mgr ctrl.Manager) error {
	h := r.nodeCacheEvents()
	return ctrl.NewControllerManagedBy(mgr).
		Named(snapshotNodeCacheControllerName).
		WithOptions(controller.Options{MaxConcurrentReconciles: 1}).
		Watches(&api.SnapshotNodeCache{}, h).
		Watches(&api.SnapshotCachePolicy{}, h, builder.WithPredicates(cachePolicySelectionChanged())).
		Watches(&api.PodSnapshot{}, h, builder.WithPredicates(snapshotSelectionChanged())).
		Watches(&api.PodSnapshotContent{}, h, builder.WithPredicates(contentSelectionChanged())).
		Watches(&corev1.Node{}, h, builder.WithPredicates(nodeSelectionChanged())).
		WatchesRawSource(source.Func(func(_ context.Context, queue workqueue.TypedRateLimitingInterface[reconcile.Request]) error {
			queue.Add(nodeCachePass)
			return nil
		})).Complete(r)
}
