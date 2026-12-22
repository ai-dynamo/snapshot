// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"maps"
	"sync"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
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

// Keep old selectors and labels so we can find nodes that lost a match.
type nodeCacheChanges struct {
	nodes      sets.Set[string]
	scheduling sets.Set[string]
	selectors  map[string]labels.Selector
	snapshots  map[string]*api.PodSnapshot
	contents   sets.Set[string]
}

func newNodeCacheChanges() *nodeCacheChanges {
	return &nodeCacheChanges{
		nodes:      sets.New[string](),
		scheduling: sets.New[string](),
		selectors:  map[string]labels.Selector{},
		snapshots:  map[string]*api.PodSnapshot{},
		contents:   sets.New[string](),
	}
}

type pendingNodeCacheChanges struct {
	mu      sync.Mutex
	changes *nodeCacheChanges
}

// Changes that arrive while the worker runs go into the next batch.
func (p *pendingNodeCacheChanges) takeBatch() *nodeCacheChanges {
	p.mu.Lock()
	defer p.mu.Unlock()
	changes := p.changes
	p.changes = nil
	return changes
}

// Merge a failed batch with changes that arrived during the read.
func (p *pendingNodeCacheChanges) restoreBatch(changes *nodeCacheChanges) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if next := p.changes; next != nil {
		maps.Copy(changes.nodes, next.nodes)
		maps.Copy(changes.scheduling, next.scheduling)
		maps.Copy(changes.selectors, next.selectors)
		maps.Copy(changes.snapshots, next.snapshots)
		maps.Copy(changes.contents, next.contents)
	}
	p.changes = changes
}

func (b *nodeCacheChanges) addSelector(selector map[string]string) {
	b.selectors[labels.Set(selector).String()] = labels.SelectorFromSet(maps.Clone(selector))
}

// Call with the pending changes locked.
func (p *pendingNodeCacheChanges) batch() *nodeCacheChanges {
	if p.changes == nil {
		p.changes = newNodeCacheChanges()
	}
	return p.changes
}

func (p *pendingNodeCacheChanges) recordNode(name string, selectCopies bool) reconcile.Request {
	p.mu.Lock()
	defer p.mu.Unlock()
	b := p.batch()
	if selectCopies {
		b.nodes.Insert(name)
	} else {
		b.scheduling.Insert(name)
	}
	return nodeCacheBatch
}

func (p *pendingNodeCacheChanges) recordChange(objects ...client.Object) reconcile.Request {
	p.mu.Lock()
	defer p.mu.Unlock()
	b := p.batch()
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
			// Save only the fields that policies match.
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
			if _, ok := e.Object.(*api.SnapshotNodeCache); ok {
				q.Add(r.pending.recordNode(e.Object.GetName(), false))
				return
			}
			q.Add(r.pending.recordChange(e.Object))
		},
		DeleteFunc: func(_ context.Context, e event.DeleteEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			q.Add(r.pending.recordChange(e.Object))
		},
		GenericFunc: func(_ context.Context, e event.GenericEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			q.Add(nodeCachePass)
		},
		UpdateFunc: func(_ context.Context, e event.UpdateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			switch after := e.ObjectNew.(type) {
			case *corev1.Node:
				before, ok := e.ObjectOld.(*corev1.Node)
				selectNode := !ok || before == nil || before.UID != after.UID || !apiequality.Semantic.DeepEqual(before.Labels, after.Labels)
				q.Add(r.pending.recordNode(after.Name, selectNode))
			case *api.SnapshotNodeCache:
				before, ok := e.ObjectOld.(*api.SnapshotNodeCache)
				if !ok || before == nil {
					q.Add(r.pending.recordNode(after.Name, true))
					return
				}
				cleanupFinished := len(before.Status.Snapshots) > 0 && len(after.Status.Snapshots) == 0 && len(after.Spec.Snapshots) == 0
				selectNode := before.UID != after.UID || !apiequality.Semantic.DeepEqual(before.DeletionTimestamp, after.DeletionTimestamp) || cleanupFinished
				q.Add(r.pending.recordNode(after.Name, selectNode))
			default:
				q.Add(r.pending.recordChange(e.ObjectOld, e.ObjectNew))
			}
		},
	}
}

func (r *SnapshotNodeCacheReconciler) SetupWithManager(mgr ctrl.Manager) error {
	h := r.nodeCacheEvents()
	return ctrl.NewControllerManagedBy(mgr).
		Named(snapshotNodeCacheControllerName).
		WithOptions(controller.Options{MaxConcurrentReconciles: 1}).
		Watches(&api.SnapshotNodeCache{}, h, builder.WithPredicates(nodeCacheChanged(r.Now))).
		Watches(&api.SnapshotCachePolicy{}, h, builder.WithPredicates(cachePolicySelectionChanged())).
		Watches(&api.PodSnapshot{}, h, builder.WithPredicates(snapshotSelectionChanged())).
		Watches(&api.PodSnapshotContent{}, h, builder.WithPredicates(contentSelectionChanged())).
		Watches(&corev1.Node{}, h, builder.WithPredicates(nodeSelectionChanged())).
		WatchesRawSource(source.Func(func(_ context.Context, queue workqueue.TypedRateLimitingInterface[reconcile.Request]) error {
			r.workQueue = queue
			queue.Add(nodeCachePass)
			return nil
		})).Complete(r)
}
