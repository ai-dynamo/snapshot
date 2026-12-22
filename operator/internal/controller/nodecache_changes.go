// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"cmp"
	"context"
	"maps"
	"slices"
	"sync"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	api "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

var nodeCacheBatch = reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "changes"}}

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
		WatchesRawSource(source.Func(func(_ context.Context, queue workqueue.TypedRateLimitingInterface[reconcile.Request]) error {
			queue.Add(nodeCachePass)
			return nil
		})).Complete(r)
}

// A create has no old object. A delete has no new object. Only the worker reads Kubernetes.
func (r *SnapshotNodeCacheReconciler) nodeCacheEvents() handler.EventHandler {
	handle := func(before, after client.Object, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
		var changed bool
		switch cmp.Or(after, before).(type) {
		case *corev1.Node:
			oldNode, _ := before.(*corev1.Node)
			node, _ := after.(*corev1.Node)
			changed = r.pending.onNodeChange(oldNode, node)
		case *api.SnapshotNodeCache:
			oldCache, _ := before.(*api.SnapshotNodeCache)
			cache, _ := after.(*api.SnapshotNodeCache)
			changed = r.pending.onNodeCacheChange(oldCache, cache)
		case *api.SnapshotCachePolicy:
			oldPolicy, _ := before.(*api.SnapshotCachePolicy)
			policy, _ := after.(*api.SnapshotCachePolicy)
			changed = r.pending.onPolicyChange(oldPolicy, policy)
		case *api.PodSnapshot, *api.PodSnapshotContent:
			changed = r.pending.onSnapshotChange(before, after)
		default:
			q.Add(nodeCachePass)
			return
		}
		if changed {
			q.Add(nodeCacheBatch)
		}
	}
	return handler.Funcs{
		CreateFunc: func(_ context.Context, e event.CreateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			if e.IsInInitialList {
				q.Add(nodeCachePass)
				return
			}
			handle(nil, e.Object, q)
		},
		UpdateFunc: func(_ context.Context, e event.UpdateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			handle(e.ObjectOld, e.ObjectNew, q)
		},
		DeleteFunc: func(_ context.Context, e event.DeleteEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			handle(e.Object, nil, q)
		},
		GenericFunc: func(_ context.Context, _ event.GenericEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			q.Add(nodeCachePass)
		},
	}
}

// A policy can stop selecting nodes when its selector changes or it is deleted.
func (p *pendingNodeCacheChanges) onPolicyChange(before, after *api.SnapshotCachePolicy) bool {
	if before != nil && after != nil && before.UID == after.UID && apiequality.Semantic.DeepEqual(before.Spec, after.Spec) {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	changes := p.batchLocked()
	if before != nil {
		changes.addSelector(before.Spec.NodeSelector)
	}
	if after != nil {
		changes.addSelector(after.Spec.NodeSelector)
	}
	return true
}

// Content events need a binding lookup. Defer it so all changes share one snapshot list.
func (p *pendingNodeCacheChanges) onSnapshotChange(before, after client.Object) bool {
	switch current := cmp.Or(after, before).(type) {
	case *api.PodSnapshotContent:
		old, _ := before.(*api.PodSnapshotContent)
		if old != nil && after != nil &&
			old.UID == current.UID && api.IsPodSnapshotContentSucceeded(old) == api.IsPodSnapshotContentSucceeded(current) &&
			old.DeletionTimestamp.IsZero() == current.DeletionTimestamp.IsZero() {
			return false
		}
		p.mu.Lock()
		defer p.mu.Unlock()
		p.batchLocked().contents.Insert(current.Name)
	case *api.PodSnapshot:
		old, _ := before.(*api.PodSnapshot)
		if old != nil && after != nil && old.UID == current.UID &&
			apiequality.Semantic.DeepEqual(old.Labels, current.Labels) &&
			apiequality.Semantic.DeepEqual(old.Status.BoundPodSnapshotContentName, current.Status.BoundPodSnapshotContentName) {
			return false
		}
		p.mu.Lock()
		defer p.mu.Unlock()
		changes := p.batchLocked()
		if old != nil && after != nil {
			changes.addSnapshot(old)
		}
		changes.addSnapshot(current)
	}
	return true
}

// Keep only the fields a policy can match, including labels the snapshot lost.
func (b *nodeCacheChanges) addSnapshot(s *api.PodSnapshot) {
	key := client.ObjectKeyFromObject(s).String() + "?" + labels.Set(s.Labels).String()
	b.snapshots[key] = &api.PodSnapshot{ObjectMeta: metav1.ObjectMeta{
		Namespace: s.Namespace, Name: s.Name, Labels: maps.Clone(s.Labels),
	}}
}

func (p *pendingNodeCacheChanges) onNodeChange(before, after *corev1.Node) bool {
	if before != nil && after != nil && before.UID == after.UID && apiequality.Semantic.DeepEqual(before.Labels, after.Labels) {
		return false
	}
	p.recordNode(cmp.Or(after, before).Name)
	return true
}

func (p *pendingNodeCacheChanges) onNodeCacheChange(before, after *api.SnapshotNodeCache) bool {
	p.recordNode(cmp.Or(after, before).Name)
	return true
}

func (p *pendingNodeCacheChanges) recordNode(name string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.batchLocked().nodes.Insert(name)
}

// Keep old selectors and labels so we can find nodes that lost a match.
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
func (p *pendingNodeCacheChanges) batchLocked() *nodeCacheChanges {
	if p.changes == nil {
		p.changes = newNodeCacheChanges()
	}
	return p.changes
}

// A nil scope means a full scan. Only a full scan can find all orphaned caches.
type nodeCacheInputs struct {
	policies   api.SnapshotCachePolicyList
	nodes      corev1.NodeList
	snapshots  api.PodSnapshotList
	contents   api.PodSnapshotContentList
	caches     api.SnapshotNodeCacheList
	scope      sets.Set[string]
	nodeErrors map[string]error
}

// Read each shared input once. A nil batch requests a full cluster scan.
func (r *SnapshotNodeCacheReconciler) loadReconcileInputs(ctx context.Context, changes *nodeCacheChanges) (nodeCacheInputs, error) {
	var inputs nodeCacheInputs
	if err := r.List(ctx, &inputs.policies); err != nil {
		return inputs, err
	}
	if changes == nil {
		if len(inputs.policies.Items) == 0 {
			if err := r.List(ctx, &inputs.caches); err != nil || len(inputs.caches.Items) == 0 {
				return inputs, err
			}
			err := r.List(ctx, &inputs.nodes)
			return inputs, err
		}
		for _, list := range []client.ObjectList{&inputs.nodes, &inputs.snapshots, &inputs.contents, &inputs.caches} {
			if err := r.List(ctx, list); err != nil {
				return inputs, err
			}
		}
		return inputs, nil
	}
	readBindings := len(changes.contents) > 0 && len(inputs.policies.Items) > 0
	if readBindings {
		if err := r.List(ctx, &inputs.snapshots); err != nil {
			return inputs, err
		}
	}
	changes.findAffectedSelectors(&inputs)
	if err := r.findAffectedNodes(ctx, changes, &inputs); err != nil {
		return inputs, err
	}
	for i := range inputs.policies.Items {
		if !matchesAnyNode(labels.SelectorFromSet(inputs.policies.Items[i].Spec.NodeSelector), inputs.nodes.Items) {
			continue
		}
		if !readBindings {
			if err := r.List(ctx, &inputs.snapshots); err != nil {
				return inputs, err
			}
		}
		err := r.List(ctx, &inputs.contents)
		return inputs, err
	}
	return inputs, nil
}

// Include old snapshot labels and every snapshot bound to changed content.
func (changes *nodeCacheChanges) findAffectedSelectors(inputs *nodeCacheInputs) {
	if len(changes.snapshots) == 0 && len(changes.contents) == 0 {
		return
	}
	matches := slices.Collect(maps.Values(changes.snapshots))
	for i := range inputs.snapshots.Items {
		s := &inputs.snapshots.Items[i]
		if ref := s.Status.BoundPodSnapshotContentName; ref != nil && changes.contents.Has(*ref) {
			matches = append(matches, s)
		}
	}
	for i := range inputs.policies.Items {
		policy := &inputs.policies.Items[i]
		for _, s := range matches {
			if policySelectsSnapshot(policy, s) {
				changes.addSelector(policy.Spec.NodeSelector)
				break
			}
		}
	}
}

// Scan node labels once for all selectors. For named changes, read just those nodes.
func (r *SnapshotNodeCacheReconciler) findAffectedNodes(ctx context.Context, changes *nodeCacheChanges, inputs *nodeCacheInputs) error {
	inputs.scope = changes.nodes
	if len(changes.selectors) > 0 {
		var nodes corev1.NodeList
		if err := r.List(ctx, &nodes); err != nil {
			return err
		}
		inputs.nodes.Items = nodes.Items[:0]
		for i := range nodes.Items {
			node := &nodes.Items[i]
			for _, selector := range changes.selectors {
				if selector.Matches(labels.Set(node.Labels)) {
					inputs.scope.Insert(node.Name)
					break
				}
			}
			if inputs.scope.Has(node.Name) {
				inputs.nodes.Items = append(inputs.nodes.Items, *node)
			}
		}
		return nil
	}
	for name := range changes.nodes {
		var node corev1.Node
		err := r.Get(ctx, client.ObjectKey{Name: name}, &node)
		if err == nil {
			inputs.nodes.Items = append(inputs.nodes.Items, node)
		} else if client.IgnoreNotFound(err) != nil {
			if inputs.nodeErrors == nil {
				inputs.nodeErrors = map[string]error{}
			}
			inputs.nodeErrors[name] = err
		}
	}
	return nil
}

// Include deleted nodes by name. A full scan also has a cache list to reuse.
func (inputs *nodeCacheInputs) indexNodes() (map[string]*corev1.Node, map[string]*api.SnapshotNodeCache) {
	nodes := make(map[string]*corev1.Node, len(inputs.nodes.Items))
	for name := range inputs.scope {
		nodes[name] = nil
	}
	for i := range inputs.nodes.Items {
		node := &inputs.nodes.Items[i]
		nodes[node.Name] = node
	}
	if inputs.scope != nil {
		return nodes, nil
	}
	caches := make(map[string]*api.SnapshotNodeCache, len(inputs.caches.Items))
	for i := range inputs.caches.Items {
		cache := &inputs.caches.Items[i]
		caches[cache.Name] = cache
		if _, found := nodes[cache.Name]; !found {
			nodes[cache.Name] = nil
		}
	}
	return nodes, caches
}
