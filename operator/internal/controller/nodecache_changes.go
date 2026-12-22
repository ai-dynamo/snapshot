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
	old, _ := before.(*api.PodSnapshot)
	snapshot, _ := after.(*api.PodSnapshot)
	if old != nil && snapshot != nil && old.UID == snapshot.UID &&
		apiequality.Semantic.DeepEqual(old.Labels, snapshot.Labels) &&
		apiequality.Semantic.DeepEqual(old.Status.BoundPodSnapshotContentName, snapshot.Status.BoundPodSnapshotContentName) {
		return false
	}
	oldContent, _ := before.(*api.PodSnapshotContent)
	content, _ := after.(*api.PodSnapshotContent)
	if oldContent != nil && content != nil && oldContent.UID == content.UID &&
		api.IsPodSnapshotContentSucceeded(oldContent) == api.IsPodSnapshotContentSucceeded(content) &&
		oldContent.DeletionTimestamp.IsZero() == content.DeletionTimestamp.IsZero() {
		return false
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	changes := p.batchLocked()
	if old != nil {
		changes.addSnapshot(old)
	}
	if snapshot != nil {
		changes.addSnapshot(snapshot)
	}
	if changed := cmp.Or(content, oldContent); changed != nil {
		changes.contents.Insert(changed.Name)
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
	b.selectors[labels.Set(selector).String()] = labels.ValidatedSetSelector(maps.Clone(selector))
}

// Call with the pending changes locked.
func (p *pendingNodeCacheChanges) batchLocked() *nodeCacheChanges {
	if p.changes == nil {
		p.changes = newNodeCacheChanges()
	}
	return p.changes
}

// A missing node keeps its name so we can remove the orphaned cache.
type nodeCacheInputs struct {
	fullScan   bool
	nodes      map[string]*corev1.Node
	nodeErrors map[string]error
	caches     map[string]*api.SnapshotNodeCache
	policies   []preparedPolicy
}

// Read shared inputs once. Only content changes need bindings before we know the nodes.
func (r *SnapshotNodeCacheReconciler) loadReconcileInputs(ctx context.Context, changes *nodeCacheChanges) (nodeCacheInputs, error) {
	inputs := nodeCacheInputs{fullScan: changes == nil}
	var policies api.SnapshotCachePolicyList
	if err := r.List(ctx, &policies); err != nil {
		return inputs, err
	}

	if inputs.fullScan && len(policies.Items) == 0 {
		// With no policies, we only need nodes to clean up existing caches.
		err := r.loadNodeCaches(ctx, &inputs)
		if err == nil && len(inputs.caches) > 0 {
			err = r.findAffectedNodes(ctx, changes, &inputs)
		}
		return inputs, err
	}

	var snapshots api.PodSnapshotList
	readBindings := !inputs.fullScan && len(changes.contents) > 0 && len(policies.Items) > 0
	if readBindings {
		if err := r.List(ctx, &snapshots); err != nil {
			return inputs, err
		}
	}
	if !inputs.fullScan {
		changes.findAffectedSelectors(policies.Items, snapshots.Items)
	}
	if err := r.findAffectedNodes(ctx, changes, &inputs); err != nil {
		return inputs, err
	}

	matching := policiesForNodes(policies.Items, inputs.nodes)
	if len(matching) > 0 && !readBindings {
		if err := r.List(ctx, &snapshots); err != nil {
			return inputs, err
		}
	}
	if len(matching) > 0 {
		var contents api.PodSnapshotContentList
		if err := r.List(ctx, &contents); err != nil {
			return inputs, err
		}
		inputs.policies = preparePolicies(matching, snapshots.Items, contents.Items)
	}
	if inputs.fullScan {
		err := r.loadNodeCaches(ctx, &inputs)
		return inputs, err
	}
	return inputs, nil
}

func (r *SnapshotNodeCacheReconciler) loadNodeCaches(ctx context.Context, inputs *nodeCacheInputs) error {
	var caches api.SnapshotNodeCacheList
	if err := r.List(ctx, &caches); err != nil {
		return err
	}
	inputs.caches = make(map[string]*api.SnapshotNodeCache, len(caches.Items))
	for i := range caches.Items {
		cache := &caches.Items[i]
		inputs.caches[cache.Name] = cache
	}
	return nil
}

// Include old snapshot labels and every snapshot bound to changed content.
func (changes *nodeCacheChanges) findAffectedSelectors(policies []api.SnapshotCachePolicy, snapshots []api.PodSnapshot) {
	if len(changes.snapshots) == 0 && len(changes.contents) == 0 {
		return
	}
	matches := slices.Collect(maps.Values(changes.snapshots))
	for i := range snapshots {
		s := &snapshots[i]
		if ref := s.Status.BoundPodSnapshotContentName; ref != nil && changes.contents.Has(*ref) {
			matches = append(matches, s)
		}
	}
	for i := range policies {
		policy := &policies[i]
		for _, s := range matches {
			if policySelectsSnapshot(policy, s) {
				changes.addSelector(policy.Spec.NodeSelector)
				break
			}
		}
	}
}

// A named change needs only a Get. A selector change needs one scan of node labels.
func (r *SnapshotNodeCacheReconciler) findAffectedNodes(ctx context.Context, changes *nodeCacheChanges, inputs *nodeCacheInputs) error {
	if !inputs.fullScan && len(changes.selectors) == 0 {
		inputs.nodes = make(map[string]*corev1.Node, len(changes.nodes))
		inputs.nodeErrors = make(map[string]error)
		for name := range changes.nodes {
			node, err := r.getNode(ctx, name)
			inputs.nodes[name] = node
			if err != nil {
				inputs.nodeErrors[name] = err
			}
		}
		return nil
	}

	var nodes corev1.NodeList
	if err := r.List(ctx, &nodes); err != nil {
		return err
	}
	if inputs.fullScan {
		inputs.nodes = make(map[string]*corev1.Node, len(nodes.Items))
	} else {
		inputs.nodes = make(map[string]*corev1.Node, len(changes.nodes))
		for name := range changes.nodes {
			inputs.nodes[name] = nil
		}
	}
	for i := range nodes.Items {
		node := &nodes.Items[i]
		if inputs.fullScan || changes.affectsNode(node) {
			inputs.nodes[node.Name] = node
		}
	}
	return nil
}

func (changes *nodeCacheChanges) affectsNode(node *corev1.Node) bool {
	if changes.nodes.Has(node.Name) {
		return true
	}
	for _, selector := range changes.selectors {
		if selector.Matches(labels.Set(node.Labels)) {
			return true
		}
	}
	return false
}

func (r *SnapshotNodeCacheReconciler) getNode(ctx context.Context, name string) (*corev1.Node, error) {
	node := &corev1.Node{}
	if err := r.Get(ctx, client.ObjectKey{Name: name}, node); err != nil {
		return nil, client.IgnoreNotFound(err)
	}
	return node, nil
}
