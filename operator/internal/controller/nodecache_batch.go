// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"maps"
	"slices"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// A nil scope means a full scan. Only a full scan can find all orphaned caches.
type nodeCacheInputs struct {
	policies   api.SnapshotCachePolicyList
	nodes      corev1.NodeList
	snapshots  api.PodSnapshotList
	contents   api.PodSnapshotContentList
	caches     api.SnapshotNodeCacheList
	scope      sets.Set[string]
	scheduling sets.Set[string]
	nodeErrors map[string]error
}

// Include old snapshot labels and every snapshot bound to changed content.
func (b *nodeCacheChanges) findAffectedSelectors(v *nodeCacheInputs) {
	matches := slices.Collect(maps.Values(b.snapshots))
	for i := range v.snapshots.Items {
		s := &v.snapshots.Items[i]
		if ref := s.Status.BoundPodSnapshotContentName; ref != nil && b.contents.Has(*ref) {
			matches = append(matches, s)
		}
	}
	for i := range v.policies.Items {
		policy := &v.policies.Items[i]
		for _, s := range matches {
			if policySelectsSnapshot(policy, s) {
				b.addSelector(policy.Spec.NodeSelector)
				break
			}
		}
	}
}

func (r *SnapshotNodeCacheReconciler) findAffectedNodes(ctx context.Context, b *nodeCacheChanges, v *nodeCacheInputs) error {
	v.scope = b.nodes
	if len(b.selectors) > 0 {
		var nodes corev1.NodeList
		if err := r.List(ctx, &nodes); err != nil {
			return err
		}
		v.nodes.Items = nodes.Items[:0]
		for i := range nodes.Items {
			node := &nodes.Items[i]
			for _, selector := range b.selectors {
				if selector.Matches(labels.Set(node.Labels)) {
					v.scope.Insert(node.Name)
					break
				}
			}
			if v.scope.Has(node.Name) {
				v.nodes.Items = append(v.nodes.Items, *node)
			}
		}
		return nil
	}
	for name := range b.nodes {
		var node corev1.Node
		err := r.Get(ctx, client.ObjectKey{Name: name}, &node)
		if err == nil {
			v.nodes.Items = append(v.nodes.Items, node)
		} else if client.IgnoreNotFound(err) != nil {
			if v.nodeErrors == nil {
				v.nodeErrors = map[string]error{}
			}
			v.nodeErrors[name] = err
		}
	}
	return nil
}

// Include deleted nodes by name. A full scan also has a cache list to reuse.
func (v *nodeCacheInputs) indexNodes() (map[string]*corev1.Node, map[string]*api.SnapshotNodeCache) {
	nodes := make(map[string]*corev1.Node, len(v.nodes.Items))
	for name := range v.scope {
		nodes[name] = nil
	}
	for i := range v.nodes.Items {
		node := &v.nodes.Items[i]
		nodes[node.Name] = node
	}
	if v.scope != nil {
		return nodes, nil
	}
	caches := make(map[string]*api.SnapshotNodeCache, len(v.caches.Items))
	for i := range v.caches.Items {
		cache := &v.caches.Items[i]
		caches[cache.Name] = cache
		if _, found := nodes[cache.Name]; !found {
			nodes[cache.Name] = nil
		}
	}
	return nodes, caches
}

// Read each shared input once. A nil batch requests a full cluster scan.
func (r *SnapshotNodeCacheReconciler) loadInputs(ctx context.Context, b *nodeCacheChanges, live bool) (nodeCacheInputs, error) {
	var v nodeCacheInputs
	if b != nil {
		v.scheduling = b.scheduling
		if len(b.nodes)+len(b.selectors)+len(b.snapshots)+len(b.contents) == 0 {
			v.scope = b.nodes
			return v, nil
		}
	}
	if err := r.List(ctx, &v.policies); err != nil {
		return v, err
	}
	if b == nil {
		err := r.loadClusterInputs(ctx, &v, live)
		return v, err
	}
	readBindings := len(b.contents) > 0 && len(v.policies.Items) > 0
	if readBindings {
		if err := r.List(ctx, &v.snapshots); err != nil {
			return v, err
		}
	}
	b.findAffectedSelectors(&v)
	if err := r.findAffectedNodes(ctx, b, &v); err != nil {
		return v, err
	}
	for i := range v.policies.Items {
		if !matchesAnyNode(labels.SelectorFromSet(v.policies.Items[i].Spec.NodeSelector), v.nodes.Items) {
			continue
		}
		if !readBindings {
			if err := r.List(ctx, &v.snapshots); err != nil {
				return v, err
			}
		}
		err := r.List(ctx, &v.contents)
		return v, err
	}
	return v, nil
}

// During recovery read all grants from Kubernetes before assigning any slots.
func (r *SnapshotNodeCacheReconciler) loadClusterInputs(ctx context.Context, v *nodeCacheInputs, live bool) error {
	if len(v.policies.Items) > 0 {
		for _, list := range []client.ObjectList{&v.nodes, &v.snapshots, &v.contents} {
			if err := r.List(ctx, list); err != nil {
				return err
			}
		}
	}
	if live {
		const pageSize = 500
		var token string
		for {
			var page api.SnapshotNodeCacheList
			if err := r.NonCacheReadClient.List(ctx, &page, client.Limit(pageSize), client.Continue(token)); err != nil {
				return err
			}
			v.caches.Items = append(v.caches.Items, page.Items...)
			token = page.Continue
			if token == "" {
				break
			}
		}
	} else if err := r.List(ctx, &v.caches); err != nil {
		return err
	}
	// Withdrawal still needs to distinguish a deleted node from a deselected one.
	if len(v.policies.Items) == 0 && (len(v.caches.Items) > 0 || !live && (len(r.activeGrants) > 0 || len(r.waitingNodes) > 0)) {
		return r.List(ctx, &v.nodes)
	}
	return nil
}
