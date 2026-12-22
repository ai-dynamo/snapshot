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

// A nil scope denotes a complete view. Only a complete view can identify
// orphaned caches by comparing the entire cache and Node lists.
type nodeCacheSelectionView struct {
	policies   api.SnapshotCachePolicyList
	nodes      corev1.NodeList
	snapshots  api.PodSnapshotList
	contents   api.PodSnapshotContentList
	caches     api.SnapshotNodeCacheList
	scope      sets.Set[string]
	nodeErrors map[string]error
}

// Use both sides of a snapshot change and every alias of changed content
// to discover affected policies. Selection itself uses current objects.
func (b *nodeCacheChanges) affectedPolicies(v *nodeCacheSelectionView) {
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

func (r *SnapshotNodeCacheReconciler) readAffectedNodes(ctx context.Context, b *nodeCacheChanges, v *nodeCacheSelectionView) error {
	v.scope = b.nodes.Clone()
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

// Share the informer lists only within this decision. A change in the
// next batch must see fresh bindings, content identities and policy rules.
func (r *SnapshotNodeCacheReconciler) readNodeCacheBatch(ctx context.Context, b *nodeCacheChanges) (nodeCacheSelectionView, error) {
	var v nodeCacheSelectionView
	if len(b.nodes)+len(b.selectors)+len(b.snapshots)+len(b.contents) == 0 {
		v.scope = b.nodes
		return v, nil
	}
	if err := r.List(ctx, &v.policies); err != nil {
		return v, err
	}
	readBindings := len(b.contents) > 0 && len(v.policies.Items) > 0
	if readBindings {
		if err := r.List(ctx, &v.snapshots); err != nil {
			return v, err
		}
	}
	b.affectedPolicies(&v)
	if err := r.readAffectedNodes(ctx, b, &v); err != nil {
		return v, err
	}
	for i := range v.policies.Items {
		selector := labels.SelectorFromSet(v.policies.Items[i].Spec.NodeSelector)
		for j := range v.nodes.Items {
			if selector.Matches(labels.Set(v.nodes.Items[j].Labels)) {
				if !readBindings {
					if err := r.List(ctx, &v.snapshots); err != nil {
						return v, err
					}
				}
				err := r.List(ctx, &v.contents)
				return v, err
			}
		}
	}
	return v, nil
}
