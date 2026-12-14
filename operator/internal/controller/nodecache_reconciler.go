// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

const snapshotNodeCacheControllerName = "snapshotnodecache"

// nodeCachePass is the one work item of the controller. Every watched change
// maps to it, so a burst of changes runs one pass over the cluster.
var nodeCachePass = reconcile.Request{NamespacedName: types.NamespacedName{Name: "all-nodes"}}

// SnapshotNodeCacheReconciler writes into the SnapshotNodeCache of each node
// the copies that the SnapshotCachePolicy objects select for it. It keeps no
// state outside the API objects.
type SnapshotNodeCacheReconciler struct {
	client.Client
}

// +kubebuilder:rbac:groups=nvidia.com,resources=snapshotcachepolicies,verbs=get;list;watch
// +kubebuilder:rbac:groups=nvidia.com,resources=snapshotnodecaches,verbs=get;list;watch;create;update;delete
// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;watch

// Reconcile runs one pass. It changes a node's list only after it has read
// every policy, Node, PodSnapshot, PodSnapshotContent and SnapshotNodeCache.
func (r *SnapshotNodeCacheReconciler) Reconcile(ctx context.Context, _ ctrl.Request) (ctrl.Result, error) {
	var (
		policies  snapshotv1alpha1.SnapshotCachePolicyList
		nodes     corev1.NodeList
		snapshots snapshotv1alpha1.PodSnapshotList
		contents  snapshotv1alpha1.PodSnapshotContentList
		caches    snapshotv1alpha1.SnapshotNodeCacheList
	)
	for _, list := range []client.ObjectList{&policies, &nodes, &snapshots, &contents, &caches} {
		if err := r.List(ctx, list); err != nil {
			return ctrl.Result{}, fmt.Errorf("list %T: %w", list, err)
		}
	}
	selected := selectNodeCacheCopies(policies.Items, nodes.Items, snapshots.Items, contents.Items)
	existingNodes := make(map[string]struct{}, len(nodes.Items))
	for i := range nodes.Items {
		existingNodes[nodes.Items[i].Name] = struct{}{}
	}

	var failures []error
	for i := range caches.Items {
		cache := &caches.Items[i]
		selection, isSelected := selected[cache.Name]
		delete(selected, cache.Name)
		_, hasNode := existingNodes[cache.Name]
		// The object goes with its Node, or when no policy selects the node
		// and the node has removed its copies.
		if !hasNode || (!isSelected && len(cache.Status.Snapshots) == 0) {
			if err := r.Delete(ctx, cache, client.Preconditions{UID: &cache.UID, ResourceVersion: &cache.ResourceVersion}); client.IgnoreNotFound(err) != nil {
				failures = append(failures, fmt.Errorf("delete SnapshotNodeCache %s: %w", cache.Name, err))
			}
			continue
		}
		spec := nodeCacheSpec(selection, cache.Spec.Snapshots)
		if apiequality.Semantic.DeepEqual(spec, cache.Spec) {
			continue
		}
		updated := cache.DeepCopy()
		updated.Spec = spec
		// The resource version of the cached object refuses a write over a newer list.
		if err := r.Update(ctx, updated); err != nil {
			failures = append(failures, fmt.Errorf("update SnapshotNodeCache %s: %w", cache.Name, err))
		}
	}
	for name, selection := range selected {
		cache := &snapshotv1alpha1.SnapshotNodeCache{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec:       nodeCacheSpec(selection, nil),
		}
		if err := r.Create(ctx, cache); err != nil {
			failures = append(failures, fmt.Errorf("create SnapshotNodeCache %s: %w", name, err))
		}
	}
	return ctrl.Result{}, errors.Join(failures...)
}

// nodeCacheSpec builds the spec for a selection. An entry that stays in the
// list keeps its source.
func nodeCacheSpec(selection nodeCacheSelection, current []snapshotv1alpha1.NodeCacheSnapshot) snapshotv1alpha1.SnapshotNodeCacheSpec {
	spec := snapshotv1alpha1.SnapshotNodeCacheSpec{
		Snapshots:             selection.Snapshots,
		UnlistedSnapshotCount: selection.Unlisted,
	}
	for i := range current {
		if current[i].Source == nil {
			continue
		}
		for j := range spec.Snapshots {
			if spec.Snapshots[j].ContentUID == current[i].ContentUID {
				spec.Snapshots[j].Source = current[i].Source.DeepCopy()
			}
		}
	}
	return spec
}

// SetupWithManager maps every change of a policy, a Node, a PodSnapshot, a
// PodSnapshotContent or a SnapshotNodeCache to the one pass.
func (r *SnapshotNodeCacheReconciler) SetupWithManager(mgr ctrl.Manager) error {
	onePass := handler.EnqueueRequestsFromMapFunc(func(context.Context, client.Object) []reconcile.Request {
		return []reconcile.Request{nodeCachePass}
	})
	return ctrl.NewControllerManagedBy(mgr).
		Named(snapshotNodeCacheControllerName).
		Watches(&snapshotv1alpha1.SnapshotNodeCache{}, onePass).
		Watches(&snapshotv1alpha1.SnapshotCachePolicy{}, onePass).
		Watches(&snapshotv1alpha1.PodSnapshot{}, onePass).
		Watches(&snapshotv1alpha1.PodSnapshotContent{}, onePass).
		Watches(&corev1.Node{}, onePass, builder.WithPredicates(nodeSelectionChanged())).
		Complete(r)
}

// nodeSelectionChanged drops the Node updates that change no label. A Node
// reports its status often, and only its labels decide what it holds.
func nodeSelectionChanged() predicate.Predicate {
	return predicate.Funcs{
		UpdateFunc: func(e event.UpdateEvent) bool {
			return !apiequality.Semantic.DeepEqual(e.ObjectOld.GetLabels(), e.ObjectNew.GetLabels())
		},
	}
}

// TrimNodeForCache keeps the Node fields that the node cache controller
// reads: the name, the labels and the Ready condition.
func TrimNodeForCache(obj any) (any, error) {
	node, ok := obj.(*corev1.Node)
	if !ok {
		return obj, nil
	}
	var conditions []corev1.NodeCondition
	for _, condition := range node.Status.Conditions {
		if condition.Type == corev1.NodeReady {
			conditions = append(conditions, condition)
		}
	}
	node.ManagedFields = nil
	node.Annotations = nil
	node.Spec = corev1.NodeSpec{}
	node.Status = corev1.NodeStatus{Conditions: conditions}
	return node, nil
}
