// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

const snapshotNodeCacheControllerName = "snapshotnodecache"

// Startup and recovery require a full comparison, including orphaned caches.
var nodeCachePass = reconcile.Request{NamespacedName: types.NamespacedName{Name: "all-nodes"}}

// SnapshotNodeCacheReconciler writes into the SnapshotNodeCache of each node
// the copies that SnapshotCachePolicy selects for it.
type SnapshotNodeCacheReconciler struct {
	client.Client
	pending pendingNodeCacheChanges
}

// +kubebuilder:rbac:groups=nvidia.com,resources=snapshotcachepolicies,verbs=get;list;watch
// +kubebuilder:rbac:groups=nvidia.com,resources=snapshotnodecaches,verbs=get;list;watch;create;update;delete
// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;watch

// Reconcile handles a full scan or the changes waiting at the start of this pass.
func (r *SnapshotNodeCacheReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	changes := r.pending.takeBatch()
	if req == nodeCachePass {
		changes = nil
	} else if changes == nil {
		return ctrl.Result{}, nil
	}
	inputs, err := r.loadInputs(ctx, changes)
	if err != nil {
		if changes != nil {
			r.pending.restoreBatch(changes)
		}
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, r.reconcileNodes(ctx, &inputs)
}

func (r *SnapshotNodeCacheReconciler) reconcileNodes(ctx context.Context, inputs *nodeCacheInputs) error {
	policies := preparePolicies(inputs.policies.Items, inputs.nodes.Items, inputs.snapshots.Items, inputs.contents.Items)
	nodes, caches := inputs.indexNodes()
	var failures []error
	for _, name := range slices.Sorted(maps.Keys(nodes)) {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := inputs.nodeErrors[name]
		if err == nil {
			err = r.reconcileNode(ctx, name, nodes[name], caches, policies)
		}
		if err != nil {
			if inputs.scope != nil {
				r.pending.recordNode(name)
			}
			failures = append(failures, fmt.Errorf("reconcile SnapshotNodeCache %s: %w", name, err))
		}
	}
	return errors.Join(failures...)
}

// Keep the name even when the Node is gone so we can remove its cache.
func (r *SnapshotNodeCacheReconciler) reconcileNode(ctx context.Context, name string, node *corev1.Node, caches map[string]*snapshotv1alpha1.SnapshotNodeCache, policies []preparedPolicy) error {
	cache := caches[name]
	if caches == nil {
		cache = &snapshotv1alpha1.SnapshotNodeCache{}
		if err := r.Get(ctx, client.ObjectKey{Name: name}, cache); err != nil {
			if client.IgnoreNotFound(err) != nil {
				return err
			}
			cache = nil
		}
	}
	desired := selectNodeCopies(node, policies)
	if cache == nil {
		if desired == nil {
			return nil
		}
		return r.Create(ctx, &snapshotv1alpha1.SnapshotNodeCache{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: *desired})
	}
	if node == nil || (desired == nil && len(cache.Status.Snapshots) == 0) {
		return client.IgnoreNotFound(r.Delete(ctx, cache, client.Preconditions{UID: &cache.UID, ResourceVersion: &cache.ResourceVersion}))
	}
	// Leave the object in place until the agent removes its last copy.
	if desired == nil {
		desired = &snapshotv1alpha1.SnapshotNodeCacheSpec{}
	}
	preserveNodeCacheSource(desired.Snapshots, cache.Spec.Snapshots)
	if apiequality.Semantic.DeepEqual(*desired, cache.Spec) {
		return nil
	}
	updated := cache.DeepCopy()
	updated.Spec = *desired
	return r.Update(ctx, updated)
}

// preserveNodeCacheSource keeps the one grant only while its content UID stays selected.
func preserveNodeCacheSource(desired, current []snapshotv1alpha1.NodeCacheSnapshot) {
	i := sourceIndex(current)
	if i < 0 {
		return
	}
	for j := range desired {
		if desired[j].ContentUID == current[i].ContentUID {
			desired[j].Source = current[i].Source.DeepCopy()
			return
		}
	}
}

func sourceIndex(snapshots []snapshotv1alpha1.NodeCacheSnapshot) int {
	for i := range snapshots {
		if snapshots[i].Source != nil {
			return i
		}
	}
	return -1
}

// snapshotSelectionChanged tracks identity, labels and the bound content.
func snapshotSelectionChanged() predicate.Predicate {
	return predicate.Funcs{UpdateFunc: func(e event.UpdateEvent) bool {
		before, okBefore := e.ObjectOld.(*snapshotv1alpha1.PodSnapshot)
		after, okAfter := e.ObjectNew.(*snapshotv1alpha1.PodSnapshot)
		if !okBefore || !okAfter || before == nil || after == nil {
			return true
		}
		return before.UID != after.UID || !apiequality.Semantic.DeepEqual(before.Labels, after.Labels) || !apiequality.Semantic.DeepEqual(before.Status.BoundPodSnapshotContentName, after.Status.BoundPodSnapshotContentName)
	}}
}

// contentSelectionChanged tracks whether the selected content remains usable.
func contentSelectionChanged() predicate.Predicate {
	return predicate.Funcs{UpdateFunc: func(e event.UpdateEvent) bool {
		before, okBefore := e.ObjectOld.(*snapshotv1alpha1.PodSnapshotContent)
		after, okAfter := e.ObjectNew.(*snapshotv1alpha1.PodSnapshotContent)
		if !okBefore || !okAfter || before == nil || after == nil {
			return true
		}
		return before.UID != after.UID || snapshotv1alpha1.IsPodSnapshotContentSucceeded(before) != snapshotv1alpha1.IsPodSnapshotContentSucceeded(after) || before.DeletionTimestamp.IsZero() != after.DeletionTimestamp.IsZero()
	}}
}

// cachePolicySelectionChanged ignores policy metadata that selection never reads.
func cachePolicySelectionChanged() predicate.Predicate {
	return predicate.Funcs{UpdateFunc: func(e event.UpdateEvent) bool {
		before, okBefore := e.ObjectOld.(*snapshotv1alpha1.SnapshotCachePolicy)
		after, okAfter := e.ObjectNew.(*snapshotv1alpha1.SnapshotCachePolicy)
		if !okBefore || !okAfter || before == nil || after == nil {
			return true
		}
		return before.UID != after.UID || !apiequality.Semantic.DeepEqual(before.Spec, after.Spec)
	}}
}

// Recheck a node when its labels change or a new node takes its name.
func nodeSelectionChanged() predicate.Predicate {
	return predicate.Funcs{
		UpdateFunc: func(e event.UpdateEvent) bool {
			return e.ObjectOld.GetUID() != e.ObjectNew.GetUID() || !apiequality.Semantic.DeepEqual(e.ObjectOld.GetLabels(), e.ObjectNew.GetLabels())
		},
	}
}

// TrimNodeForCache drops fields the controller does not use.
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
