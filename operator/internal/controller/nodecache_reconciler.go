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
	"k8s.io/apimachinery/pkg/util/sets"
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

func (r *SnapshotNodeCacheReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	batch := r.pending.take()
	if req == nodeCacheBatch {
		if batch == nil {
			return ctrl.Result{}, nil
		}
		view, err := r.readNodeCacheBatch(ctx, batch)
		if err != nil {
			r.pending.restore(batch)
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, r.applyNodeCacheSelection(ctx, &view)
	}
	view, err := r.readNodeCacheSelection(ctx)
	if err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, r.applyNodeCacheSelection(ctx, &view)
}

func (r *SnapshotNodeCacheReconciler) readNodeCacheSelection(ctx context.Context) (nodeCacheSelectionView, error) {
	var v nodeCacheSelectionView
	if err := r.List(ctx, &v.policies); err != nil {
		return v, fmt.Errorf("list %T: %w", &v.policies, err)
	}
	lists := []client.ObjectList{&v.nodes}
	if len(v.policies.Items) == 0 {
		if err := r.List(ctx, &v.caches); err != nil {
			return v, fmt.Errorf("list %T: %w", &v.caches, err)
		}
		if len(v.caches.Items) == 0 {
			return v, nil
		}
	} else {
		lists = append(lists, &v.snapshots, &v.contents, &v.caches)
	}
	for _, list := range lists {
		if err := r.List(ctx, list); err != nil {
			return v, fmt.Errorf("list %T: %w", list, err)
		}
	}

	return v, nil
}

func (r *SnapshotNodeCacheReconciler) applyNodeCacheSelection(ctx context.Context, v *nodeCacheSelectionView) error {
	selected := selectNodeCacheCopies(v.policies.Items, v.nodes.Items, v.snapshots.Items, v.contents.Items)
	nodes := make(map[string]bool, len(v.nodes.Items))
	for i := range v.nodes.Items {
		nodes[v.nodes.Items[i].Name] = true
	}
	caches := make(map[string]*snapshotv1alpha1.SnapshotNodeCache, len(v.caches.Items))
	names := v.scope
	if names == nil {
		names = sets.New[string]()
		for i := range v.caches.Items {
			cache := &v.caches.Items[i]
			caches[cache.Name] = cache
			names.Insert(cache.Name)
		}
		for name := range selected {
			names.Insert(name)
		}
	}
	var failures []error
	for _, name := range slices.Sorted(maps.Keys(names)) {
		if err := ctx.Err(); err != nil {
			return err
		}
		spec, ok := selected[name]
		cache := caches[name]
		err := v.nodeErrors[name]
		if err == nil && v.scope != nil {
			cache = &snapshotv1alpha1.SnapshotNodeCache{}
			err = r.Get(ctx, client.ObjectKey{Name: name}, cache)
			if err != nil {
				err = client.IgnoreNotFound(err)
				cache = nil
			}
		}
		if err == nil {
			err = r.applyNodeCacheSpec(ctx, name, cache, spec, ok, nodes[name])
		}
		if err != nil {
			if v.scope != nil {
				r.pending.recordNode(name)
			}
			failures = append(failures, fmt.Errorf("apply SnapshotNodeCache %s: %w", name, err))
		}
	}
	return errors.Join(failures...)
}

func (r *SnapshotNodeCacheReconciler) applyNodeCacheSpec(ctx context.Context, name string, cache *snapshotv1alpha1.SnapshotNodeCache, spec snapshotv1alpha1.SnapshotNodeCacheSpec, selected, hasNode bool) error {
	if cache == nil {
		if !selected {
			return nil
		}
		return r.Create(ctx, &snapshotv1alpha1.SnapshotNodeCache{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: spec})
	}
	if !hasNode || (!selected && len(cache.Status.Snapshots) == 0) {
		return client.IgnoreNotFound(r.Delete(ctx, cache, client.Preconditions{UID: &cache.UID, ResourceVersion: &cache.ResourceVersion}))
	}
	preserveNodeCacheSource(spec.Snapshots, cache.Spec.Snapshots)
	if apiequality.Semantic.DeepEqual(spec, cache.Spec) {
		return nil
	}
	updated := cache.DeepCopy()
	updated.Spec = spec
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

// nodeSelectionChanged drops the Node updates that change neither labels nor identity. A Node
// reports its status often, and only its labels decide what it holds.
func nodeSelectionChanged() predicate.Predicate {
	return predicate.Funcs{
		UpdateFunc: func(e event.UpdateEvent) bool {
			return e.ObjectOld.GetUID() != e.ObjectNew.GetUID() || !apiequality.Semantic.DeepEqual(e.ObjectOld.GetLabels(), e.ObjectNew.GetLabels())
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
