// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

const snapshotNodeCacheControllerName = "snapshotnodecache"

const (
	nodeCacheSelectionWork = "selection"
	nodeCacheNodeWork      = "node-selection"
)

var nodeCachePass = nodeCacheRequest(nodeCacheSelectionWork, "")

func nodeCacheRequest(kind, name string) reconcile.Request {
	return reconcile.Request{NamespacedName: types.NamespacedName{Namespace: kind, Name: name}}
}

// SnapshotNodeCacheReconciler selects the snapshots each node should cache.
type SnapshotNodeCacheReconciler struct {
	client.Client
}

// +kubebuilder:rbac:groups=nvidia.com,resources=snapshotcachepolicies,verbs=get;list;watch
// +kubebuilder:rbac:groups=nvidia.com,resources=snapshotnodecaches,verbs=get;list;watch;create;update;delete
// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;watch

// Reconcile checks one node, except at startup or when an event could not be mapped.
func (r *SnapshotNodeCacheReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if req == nodeCachePass {
		return ctrl.Result{}, r.reconcileAllNodes(ctx)
	}
	err := r.reconcileNamedNode(ctx, req.Name)
	if apierrors.IsAlreadyExists(err) {
		// The informer may still be missing a cache we just created.
		return ctrl.Result{RequeueAfter: time.Second}, nil
	}
	return ctrl.Result{}, err
}

// getNode returns nil if the node does not exist.
func (r *SnapshotNodeCacheReconciler) getNode(ctx context.Context, name string) (*corev1.Node, error) {
	node := &corev1.Node{}
	if err := r.Get(ctx, client.ObjectKey{Name: name}, node); err != nil {
		return nil, client.IgnoreNotFound(err)
	}
	return node, nil
}

// reconcileNamedNode runs selection for one node. The node or its cache can be missing.
func (r *SnapshotNodeCacheReconciler) reconcileNamedNode(ctx context.Context, name string) error {
	node, err := r.getNode(ctx, name)
	if err != nil {
		return err
	}
	var policies []preparedPolicy
	if node != nil {
		var all snapshotv1alpha1.SnapshotCachePolicyList
		if err := r.List(ctx, &all); err != nil {
			return err
		}
		policies, err = r.loadMatchingPolicies(ctx, all.Items, []corev1.Node{*node})
		if err != nil {
			return err
		}
	}
	cache := &snapshotv1alpha1.SnapshotNodeCache{}
	if err := r.Get(ctx, client.ObjectKey{Name: name}, cache); err != nil {
		if client.IgnoreNotFound(err) != nil {
			return err
		}
		cache = nil
	}
	return r.reconcileNode(ctx, name, node, cache, policies)
}

// loadMatchingPolicies returns the policies that select at least one of the nodes, with
// their snapshots resolved. It lists snapshots and contents only if a policy matches.
func (r *SnapshotNodeCacheReconciler) loadMatchingPolicies(ctx context.Context, all []snapshotv1alpha1.SnapshotCachePolicy, nodes []corev1.Node) ([]preparedPolicy, error) {
	matching := policiesForNodes(all, nodes)
	if len(matching) == 0 {
		return nil, nil
	}
	var snapshots snapshotv1alpha1.PodSnapshotList
	if err := r.List(ctx, &snapshots); err != nil {
		return nil, err
	}
	var contents snapshotv1alpha1.PodSnapshotContentList
	if err := r.List(ctx, &contents); err != nil {
		return nil, err
	}
	return preparePolicies(matching, snapshots.Items, contents.Items), nil
}

// loadNodeCaches lists the SnapshotNodeCaches from the informer, by name.
func (r *SnapshotNodeCacheReconciler) loadNodeCaches(ctx context.Context) (map[string]*snapshotv1alpha1.SnapshotNodeCache, error) {
	var list snapshotv1alpha1.SnapshotNodeCacheList
	if err := r.List(ctx, &list); err != nil {
		return nil, err
	}
	caches := make(map[string]*snapshotv1alpha1.SnapshotNodeCache, len(list.Items))
	for i := range list.Items {
		cache := &list.Items[i]
		caches[cache.Name] = cache
	}
	return caches, nil
}

// reconcileAllNodes runs selection for every node and for every cache whose node is gone.
func (r *SnapshotNodeCacheReconciler) reconcileAllNodes(ctx context.Context) error {
	var all snapshotv1alpha1.SnapshotCachePolicyList
	if err := r.List(ctx, &all); err != nil {
		return err
	}
	var caches map[string]*snapshotv1alpha1.SnapshotNodeCache
	var err error
	if len(all.Items) == 0 {
		// Without policies only existing caches can need cleanup.
		caches, err = r.loadNodeCaches(ctx)
		if err != nil || len(caches) == 0 {
			return err
		}
	}
	var list corev1.NodeList
	if err := r.List(ctx, &list); err != nil {
		return err
	}
	policies, err := r.loadMatchingPolicies(ctx, all.Items, list.Items)
	if err != nil {
		return err
	}
	if len(all.Items) > 0 {
		caches, err = r.loadNodeCaches(ctx)
		if err != nil {
			return err
		}
	}

	// Keep caches whose node is gone so the loop below deletes them.
	nodes := make(map[string]*corev1.Node, len(list.Items))
	for name := range caches {
		nodes[name] = nil
	}
	for i := range list.Items {
		node := &list.Items[i]
		nodes[node.Name] = node
	}
	var failures []error
	for _, name := range slices.Sorted(maps.Keys(nodes)) {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := r.reconcileNode(ctx, name, nodes[name], caches[name], policies); err != nil {
			failures = append(failures, fmt.Errorf("reconcile SnapshotNodeCache %s: %w", name, err))
		}
	}
	return errors.Join(failures...)
}

// reconcileNode creates, updates or deletes one node's cache to match the selection.
// A nil node means the node is gone.
func (r *SnapshotNodeCacheReconciler) reconcileNode(
	ctx context.Context, name string, node *corev1.Node, cache *snapshotv1alpha1.SnapshotNodeCache, policies []preparedPolicy,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	desired := selectNodeSnapshots(node, policies)
	identityErr := retainKnownDirectories(desired, cache)
	return errors.Join(identityErr, r.writeSelection(ctx, name, node, cache, desired))
}

func (r *SnapshotNodeCacheReconciler) writeSelection(ctx context.Context, name string, node *corev1.Node, cache *snapshotv1alpha1.SnapshotNodeCache, desired *snapshotv1alpha1.SnapshotNodeCacheSpec) error {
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
	keepExistingFillGrant(desired, &cache.Spec)
	if apiequality.Semantic.DeepEqual(*desired, cache.Spec) {
		return nil
	}
	updated := cache.DeepCopy()
	updated.Spec = *desired
	return r.Update(ctx, updated)
}

// Keep a grant only if the node still needs the same content.
func keepExistingFillGrant(desired, current *snapshotv1alpha1.SnapshotNodeCacheSpec) {
	if current.Source == nil {
		return
	}
	for _, copy := range desired.Snapshots {
		if copy.ContentUID == current.Source.ContentUID {
			desired.Source = current.Source.DeepCopy()
			return
		}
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
