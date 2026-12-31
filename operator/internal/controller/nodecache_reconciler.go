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

// Repair missed selection changes even when no grants are active.
const nodeCacheSelectionInterval = 30 * time.Minute

// A request carries the work kind in Namespace and the node name in Name.
const (
	nodeCacheSelectionWork  = "selection"
	nodeCacheNodeWork       = "node-selection"
	nodeCacheSchedulingWork = "node-scheduling"
	nodeCacheDispatchWork   = "dispatch"
	nodeCacheHolderWork     = "check-holders"
)

var (
	nodeCacheHolderCheck = nodeCacheRequest(nodeCacheHolderWork, "")
	nodeCachePass        = reconcile.Request{NamespacedName: types.NamespacedName{Namespace: nodeCacheSelectionWork}}
	nodeCacheDispatch    = reconcile.Request{NamespacedName: types.NamespacedName{Namespace: nodeCacheDispatchWork}}
)

func nodeCacheRequest(kind, name string) reconcile.Request {
	return reconcile.Request{NamespacedName: types.NamespacedName{Namespace: kind, Name: name}}
}

// SnapshotNodeCacheReconciler selects snapshots and grants fill slots.
type SnapshotNodeCacheReconciler struct {
	client.Client
	// NonCacheReadClient reads grants directly from Kubernetes.
	NonCacheReadClient client.Reader
	// MaxStoreFills is the best-effort limit on concurrent fills across all stores.
	MaxStoreFills int
	// Now supplies the time for heartbeat checks.
	Now func() time.Time

	waitingNodes []string
	grantRetries map[string]grantRetry

	workQueue nodeCacheQueue
}

// +kubebuilder:rbac:groups=nvidia.com,resources=snapshotcachepolicies,verbs=get;list;watch
// +kubebuilder:rbac:groups=nvidia.com,resources=snapshotnodecaches,verbs=get;list;watch;create;update;delete
// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;watch

// Reconcile keeps selection separate from granting fill slots.
func (r *SnapshotNodeCacheReconciler) Reconcile(ctx context.Context, request ctrl.Request) (ctrl.Result, error) {
	if err := ctx.Err(); err != nil {
		return ctrl.Result{}, err
	}
	var err error
	switch request.Namespace {
	case nodeCacheSelectionWork:
		err = r.reconcileAllNodes(ctx)
		if err == nil {
			return ctrl.Result{RequeueAfter: nodeCacheSelectionInterval}, nil
		}
	case nodeCacheNodeWork:
		err = r.reconcileNamedNode(ctx, request.Name)
		if apierrors.IsAlreadyExists(err) {
			return ctrl.Result{RequeueAfter: time.Second}, nil
		}
	case nodeCacheSchedulingWork:
		err = r.refreshNodeScheduling(ctx, request.Name)
	case nodeCacheDispatchWork, nodeCacheHolderWork:
		err = r.dispatchFills(ctx)
	default:
		r.enqueueNodeCache(nodeCachePass)
		return ctrl.Result{}, fmt.Errorf("unknown node cache work kind %q", request.Namespace)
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
	return r.reconcileNode(ctx, name, node, cache, selectNodeSnapshots(node, policies, cache))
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

// Include orphaned caches in the full selection pass.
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
	caches, err := r.loadNodeCaches(ctx)
	if err != nil {
		return err
	}
	// Without policies only existing caches need cleanup.
	var list corev1.NodeList
	if len(all.Items) > 0 || len(caches) > 0 {
		if err := r.List(ctx, &list); err != nil {
			return err
		}
	}
	policies, err := r.loadMatchingPolicies(ctx, all.Items, list.Items)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	for name := range r.grantRetries {
		if caches[name] == nil {
			delete(r.grantRetries, name)
		}
	}
	// A full resync must not reorder nodes that are already waiting.
	r.waitingNodes = slices.DeleteFunc(r.waitingNodes, func(name string) bool { return caches[name] == nil })
	r.enqueueNodeCache(nodeCacheDispatch)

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
		node := nodes[name]
		cached, known := caches[name]
		desired := selectNodeSnapshots(node, policies, cached)
		if !known && desired == nil {
			continue
		}
		if err := r.reconcileNode(ctx, name, node, cached, desired); err != nil {
			r.retryNodeCache(nodeCacheNodeWork, name)
			if apierrors.IsAlreadyExists(err) {
				continue
			}
			failures = append(failures, fmt.Errorf("reconcile SnapshotNodeCache %s: %w", name, err))
		}
	}
	return errors.Join(failures...)
}

// Reconcile the selection first, then use the write result to update the waiting list.
func (r *SnapshotNodeCacheReconciler) reconcileNode(
	ctx context.Context, name string, node *corev1.Node, cache *snapshotv1alpha1.SnapshotNodeCache,
	desired *snapshotv1alpha1.SnapshotNodeCacheSpec,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	held := cache != nil && cache.Spec.Source != nil
	current, err := r.updateNodeCache(ctx, name, node != nil, cache, desired)
	if err != nil {
		return err
	}
	if held && (current == nil || current.Spec.Source == nil) {
		queueUrgentDispatch(r.workQueue)
	}
	r.updateEligibility(name, node, current)
	return nil
}

// updateNodeCache returns the selected cache, or nil when no cache is needed.
func (r *SnapshotNodeCacheReconciler) updateNodeCache(
	ctx context.Context, name string, hasNode bool, current *snapshotv1alpha1.SnapshotNodeCache,
	desired *snapshotv1alpha1.SnapshotNodeCacheSpec,
) (*snapshotv1alpha1.SnapshotNodeCache, error) {
	if current == nil {
		if desired == nil {
			return nil, nil
		}
		created := &snapshotv1alpha1.SnapshotNodeCache{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: *desired}
		if err := r.Create(ctx, created); err != nil {
			return nil, fmt.Errorf("create SnapshotNodeCache %s: %w", name, err)
		}
		return created, nil
	}
	if !current.DeletionTimestamp.IsZero() {
		return current, nil
	}
	if !hasNode || (desired == nil && len(current.Status.Snapshots) == 0) {
		preconditions := client.Preconditions{UID: &current.UID, ResourceVersion: &current.ResourceVersion}
		if err := client.IgnoreNotFound(r.Delete(ctx, current, preconditions)); err != nil {
			return nil, fmt.Errorf("delete SnapshotNodeCache %s: %w", name, err)
		}
		return nil, nil
	}
	if desired == nil {
		desired = &snapshotv1alpha1.SnapshotNodeCacheSpec{}
	}
	keepExistingFillGrant(desired, &current.Spec)
	if apiequality.Semantic.DeepEqual(*desired, current.Spec) {
		return current, nil
	}
	updated := current.DeepCopy()
	updated.Spec = *desired
	if err := r.Update(ctx, updated); err != nil {
		return nil, fmt.Errorf("update SnapshotNodeCache %s: %w", name, err)
	}
	return updated, nil
}

func nodeIsReady(node *corev1.Node) bool {
	for i := range node.Status.Conditions {
		if node.Status.Conditions[i].Type == corev1.NodeReady {
			return node.Status.Conditions[i].Status == corev1.ConditionTrue
		}
	}
	return false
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
