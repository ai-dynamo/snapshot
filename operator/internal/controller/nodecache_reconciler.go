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

// A request carries the work kind in Namespace and the node name in Name.
const (
	nodeCacheSelectionWork  = "selection"
	nodeCacheNodeWork       = "node-selection"
	nodeCacheSchedulingWork = "node-scheduling"
	nodeCacheDispatchWork   = "dispatch"
)

var (
	nodeCachePass     = reconcile.Request{NamespacedName: types.NamespacedName{Namespace: nodeCacheSelectionWork}}
	nodeCacheDispatch = reconcile.Request{NamespacedName: types.NamespacedName{Namespace: nodeCacheDispatchWork}}
)

func nodeCacheRequest(kind, name string) reconcile.Request {
	return reconcile.Request{NamespacedName: types.NamespacedName{Namespace: kind, Name: name}}
}

// SnapshotNodeCacheReconciler selects snapshots and grants fill slots.
type SnapshotNodeCacheReconciler struct {
	client.Client
	// NonCacheReadClient reads grants directly from Kubernetes.
	NonCacheReadClient client.Reader
	// MaxStoreFills limits concurrent fills across all stores.
	MaxStoreFills int
	// Now supplies the time for heartbeat checks.
	Now func() time.Time

	activeGrants    map[string]nodeCacheGrant
	waitingNodes    []string
	lastServed      string
	nextHolderCheck time.Time
	rebuildNeeded   bool
	workQueue       nodeCacheQueue
}

// +kubebuilder:rbac:groups=nvidia.com,resources=snapshotcachepolicies,verbs=get;list;watch
// +kubebuilder:rbac:groups=nvidia.com,resources=snapshotnodecaches,verbs=get;list;watch;create;update;delete
// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;watch

// Reconcile runs one request by its work kind, then grants free fill slots.
// The first request always runs the full pass.
func (r *SnapshotNodeCacheReconciler) Reconcile(ctx context.Context, request ctrl.Request) (ctrl.Result, error) {
	if err := ctx.Err(); err != nil {
		return ctrl.Result{}, err
	}
	kind := request.Namespace
	if r.activeGrants == nil {
		// A priority event can arrive before the initial full pass.
		kind = nodeCacheSelectionWork
	} else if r.rebuildNeeded {
		if err := r.recountSlots(ctx); err != nil {
			return ctrl.Result{}, err
		}
	}
	// The budget is the number of free slots when the request starts. The full pass reads
	// it after it loads the grants at startup.
	var startingFree int
	if kind != nodeCacheSelectionWork {
		startingFree = r.freeSlots()
	}
	var err error
	switch kind {
	case nodeCacheSelectionWork:
		startingFree, err = r.reconcileAllNodes(ctx, request)
	case nodeCacheNodeWork:
		err = r.reconcileNamedNode(ctx, request.Name)
		if apierrors.IsAlreadyExists(err) {
			return ctrl.Result{RequeueAfter: time.Second}, nil
		}
	case nodeCacheSchedulingWork:
		err = r.refreshNodeScheduling(ctx, request.Name)
	case nodeCacheDispatchWork:
		err = r.checkSlotHolders(ctx)
	default:
		r.rebuildNeeded = true
		r.enqueueNodeCache(nodeCachePass)
		return ctrl.Result{}, fmt.Errorf("unknown node cache work kind %q", request.Namespace)
	}

	// Grant at most the budget. A later request grants a slot that this request released.
	err = errors.Join(err, r.grantFreeSlots(ctx, startingFree, request))
	if err != nil {
		return ctrl.Result{}, err
	}
	if request == nodeCacheDispatch && len(r.activeGrants) > 0 {
		return ctrl.Result{RequeueAfter: max(time.Nanosecond, r.nextHolderCheck.Sub(r.Now()))}, nil
	}
	return ctrl.Result{}, nil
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
	return r.reconcileNode(ctx, name, node, cache, selectNodeSnapshots(node, policies))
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

// loadLiveNodeCaches lists every SnapshotNodeCache from the API server, not from the informer.
// Startup and recounts need the whole list before a grant can be issued.
func (r *SnapshotNodeCacheReconciler) loadLiveNodeCaches(ctx context.Context) (map[string]*snapshotv1alpha1.SnapshotNodeCache, error) {
	caches := make(map[string]*snapshotv1alpha1.SnapshotNodeCache)
	const pageSize = 500
	var token string
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var page snapshotv1alpha1.SnapshotNodeCacheList
		if err := r.NonCacheReadClient.List(ctx, &page, client.Limit(pageSize), client.Continue(token)); err != nil {
			return nil, err
		}
		for i := range page.Items {
			cache := &page.Items[i]
			caches[cache.Name] = cache
		}
		token = page.Continue
		if token == "" {
			return caches, nil
		}
	}
}

// loadNodeCaches lists the SnapshotNodeCaches from the informer, by name. A nil entry is a
// node that holds or waits for a slot but has no cache in the informer yet.
func (r *SnapshotNodeCacheReconciler) loadNodeCaches(ctx context.Context) (map[string]*snapshotv1alpha1.SnapshotNodeCache, error) {
	var list snapshotv1alpha1.SnapshotNodeCacheList
	if err := r.List(ctx, &list); err != nil {
		return nil, err
	}
	caches := make(map[string]*snapshotv1alpha1.SnapshotNodeCache, len(list.Items))
	// Include names that have not reached the informer yet.
	for name := range r.activeGrants {
		caches[name] = nil
	}
	for _, name := range r.waitingNodes {
		caches[name] = nil
	}
	for i := range list.Items {
		cache := &list.Items[i]
		caches[cache.Name] = cache
	}
	return caches, nil
}

// reconcileAllNodes runs selection for every node and for every cache whose node is gone.
// It returns the budget of this request.
func (r *SnapshotNodeCacheReconciler) reconcileAllNodes(ctx context.Context, request ctrl.Request) (int, error) {
	var all snapshotv1alpha1.SnapshotCachePolicyList
	if err := r.List(ctx, &all); err != nil {
		return 0, err
	}
	startup := r.activeGrants == nil
	loadCaches := r.loadNodeCaches
	if startup {
		loadCaches = r.loadLiveNodeCaches
	}
	var caches map[string]*snapshotv1alpha1.SnapshotNodeCache
	var err error
	// Without policies, only existing caches can need cleanup.
	if len(all.Items) == 0 {
		caches, err = loadCaches(ctx)
		if err != nil {
			return 0, err
		}
	}
	var list corev1.NodeList
	if len(all.Items) > 0 || len(caches) > 0 {
		if err := r.List(ctx, &list); err != nil {
			return 0, err
		}
	}
	policies, err := r.loadMatchingPolicies(ctx, all.Items, list.Items)
	if err != nil {
		return 0, err
	}
	if len(all.Items) > 0 {
		caches, err = loadCaches(ctx)
		if err != nil {
			return 0, err
		}
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if startup {
		// The loop below fills the waiting list.
		r.resetFillQueue(r.countGrants(caches), nil)
	}
	startingFree := r.freeSlots()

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
			return 0, err
		}
		node := nodes[name]
		desired := selectNodeSnapshots(node, policies)
		cached, known := caches[name]
		if !known && desired == nil {
			continue
		}
		if err := r.reconcileNode(ctx, name, node, cached, desired); err != nil {
			if request != nodeCacheRequest(nodeCacheNodeWork, name) {
				r.retryNodeCache(nodeCacheNodeWork, name)
			}
			failures = append(failures, fmt.Errorf("reconcile SnapshotNodeCache %s: %w", name, err))
		}
	}
	return startingFree, errors.Join(failures...)
}

// reconcileNode makes one node's cache match the selection, then updates its fill grant.
// A nil node means the node is gone. A nil desired means no policy selects the node.
func (r *SnapshotNodeCacheReconciler) reconcileNode(
	ctx context.Context, name string, node *corev1.Node, cached *snapshotv1alpha1.SnapshotNodeCache, desired *snapshotv1alpha1.SnapshotNodeCacheSpec,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	// Skip the live read only if the node exists, holds no slot and the cached selection
	// already matches.
	_, held := r.activeGrants[name]
	if !held && node != nil && selectionUnchanged(cached, desired) {
		r.updateWaitingNodes(name, nextFillIndex(cached, nodeIsReady(node), r.Now()) >= 0)
		return nil
	}
	current, err := r.updateNodeCache(ctx, name, node != nil, desired)
	if err != nil || current == nil {
		return err
	}
	return r.reconcileFillGrant(ctx, node, current)
}

// selectionUnchanged reports whether the cached copy already has the selection. A deselected
// cache stays, with an empty spec, until the agent removes the last copy.
func selectionUnchanged(cached *snapshotv1alpha1.SnapshotNodeCache, desired *snapshotv1alpha1.SnapshotNodeCacheSpec) bool {
	if cached == nil || cached.ResourceVersion == "" {
		return false
	}
	if desired == nil {
		return len(cached.Status.Snapshots) > 0 && apiequality.Semantic.DeepEqual(snapshotv1alpha1.SnapshotNodeCacheSpec{}, cached.Spec)
	}
	return apiequality.Semantic.DeepEqual(*desired, cached.Spec)
}

// updateNodeCache reads the live cache, then creates, updates or deletes it to match the
// selection. It returns nil if no fill decision remains for this node in this request.
func (r *SnapshotNodeCacheReconciler) updateNodeCache(ctx context.Context, name string, hasNode bool, desired *snapshotv1alpha1.SnapshotNodeCacheSpec) (*snapshotv1alpha1.SnapshotNodeCache, error) {
	var spec snapshotv1alpha1.SnapshotNodeCacheSpec
	if desired != nil {
		spec = *desired
	}
	current := &snapshotv1alpha1.SnapshotNodeCache{}
	err := r.NonCacheReadClient.Get(ctx, client.ObjectKey{Name: name}, current)
	if apierrors.IsNotFound(err) {
		r.clearNodeSchedulingState(name)
		if desired == nil {
			return nil, nil
		}
		current = &snapshotv1alpha1.SnapshotNodeCache{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: spec}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := r.Create(ctx, current); err != nil {
			return nil, fmt.Errorf("create SnapshotNodeCache %s: %w", name, err)
		}
		return current, nil
	}
	if err != nil {
		return nil, err
	}
	released := r.observeGrant(current)
	if !current.DeletionTimestamp.IsZero() {
		return current, nil
	}
	if !hasNode || (desired == nil && len(current.Status.Snapshots) == 0) {
		return r.deleteNodeCache(ctx, current)
	}
	keepExistingFillGrant(spec.Snapshots, current.Spec.Snapshots)
	if !apiequality.Semantic.DeepEqual(spec, current.Spec) {
		current.Spec = spec
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := r.Update(ctx, current); err != nil {
			return nil, fmt.Errorf("update SnapshotNodeCache %s: %w", current.Name, err)
		}
		released = r.observeGrant(current) || released
	}
	if released && sourceIndex(current.Spec.Snapshots) < 0 {
		return nil, nil
	}
	return current, nil
}

// deleteNodeCache deletes the cache and reads it again. It returns the live cache if one
// still exists: a finalizer can delay deletion, or a new cache can reuse the name.
func (r *SnapshotNodeCacheReconciler) deleteNodeCache(ctx context.Context, current *snapshotv1alpha1.SnapshotNodeCache) (*snapshotv1alpha1.SnapshotNodeCache, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := r.Delete(ctx, current, client.Preconditions{UID: &current.UID, ResourceVersion: &current.ResourceVersion}); client.IgnoreNotFound(err) != nil {
		return nil, fmt.Errorf("delete SnapshotNodeCache %s: %w", current.Name, err)
	}
	latest := &snapshotv1alpha1.SnapshotNodeCache{}
	if err := r.NonCacheReadClient.Get(ctx, client.ObjectKeyFromObject(current), latest); err != nil {
		if apierrors.IsNotFound(err) {
			r.clearNodeSchedulingState(current.Name)
			return nil, nil
		}
		return nil, err
	}
	r.observeGrant(latest)
	return latest, nil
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
func keepExistingFillGrant(desired, current []snapshotv1alpha1.NodeCacheSnapshot) {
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

// sourceIndex returns the index of the snapshot that holds the fill grant, or -1.
func sourceIndex(snapshots []snapshotv1alpha1.NodeCacheSnapshot) int {
	for i := range snapshots {
		if snapshots[i].Source != nil {
			return i
		}
	}
	return -1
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
