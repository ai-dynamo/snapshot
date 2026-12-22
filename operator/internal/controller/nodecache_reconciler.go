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
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

const snapshotNodeCacheControllerName = "snapshotnodecache"

// Namespace separates internal work kinds from real Node names.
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

	pending         pendingNodeCacheChanges
	activeGrants    map[string]nodeCacheGrant
	waitingNodes    []string
	nextHolderCheck time.Time
	rebuildNeeded   bool
	rebuildingQueue bool
	workQueue       workqueue.TypedRateLimitingInterface[reconcile.Request]
}

// +kubebuilder:rbac:groups=nvidia.com,resources=snapshotcachepolicies,verbs=get;list;watch
// +kubebuilder:rbac:groups=nvidia.com,resources=snapshotnodecaches,verbs=get;list;watch;create;update;delete
// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;watch

// Reconcile rebuilds the queue at startup. Later passes handle only affected nodes.
func (r *SnapshotNodeCacheReconciler) Reconcile(ctx context.Context, request ctrl.Request) (ctrl.Result, error) {
	if err := ctx.Err(); err != nil {
		return ctrl.Result{}, err
	}
	rebuild := r.activeGrants == nil || r.rebuildNeeded
	kind := request.Namespace
	if rebuild {
		kind = nodeCacheSelectionWork
	}
	budget := max(0, r.MaxStoreFills-len(r.activeGrants))
	var observed nodeCacheObservation
	var err error
	switch kind {
	case nodeCacheSelectionWork, nodeCacheBatch.Namespace, nodeCacheNodeWork:
		var batch *nodeCacheChanges
		if kind == nodeCacheNodeWork {
			// Retrying one node must leave new events in the queue.
			batch = newNodeCacheChanges()
			batch.nodes.Insert(request.Name)
		} else {
			changes := r.pending.takeBatch()
			if kind == nodeCacheBatch.Namespace {
				if changes == nil {
					return ctrl.Result{}, nil
				}
				batch = changes
			}
		}
		inputs, readErr := r.loadReconcileInputs(ctx, batch, rebuild)
		if readErr != nil {
			if kind == nodeCacheBatch.Namespace {
				r.pending.restoreBatch(batch)
			}
			return ctrl.Result{}, readErr
		}
		if rebuild {
			r.rebuildFillQueue(inputs.caches)
			budget = max(0, r.MaxStoreFills-len(r.activeGrants))
			r.rebuildingQueue = true
		}
		observed, err = r.reconcileNodes(ctx, &inputs, request)
		r.rebuildingQueue = false
	case nodeCacheSchedulingWork:
		observed, err = r.refreshNodeScheduling(ctx, request.Name)
	case nodeCacheDispatchWork:
		if !r.nextHolderCheck.IsZero() && !r.Now().Before(r.nextHolderCheck) {
			r.nextHolderCheck = r.Now().Add(nodeCacheQueueInterval)
			for _, name := range slices.Sorted(maps.Keys(r.activeGrants)) {
				if _, failure := r.refreshNodeScheduling(ctx, name); failure != nil {
					r.retryNodeCache(nodeCacheSchedulingWork, name)
					err = errors.Join(err, failure)
				}
			}
		}
	default:
		r.rebuildNeeded = true
		r.enqueueNodeCache(nodeCachePass)
		return ctrl.Result{}, fmt.Errorf("unknown node cache work kind %q", request.Namespace)
	}

	// A slot released in this pass can be reused on the next pass.
	err = errors.Join(err, r.dispatchFills(ctx, budget, observed, request))
	if err != nil {
		return ctrl.Result{}, err
	}
	if request == nodeCacheDispatch && len(r.activeGrants) > 0 {
		return ctrl.Result{RequeueAfter: max(time.Nanosecond, r.nextHolderCheck.Sub(r.Now()))}, nil
	}
	return ctrl.Result{}, nil
}

func (r *SnapshotNodeCacheReconciler) reconcileNodes(ctx context.Context, inputs *nodeCacheInputs, request ctrl.Request) (nodeCacheObservation, error) {
	for name := range inputs.caches {
		if _, found := inputs.nodes[name]; !found {
			inputs.nodes[name] = nil
		}
	}
	var observed nodeCacheObservation
	var failures []error
	// Rebuild the waiting list in node order, with one entry per name.
	for _, name := range slices.Sorted(maps.Keys(inputs.nodes)) {
		if err := ctx.Err(); err != nil {
			return nodeCacheObservation{}, err
		}
		err := inputs.nodeErrors[name]
		if err == nil {
			observed, err = r.reconcileNode(ctx, name, inputs)
		}
		inputs.scheduling.Delete(name)
		if err != nil {
			if request != nodeCacheRequest(nodeCacheNodeWork, name) {
				r.retryNodeCache(nodeCacheNodeWork, name)
			}
			failures = append(failures, fmt.Errorf("reconcile SnapshotNodeCache %s: %w", name, err))
		}
	}
	for _, name := range sets.List(inputs.scheduling) {
		if err := ctx.Err(); err != nil {
			return nodeCacheObservation{}, err
		}
		var err error
		observed, err = r.refreshNodeScheduling(ctx, name)
		if err != nil {
			r.retryNodeCache(nodeCacheSchedulingWork, name)
			failures = append(failures, err)
		}
	}
	if inputs.fullScan {
		observed = nodeCacheObservation{}
	}
	return observed, errors.Join(failures...)
}

// Select snapshots for the node before deciding whether to grant a fill.
func (r *SnapshotNodeCacheReconciler) reconcileNode(ctx context.Context, name string, inputs *nodeCacheInputs) (nodeCacheObservation, error) {
	node := inputs.nodes[name]
	desired := selectNodeSnapshots(node, inputs.policies)
	cached, known := inputs.caches[name]
	if inputs.fullScan && !known && desired == nil {
		return nodeCacheObservation{}, nil
	}
	// If scheduling also changed, one live read covers both decisions.
	if !inputs.fullScan && !inputs.scheduling.Has(name) {
		cached = &snapshotv1alpha1.SnapshotNodeCache{}
		if err := r.Get(ctx, client.ObjectKey{Name: name}, cached); client.IgnoreNotFound(err) != nil {
			return nodeCacheObservation{}, err
		}
	}
	// The selected snapshots have no source. Any grant forces a live check.
	_, held := r.activeGrants[name]
	if !held && node != nil && selectionUnchanged(cached, desired) {
		r.updateWaitingNodes(name, nextFillIndex(cached, nodeIsReady(node), r.Now()) >= 0)
		return nodeCacheObservation{}, nil
	}
	current, err := r.updateNodeCache(ctx, name, node != nil, desired)
	if err != nil || current == nil {
		return nodeCacheObservation{}, err
	}
	return r.reconcileFillGrant(ctx, node, current)
}

// A deselected cache stays until the agent removes the last copy.
func selectionUnchanged(cached *snapshotv1alpha1.SnapshotNodeCache, desired *snapshotv1alpha1.SnapshotNodeCacheSpec) bool {
	if cached == nil || cached.ResourceVersion == "" {
		return false
	}
	if desired == nil {
		return len(cached.Status.Snapshots) > 0 && apiequality.Semantic.DeepEqual(snapshotv1alpha1.SnapshotNodeCacheSpec{}, cached.Spec)
	}
	return apiequality.Semantic.DeepEqual(*desired, cached.Spec)
}

// Recheck the live cache before writing. Only a live source can survive an update.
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
			if apierrors.IsAlreadyExists(err) {
				r.enqueueNodeCache(nodeCacheRequest(nodeCacheNodeWork, name))
			}
			return nil, fmt.Errorf("create SnapshotNodeCache %s: %w", name, err)
		}
		return current, nil
	}
	if err != nil {
		return nil, err
	}
	released := r.updateGrantState(current)
	if !current.DeletionTimestamp.IsZero() {
		return current, nil
	}
	if !hasNode || (desired == nil && len(current.Status.Snapshots) == 0) {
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
		r.updateGrantState(latest)
		return latest, nil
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
		released = r.updateGrantState(current) || released
	}
	if released && sourceIndex(current.Spec.Snapshots) < 0 {
		return nil, nil
	}
	return current, nil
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
