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
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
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

// SnapshotNodeCacheReconciler selects copies and grants fill slots.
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
		inputs, readErr := r.loadInputs(ctx, batch, rebuild)
		if readErr != nil {
			if kind == nodeCacheBatch.Namespace {
				r.pending.restoreBatch(batch)
			}
			return ctrl.Result{}, readErr
		}
		if rebuild {
			r.rebuildNodeCacheQueue(inputs.caches.Items)
			budget = max(0, r.MaxStoreFills-len(r.activeGrants))
			r.rebuildingQueue = true
		}
		observed, err = r.reconcileNodes(ctx, &inputs, request)
		r.rebuildingQueue = false
	case nodeCacheSchedulingWork:
		observed, err = r.refreshNodeCache(ctx, request.Name)
	case nodeCacheDispatchWork:
		if !r.nextHolderCheck.IsZero() && !r.Now().Before(r.nextHolderCheck) {
			r.nextHolderCheck = r.Now().Add(nodeCacheQueueInterval)
			for _, name := range slices.Sorted(maps.Keys(r.activeGrants)) {
				if _, failure := r.refreshNodeCache(ctx, name); failure != nil {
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
	err = errors.Join(err, r.dispatchNodeCacheFills(ctx, budget, observed, request))
	if err != nil {
		return ctrl.Result{}, err
	}
	if request == nodeCacheDispatch && len(r.activeGrants) > 0 {
		return ctrl.Result{RequeueAfter: max(time.Nanosecond, r.nextHolderCheck.Sub(r.Now()))}, nil
	}
	return ctrl.Result{}, nil
}

func (r *SnapshotNodeCacheReconciler) reconcileNodes(ctx context.Context, inputs *nodeCacheInputs, request ctrl.Request) (nodeCacheObservation, error) {
	policies := preparePolicies(inputs.policies.Items, inputs.nodes.Items, inputs.snapshots.Items, inputs.contents.Items)
	nodes, caches := inputs.indexNodes()
	if inputs.scope == nil {
		// A live read may have found a grant before the informer saw its cache.
		known := append(slices.Clone(r.waitingNodes), slices.Collect(maps.Keys(r.activeGrants))...)
		for _, name := range known {
			if caches[name] == nil {
				caches[name] = &snapshotv1alpha1.SnapshotNodeCache{ObjectMeta: metav1.ObjectMeta{Name: name}}
				if _, ok := nodes[name]; !ok {
					nodes[name] = nil
				}
			}
		}
	}
	var observed nodeCacheObservation
	var failures []error
	// Rebuild the waiting list in node order, with one entry per name.
	for _, name := range slices.Sorted(maps.Keys(nodes)) {
		if err := ctx.Err(); err != nil {
			return nodeCacheObservation{}, err
		}
		err := inputs.nodeErrors[name]
		if err == nil {
			observed, err = r.reconcileNode(ctx, name, nodes[name], caches, policies, inputs.scheduling.Has(name))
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
		observed, err = r.refreshNodeCache(ctx, name)
		if err != nil {
			r.retryNodeCache(nodeCacheSchedulingWork, name)
			failures = append(failures, err)
		}
	}
	if inputs.scope == nil {
		return nodeCacheObservation{}, errors.Join(failures...)
	}
	return observed, errors.Join(failures...)
}

// Reconcile the node's copies before deciding whether it can fill one.
func (r *SnapshotNodeCacheReconciler) reconcileNode(ctx context.Context, name string, node *corev1.Node, caches map[string]*snapshotv1alpha1.SnapshotNodeCache, policies []preparedPolicy, needsLive bool) (nodeCacheObservation, error) {
	desired := selectNodeCopies(node, policies)
	cached := caches[name]
	if cached == nil {
		if caches != nil && desired == nil {
			return nodeCacheObservation{}, nil
		}
		cached = &snapshotv1alpha1.SnapshotNodeCache{ObjectMeta: metav1.ObjectMeta{Name: name}}
		// If scheduling also changed, one live read covers both decisions.
		if caches == nil && !needsLive {
			if err := r.Get(ctx, client.ObjectKey{Name: name}, cached); client.IgnoreNotFound(err) != nil {
				return nodeCacheObservation{}, err
			}
		}
	}
	current, live, err := r.updateNodeCache(ctx, cached, desired, node != nil)
	if err != nil || current == nil {
		return nodeCacheObservation{}, err
	}
	return r.considerNodeCache(ctx, node, current, live)
}

// Return whether the cache came from a live read or a successful write.
func (r *SnapshotNodeCacheReconciler) updateNodeCache(ctx context.Context, cached *snapshotv1alpha1.SnapshotNodeCache, desired *snapshotv1alpha1.SnapshotNodeCacheSpec, hasNode bool) (*snapshotv1alpha1.SnapshotNodeCache, bool, error) {
	selected := desired != nil
	var spec snapshotv1alpha1.SnapshotNodeCacheSpec
	if selected {
		spec = *desired
	}
	preserveNodeCacheSource(spec.Snapshots, cached.Spec.Snapshots)
	if cached.ResourceVersion != "" && hasNode && (selected || len(cached.Status.Snapshots) > 0) && apiequality.Semantic.DeepEqual(spec, cached.Spec) {
		return cached, false, nil
	}
	current := &snapshotv1alpha1.SnapshotNodeCache{}
	err := r.NonCacheReadClient.Get(ctx, client.ObjectKeyFromObject(cached), current)
	// Only the live cache can confirm that a grant still exists.
	for i := range spec.Snapshots {
		spec.Snapshots[i].Source = nil
	}
	if apierrors.IsNotFound(err) {
		r.observeNodeCacheAbsent(cached.Name)
		if !hasNode || !selected {
			return nil, false, nil
		}
		current = &snapshotv1alpha1.SnapshotNodeCache{ObjectMeta: metav1.ObjectMeta{Name: cached.Name}, Spec: spec}
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		if err := r.Create(ctx, current); err != nil {
			if apierrors.IsAlreadyExists(err) {
				r.enqueueNodeCache(nodeCacheRequest(nodeCacheNodeWork, cached.Name))
			}
			return nil, false, fmt.Errorf("create SnapshotNodeCache %s: %w", cached.Name, err)
		}
		return current, true, nil
	}
	if err != nil {
		return nil, false, err
	}
	released := r.observeNodeCache(current)
	if !current.DeletionTimestamp.IsZero() {
		return current, true, nil
	}
	if !hasNode || (!selected && len(current.Status.Snapshots) == 0) {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		if err := r.Delete(ctx, current, client.Preconditions{UID: &current.UID, ResourceVersion: &current.ResourceVersion}); client.IgnoreNotFound(err) != nil {
			return nil, false, fmt.Errorf("delete SnapshotNodeCache %s: %w", current.Name, err)
		}
		latest := &snapshotv1alpha1.SnapshotNodeCache{}
		if err := r.NonCacheReadClient.Get(ctx, client.ObjectKeyFromObject(current), latest); err != nil {
			if apierrors.IsNotFound(err) {
				r.observeNodeCacheAbsent(current.Name)
				return nil, false, nil
			}
			return nil, false, err
		}
		r.observeNodeCache(latest)
		return latest, true, nil
	}
	preserveNodeCacheSource(spec.Snapshots, current.Spec.Snapshots)
	if !apiequality.Semantic.DeepEqual(spec, current.Spec) {
		current.Spec = spec
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		if err := r.Update(ctx, current); err != nil {
			return nil, false, fmt.Errorf("update SnapshotNodeCache %s: %w", current.Name, err)
		}
		released = r.observeNodeCache(current) || released
	}
	if released && sourceIndex(current.Spec.Snapshots) < 0 {
		return nil, false, nil
	}
	return current, true, nil
}

func nodeIsReady(node *corev1.Node) bool {
	for i := range node.Status.Conditions {
		if node.Status.Conditions[i].Type == corev1.NodeReady {
			return node.Status.Conditions[i].Status == corev1.ConditionTrue
		}
	}
	return false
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

// Scheduling depends on which copies exist and their states. The agent
// owns capacity, failure details and retry timing.
func nodeCacheChanged(now func() time.Time) predicate.Predicate {
	return predicate.Funcs{
		UpdateFunc: func(e event.UpdateEvent) bool {
			before, okBefore := e.ObjectOld.(*snapshotv1alpha1.SnapshotNodeCache)
			after, okAfter := e.ObjectNew.(*snapshotv1alpha1.SnapshotNodeCache)
			if !okBefore || !okAfter || before == nil || after == nil {
				return true
			}
			sameCopy := func(a, b snapshotv1alpha1.NodeCacheSnapshotStatus) bool {
				return a.ContentUID == b.ContentUID && a.State == b.State
			}
			if before.UID != after.UID || !apiequality.Semantic.DeepEqual(before.Spec, after.Spec) ||
				!slices.EqualFunc(before.Status.Snapshots, after.Status.Snapshots, sameCopy) ||
				!apiequality.Semantic.DeepEqual(before.DeletionTimestamp, after.DeletionTimestamp) {
				return true
			}
			at := now()
			return !statusIsFresh(&before.Status, at) && statusIsFresh(&after.Status, at)
		},
	}
}

// Labels determine selection. Readiness determines whether a fill can start.
func nodeSelectionChanged() predicate.Predicate {
	return predicate.Funcs{
		UpdateFunc: func(e event.UpdateEvent) bool {
			before, okBefore := e.ObjectOld.(*corev1.Node)
			after, okAfter := e.ObjectNew.(*corev1.Node)
			if !okBefore || !okAfter {
				return true
			}
			return before.UID != after.UID || !apiequality.Semantic.DeepEqual(before.Labels, after.Labels) || nodeIsReady(before) != nodeIsReady(after)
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
