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

// SnapshotNodeCacheReconciler selects copies and assigns fills. Kubernetes owns
// the durable state; the leader can reconstruct its two scheduling collections.
type SnapshotNodeCacheReconciler struct {
	client.Client
	// NonCacheReadClient reads persisted grants without informer lag.
	NonCacheReadClient client.Reader
	// MaxStoreFills is the number of nodes that fill from the snapshot store
	// at the same time.
	MaxStoreFills int
	// Now returns the time that the age of a node's status is measured from.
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

// Reconcile initializes from a complete live view once, then processes either
// cached selection inputs or named scheduling work. Only this worker owns state.
func (r *SnapshotNodeCacheReconciler) Reconcile(ctx context.Context, request ctrl.Request) (ctrl.Result, error) {
	if err := ctx.Err(); err != nil {
		return ctrl.Result{}, err
	}
	budget := 0
	var observed nodeCacheObservation
	var err error
	if r.activeGrants == nil || r.rebuildNeeded {
		r.pending.take()
		var view nodeCacheSelectionView
		view, err = r.readNodeCacheSelection(ctx, true)
		if err == nil {
			r.rebuildNodeCacheQueue(view.caches.Items)
			budget = max(0, r.MaxStoreFills-len(r.activeGrants))
			r.rebuildingQueue = true
			_, err = r.applyNodeCacheSelection(ctx, &view, nil, request)
			r.rebuildingQueue = false
			slices.Sort(r.waitingNodes)
			r.waitingNodes = slices.Compact(r.waitingNodes)
		}
	} else {
		budget = max(0, r.MaxStoreFills-len(r.activeGrants))
		switch request.Namespace {
		case nodeCacheBatch.Namespace, nodeCacheNodeWork:
			var batch *nodeCacheChanges
			if request.Namespace == nodeCacheNodeWork {
				// A named retry must not consume the next batch of events.
				batch = newNodeCacheChanges()
				batch.nodes.Insert(request.Name)
			} else {
				batch = r.pending.take()
				if batch == nil {
					return ctrl.Result{}, nil
				}
			}
			view, readErr := r.readNodeCacheBatch(ctx, batch)
			if readErr != nil {
				if request == nodeCacheBatch {
					r.pending.restore(batch)
				}
				return ctrl.Result{}, readErr
			}
			observed, err = r.applyNodeCacheSelection(ctx, &view, batch.scheduling, request)
		case nodeCacheSelectionWork:
			r.pending.take()
			var view nodeCacheSelectionView
			view, err = r.readNodeCacheSelection(ctx, false)
			if err == nil {
				_, err = r.applyNodeCacheSelection(ctx, &view, nil, request)
			} else {
				return ctrl.Result{}, err
			}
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
	}
	if r.activeGrants == nil {
		return ctrl.Result{}, err
	}
	// Releases in this pass cannot increase the original budget.
	err = errors.Join(err, r.dispatchNodeCacheFills(ctx, budget, observed, request))
	if err != nil {
		return ctrl.Result{}, err
	}
	if request == nodeCacheDispatch && len(r.activeGrants) > 0 {
		return ctrl.Result{RequeueAfter: max(time.Nanosecond, r.nextHolderCheck.Sub(r.Now()))}, nil
	}
	return ctrl.Result{}, nil
}

func (r *SnapshotNodeCacheReconciler) readNodeCacheSelection(ctx context.Context, live bool) (nodeCacheSelectionView, error) {
	var view nodeCacheSelectionView
	if err := r.List(ctx, &view.policies); err != nil {
		return view, err
	}
	listCaches := func() error {
		if !live {
			return r.List(ctx, &view.caches)
		}
		// Bound each response, but finish every page before publishing any state.
		const pageSize = 500
		var token string
		for {
			var page snapshotv1alpha1.SnapshotNodeCacheList
			if err := r.NonCacheReadClient.List(ctx, &page, client.Limit(pageSize), client.Continue(token)); err != nil {
				return err
			}
			view.caches.Items = append(view.caches.Items, page.Items...)
			token = page.Continue
			if token == "" {
				return nil
			}
		}
	}
	if len(view.policies.Items) == 0 {
		if err := listCaches(); err != nil {
			return view, err
		}
		if len(view.caches.Items) == 0 && (live || len(r.activeGrants) == 0 && len(r.waitingNodes) == 0) {
			return view, nil
		}
		// Withdrawal needs the Nodes to distinguish cleanup from Node deletion.
		err := r.List(ctx, &view.nodes)
		return view, err
	}
	for _, list := range []client.ObjectList{&view.nodes, &view.snapshots, &view.contents} {
		if err := r.List(ctx, list); err != nil {
			return view, err
		}
	}
	err := listCaches()
	return view, err
}

func (r *SnapshotNodeCacheReconciler) applyNodeCacheSelection(ctx context.Context, view *nodeCacheSelectionView, scheduling sets.Set[string], request ctrl.Request) (nodeCacheObservation, error) {
	selected := selectNodeCacheCopies(view.policies.Items, view.nodes.Items, view.snapshots.Items, view.contents.Items)
	nodes := make(map[string]*corev1.Node, len(view.nodes.Items))
	for i := range view.nodes.Items {
		nodes[view.nodes.Items[i].Name] = &view.nodes.Items[i]
	}
	var observed nodeCacheObservation
	var failures []error
	// Each affected name enters the selection path once. Consume overlapping
	// scheduling events here, before handling the scheduling-only names.
	apply := func(cache *snapshotv1alpha1.SnapshotNodeCache, err error) {
		name := cache.Name
		node := nodes[name]
		spec, isSelected := selected[name]
		delete(selected, name)
		var current *snapshotv1alpha1.SnapshotNodeCache
		var live bool
		if err == nil {
			current, live, err = r.applyNodeCacheSpec(ctx, cache, spec, isSelected, node != nil)
		}
		if err == nil && current != nil {
			observed, err = r.considerNodeCache(ctx, node, current, live)
		}
		scheduling.Delete(name)
		if err != nil {
			if request != nodeCacheRequest(nodeCacheNodeWork, name) {
				r.retryNodeCache(nodeCacheNodeWork, name)
			}
			failures = append(failures, err)
		}
	}
	if view.scope == nil {
		// A live bootstrap can see caches before the informers do.
		known := append(slices.Clone(r.waitingNodes), slices.Sorted(maps.Keys(r.activeGrants))...)
		seen := sets.New[string]()
		for i := range view.caches.Items {
			cache := &view.caches.Items[i]
			seen.Insert(cache.Name)
			apply(cache, nil)
		}
		for _, name := range known {
			if !seen.Has(name) {
				seen.Insert(name)
				apply(&snapshotv1alpha1.SnapshotNodeCache{ObjectMeta: metav1.ObjectMeta{Name: name}}, nil)
			}
		}
		for _, name := range slices.Sorted(maps.Keys(selected)) {
			apply(&snapshotv1alpha1.SnapshotNodeCache{ObjectMeta: metav1.ObjectMeta{Name: name}}, nil)
		}
		return nodeCacheObservation{}, errors.Join(failures...)
	}
	for _, name := range sets.List(view.scope) {
		if err := ctx.Err(); err != nil {
			return nodeCacheObservation{}, err
		}
		cache := &snapshotv1alpha1.SnapshotNodeCache{ObjectMeta: metav1.ObjectMeta{Name: name}}
		err := view.nodeErrors[name]
		// Scheduling needs a live observation. Pass only the name in that
		// case so applyNodeCacheSpec reads it once for both decisions.
		if err == nil && !scheduling.Has(name) {
			err = client.IgnoreNotFound(r.Get(ctx, client.ObjectKey{Name: name}, cache))
		}
		apply(cache, err)
	}
	for _, name := range sets.List(scheduling) {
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
	return observed, errors.Join(failures...)
}

// applyNodeCacheSpec reports whether its returned object is already live, so
// source handling can reuse that read or write response within this decision.
func (r *SnapshotNodeCacheReconciler) applyNodeCacheSpec(ctx context.Context, cached *snapshotv1alpha1.SnapshotNodeCache, desired snapshotv1alpha1.SnapshotNodeCacheSpec, selected, hasNode bool) (*snapshotv1alpha1.SnapshotNodeCache, bool, error) {
	// Selection owns desired.Snapshots. Only Source fields change here; neither
	// the cached entries nor their source objects are modified.
	spec := desired
	preserveNodeCacheSource(spec.Snapshots, cached.Spec.Snapshots)
	if cached.ResourceVersion != "" && hasNode && (selected || len(cached.Status.Snapshots) > 0) && apiequality.Semantic.DeepEqual(spec, cached.Spec) {
		return cached, false, nil
	}
	current := &snapshotv1alpha1.SnapshotNodeCache{}
	err := r.NonCacheReadClient.Get(ctx, client.ObjectKeyFromObject(cached), current)
	// Discard the cached preview's sources, including when the object vanished
	// and must be created again. Only the live object may supply a source.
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

// nodeSelectionChanged drops the Node updates that change no label and leave
// the Ready condition as it is. A Node reports its status often. Its labels
// decide what it holds, and its Ready condition decides whether it can fill.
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
