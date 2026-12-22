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
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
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
		var view nodeCacheSelectionView
		view, err = r.readNodeCacheSelection(ctx, true)
		if err == nil {
			r.rebuildNodeCacheQueue(view.caches.Items)
			budget = max(0, r.MaxStoreFills-len(r.activeGrants))
			r.rebuildingQueue = true
			err = r.applyNodeCacheSelection(ctx, &view)
			r.rebuildingQueue = false
			slices.Sort(r.waitingNodes)
			r.waitingNodes = slices.Compact(r.waitingNodes)
		}
	} else {
		budget = max(0, r.MaxStoreFills-len(r.activeGrants))
		switch request.Namespace {
		case nodeCacheSelectionWork:
			var view nodeCacheSelectionView
			view, err = r.readNodeCacheSelection(ctx, false)
			if err == nil {
				err = r.applyNodeCacheSelection(ctx, &view)
			} else {
				return ctrl.Result{}, err
			}
		case nodeCacheNodeWork:
			observed, err = r.selectNodeCache(ctx, request.Name)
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

// nodeCacheSelectionView exists only for one selection decision. No selection
// inputs or reverse indexes are retained between reconciliations.
type nodeCacheSelectionView struct {
	policies  snapshotv1alpha1.SnapshotCachePolicyList
	nodes     corev1.NodeList
	snapshots snapshotv1alpha1.PodSnapshotList
	contents  snapshotv1alpha1.PodSnapshotContentList
	caches    snapshotv1alpha1.SnapshotNodeCacheList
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
	}
	for _, list := range []client.ObjectList{&view.nodes, &view.snapshots, &view.contents} {
		if err := r.List(ctx, list); err != nil {
			return view, err
		}
	}
	if len(view.policies.Items) > 0 {
		if err := listCaches(); err != nil {
			return view, err
		}
	}
	return view, nil
}

func (r *SnapshotNodeCacheReconciler) applyNodeCacheSelection(ctx context.Context, view *nodeCacheSelectionView) error {
	selected := selectNodeCacheCopies(view.policies.Items, view.nodes.Items, view.snapshots.Items, view.contents.Items)
	nodes := make(map[string]*corev1.Node, len(view.nodes.Items))
	for i := range view.nodes.Items {
		nodes[view.nodes.Items[i].Name] = &view.nodes.Items[i]
	}
	// A bootstrap can observe an object before its informer does. Keep known
	// scheduling names in this comparison until the cache catches up.
	known := append(slices.Clone(r.waitingNodes), slices.Sorted(maps.Keys(r.activeGrants))...)
	seen := make(map[string]bool, len(view.caches.Items))
	var failures []error
	for i := range view.caches.Items {
		cache := &view.caches.Items[i]
		seen[cache.Name] = true
		spec, isSelected := selected[cache.Name]
		delete(selected, cache.Name)
		current, live, err := r.applyNodeCacheSpec(ctx, cache, spec, isSelected, nodes[cache.Name] != nil)
		if err == nil && current != nil {
			_, err = r.considerNodeCache(ctx, nodes[cache.Name], current, live)
		}
		if err != nil {
			r.retryNodeCache(nodeCacheNodeWork, cache.Name)
			failures = append(failures, err)
		}
	}
	for _, name := range known {
		if seen[name] {
			continue
		}
		seen[name] = true
		spec, isSelected := selected[name]
		delete(selected, name)
		current, live, err := r.applyNodeCacheSpec(ctx, &snapshotv1alpha1.SnapshotNodeCache{ObjectMeta: metav1.ObjectMeta{Name: name}}, spec, isSelected, nodes[name] != nil)
		if err == nil && current != nil {
			_, err = r.considerNodeCache(ctx, nodes[name], current, live)
		}
		if err != nil {
			r.retryNodeCache(nodeCacheNodeWork, name)
			failures = append(failures, err)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(selected)) {
		current, live, err := r.applyNodeCacheSpec(ctx, &snapshotv1alpha1.SnapshotNodeCache{ObjectMeta: metav1.ObjectMeta{Name: name}}, selected[name], true, true)
		if err == nil && current != nil {
			_, err = r.considerNodeCache(ctx, nodes[name], current, live)
		}
		if err != nil {
			r.retryNodeCache(nodeCacheNodeWork, name)
			failures = append(failures, err)
		}
	}
	return errors.Join(failures...)
}

func (r *SnapshotNodeCacheReconciler) selectNodeCache(ctx context.Context, name string) (nodeCacheObservation, error) {
	var policies snapshotv1alpha1.SnapshotCachePolicyList
	if err := r.List(ctx, &policies); err != nil {
		return nodeCacheObservation{}, err
	}
	node, err := r.nodeCacheNode(ctx, name)
	if err != nil {
		return nodeCacheObservation{}, err
	}
	var snapshots snapshotv1alpha1.PodSnapshotList
	var contents snapshotv1alpha1.PodSnapshotContentList
	canSelect := false
	if node != nil {
		for _, policy := range policies.Items {
			if labels.SelectorFromSet(policy.Spec.NodeSelector).Matches(labels.Set(node.Labels)) {
				canSelect = true
				break
			}
		}
	}
	if canSelect {
		if err := r.List(ctx, &snapshots); err != nil {
			return nodeCacheObservation{}, err
		}
		if err := r.List(ctx, &contents); err != nil {
			return nodeCacheObservation{}, err
		}
	}
	var nodes []corev1.Node
	if node != nil {
		nodes = []corev1.Node{*node}
	}
	selection := selectNodeCacheCopies(policies.Items, nodes, snapshots.Items, contents.Items)
	spec, selected := selection[name]
	cached := &snapshotv1alpha1.SnapshotNodeCache{ObjectMeta: metav1.ObjectMeta{Name: name}}
	if err := r.Get(ctx, client.ObjectKey{Name: name}, cached); client.IgnoreNotFound(err) != nil {
		return nodeCacheObservation{}, err
	}
	current, live, err := r.applyNodeCacheSpec(ctx, cached, spec, selected, node != nil)
	if err != nil || current == nil {
		return nodeCacheObservation{}, err
	}
	return r.considerNodeCache(ctx, node, current, live)
}

// applyNodeCacheSpec reports whether its returned object is already live, so
// source handling can reuse that read or write response within this decision.
func (r *SnapshotNodeCacheReconciler) applyNodeCacheSpec(ctx context.Context, cached *snapshotv1alpha1.SnapshotNodeCache, desired snapshotv1alpha1.SnapshotNodeCacheSpec, selected, hasNode bool) (*snapshotv1alpha1.SnapshotNodeCache, bool, error) {
	preview := deferNodeCacheReselection(*desired.DeepCopy(), cached)
	preserveNodeCacheSource(preview.Snapshots, cached.Spec.Snapshots)
	if cached.ResourceVersion != "" && hasNode && (selected || len(cached.Status.Snapshots) > 0) && apiequality.Semantic.DeepEqual(preview, cached.Spec) {
		return cached, false, nil
	}
	current := &snapshotv1alpha1.SnapshotNodeCache{}
	err := r.NonCacheReadClient.Get(ctx, client.ObjectKeyFromObject(cached), current)
	if apierrors.IsNotFound(err) {
		r.observeNodeCacheAbsent(cached.Name)
		if !hasNode || !selected {
			return nil, false, nil
		}
		current = &snapshotv1alpha1.SnapshotNodeCache{ObjectMeta: metav1.ObjectMeta{Name: cached.Name}, Spec: desired}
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
	spec := deferNodeCacheReselection(*desired.DeepCopy(), current)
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

// deferNodeCacheReselection preserves withdrawal while the agent resolves a
// Ready copy or interrupted start. A failed attempt in backoff does not hold
// reselection. Filtering keeps the existing cap and overflow count.
func deferNodeCacheReselection(desired snapshotv1alpha1.SnapshotNodeCacheSpec, current *snapshotv1alpha1.SnapshotNodeCache) snapshotv1alpha1.SnapshotNodeCacheSpec {
	selected := make(map[string]bool, len(current.Spec.Snapshots))
	for _, entry := range current.Spec.Snapshots {
		selected[entry.ContentUID] = true
	}
	removing := make(map[string]bool)
	for _, row := range current.Status.Snapshots {
		if !selected[row.ContentUID] && (row.State == snapshotv1alpha1.NodeCacheCopyReady || row.State == snapshotv1alpha1.NodeCacheCopyPending && row.LastFailureTime == nil) {
			removing[row.ContentUID] = true
		}
	}
	entries := desired.Snapshots[:0]
	for _, entry := range desired.Snapshots {
		if !removing[entry.ContentUID] {
			entries = append(entries, entry)
		}
	}
	if len(entries) == 0 {
		entries = nil
	}
	desired.Snapshots = entries
	return desired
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

// nodeCacheChanged ignores storage totals and routine fresh heartbeats.
// The agent handles capacity and reports retry eligibility through the copy list.
func nodeCacheChanged(now func() time.Time) predicate.Predicate {
	return predicate.Funcs{
		UpdateFunc: func(e event.UpdateEvent) bool {
			before, okBefore := e.ObjectOld.(*snapshotv1alpha1.SnapshotNodeCache)
			after, okAfter := e.ObjectNew.(*snapshotv1alpha1.SnapshotNodeCache)
			if !okBefore || !okAfter {
				return true
			}
			beforeStatus, afterStatus := before.Status, after.Status
			beforeStatus.UpdatedAt, afterStatus.UpdatedAt = nil, nil
			beforeStatus.Used, afterStatus.Used = nil, nil
			beforeStatus.MaxSize, afterStatus.MaxSize = nil, nil
			if before.UID != after.UID || !apiequality.Semantic.DeepEqual(before.Spec, after.Spec) ||
				!apiequality.Semantic.DeepEqual(beforeStatus, afterStatus) ||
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
