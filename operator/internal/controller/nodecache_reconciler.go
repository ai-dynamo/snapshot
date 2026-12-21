// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"cmp"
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
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

const snapshotNodeCacheControllerName = "snapshotnodecache"

// nodeCachePass is the one work item of the controller. Accepted watch events
// map to it, so a burst of changes runs one pass over the cluster.
var nodeCachePass = reconcile.Request{NamespacedName: types.NamespacedName{Name: "all-nodes"}}

// SnapshotNodeCacheReconciler writes into the SnapshotNodeCache of each node
// the copies that the SnapshotCachePolicy objects select for it, and gives
// the nodes their turn to fill a copy. It keeps no state outside the API
// objects.
type SnapshotNodeCacheReconciler struct {
	client.Client
	// NonCacheReadClient reads persisted grants without informer lag.
	NonCacheReadClient client.Reader
	// MaxStoreFills is the number of nodes that fill from the snapshot store
	// at the same time.
	MaxStoreFills int
	// Now returns the time that the age of a node's status is measured from.
	Now func() time.Time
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
	if err := r.List(ctx, &policies); err != nil {
		return ctrl.Result{}, fmt.Errorf("list %T: %w", &policies, err)
	}
	listCaches := func() error {
		if err := r.NonCacheReadClient.List(ctx, &caches); err != nil {
			return fmt.Errorf("list SnapshotNodeCaches: %w", err)
		}
		return nil
	}
	if len(policies.Items) == 0 {
		if err := listCaches(); err != nil {
			return ctrl.Result{}, err
		}
		if len(caches.Items) == 0 {
			return ctrl.Result{}, nil
		}
	}
	for _, list := range []client.ObjectList{&nodes, &snapshots, &contents} {
		if err := r.List(ctx, list); err != nil {
			return ctrl.Result{}, fmt.Errorf("list %T: %w", list, err)
		}
	}
	if len(policies.Items) > 0 {
		if err := listCaches(); err != nil {
			return ctrl.Result{}, err
		}
	}

	storedSources := countStoredSources(caches.Items)
	available := max(0, r.MaxStoreFills-storedSources)
	selected := selectNodeCacheCopies(policies.Items, nodes.Items, snapshots.Items, contents.Items)
	// readyNodes has an entry for every Node, true when the Node is Ready.
	readyNodes := make(map[string]bool, len(nodes.Items))
	for i := range nodes.Items {
		readyNodes[nodes.Items[i].Name] = nodeIsReady(&nodes.Items[i])
	}
	slices.SortFunc(caches.Items, func(a, b snapshotv1alpha1.SnapshotNodeCache) int { return cmp.Compare(a.Name, b.Name) })

	var failures []error
	plans := make([]nodeCachePlan, 0, len(caches.Items))
	for i := range caches.Items {
		cache := &caches.Items[i]
		spec, isSelected := selected[cache.Name]
		delete(selected, cache.Name)
		if !cache.DeletionTimestamp.IsZero() {
			continue
		}
		_, hasNode := readyNodes[cache.Name]
		// The object goes with its Node, or when no policy selects the node
		// and the node has removed its copies.
		if !hasNode || (!isSelected && len(cache.Status.Snapshots) == 0) {
			if err := r.Delete(ctx, cache, client.Preconditions{UID: &cache.UID, ResourceVersion: &cache.ResourceVersion}); client.IgnoreNotFound(err) != nil {
				failures = append(failures, fmt.Errorf("delete SnapshotNodeCache %s: %w", cache.Name, err))
			}
			continue
		}
		spec = deferNodeCacheReselection(spec, cache)
		preserveNodeCacheSource(spec.Snapshots, cache.Spec.Snapshots)
		plans = append(plans, nodeCachePlan{cache: cache, spec: spec})
	}
	granted, err := r.applyNodeCachePlans(ctx, plans, selected, readyNodes, available)
	if err != nil {
		failures = append(failures, err)
	}
	if err := errors.Join(failures...); err != nil {
		return ctrl.Result{}, err
	}
	if storedSources > 0 || granted {
		return ctrl.Result{RequeueAfter: nodeCacheQueueInterval}, nil
	}
	return ctrl.Result{}, nil
}

// countStoredSources counts grants before any planned release or deletion.
func countStoredSources(caches []snapshotv1alpha1.SnapshotNodeCache) int {
	stored := 0
	for i := range caches {
		if sourceIndex(caches[i].Spec.Snapshots) >= 0 {
			stored++
		}
	}
	return stored
}

func (r *SnapshotNodeCacheReconciler) applyNodeCachePlans(ctx context.Context, plans []nodeCachePlan, remaining map[string]snapshotv1alpha1.SnapshotNodeCacheSpec, readyNodes map[string]bool, available int) (bool, error) {
	var failures []error
	granted := false
	for i := range plans {
		cache := plans[i].cache
		newGrant := queueNodeCacheFill(&plans[i], readyNodes[cache.Name], r.Now(), available)
		if apiequality.Semantic.DeepEqual(plans[i].spec, cache.Spec) {
			continue
		}
		updated := cache.DeepCopy()
		updated.Spec = plans[i].spec
		// The live resource version refuses a write over a newer spec or status.
		err := r.Update(ctx, updated)
		// Only a confirmed rejection of this new grant leaves the slot free.
		// A lost reply may hide a persisted source. Releases never add capacity.
		if newGrant && !apierrors.IsForbidden(err) && !apierrors.IsInvalid(err) {
			available--
			granted = true
		}
		if err != nil {
			failures = append(failures, fmt.Errorf("update SnapshotNodeCache %s: %w", cache.Name, err))
		}
	}
	for _, name := range slices.Sorted(maps.Keys(remaining)) {
		selection := remaining[name]
		cache := &snapshotv1alpha1.SnapshotNodeCache{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec:       selection,
		}
		if err := r.Create(ctx, cache); err != nil {
			failures = append(failures, fmt.Errorf("create SnapshotNodeCache %s: %w", name, err))
		}
	}
	return granted, errors.Join(failures...)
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

// SetupWithManager maps selection-relevant changes and cache changes other
// than routine fresh heartbeats to the one pass. Initial events remain enabled.
func (r *SnapshotNodeCacheReconciler) SetupWithManager(mgr ctrl.Manager) error {
	onePass := handler.EnqueueRequestsFromMapFunc(func(context.Context, client.Object) []reconcile.Request {
		return []reconcile.Request{nodeCachePass}
	})
	return ctrl.NewControllerManagedBy(mgr).
		Named(snapshotNodeCacheControllerName).
		Watches(&snapshotv1alpha1.SnapshotNodeCache{}, onePass, builder.WithPredicates(nodeCacheChanged(r.Now))).
		Watches(&snapshotv1alpha1.SnapshotCachePolicy{}, onePass, builder.WithPredicates(cachePolicySelectionChanged())).
		Watches(&snapshotv1alpha1.PodSnapshot{}, onePass, builder.WithPredicates(snapshotSelectionChanged())).
		Watches(&snapshotv1alpha1.PodSnapshotContent{}, onePass, builder.WithPredicates(contentSelectionChanged())).
		Watches(&corev1.Node{}, onePass, builder.WithPredicates(nodeSelectionChanged())).
		Complete(r)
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
			if !apiequality.Semantic.DeepEqual(before.Spec, after.Spec) ||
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
			return !apiequality.Semantic.DeepEqual(before.Labels, after.Labels) || nodeIsReady(before) != nodeIsReady(after)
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
