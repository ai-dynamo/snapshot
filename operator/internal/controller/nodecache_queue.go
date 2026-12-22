// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

const (
	// A node needs a recent heartbeat to get or keep a fill slot.
	nodeCacheStatusMaxAge = 5 * time.Minute
	// A missing heartbeat sends no event. Check active slots once a minute.
	nodeCacheQueueInterval = time.Minute
)

// A node can keep its grant during a fill or retry even if it loses readiness.
func shouldKeepGrant(cache *snapshotv1alpha1.SnapshotNodeCache, source int, now time.Time) bool {
	if !statusIsFresh(&cache.Status, now) {
		return false
	}
	uid := cache.Spec.Snapshots[source].ContentUID
	for _, row := range cache.Status.Snapshots {
		if row.ContentUID == uid {
			return row.State == snapshotv1alpha1.NodeCacheCopyPending || row.State == snapshotv1alpha1.NodeCacheCopyFilling
		}
	}
	return len(cache.Status.Snapshots) < snapshotv1alpha1.NodeCacheMaxSnapshots
}

func statusIsFresh(status *snapshotv1alpha1.SnapshotNodeCacheStatus, now time.Time) bool {
	return status.UpdatedAt != nil && now.Sub(status.UpdatedAt.Time) <= nodeCacheStatusMaxAge
}

// Keep the resource version while Kubernetes may still accept the grant.
type nodeCacheGrant struct {
	cacheUID        types.UID
	contentUID      string
	resourceVersion string
}

func (r *SnapshotNodeCacheReconciler) enqueueNodeCache(request reconcile.Request) {
	if r.workQueue != nil {
		r.workQueue.Add(request)
	}
}

func (r *SnapshotNodeCacheReconciler) retryNodeCache(kind, name string) {
	if r.workQueue != nil {
		r.workQueue.AddRateLimited(nodeCacheRequest(kind, name))
	}
}

func (r *SnapshotNodeCacheReconciler) scheduleGrantCheck() {
	if len(r.activeGrants) == 0 {
		r.nextHolderCheck = time.Time{}
		return
	}
	if r.nextHolderCheck.IsZero() {
		r.nextHolderCheck = r.Now().Add(nodeCacheQueueInterval)
		r.enqueueNodeCache(nodeCacheDispatch)
	}
}

func (r *SnapshotNodeCacheReconciler) updateWaitingNodes(name string, eligible bool) {
	if r.rebuildingQueue {
		if eligible {
			r.waitingNodes = append(r.waitingNodes, name)
		}
		return
	}
	i, found := slices.BinarySearch(r.waitingNodes, name)
	if eligible && !found {
		r.waitingNodes = slices.Insert(r.waitingNodes, i, name)
		r.enqueueNodeCache(nodeCacheDispatch)
	} else if !eligible && found {
		r.waitingNodes = slices.Delete(r.waitingNodes, i, i+1)
	}
}

func (r *SnapshotNodeCacheReconciler) rebuildFillQueue(caches map[string]*snapshotv1alpha1.SnapshotNodeCache) {
	grants := make(map[string]nodeCacheGrant)
	for _, cache := range caches {
		if source := sourceIndex(cache.Spec.Snapshots); source >= 0 {
			grants[cache.Name] = nodeCacheGrant{cacheUID: cache.UID, contentUID: cache.Spec.Snapshots[source].ContentUID}
		} else if previous, held := r.activeGrants[cache.Name]; held && previous.resourceVersion != "" && previous.cacheUID == cache.UID && previous.resourceVersion == cache.ResourceVersion {
			grants[cache.Name] = previous
		}
	}
	r.activeGrants = grants
	r.waitingNodes = nil
	r.lastServed = ""
	r.rebuildNeeded = false
	r.scheduleGrantCheck()
}

// Only a live read or write can release a slot. Return true when it does.
func (r *SnapshotNodeCacheReconciler) updateGrantState(cache *snapshotv1alpha1.SnapshotNodeCache) bool {
	previous, held := r.activeGrants[cache.Name]
	if source := sourceIndex(cache.Spec.Snapshots); source >= 0 {
		uid := cache.Spec.Snapshots[source].ContentUID
		if !held || previous.cacheUID != cache.UID || previous.contentUID != uid {
			// An unexpected grant means we must recount slots before granting more.
			r.rebuildNeeded = true
			r.enqueueNodeCache(nodeCachePass)
		} else if previous.resourceVersion != "" {
			// Only a confirmed local grant advances the turn, including a lost reply.
			r.lastServed = cache.Name
		}
		r.activeGrants[cache.Name] = nodeCacheGrant{cacheUID: cache.UID, contentUID: uid}
		r.updateWaitingNodes(cache.Name, false)
		r.scheduleGrantCheck()
		return false
	}
	if held && previous.resourceVersion != "" && previous.cacheUID == cache.UID && previous.resourceVersion == cache.ResourceVersion {
		return false
	}
	if held {
		r.clearNodeSchedulingState(cache.Name)
	}
	return held
}

func (r *SnapshotNodeCacheReconciler) clearNodeSchedulingState(name string) {
	r.updateWaitingNodes(name, false)
	if _, held := r.activeGrants[name]; held {
		delete(r.activeGrants, name)
		// Recheck this node even if the watch misses the release.
		r.enqueueNodeCache(nodeCacheRequest(nodeCacheSchedulingWork, name))
		r.scheduleGrantCheck()
	}
}

// Return -1 if no copy can start. A running fill blocks the whole node.
func nextFillIndex(cache *snapshotv1alpha1.SnapshotNodeCache, ready bool, now time.Time) int {
	if !ready || !cache.DeletionTimestamp.IsZero() || !statusIsFresh(&cache.Status, now) || sourceIndex(cache.Spec.Snapshots) >= 0 {
		return -1
	}
	states := make(map[string]snapshotv1alpha1.NodeCacheCopyState, len(cache.Status.Snapshots))
	for _, row := range cache.Status.Snapshots {
		if row.State == snapshotv1alpha1.NodeCacheCopyFilling {
			return -1
		}
		states[row.ContentUID] = row.State
	}
	room := len(cache.Status.Snapshots) < snapshotv1alpha1.NodeCacheMaxSnapshots
	for i, entry := range cache.Spec.Snapshots {
		state, present := states[entry.ContentUID]
		if (present && state == snapshotv1alpha1.NodeCacheCopyPending) || (!present && room) {
			return i
		}
	}
	return -1
}

// The index is valid only for this cache version and this pass.
type nodeCacheObservation struct {
	node      *corev1.Node
	cache     *snapshotv1alpha1.SnapshotNodeCache
	candidate int
}

func (r *SnapshotNodeCacheReconciler) refreshNodeScheduling(ctx context.Context, name string) (nodeCacheObservation, error) {
	node, err := r.getNode(ctx, name)
	if err != nil {
		return nodeCacheObservation{}, err
	}
	cache := &snapshotv1alpha1.SnapshotNodeCache{}
	// An informer can miss a new grant. Read it before assigning another slot.
	if err := r.NonCacheReadClient.Get(ctx, client.ObjectKey{Name: name}, cache); err != nil {
		if apierrors.IsNotFound(err) {
			r.clearNodeSchedulingState(name)
			r.enqueueNodeCache(nodeCacheRequest(nodeCacheNodeWork, name))
			return nodeCacheObservation{}, nil
		}
		return nodeCacheObservation{}, err
	}
	return r.reconcileFillGrant(ctx, node, cache)
}

func (r *SnapshotNodeCacheReconciler) reconcileFillGrant(ctx context.Context, node *corev1.Node, cache *snapshotv1alpha1.SnapshotNodeCache) (nodeCacheObservation, error) {
	if previous, held := r.activeGrants[cache.Name]; held && previous.cacheUID != cache.UID {
		r.enqueueNodeCache(nodeCacheRequest(nodeCacheNodeWork, cache.Name))
	}
	if r.updateGrantState(cache) {
		return nodeCacheObservation{}, nil
	}
	if !cache.DeletionTimestamp.IsZero() {
		return nodeCacheObservation{}, nil
	}
	ready := node != nil && nodeIsReady(node)
	if node == nil {
		r.enqueueNodeCache(nodeCacheRequest(nodeCacheNodeWork, cache.Name))
	}
	if reservation, exists := r.activeGrants[cache.Name]; exists && reservation.resourceVersion != "" {
		return nodeCacheObservation{}, r.retryFillGrant(ctx, node, cache, reservation)
	}
	if source := sourceIndex(cache.Spec.Snapshots); source >= 0 {
		if shouldKeepGrant(cache, source, r.Now()) {
			return nodeCacheObservation{}, nil
		}
		cache = cache.DeepCopy()
		cache.Spec.Snapshots[source].Source = nil
		if err := ctx.Err(); err != nil {
			return nodeCacheObservation{}, err
		}
		if err := r.Update(ctx, cache); err != nil {
			return nodeCacheObservation{}, fmt.Errorf("release SnapshotNodeCache %s: %w", cache.Name, err)
		}
		r.updateGrantState(cache)
		return nodeCacheObservation{}, nil
	}
	index := nextFillIndex(cache, ready, r.Now())
	r.updateWaitingNodes(cache.Name, index >= 0)
	if index >= 0 {
		return nodeCacheObservation{node: node, cache: cache, candidate: index}, nil
	}
	return nodeCacheObservation{}, nil
}

func (r *SnapshotNodeCacheReconciler) validateFillCandidate(ctx context.Context, node *corev1.Node, entry *snapshotv1alpha1.NodeCacheSnapshot) (bool, error) {
	var snapshot snapshotv1alpha1.PodSnapshot
	if err := r.Get(ctx, client.ObjectKey{Namespace: entry.Namespace, Name: entry.Name}, &snapshot); err != nil {
		return false, client.IgnoreNotFound(err)
	}
	if snapshot.Status.BoundPodSnapshotContentName == nil || *snapshot.Status.BoundPodSnapshotContentName != entry.ContentName {
		return false, nil
	}
	var content snapshotv1alpha1.PodSnapshotContent
	if err := r.Get(ctx, client.ObjectKey{Name: entry.ContentName}, &content); err != nil {
		return false, client.IgnoreNotFound(err)
	}
	if string(content.UID) != entry.ContentUID || !content.DeletionTimestamp.IsZero() || !snapshotv1alpha1.IsPodSnapshotContentSucceeded(&content) {
		return false, nil
	}
	matches := func(policy *snapshotv1alpha1.SnapshotCachePolicy) bool {
		return labels.SelectorFromSet(policy.Spec.NodeSelector).Matches(labels.Set(node.Labels)) && policySelectsSnapshot(policy, &snapshot)
	}
	for _, name := range entry.Policies {
		var policy snapshotv1alpha1.SnapshotCachePolicy
		if err := r.Get(ctx, client.ObjectKey{Name: name}, &policy); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return false, err
		}
		if matches(&policy) {
			return true, nil
		}
	}
	// An unlisted policy may be the only one matching this snapshot name.
	if entry.UnlistedPolicyCount > 0 {
		var policies snapshotv1alpha1.SnapshotCachePolicyList
		if err := r.List(ctx, &policies); err != nil {
			return false, err
		}
		for i := range policies.Items {
			if matches(&policies.Items[i]) {
				return true, nil
			}
		}
	}
	// Another snapshot name may still select this content.
	return false, nil
}

// Check the binding and policy again before granting the fill.
func (r *SnapshotNodeCacheReconciler) prepareFillGrant(ctx context.Context, node *corev1.Node, cache *snapshotv1alpha1.SnapshotNodeCache, index int) (*snapshotv1alpha1.SnapshotNodeCache, error) {
	valid, err := r.validateFillCandidate(ctx, node, &cache.Spec.Snapshots[index])
	if err != nil {
		return nil, err
	}
	if !valid {
		r.enqueueNodeCache(nodeCacheRequest(nodeCacheNodeWork, cache.Name))
		return nil, nil
	}
	updated := cache.DeepCopy()
	updated.Spec.Snapshots[index].Source = &snapshotv1alpha1.NodeCacheSource{From: snapshotv1alpha1.NodeCacheSourceFromStore}
	// The heartbeat may have expired during validation.
	if !statusIsFresh(&cache.Status, r.Now()) {
		return nil, nil
	}
	return updated, nil
}

func (r *SnapshotNodeCacheReconciler) retryFillGrant(ctx context.Context, node *corev1.Node, cache *snapshotv1alpha1.SnapshotNodeCache, reservation nodeCacheGrant) error {
	if cache.UID != reservation.cacheUID || cache.ResourceVersion != reservation.resourceVersion {
		return nil
	}
	index := nextFillIndex(cache, node != nil && nodeIsReady(node), r.Now())
	if index < 0 || cache.Spec.Snapshots[index].ContentUID != reservation.contentUID {
		return nil
	}
	updated, err := r.prepareFillGrant(ctx, node, cache, index)
	if err != nil || updated == nil {
		return err
	}
	// A failed retry cannot rule out success of the original write.
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := r.Update(ctx, updated); err != nil {
		return errors.Join(fmt.Errorf("retry SnapshotNodeCache grant %s: %w", cache.Name, err), r.confirmFillGrant(ctx, cache.Name))
	}
	r.updateGrantState(updated)
	return nil
}

// Start after the last confirmed grant and wrap around the sorted waiting list.
func (r *SnapshotNodeCacheReconciler) popWaitingNode() string {
	i, found := slices.BinarySearch(r.waitingNodes, r.lastServed)
	if found {
		i++
	}
	if i == len(r.waitingNodes) {
		i = 0
	}
	name := r.waitingNodes[i]
	r.waitingNodes = slices.Delete(r.waitingNodes, i, i+1)
	return name
}

func (r *SnapshotNodeCacheReconciler) dispatchFills(ctx context.Context, budget int, observed nodeCacheObservation, request reconcile.Request) error {
	// The controller already retries the current request.
	retry := func(name string) {
		if nodeCacheRequest(nodeCacheSchedulingWork, name) != request {
			r.retryNodeCache(nodeCacheSchedulingWork, name)
		}
	}
	var failures []error
	for budget > 0 && !r.rebuildNeeded && len(r.waitingNodes) > 0 && len(r.activeGrants) < r.MaxStoreFills {
		name := r.popWaitingNode()
		if _, held := r.activeGrants[name]; held {
			continue
		}
		node, cache, index := observed.node, observed.cache, observed.candidate
		if cache == nil || cache.Name != name {
			// A cached source may still need counting. A fresh heartbeat wakes a skipped waiter.
			var cached snapshotv1alpha1.SnapshotNodeCache
			err := r.Get(ctx, client.ObjectKey{Name: name}, &cached)
			if err == nil && sourceIndex(cached.Spec.Snapshots) < 0 && !statusIsFresh(&cached.Status, r.Now()) {
				continue
			}
			if err := ctx.Err(); err != nil {
				return errors.Join(append(failures, err)...)
			}
			node, err = r.getNode(ctx, name)
			if err != nil {
				retry(name)
				failures = append(failures, err)
				continue
			}
			if node == nil || !nodeIsReady(node) {
				continue
			}
			cache = &snapshotv1alpha1.SnapshotNodeCache{}
			if err := r.NonCacheReadClient.Get(ctx, client.ObjectKey{Name: name}, cache); err != nil {
				if apierrors.IsNotFound(err) {
					r.enqueueNodeCache(nodeCacheRequest(nodeCacheNodeWork, name))
					continue
				}
				retry(name)
				failures = append(failures, err)
				continue
			}
			if r.updateGrantState(cache) {
				continue
			}
			if _, held := r.activeGrants[name]; held {
				continue
			}
			index = nextFillIndex(cache, true, r.Now())
			if index < 0 {
				continue
			}
		}
		updated, err := r.prepareFillGrant(ctx, node, cache, index)
		if cancelled := ctx.Err(); cancelled != nil {
			return errors.Join(append(failures, err, cancelled)...)
		}
		if err != nil {
			retry(name)
			failures = append(failures, err)
			continue
		}
		if updated == nil {
			continue
		}
		r.activeGrants[name] = nodeCacheGrant{cacheUID: cache.UID, contentUID: cache.Spec.Snapshots[index].ContentUID, resourceVersion: cache.ResourceVersion}
		r.scheduleGrantCheck()
		err = r.Update(ctx, updated)
		if apierrors.IsForbidden(err) || apierrors.IsInvalid(err) {
			delete(r.activeGrants, name)
			r.scheduleGrantCheck()
		} else {
			budget--
			if err == nil {
				r.updateGrantState(updated)
			} else {
				// Keep the slot while Kubernetes may still accept the write.
				err = errors.Join(err, r.confirmFillGrant(ctx, name))
			}
		}
		if err != nil {
			retry(name)
			failures = append(failures, fmt.Errorf("update SnapshotNodeCache %s: %w", name, err))
		}
	}
	return errors.Join(failures...)
}

func (r *SnapshotNodeCacheReconciler) confirmFillGrant(ctx context.Context, name string) error {
	var latest snapshotv1alpha1.SnapshotNodeCache
	if err := r.NonCacheReadClient.Get(ctx, client.ObjectKey{Name: name}, &latest); err != nil {
		if apierrors.IsNotFound(err) {
			r.clearNodeSchedulingState(name)
			return nil
		}
		return fmt.Errorf("confirm SnapshotNodeCache grant %s: %w", name, err)
	}
	r.updateGrantState(&latest)
	return nil
}
