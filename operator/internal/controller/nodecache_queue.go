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

// shouldKeepGrant reports whether a node keeps its fill slot. It keeps the slot while the
// heartbeat is fresh and the copy is pending, filling, or not yet reported and has room.
// Node readiness does not matter.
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

// statusIsFresh reports whether the last heartbeat is at most nodeCacheStatusMaxAge old.
func statusIsFresh(status *snapshotv1alpha1.SnapshotNodeCacheStatus, now time.Time) bool {
	return status.UpdatedAt != nil && now.Sub(status.UpdatedAt.Time) <= nodeCacheStatusMaxAge
}

// nodeCacheGrant is one fill slot held by a node.
type nodeCacheGrant struct {
	cacheUID   types.UID
	contentUID string
	// resourceVersion is set until a live read confirms the grant write. Kubernetes may
	// still accept that write while the cache stays at this version.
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

// scheduleGrantCheck starts the timed check of slot holders when the first grant appears,
// and stops it when no grant remains.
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

// checkSlotHolders reads every slot holder once the check interval has passed. This releases
// the slot of a node that stopped sending heartbeats.
func (r *SnapshotNodeCacheReconciler) checkSlotHolders(ctx context.Context) error {
	now := r.Now()
	if r.nextHolderCheck.IsZero() || now.Before(r.nextHolderCheck) {
		return nil
	}
	r.nextHolderCheck = now.Add(nodeCacheQueueInterval)
	var failures []error
	for _, name := range slices.Sorted(maps.Keys(r.activeGrants)) {
		if err := ctx.Err(); err != nil {
			return errors.Join(append(failures, err)...)
		}
		if err := r.refreshNodeScheduling(ctx, name); err != nil {
			r.retryNodeCache(nodeCacheSchedulingWork, name)
			failures = append(failures, err)
		}
	}
	return errors.Join(failures...)
}

// updateWaitingNodes adds the node to the sorted waiting list or removes it. A new waiter
// queues a grant pass.
func (r *SnapshotNodeCacheReconciler) updateWaitingNodes(name string, eligible bool) {
	i, found := slices.BinarySearch(r.waitingNodes, name)
	if eligible && !found {
		r.waitingNodes = slices.Insert(r.waitingNodes, i, name)
		r.enqueueNodeCache(nodeCacheDispatch)
	} else if !eligible && found {
		r.waitingNodes = slices.Delete(r.waitingNodes, i, i+1)
	}
}

// countGrants returns the slots in use: every cache with a source, and every grant write
// that Kubernetes may still accept.
func (r *SnapshotNodeCacheReconciler) countGrants(caches map[string]*snapshotv1alpha1.SnapshotNodeCache) map[string]nodeCacheGrant {
	grants := make(map[string]nodeCacheGrant)
	for _, cache := range caches {
		if source := sourceIndex(cache.Spec.Snapshots); source >= 0 {
			grants[cache.Name] = nodeCacheGrant{cacheUID: cache.UID, contentUID: cache.Spec.Snapshots[source].ContentUID}
		} else if previous, held := r.activeGrants[cache.Name]; held && previous.canStillApply(cache) {
			grants[cache.Name] = previous
		}
	}
	return grants
}

// resetFillQueue replaces the grants and the waiting list together, after all reads succeed.
func (r *SnapshotNodeCacheReconciler) resetFillQueue(grants map[string]nodeCacheGrant, waiting []string) {
	r.activeGrants = grants
	r.waitingNodes = waiting
	r.lastServed = ""
	r.rebuildNeeded = false
	r.scheduleGrantCheck()
}

// recountSlots rebuilds the grants and the waiting list from a live list of caches. It
// writes nothing and does not change the selection of any node.
func (r *SnapshotNodeCacheReconciler) recountSlots(ctx context.Context) error {
	caches, err := r.loadLiveNodeCaches(ctx)
	if err != nil {
		return err
	}
	var nodes corev1.NodeList
	if err := r.List(ctx, &nodes); err != nil {
		return err
	}
	grants := r.countGrants(caches)
	var waiting []string
	for i := range nodes.Items {
		if err := ctx.Err(); err != nil {
			return err
		}
		node := &nodes.Items[i]
		cache := caches[node.Name]
		if _, held := grants[node.Name]; held || cache == nil {
			continue
		}
		if nextFillIndex(cache, nodeIsReady(node), r.Now()) >= 0 {
			waiting = append(waiting, node.Name)
		}
	}
	slices.Sort(waiting)
	if err := ctx.Err(); err != nil {
		return err
	}
	r.resetFillQueue(grants, waiting)
	return nil
}

// observeGrant updates the slot state from a live cache: it records the grant, or releases
// the slot if the grant is gone. Never pass an informer copy, which can be stale.
func (r *SnapshotNodeCacheReconciler) observeGrant(cache *snapshotv1alpha1.SnapshotNodeCache) (released bool) {
	if source := sourceIndex(cache.Spec.Snapshots); source >= 0 {
		r.recordGrant(cache, source)
		return false
	}
	return r.releaseSlot(cache)
}

// recordGrant stores the grant that a live cache shows and removes the node from the
// waiting list.
func (r *SnapshotNodeCacheReconciler) recordGrant(cache *snapshotv1alpha1.SnapshotNodeCache, source int) {
	previous, held := r.activeGrants[cache.Name]
	uid := cache.Spec.Snapshots[source].ContentUID
	if !held || previous.cacheUID != cache.UID || previous.contentUID != uid {
		// An unexpected grant means we must recount slots before granting more.
		r.rebuildNeeded = true
		r.enqueueNodeCache(nodeCacheDispatch)
	} else if previous.resourceVersion != "" {
		// Advance the round-robin position only for a grant this controller wrote, also when
		// the reply was lost and a later read found the grant.
		r.lastServed = cache.Name
	}
	r.activeGrants[cache.Name] = nodeCacheGrant{cacheUID: cache.UID, contentUID: uid}
	r.updateWaitingNodes(cache.Name, false)
	r.scheduleGrantCheck()
}

// releaseSlot frees the slot of a node whose live cache has no grant. It keeps the slot
// while Kubernetes may still accept the grant write.
func (r *SnapshotNodeCacheReconciler) releaseSlot(cache *snapshotv1alpha1.SnapshotNodeCache) bool {
	previous, held := r.activeGrants[cache.Name]
	if !held || previous.canStillApply(cache) {
		return false
	}
	r.clearNodeSchedulingState(cache.Name)
	return true
}

// Kubernetes can still accept the original write against the same object version.
func (g nodeCacheGrant) canStillApply(cache *snapshotv1alpha1.SnapshotNodeCache) bool {
	return g.resourceVersion != "" && g.cacheUID == cache.UID && g.resourceVersion == cache.ResourceVersion
}

// clearNodeSchedulingState removes the node from the waiting list and frees its slot.
func (r *SnapshotNodeCacheReconciler) clearNodeSchedulingState(name string) {
	r.updateWaitingNodes(name, false)
	if _, held := r.activeGrants[name]; held {
		delete(r.activeGrants, name)
		// Recheck this node even if the watch misses the release.
		r.enqueueNodeCache(nodeCacheRequest(nodeCacheSchedulingWork, name))
		r.scheduleGrantCheck()
	}
}

// nextFillIndex returns the index of the next snapshot the node can fill, or -1 if no copy
// can start. A running fill blocks the whole node.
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

// refreshNodeScheduling reads the live cache of one node and updates its fill grant. It
// does not run selection.
func (r *SnapshotNodeCacheReconciler) refreshNodeScheduling(ctx context.Context, name string) error {
	node, err := r.getNode(ctx, name)
	if err != nil {
		return err
	}
	cache := &snapshotv1alpha1.SnapshotNodeCache{}
	// An informer can miss a new grant. Read it before assigning another slot.
	if err := r.NonCacheReadClient.Get(ctx, client.ObjectKey{Name: name}, cache); err != nil {
		if apierrors.IsNotFound(err) {
			r.clearNodeSchedulingState(name)
			r.enqueueNodeCache(nodeCacheRequest(nodeCacheNodeWork, name))
			return nil
		}
		return err
	}
	return r.reconcileFillGrant(ctx, node, cache)
}

// reconcileFillGrant brings the slot state of one node in line with its live cache. It
// records or releases the slot, retries a grant write that is not confirmed, withdraws a
// grant the node can no longer use, and updates the waiting list.
func (r *SnapshotNodeCacheReconciler) reconcileFillGrant(ctx context.Context, node *corev1.Node, cache *snapshotv1alpha1.SnapshotNodeCache) error {
	if previous, held := r.activeGrants[cache.Name]; held && previous.cacheUID != cache.UID {
		r.enqueueNodeCache(nodeCacheRequest(nodeCacheNodeWork, cache.Name))
	}
	source := sourceIndex(cache.Spec.Snapshots)
	if source >= 0 {
		r.recordGrant(cache, source)
	} else if r.releaseSlot(cache) {
		return nil
	}
	if !cache.DeletionTimestamp.IsZero() {
		return nil
	}
	ready := node != nil && nodeIsReady(node)
	if node == nil {
		r.enqueueNodeCache(nodeCacheRequest(nodeCacheNodeWork, cache.Name))
	}
	if reservation, exists := r.activeGrants[cache.Name]; exists && reservation.resourceVersion != "" {
		return r.retryFillGrant(ctx, node, cache, reservation)
	}
	if source >= 0 {
		if shouldKeepGrant(cache, source, r.Now()) {
			return nil
		}
		cache = cache.DeepCopy()
		cache.Spec.Snapshots[source].Source = nil
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := r.Update(ctx, cache); err != nil {
			return fmt.Errorf("release SnapshotNodeCache %s: %w", cache.Name, err)
		}
		r.observeGrant(cache)
		return nil
	}
	r.updateWaitingNodes(cache.Name, nextFillIndex(cache, ready, r.Now()) >= 0)
	return nil
}

// validateFillCandidate reports whether the snapshot is still bound to the same usable
// content and a policy still selects it for this node. It reads the informer cache.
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

// prepareFillGrant checks the binding and policy again and returns a copy of the cache with
// the grant set. It returns nil if the fill is no longer valid or the heartbeat expired.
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

// retryFillGrant writes the grant again if the cache is still at the version of the
// unconfirmed write and the same content is next.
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
	r.observeGrant(updated)
	return nil
}

// popWaitingNode removes and returns the next waiting node. It starts after the last
// confirmed grant and wraps around the sorted waiting list, which must not be empty.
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

// freeSlots returns how many more fills can start.
func (r *SnapshotNodeCacheReconciler) freeSlots() int {
	return max(0, r.MaxStoreFills-len(r.activeGrants))
}

// grantFreeSlots gives free slots to waiting nodes in turn. It writes at most remaining
// grants, and stops if the slots need a recount.
func (r *SnapshotNodeCacheReconciler) grantFreeSlots(ctx context.Context, remaining int, request reconcile.Request) error {
	var failures []error
	for remaining > 0 && !r.rebuildNeeded && r.freeSlots() > 0 && len(r.waitingNodes) > 0 {
		if ctx.Err() != nil {
			break
		}
		name := r.popWaitingNode()
		if _, held := r.activeGrants[name]; held {
			continue
		}
		node, cache, index, err := r.readCandidate(ctx, name)
		if err == nil && cache != nil {
			var spent bool
			spent, err = r.grantSlot(ctx, node, cache, index)
			if spent {
				remaining--
			}
		}
		if err != nil {
			failures = append(failures, err)
			// Controller-runtime already retries the current request.
			if ctx.Err() == nil && nodeCacheRequest(nodeCacheSchedulingWork, name) != request {
				r.retryNodeCache(nodeCacheSchedulingWork, name)
			}
		}
	}
	return errors.Join(append(failures, ctx.Err())...)
}

// readCandidate reads the live cache of a waiting node and returns the index of its next
// fill. A nil cache means skip this node. The index is valid only for this cache version.
func (r *SnapshotNodeCacheReconciler) readCandidate(ctx context.Context, name string) (*corev1.Node, *snapshotv1alpha1.SnapshotNodeCache, int, error) {
	key := client.ObjectKey{Name: name}
	var cached snapshotv1alpha1.SnapshotNodeCache
	err := r.Get(ctx, key, &cached)
	// Skip a node with a stale heartbeat without a live read. A new heartbeat queues it
	// again. A node that shows a grant always gets the live read.
	if err == nil && sourceIndex(cached.Spec.Snapshots) < 0 && !statusIsFresh(&cached.Status, r.Now()) {
		return nil, nil, -1, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, -1, err
	}
	node, err := r.getNode(ctx, name)
	if err != nil {
		return nil, nil, -1, err
	}
	cache := &snapshotv1alpha1.SnapshotNodeCache{}
	if err := r.NonCacheReadClient.Get(ctx, key, cache); err != nil {
		if apierrors.IsNotFound(err) {
			r.enqueueNodeCache(nodeCacheRequest(nodeCacheNodeWork, name))
			return nil, nil, -1, nil
		}
		return nil, nil, -1, err
	}
	if source := sourceIndex(cache.Spec.Snapshots); source >= 0 {
		r.recordGrant(cache, source)
		return nil, nil, -1, nil
	}
	index := nextFillIndex(cache, node != nil && nodeIsReady(node), r.Now())
	if index < 0 {
		return nil, nil, -1, nil
	}
	return node, cache, index, nil
}

// grantSlot reserves a slot in memory, then writes the grant. spent reports whether the
// write counts against the budget. It counts even if the reply is lost, but not if
// Kubernetes rejects the write as forbidden or invalid.
func (r *SnapshotNodeCacheReconciler) grantSlot(ctx context.Context, node *corev1.Node, cache *snapshotv1alpha1.SnapshotNodeCache, index int) (spent bool, err error) {
	updated, err := r.prepareFillGrant(ctx, node, cache, index)
	if ctx.Err() != nil || err != nil || updated == nil {
		return false, err
	}
	name := cache.Name
	r.activeGrants[name] = nodeCacheGrant{
		cacheUID:        cache.UID,
		contentUID:      cache.Spec.Snapshots[index].ContentUID,
		resourceVersion: cache.ResourceVersion,
	}
	r.scheduleGrantCheck()
	err = r.Update(ctx, updated)
	if err == nil {
		r.observeGrant(updated)
		return true, nil
	}
	rejected := apierrors.IsForbidden(err) || apierrors.IsInvalid(err)
	if rejected {
		delete(r.activeGrants, name)
		r.scheduleGrantCheck()
	} else {
		// Kubernetes may still accept the write after a timeout.
		err = errors.Join(err, r.confirmFillGrant(ctx, name))
	}
	return !rejected, fmt.Errorf("update SnapshotNodeCache %s: %w", name, err)
}

// confirmFillGrant reads the live cache after a failed grant write, to learn whether
// Kubernetes applied the write.
func (r *SnapshotNodeCacheReconciler) confirmFillGrant(ctx context.Context, name string) error {
	var latest snapshotv1alpha1.SnapshotNodeCache
	if err := r.NonCacheReadClient.Get(ctx, client.ObjectKey{Name: name}, &latest); err != nil {
		if apierrors.IsNotFound(err) {
			r.clearNodeSchedulingState(name)
			return nil
		}
		return fmt.Errorf("confirm SnapshotNodeCache grant %s: %w", name, err)
	}
	r.observeGrant(&latest)
	return nil
}
