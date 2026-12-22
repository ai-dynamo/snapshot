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
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

const (
	nodeCacheSourceField = "spec.source.from"
	// A node needs a recent heartbeat to get or keep a fill slot.
	nodeCacheStatusMaxAge = 5 * time.Minute
	// A missing heartbeat sends no event. Check active slots once a minute.
	nodeCacheQueueInterval = time.Minute
)

// A fresh heartbeat keeps a usable grant even if the node becomes unready.
func shouldKeepGrant(cache *snapshotv1alpha1.SnapshotNodeCache, now time.Time) bool {
	if !statusIsFresh(&cache.Status, now) {
		return false
	}
	uid := cache.Spec.Source.ContentUID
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

// setWaiting keeps names sorted and reports whether this node joined the queue.
func (r *SnapshotNodeCacheReconciler) setWaiting(name string, eligible bool) bool {
	i, found := slices.BinarySearch(r.waitingNodes, name)
	if eligible && !found {
		r.waitingNodes = slices.Insert(r.waitingNodes, i, name)
		return true
	}
	if !eligible && found {
		r.waitingNodes = slices.Delete(r.waitingNodes, i, i+1)
	}
	return false
}

func (r *SnapshotNodeCacheReconciler) updateEligibility(name string, node *corev1.Node, cache *snapshotv1alpha1.SnapshotNodeCache) {
	eligible := cache != nil && node != nil && nextFillIndex(cache, nodeIsReady(node), r.Now()) >= 0
	if r.setWaiting(name, eligible) {
		r.enqueueNodeCache(nodeCacheDispatch)
	}
}

// A cache created after initial sync can already be orphaned.
func (r *SnapshotNodeCacheReconciler) refreshNodeScheduling(ctx context.Context, name string) error {
	node, err := r.getNode(ctx, name)
	if err != nil {
		return err
	}
	cache := &snapshotv1alpha1.SnapshotNodeCache{}
	if err := r.Get(ctx, client.ObjectKey{Name: name}, cache); err != nil {
		if !apierrors.IsNotFound(err) {
			return err
		}
		cache = nil
	}
	if node == nil && cache != nil && cache.DeletionTimestamp.IsZero() {
		r.enqueueNodeCache(nodeCacheRequest(nodeCacheNodeWork, name))
	}
	r.updateEligibility(name, node, cache)
	return nil
}

// nextFillIndex returns the index of the next snapshot the node can fill, or -1 if no copy
// can start. A running fill blocks the whole node.
func nextFillIndex(cache *snapshotv1alpha1.SnapshotNodeCache, ready bool, now time.Time) int {
	if !ready || !cache.DeletionTimestamp.IsZero() || !statusIsFresh(&cache.Status, now) || cache.Spec.Source != nil {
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

// Rotate past the last confirmed grant, wrapping at the end.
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

// dispatchFills counts committed grants across all stores before admitting new work.
func (r *SnapshotNodeCacheReconciler) dispatchFills(ctx context.Context) error {
	var holders snapshotv1alpha1.SnapshotNodeCacheList
	filter := client.MatchingFields{nodeCacheSourceField: string(snapshotv1alpha1.NodeCacheSourceFromStore)}
	if err := r.NonCacheReadClient.List(ctx, &holders, filter); err != nil {
		return fmt.Errorf("list node cache fill grants: %w", err)
	}
	held := len(holders.Items)
	defer func() {
		if held > 0 {
			r.scheduleGrantCheck()
		}
	}()
	var failures []error
	for i := range holders.Items {
		if err := ctx.Err(); err != nil {
			return errors.Join(append(failures, err)...)
		}
		cache := &holders.Items[i]
		r.setWaiting(cache.Name, false)
		if !cache.DeletionTimestamp.IsZero() || shouldKeepGrant(cache, r.Now()) {
			continue
		}
		cache.Spec.Source = nil
		if err := r.Update(ctx, cache); err != nil {
			failures = append(failures, fmt.Errorf("release SnapshotNodeCache %s: %w", cache.Name, err))
			continue
		}
		held--
		// The informer may still show the old grant.
		node, err := r.getNode(ctx, cache.Name)
		if err != nil {
			r.retryNodeCache(nodeCacheSchedulingWork, cache.Name)
			failures = append(failures, err)
		} else if node != nil {
			r.setWaiting(cache.Name, nextFillIndex(cache, nodeIsReady(node), r.Now()) >= 0)
		}
	}
	for held < r.MaxStoreFills && len(r.waitingNodes) > 0 {
		if err := ctx.Err(); err != nil {
			return errors.Join(append(failures, err)...)
		}
		name := r.popWaitingNode()
		candidate, refreshCount, err := r.readCandidate(ctx, name)
		if err != nil {
			r.retryNodeCache(nodeCacheSchedulingWork, name)
			failures = append(failures, err)
			continue
		}
		if refreshCount {
			r.enqueueNodeCache(nodeCacheDispatch)
			break
		}
		if candidate == nil {
			continue
		}
		if err := ctx.Err(); err != nil {
			return errors.Join(append(failures, err)...)
		}
		if err := r.Update(ctx, candidate); err != nil {
			failures = append(failures, fmt.Errorf("update SnapshotNodeCache %s: %w", name, err))
			if grantRejected(err) {
				r.retryNodeCache(nodeCacheSchedulingWork, name)
				continue
			}
			// The write may still arrive. Let the queue retry with a fresh count.
			r.setWaiting(name, true)
			break
		}
		held++
		r.lastServed = name
	}
	return errors.Join(failures...)
}

// A definite rejection leaves capacity for another candidate in this pass.
func grantRejected(err error) bool {
	return apierrors.IsForbidden(err) || apierrors.IsInvalid(err) || apierrors.IsConflict(err) || apierrors.IsNotFound(err)
}

// A nil candidate skips this node. A newly discovered source requires a fresh count.
func (r *SnapshotNodeCacheReconciler) readCandidate(ctx context.Context, name string) (*snapshotv1alpha1.SnapshotNodeCache, bool, error) {
	key := client.ObjectKey{Name: name}
	// Skip stale waiters until their next heartbeat.
	var cached snapshotv1alpha1.SnapshotNodeCache
	if err := r.Get(ctx, key, &cached); err == nil && cached.Spec.Source == nil && !statusIsFresh(&cached.Status, r.Now()) {
		return nil, false, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	cache := &snapshotv1alpha1.SnapshotNodeCache{}
	if err := r.NonCacheReadClient.Get(ctx, key, cache); err != nil {
		if apierrors.IsNotFound(err) {
			r.enqueueNodeCache(nodeCacheRequest(nodeCacheNodeWork, name))
		}
		return nil, false, client.IgnoreNotFound(err)
	}
	if cache.Spec.Source != nil {
		// A late grant changed the count after the list.
		return nil, true, nil
	}
	node, err := r.getNode(ctx, name)
	if err != nil || node == nil {
		return nil, false, err
	}
	index := nextFillIndex(cache, nodeIsReady(node), r.Now())
	if index < 0 {
		return nil, false, nil
	}
	updated, err := r.prepareFillGrant(ctx, node, cache, index)
	return updated, false, err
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
	updated.Spec.Source = &snapshotv1alpha1.NodeCacheSource{
		ContentUID: updated.Spec.Snapshots[index].ContentUID,
		From:       snapshotv1alpha1.NodeCacheSourceFromStore,
	}
	// The heartbeat may have expired during validation.
	if !statusIsFresh(&cache.Status, r.Now()) {
		return nil, nil
	}
	return updated, nil
}
