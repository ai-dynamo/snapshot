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
	"k8s.io/apimachinery/pkg/types"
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

// Only rejected grants need retry history. A retry never holds a slot.
type grantRetry struct {
	uid      types.UID
	until    time.Time
	failures int
}

func (r *SnapshotNodeCacheReconciler) delayGrant(cache *snapshotv1alpha1.SnapshotNodeCache) {
	if r.grantRetries == nil {
		r.grantRetries = make(map[string]grantRetry)
	}
	retry := r.grantRetries[cache.Name]
	if retry.uid != cache.UID {
		retry = grantRetry{uid: cache.UID}
	}
	// Double the delay from one second up to one minute.
	delay := min(time.Second<<retry.failures, time.Minute)
	retry.failures = min(retry.failures+1, 6)
	retry.until = r.Now().Add(delay)
	r.grantRetries[cache.Name] = retry
	r.grantDelayed(cache.Name)
}

// An earlier watch event can consume the delayed request. Reapply the remaining delay.
func (r *SnapshotNodeCacheReconciler) grantDelayed(name string) bool {
	retry, ok := r.grantRetries[name]
	if !ok {
		return false
	}
	remaining := retry.until.Sub(r.Now())
	if remaining <= 0 {
		return false
	}
	if r.workQueue != nil {
		r.workQueue.AddAfter(nodeCacheRequest(nodeCacheSchedulingWork, name), remaining)
	}
	return true
}

func (r *SnapshotNodeCacheReconciler) updateEligibility(name string, node *corev1.Node, cache *snapshotv1alpha1.SnapshotNodeCache) {
	eligible := cache != nil && node != nil && nextFillIndex(cache, nodeIsReady(node), r.Now()) >= 0
	if retry, ok := r.grantRetries[name]; ok && (!eligible || cache.UID != retry.uid) {
		delete(r.grantRetries, name)
	}
	if r.setWaiting(name, eligible && !r.grantDelayed(name)) {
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
		delete(r.grantRetries, cache.Name)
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
		if r.grantDelayed(name) {
			continue
		}
		candidate, refreshCount, err := r.readCandidate(ctx, name)
		if err != nil {
			r.retryNodeCache(nodeCacheSchedulingWork, name)
			failures = append(failures, err)
			continue
		}
		if candidate == nil {
			delete(r.grantRetries, name)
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
				r.delayGrant(candidate)
				continue
			}
			// The write may still arrive. Let the queue retry with a fresh count.
			r.setWaiting(name, true)
			break
		}
		delete(r.grantRetries, name)
		held++
		r.lastServed = name
	}
	return errors.Join(failures...)
}

// A definite rejection leaves capacity for another candidate in this pass.
func grantRejected(err error) bool {
	return apierrors.IsBadRequest(err) || apierrors.IsForbidden(err) || apierrors.IsInvalid(err) || apierrors.IsConflict(err) || apierrors.IsNotFound(err)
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
	// Selection withdraws the source if the copy is deselected after this grant.
	cache.Spec.Source = &snapshotv1alpha1.NodeCacheSource{
		ContentUID: cache.Spec.Snapshots[index].ContentUID,
		From:       snapshotv1alpha1.NodeCacheSourceFromStore,
	}
	return cache, false, nil
}
