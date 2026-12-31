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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

const (
	nodeCacheSourceField = "spec.source.from"
	// Allow five minutes for the first heartbeat and between later ones.
	nodeCacheStatusMaxAge = 5 * time.Minute
	nodeCacheFirstRetry   = time.Minute
	nodeCacheSecondRetry  = 5 * time.Minute
	// Silent holders and waiting copies share one check.
	nodeCacheQueueInterval = time.Minute
)

// A completed copy or a full status table can free a slot before expiry.
func grantStillNeeded(cache *snapshotv1alpha1.SnapshotNodeCache) bool {
	if !cache.Status.Initialized {
		return false
	}
	source := cache.Spec.Source
	fresh := source.GrantUID != "" && source.GrantUID != cache.Status.LastGrantUID
	for _, row := range cache.Status.Snapshots {
		if row.ContentUID == source.ContentUID {
			// Claiming a grant consumes its UID before the worker starts.
			return row.State == snapshotv1alpha1.NodeCacheCopyFilling || fresh && row.State == snapshotv1alpha1.NodeCacheCopyPending
		}
	}
	return fresh && len(cache.Status.Snapshots) < snapshotv1alpha1.NodeCacheMaxSnapshots
}

// Older grants without an issue time rely on the last status update alone.
func grantExpired(cache *snapshotv1alpha1.SnapshotNodeCache, now time.Time) bool {
	last := cache.Spec.Source.GrantedAt
	if updated := cache.Status.UpdatedAt; updated != nil && (last == nil || last.Before(updated)) {
		last = updated
	}
	return last == nil || now.Sub(last.Time) > nodeCacheStatusMaxAge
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

// setWaiting preserves arrival order across repeated watch events.
func (r *SnapshotNodeCacheReconciler) setWaiting(name string, eligible bool) bool {
	i := slices.Index(r.waitingNodes, name)
	if eligible && i < 0 {
		r.waitingNodes = append(r.waitingNodes, name)
		return true
	}
	if !eligible && i >= 0 {
		r.waitingNodes = slices.Delete(r.waitingNodes, i, i+1)
	}
	return false
}

// A silent node has zero failures. Delayed retries never hold a slot.
type grantRetry struct {
	uid      types.UID
	until    time.Time
	failures int
}

// Double the delay after each rejection, up to one minute.
func (r *SnapshotNodeCacheReconciler) retryRejectedGrant(cache *snapshotv1alpha1.SnapshotNodeCache) {
	failures := 0
	if previous := r.grantRetries[cache.Name]; previous.uid == cache.UID {
		failures = previous.failures
	}
	delay := min(time.Second<<failures, time.Minute)
	r.delayGrant(cache, delay, min(failures+1, 6))
}

func (r *SnapshotNodeCacheReconciler) delayGrant(cache *snapshotv1alpha1.SnapshotNodeCache, delay time.Duration, failures int) {
	if r.grantRetries == nil {
		r.grantRetries = make(map[string]grantRetry)
	}
	r.grantRetries[cache.Name] = grantRetry{uid: cache.UID, until: r.Now().Add(delay), failures: failures}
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
	ready := node != nil && nodeIsReady(node)
	index, waiting := nextFillIndex(cache, ready, r.Now())
	if retry, ok := r.grantRetries[name]; ok {
		// After releasing one copy and failing to grant the next, the
		// informer may still show the old grant. Only a live read confirms it.
		if cache == nil || cache.UID != retry.uid || !cache.DeletionTimestamp.IsZero() ||
			!ready || (!waiting && cache.Spec.Source == nil) {
			delete(r.grantRetries, name)
		}
	}
	// A different copy can become runnable while this node waits for a retry.
	queued := !r.grantDelayed(name) && waiting
	if r.setWaiting(name, queued) || queued && index >= 0 {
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
	var reader client.Reader = r.Client
	// The deadline may be the last wakeup if the informer is behind.
	retry, delayed := r.grantRetries[name]
	checkLive := delayed && !r.Now().Before(retry.until)
	if checkLive {
		reader = r.NonCacheReadClient
	}
	if err := reader.Get(ctx, client.ObjectKey{Name: name}, cache); err != nil {
		if !apierrors.IsNotFound(err) {
			return err
		}
		cache = nil
	} else if checkLive && cache.Spec.Source != nil {
		delete(r.grantRetries, name)
	}
	if node == nil && cache != nil && cache.DeletionTimestamp.IsZero() {
		r.enqueueNodeCache(nodeCacheRequest(nodeCacheNodeWork, name))
	}
	r.updateEligibility(name, node, cache)
	return nil
}

// nextFillIndex returns the first runnable copy and whether the node has
// work. A node with only delayed copies stays in the queue without a slot.
func nextFillIndex(cache *snapshotv1alpha1.SnapshotNodeCache, ready bool, now time.Time) (int, bool) {
	if cache == nil || !cache.Status.Initialized || !ready || !cache.DeletionTimestamp.IsZero() || cache.Spec.Source != nil {
		return -1, false
	}
	rows := make(map[string]*snapshotv1alpha1.NodeCacheSnapshotStatus, len(cache.Status.Snapshots))
	for i := range cache.Status.Snapshots {
		row := &cache.Status.Snapshots[i]
		if row.State == snapshotv1alpha1.NodeCacheCopyFilling {
			return -1, false
		}
		rows[row.ContentUID] = row
	}
	waiting := false
	for i, entry := range cache.Spec.Snapshots {
		row := rows[entry.ContentUID]
		if row == nil {
			if len(rows) < snapshotv1alpha1.NodeCacheMaxSnapshots {
				return i, true
			}
			continue
		}
		if row.State != snapshotv1alpha1.NodeCacheCopyPending || row.Attempts >= snapshotv1alpha1.NodeCacheMaxAttempts {
			continue
		}
		if row.Attempts == 0 || row.LastFailureTime == nil {
			return i, true
		}
		delay := nodeCacheFirstRetry
		if row.Attempts == 2 {
			delay = nodeCacheSecondRetry
		}
		if now.Sub(row.LastFailureTime.Time) >= delay {
			return i, true
		}
		waiting = true
	}
	return -1, waiting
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
		if held > 0 || len(r.waitingNodes) > 0 {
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
		if !cache.DeletionTimestamp.IsZero() {
			continue
		}
		needed := grantStillNeeded(cache)
		if needed && !grantExpired(cache, r.Now()) {
			continue
		}
		cache.Spec.Source = nil
		if err := r.Update(ctx, cache); err != nil {
			failures = append(failures, fmt.Errorf("release SnapshotNodeCache %s: %w", cache.Name, err))
			continue
		}
		held--
		if needed {
			// Only silence causes a delay. A normal completion can rotate immediately.
			r.delayGrant(cache, nodeCacheStatusMaxAge, 0)
			continue
		}
		// The informer may still show the old grant.
		node, err := r.getNode(ctx, cache.Name)
		if err != nil {
			r.retryNodeCache(nodeCacheSchedulingWork, cache.Name)
			failures = append(failures, err)
		} else if node != nil {
			_, waiting := nextFillIndex(cache, nodeIsReady(node), r.Now())
			r.setWaiting(cache.Name, waiting)
		}
	}
	// A deferred node goes to the tail and gets one turn per pass.
	for remaining := len(r.waitingNodes); remaining > 0 && held < r.MaxStoreFills; remaining-- {
		if err := ctx.Err(); err != nil {
			return errors.Join(append(failures, err)...)
		}
		name := r.waitingNodes[0]
		r.waitingNodes = r.waitingNodes[1:]
		if r.grantDelayed(name) {
			continue
		}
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
			delete(r.grantRetries, name)
			continue
		}
		if err := ctx.Err(); err != nil {
			return errors.Join(append(failures, err)...)
		}
		if err := r.Update(ctx, candidate); err != nil {
			failures = append(failures, fmt.Errorf("update SnapshotNodeCache %s: %w", name, err))
			if grantRejected(err) {
				r.retryRejectedGrant(candidate)
				continue
			}
			// The write may still arrive. Let the queue retry with a fresh count.
			r.setWaiting(name, true)
			break
		}
		delete(r.grantRetries, name)
		held++
	}
	return errors.Join(failures...)
}

// A definite rejection leaves capacity for another candidate in this pass.
func grantRejected(err error) bool {
	return apierrors.IsBadRequest(err) || apierrors.IsForbidden(err) || apierrors.IsInvalid(err) ||
		apierrors.IsConflict(err) || apierrors.IsNotFound(err)
}

// A nil candidate skips this node. A newly discovered source requires a fresh count.
func (r *SnapshotNodeCacheReconciler) readCandidate(ctx context.Context, name string) (*snapshotv1alpha1.SnapshotNodeCache, bool, error) {
	key := client.ObjectKey{Name: name}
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
	index, waiting := nextFillIndex(cache, nodeIsReady(node), r.Now())
	if index < 0 {
		if waiting {
			r.waitingNodes = append(r.waitingNodes, name)
		}
		return nil, false, nil
	}
	// Selection withdraws the source if the copy is deselected after this grant.
	cache.Spec.Source = &snapshotv1alpha1.NodeCacheSource{
		ContentUID: cache.Spec.Snapshots[index].ContentUID,
		From:       snapshotv1alpha1.NodeCacheSourceFromStore,
		GrantUID:   string(uuid.NewUUID()),
		GrantedAt:  &metav1.Time{Time: r.Now().UTC().Truncate(time.Second)},
	}
	return cache, false, nil
}
