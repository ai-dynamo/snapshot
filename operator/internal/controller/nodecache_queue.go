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
	// nodeCacheStatusMaxAge is how old the status of a node can be while the
	// node gets or keeps a source. A node with a copy to fill writes its
	// status at least once a minute.
	nodeCacheStatusMaxAge = 5 * time.Minute
	// nodeCacheQueueInterval is the time between two passes while a node has
	// a source. A status that grows old sends no event.
	nodeCacheQueueInterval = time.Minute
)

// keepNodeCacheSource checks the current grant independently of admission.
// Filling and Pending retain a fresh grant even when the Node is not Ready.
func keepNodeCacheSource(cache *snapshotv1alpha1.SnapshotNodeCache, source int, now time.Time) bool {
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

// nodeCacheGrant reserves one global slot. A nonempty resourceVersion means
// the original update has an uncertain outcome and could still be accepted.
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

func (r *SnapshotNodeCacheReconciler) armNodeCacheCheck() {
	if len(r.activeGrants) == 0 {
		r.nextHolderCheck = time.Time{}
		return
	}
	if r.nextHolderCheck.IsZero() {
		r.nextHolderCheck = r.Now().Add(nodeCacheQueueInterval)
		r.enqueueNodeCache(nodeCacheDispatch)
	}
}

func (r *SnapshotNodeCacheReconciler) waitForNodeCache(name string, eligible bool) {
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

func (r *SnapshotNodeCacheReconciler) rebuildNodeCacheQueue(caches []snapshotv1alpha1.SnapshotNodeCache) {
	grants := make(map[string]nodeCacheGrant)
	for i := range caches {
		cache := &caches[i]
		if source := sourceIndex(cache.Spec.Snapshots); source >= 0 {
			grants[cache.Name] = nodeCacheGrant{cacheUID: cache.UID, contentUID: cache.Spec.Snapshots[source].ContentUID}
		} else if previous, held := r.activeGrants[cache.Name]; held && previous.resourceVersion != "" && previous.cacheUID == cache.UID && previous.resourceVersion == cache.ResourceVersion {
			grants[cache.Name] = previous
		}
	}
	r.activeGrants = grants
	r.waitingNodes = nil
	r.rebuildNeeded = false
	r.armNodeCacheCheck()
}

// observeNodeCache accepts only live reads and API write responses. Absence
// in an informer must never release a reservation or overwrite its identity.
func (r *SnapshotNodeCacheReconciler) observeNodeCache(cache *snapshotv1alpha1.SnapshotNodeCache) bool {
	previous, held := r.activeGrants[cache.Name]
	if source := sourceIndex(cache.Spec.Snapshots); source >= 0 {
		uid := cache.Spec.Snapshots[source].ContentUID
		if !held || previous.cacheUID != cache.UID || previous.contentUID != uid {
			// An unexpected persisted grant can indicate missed accounting.
			// Pause admission until a complete live view has been reconstructed.
			r.rebuildNeeded = true
			r.enqueueNodeCache(nodeCachePass)
		}
		r.activeGrants[cache.Name] = nodeCacheGrant{cacheUID: cache.UID, contentUID: uid}
		r.waitForNodeCache(cache.Name, false)
		r.armNodeCacheCheck()
		return false
	}
	if held && previous.resourceVersion != "" && previous.cacheUID == cache.UID && previous.resourceVersion == cache.ResourceVersion {
		return false
	}
	if held {
		r.observeNodeCacheAbsent(cache.Name)
		return true
	}
	return false
}

func (r *SnapshotNodeCacheReconciler) observeNodeCacheAbsent(name string) {
	r.waitForNodeCache(name, false)
	if _, held := r.activeGrants[name]; held {
		delete(r.activeGrants, name)
		// Refresh the released node on another pass, without a watch echo.
		r.enqueueNodeCache(nodeCacheRequest(nodeCacheSchedulingWork, name))
		r.armNodeCacheCheck()
	}
}

func (r *SnapshotNodeCacheReconciler) nodeCacheNode(ctx context.Context, name string) (*corev1.Node, error) {
	node := &corev1.Node{}
	if err := r.Get(ctx, client.ObjectKey{Name: name}, node); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	return node, nil
}

// nodeCacheCandidate returns an index in this observed version without
// changing it. A Filling row blocks the node even after its source is gone.
func nodeCacheCandidate(cache *snapshotv1alpha1.SnapshotNodeCache, ready bool, now time.Time) int {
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

// A candidate index belongs to this live cache version. Dispatch can reuse
// it for the same node only within this reconciliation.
type nodeCacheObservation struct {
	node      *corev1.Node
	cache     *snapshotv1alpha1.SnapshotNodeCache
	candidate int
}

func (r *SnapshotNodeCacheReconciler) considerNodeCache(ctx context.Context, node *corev1.Node, cache *snapshotv1alpha1.SnapshotNodeCache, live bool) (nodeCacheObservation, error) {
	if live {
		return r.refreshLiveNodeCache(ctx, node, cache)
	}
	_, held := r.activeGrants[cache.Name]
	if held || sourceIndex(cache.Spec.Snapshots) >= 0 {
		return r.refreshNodeCache(ctx, cache.Name)
	}
	r.waitForNodeCache(cache.Name, node != nil && nodeCacheCandidate(cache, nodeIsReady(node), r.Now()) >= 0)
	return nodeCacheObservation{}, nil
}

func (r *SnapshotNodeCacheReconciler) refreshNodeCache(ctx context.Context, name string) (nodeCacheObservation, error) {
	node, err := r.nodeCacheNode(ctx, name)
	if err != nil {
		return nodeCacheObservation{}, err
	}
	cache := &snapshotv1alpha1.SnapshotNodeCache{}
	// A delayed informer can hide a newly persisted grant. Observe this name
	// before dispatching any waiting node, even when it appears ineligible.
	if err := r.NonCacheReadClient.Get(ctx, client.ObjectKey{Name: name}, cache); err != nil {
		if apierrors.IsNotFound(err) {
			r.observeNodeCacheAbsent(name)
			r.enqueueNodeCache(nodeCacheRequest(nodeCacheNodeWork, name))
			return nodeCacheObservation{}, nil
		}
		return nodeCacheObservation{}, err
	}
	return r.refreshLiveNodeCache(ctx, node, cache)
}

func (r *SnapshotNodeCacheReconciler) refreshLiveNodeCache(ctx context.Context, node *corev1.Node, cache *snapshotv1alpha1.SnapshotNodeCache) (nodeCacheObservation, error) {
	if previous, held := r.activeGrants[cache.Name]; held && previous.cacheUID != cache.UID {
		r.enqueueNodeCache(nodeCacheRequest(nodeCacheNodeWork, cache.Name))
	}
	if r.observeNodeCache(cache) {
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
		return nodeCacheObservation{}, r.retryNodeCacheGrant(ctx, node, cache, reservation)
	}
	if source := sourceIndex(cache.Spec.Snapshots); source >= 0 {
		if keepNodeCacheSource(cache, source, r.Now()) {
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
		r.observeNodeCache(cache)
		return nodeCacheObservation{}, nil
	}
	index := nodeCacheCandidate(cache, ready, r.Now())
	r.waitForNodeCache(cache.Name, index >= 0)
	if index >= 0 {
		return nodeCacheObservation{node: node, cache: cache, candidate: index}, nil
	}
	return nodeCacheObservation{}, nil
}

func (r *SnapshotNodeCacheReconciler) validateNodeCacheCandidate(ctx context.Context, node *corev1.Node, entry *snapshotv1alpha1.NodeCacheSnapshot) (bool, error) {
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
	// The only policy selecting this snapshot name may be unlisted.
	// The listed policies can select the same content through other names.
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
	// Only selection can withdraw the copy. Another alias may still match.
	return false, nil
}

// prepareNodeCacheGrant validates the chosen index in this observed version.
// The caller owns reservation accounting, cancellation, and the versioned write.
func (r *SnapshotNodeCacheReconciler) prepareNodeCacheGrant(ctx context.Context, node *corev1.Node, cache *snapshotv1alpha1.SnapshotNodeCache, index int) (*snapshotv1alpha1.SnapshotNodeCache, error) {
	valid, err := r.validateNodeCacheCandidate(ctx, node, &cache.Spec.Snapshots[index])
	if err != nil {
		return nil, err
	}
	if !valid {
		r.enqueueNodeCache(nodeCacheRequest(nodeCacheNodeWork, cache.Name))
		return nil, nil
	}
	updated := cache.DeepCopy()
	updated.Spec.Snapshots[index].Source = &snapshotv1alpha1.NodeCacheSource{From: snapshotv1alpha1.NodeCacheSourceFromStore}
	// Validation and preparation can take time. Recheck this version's
	// heartbeat immediately before the caller attempts its write.
	if !statusIsFresh(&cache.Status, r.Now()) {
		return nil, nil
	}
	return updated, nil
}

func (r *SnapshotNodeCacheReconciler) retryNodeCacheGrant(ctx context.Context, node *corev1.Node, cache *snapshotv1alpha1.SnapshotNodeCache, reservation nodeCacheGrant) error {
	if cache.UID != reservation.cacheUID || cache.ResourceVersion != reservation.resourceVersion {
		return nil
	}
	index := nodeCacheCandidate(cache, node != nil && nodeIsReady(node), r.Now())
	if index < 0 || cache.Spec.Snapshots[index].ContentUID != reservation.contentUID {
		return nil
	}
	updated, err := r.prepareNodeCacheGrant(ctx, node, cache, index)
	if err != nil || updated == nil {
		return err
	}
	// Retry only the same conditional update. Never drop this reservation on
	// a rejection: the original request may still be accepted at this version.
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := r.Update(ctx, updated); err != nil {
		return errors.Join(fmt.Errorf("retry SnapshotNodeCache grant %s: %w", cache.Name, err), r.confirmNodeCacheGrant(ctx, cache.Name))
	}
	r.observeNodeCache(updated)
	return nil
}

func (r *SnapshotNodeCacheReconciler) dispatchNodeCacheFills(ctx context.Context, budget int, observed nodeCacheObservation, request reconcile.Request) error {
	// Controller-runtime retries the current key. Fan-out failures need their
	// own named retry, without charging the same key's backoff twice.
	retry := func(name string) {
		if nodeCacheRequest(nodeCacheSchedulingWork, name) != request {
			r.retryNodeCache(nodeCacheSchedulingWork, name)
		}
	}
	var failures []error
	for budget > 0 && !r.rebuildNeeded && len(r.waitingNodes) > 0 && len(r.activeGrants) < r.MaxStoreFills {
		name := r.waitingNodes[0]
		r.waitingNodes = slices.Delete(r.waitingNodes, 0, 1)
		if _, held := r.activeGrants[name]; held {
			continue
		}
		node, cache, index := observed.node, observed.cache, observed.candidate
		if cache == nil || cache.Name != name {
			var err error
			node, err = r.nodeCacheNode(ctx, name)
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
			if r.observeNodeCache(cache) {
				continue
			}
			if _, held := r.activeGrants[name]; held {
				continue
			}
			index = nodeCacheCandidate(cache, true, r.Now())
			if index < 0 {
				continue
			}
		}
		updated, err := r.prepareNodeCacheGrant(ctx, node, cache, index)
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
		r.armNodeCacheCheck()
		err = r.Update(ctx, updated)
		if apierrors.IsForbidden(err) || apierrors.IsInvalid(err) {
			delete(r.activeGrants, name)
			r.armNodeCacheCheck()
		} else {
			budget--
			if err == nil {
				r.observeNodeCache(updated)
			} else {
				// An unchanged UID and opaque version cannot disprove acceptance
				// of an outstanding write. observeNodeCache retains that slot.
				err = errors.Join(err, r.confirmNodeCacheGrant(ctx, name))
			}
		}
		if err != nil {
			retry(name)
			failures = append(failures, fmt.Errorf("update SnapshotNodeCache %s: %w", name, err))
		}
	}
	return errors.Join(failures...)
}

func (r *SnapshotNodeCacheReconciler) confirmNodeCacheGrant(ctx context.Context, name string) error {
	var latest snapshotv1alpha1.SnapshotNodeCache
	if err := r.NonCacheReadClient.Get(ctx, client.ObjectKey{Name: name}, &latest); err != nil {
		if apierrors.IsNotFound(err) {
			r.observeNodeCacheAbsent(name)
			return nil
		}
		return fmt.Errorf("confirm SnapshotNodeCache grant %s: %w", name, err)
	}
	r.observeNodeCache(&latest)
	return nil
}
