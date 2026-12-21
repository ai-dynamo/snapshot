// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"time"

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

// nodeCachePlan is the spec that one pass wants for an existing object.
type nodeCachePlan struct {
	cache *snapshotv1alpha1.SnapshotNodeCache
	spec  snapshotv1alpha1.SnapshotNodeCacheSpec
}

// queueNodeCacheFill releases an unusable source or proposes one new grant.
// A persisted source prevents replacement in this pass, even after release.
// The caller charges capacity next to the API write, in node-name order.
func queueNodeCacheFill(plan *nodeCachePlan, ready bool, now time.Time, available int) bool {
	source := sourceIndex(plan.spec.Snapshots)
	fresh := statusIsFresh(&plan.cache.Status, now)
	if source < 0 {
		if len(plan.spec.Snapshots) == 0 || available == 0 || !ready || !fresh || sourceIndex(plan.cache.Spec.Snapshots) >= 0 {
			return false
		}
	} else if !fresh {
		plan.spec.Snapshots[source].Source = nil
		return false
	}

	states := make(map[string]snapshotv1alpha1.NodeCacheCopyState, len(plan.cache.Status.Snapshots))
	for _, row := range plan.cache.Status.Snapshots {
		states[row.ContentUID] = row.State
	}
	eligible := func(uid string) bool {
		state, present := states[uid]
		if present {
			return state == snapshotv1alpha1.NodeCacheCopyPending
		}
		return len(plan.cache.Status.Snapshots) < snapshotv1alpha1.NodeCacheMaxSnapshots
	}
	if source >= 0 {
		if !eligible(plan.spec.Snapshots[source].ContentUID) {
			plan.spec.Snapshots[source].Source = nil
		}
		return false
	}
	for i := range plan.spec.Snapshots {
		if eligible(plan.spec.Snapshots[i].ContentUID) {
			plan.spec.Snapshots[i].Source = &snapshotv1alpha1.NodeCacheSource{From: snapshotv1alpha1.NodeCacheSourceFromStore}
			return true
		}
	}
	return false
}

func statusIsFresh(status *snapshotv1alpha1.SnapshotNodeCacheStatus, now time.Time) bool {
	return status.UpdatedAt != nil && now.Sub(status.UpdatedAt.Time) <= nodeCacheStatusMaxAge
}
