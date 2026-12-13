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

// queueNodeCacheFills removes the sources that are no longer needed, then
// gives a source to waiting nodes while fewer than limit nodes have one. It
// returns the number of nodes that have a source. The plans are in node name
// order, so a pass over an old read picks the same nodes and its writes are
// refused, not added to the ones of the pass before.
func queueNodeCacheFills(plans []nodeCachePlan, readyNodes map[string]bool, now time.Time, limit int) int {
	filling := 0
	for i := range plans {
		plan := &plans[i]
		source := sourceIndex(plan.spec.Snapshots)
		if source < 0 {
			continue
		}
		// The fill ended, or the node stopped reporting.
		if !statusIsFresh(&plan.cache.Status, now) ||
			copyIsDone(&plan.cache.Status, plan.spec.Snapshots[source].ContentUID) {
			plan.spec.Snapshots[source].Source = nil
			continue
		}
		filling++
	}
	for i := range plans {
		if filling >= limit {
			break
		}
		plan := &plans[i]
		if sourceIndex(plan.spec.Snapshots) >= 0 || !readyNodes[plan.cache.Name] || !statusIsFresh(&plan.cache.Status, now) {
			continue
		}
		for j := range plan.spec.Snapshots {
			if !copyIsDone(&plan.cache.Status, plan.spec.Snapshots[j].ContentUID) {
				plan.spec.Snapshots[j].Source = &snapshotv1alpha1.NodeCacheSource{From: snapshotv1alpha1.NodeCacheSourceFromStore}
				filling++
				break
			}
		}
	}
	return filling
}

func sourceIndex(snapshots []snapshotv1alpha1.NodeCacheSnapshot) int {
	for i := range snapshots {
		if snapshots[i].Source != nil {
			return i
		}
	}
	return -1
}

func statusIsFresh(status *snapshotv1alpha1.SnapshotNodeCacheStatus, now time.Time) bool {
	return status.UpdatedAt != nil && now.Sub(status.UpdatedAt.Time) <= nodeCacheStatusMaxAge
}

// copyIsDone reports whether the node reports the copy as Ready or Failed.
func copyIsDone(status *snapshotv1alpha1.SnapshotNodeCacheStatus, contentUID string) bool {
	for i := range status.Snapshots {
		if status.Snapshots[i].ContentUID == contentUID {
			state := status.Snapshots[i].State
			return state == snapshotv1alpha1.NodeCacheCopyReady || state == snapshotv1alpha1.NodeCacheCopyFailed
		}
	}
	return false
}
