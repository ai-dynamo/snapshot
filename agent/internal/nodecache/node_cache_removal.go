// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"
	"errors"

	"github.com/ai-dynamo/snapshot/agent/pkg/artifact"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

func snapshotDeselected(next *snapshotv1alpha1.SnapshotNodeCache, row *snapshotv1alpha1.NodeCacheSnapshotStatus) bool {
	if cacheSelection(next, row.ContentUID) != nil {
		return false
	}
	switch row.State {
	case snapshotv1alpha1.NodeCacheCopyReady, snapshotv1alpha1.NodeCacheCopyPending:
		return true
	case snapshotv1alpha1.NodeCacheCopyFailed:
		return !needsWithdrawalCheck(row)
	default:
		return false
	}
}

func (c *Controller) onSnapshotDeselected(next *snapshotv1alpha1.SnapshotNodeCache, uid string) {
	row := cacheRow(next, uid)
	if row == nil {
		return
	}
	if row.State == snapshotv1alpha1.NodeCacheCopyReady {
		// Record Removing before PageBroker deletes anything.
		row.State = snapshotv1alpha1.NodeCacheCopyRemoving
		return
	}
	dropRow(next, uid)
}

func (c *Controller) onRemovalFinished(next *snapshotv1alpha1.SnapshotNodeCache, result *outcome) {
	removed := &result.op.row
	if !cacheRowsEqual(cacheRow(next, removed.ContentUID), removed) {
		return
	}
	dropRow(next, removed.ContentUID)
}

// A busy directory waits for the shared retry while other removals proceed.
func (c *Controller) nextRemoval(next *snapshotv1alpha1.SnapshotNodeCache) *snapshotv1alpha1.NodeCacheSnapshotStatus {
	for i := range next.Status.Snapshots {
		row := &next.Status.Snapshots[i]
		failure := c.failures[row.ContentUID]
		if row.State == snapshotv1alpha1.NodeCacheCopyRemoving && failure.kind != opRemove {
			return row
		}
	}
	return nil
}

// Recheck the confirmed Removing row before deleting the local copy.
func (c *Controller) deleteCopy(ctx context.Context, op *operation) outcome {
	removeCtx, cancel := context.WithTimeout(ctx, cacheBrokerCallTimeout)
	defer cancel()
	directory := op.row.ContentUID
	live, err := c.read(removeCtx)
	if err != nil {
		return outcome{err: err}
	}
	if live == nil || live.UID != op.cacheUID || !cacheRowsEqual(cacheRow(live, op.row.ContentUID), &op.row) {
		return outcome{err: errCacheWithdrawn}
	}
	if err := artifact.ValidatePathElement("local content UID", directory); err != nil {
		return outcome{err: errCacheInvalidCopy}
	}
	err = c.broker.Delete(removeCtx, directory)
	if err != nil && !errors.Is(err, errCacheCopyInUse) {
		err = cacheSafeFailure(err)
	}
	return outcome{err: err}
}
