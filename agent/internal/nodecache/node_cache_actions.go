// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"
	"time"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

type actionKind int

const (
	actionSnapshotWithdrawn actionKind = iota
	actionFillFinished
	actionCopyChecked
	actionCleanupDue
)

// A completion action carries the worker result until the controller applies it.
type action struct {
	kind   actionKind
	uid    string
	result *outcome
}

type plannedWork struct {
	local, fill  *operation
	waitForStore bool
}

func (c *Controller) evaluate(obj *snapshotv1alpha1.SnapshotNodeCache) []action {
	// Retain completions until PageBroker confirms all transfers stopped.
	if !c.cleaned {
		if _, deferred := c.failures[cacheCleanKey]; !deferred && c.local == nil && c.fill == nil {
			return []action{{kind: actionCleanupDue}}
		}
		return nil
	}
	if !obj.Status.Initialized {
		return nil
	}
	var actions []action
	if c.fill != nil && !c.fill.matchesGrant(obj) {
		actions = append(actions, action{kind: actionSnapshotWithdrawn, uid: c.fill.snapshot.ContentUID})
	}
	for i := range obj.Status.Snapshots {
		row := &obj.Status.Snapshots[i]
		if snapshotDeselected(obj, row) {
			actions = append(actions, action{kind: actionSnapshotWithdrawn, uid: row.ContentUID})
		}
	}
	return append(actions, c.finished...)
}

func (c *Controller) handleAction(ctx context.Context, next *snapshotv1alpha1.SnapshotNodeCache, work *plannedWork, a action, now time.Time) {
	switch a.kind {
	case actionSnapshotWithdrawn:
		if c.fill != nil && c.fill.snapshot.ContentUID == a.uid {
			c.fill.cancel(errCacheWithdrawn)
		} else {
			c.onSnapshotDeselected(next, a.uid)
		}
	case actionFillFinished:
		c.onFillFinished(next, a.result)
	case actionCopyChecked:
		c.onCopyChecked(ctx, next, a.result, now)
	case actionCleanupDue:
		work.local = &operation{kind: opClean, reset: !next.Status.Initialized}
	}
}

func (c *Controller) planCopies(next *snapshotv1alpha1.SnapshotNodeCache, work *plannedWork) {
	if target := c.nextInspection(next); target != nil {
		work.local = &operation{kind: opInspect, target: target}
		return
	}
	grant, free := c.fillCandidate(next)
	if grant == nil {
		return
	}
	if free > 0 && !c.broker.StoreReady() {
		work.waitForStore = true
		return
	}
	work.fill = c.onFillGranted(next, grant, free)
}
