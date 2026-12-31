// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"sync"
	"sync/atomic"

	"github.com/ai-dynamo/snapshot/agent/internal/localcopy"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// restoreView is what the restore path reads. It holds the last node cache
// object that the controller accepted, and takes reports of missing copies.
type restoreView struct {
	object atomic.Pointer[snapshotv1alpha1.SnapshotNodeCache]
	notify func()

	mu      sync.Mutex
	pending map[string]localcopy.Decision
}

// RestoreAccess returns the view that restores read.
func (c *Controller) RestoreAccess() localcopy.Access { return c.view }

// Lookup says whether a restore can use the copy of a content. A restore uses
// a copy only while it is selected and Ready.
func (v *restoreView) Lookup(contentUID string) localcopy.Decision {
	decision := localcopy.Decision{ContentUID: contentUID}
	obj := v.object.Load()
	if obj == nil {
		return decision
	}
	decision.CacheUID = obj.UID
	decision.ResourceVersion = obj.ResourceVersion
	if !obj.Status.Initialized {
		return decision
	}
	selected := cacheSelection(obj, contentUID)
	if selected != nil {
		decision.ContentName = selected.ContentName
	}
	if row := cacheRow(obj, contentUID); row != nil {
		decision.ArtifactUID = cacheRowArtifactUID(row)
		decision.Ready = row.State == snapshotv1alpha1.NodeCacheCopyReady && selected != nil &&
			decision.ArtifactUID == selected.ArtifactUID
		decision.Removing = selected == nil || row.State == snapshotv1alpha1.NodeCacheCopyRemoving
	}
	return decision
}

// Multiple restores can report the same copy. A stale observation must
// never replace a report for a newer version of the copy.
func (v *restoreView) ReportMissing(observed localcopy.Decision) {
	v.mu.Lock()
	if !observed.Ready || observed.ResourceVersion == "" || observed != v.Lookup(observed.ContentUID) {
		v.mu.Unlock()
		return
	}
	if v.pending == nil {
		v.pending = make(map[string]localcopy.Decision)
	}
	v.pending[observed.ContentUID] = observed
	v.mu.Unlock()
	v.notify()
}

// Take each report once. A later restore can report a miss again if the
// status write fails. Reports received during the write wait for the next pass.
func (v *restoreView) drainMissing() map[string]localcopy.Decision {
	v.mu.Lock()
	defer v.mu.Unlock()
	pending := v.pending
	v.pending = nil
	return pending
}

func (c *Controller) onCopyMissing(next *snapshotv1alpha1.SnapshotNodeCache, observed localcopy.Decision) {
	if observed != c.view.Lookup(observed.ContentUID) {
		return
	}
	row := cacheRow(next, observed.ContentUID)
	if row != nil && row.State == snapshotv1alpha1.NodeCacheCopyReady {
		markCopyMissing(row)
	}
}
