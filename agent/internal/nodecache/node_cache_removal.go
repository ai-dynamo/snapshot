// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"
	"errors"
	"maps"
	"path/filepath"
	"slices"
	"sort"
	"sync/atomic"
	"time"

	"github.com/ai-dynamo/snapshot/agent/internal/localcopy"
	"github.com/ai-dynamo/snapshot/agent/pkg/artifact"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/google/uuid"
)

// withdraw handles the rows of copies that the node should no longer hold.
// A row in Filling waits for the result of its fill or of an inspection.
func (c *Controller) withdraw(next *snapshotv1alpha1.SnapshotNodeCache) {
	for _, row := range slices.Clone(next.Status.Snapshots) {
		if cacheSelection(next, row.ContentUID) != nil {
			continue
		}
		switch {
		case row.State == snapshotv1alpha1.NodeCacheCopyReady:
			// Record Removing before PageBroker deletes anything.
			row.State = snapshotv1alpha1.NodeCacheCopyRemoving
			setRow(next, row)
		case row.State == snapshotv1alpha1.NodeCacheCopyPending,
			row.State == snapshotv1alpha1.NodeCacheCopyFailed && row.Reason != snapshotv1alpha1.NodeCacheCopyMissing:
			// These rows have no copy on disk.
			dropRow(next, row.ContentUID)
		}
	}
}

func (c *Controller) collectMisses(obj *snapshotv1alpha1.SnapshotNodeCache) {
	for {
		select {
		case report := <-c.view.missing:
			if c.view.Lookup(report.observed.ContentUID) == report.observed {
				uid := report.observed.ContentUID
				if old, ok := c.missing[uid]; ok && old != report.container {
					c.missing[uid] = ""
				} else {
					c.missing[uid] = report.container
				}
			}
			continue
		default:
		}
		break
	}
	if c.view.overflow.Swap(false) {
		for _, row := range obj.Status.Snapshots {
			if row.State == snapshotv1alpha1.NodeCacheCopyReady {
				c.missing[row.ContentUID] = ""
			}
		}
	}
	maps.DeleteFunc(c.missing, func(uid string, _ string) bool {
		return !c.view.Lookup(uid).Ready
	})
}

// nextRemoval returns the next row in Removing that is due, after the one
// tried last.
func (c *Controller) nextRemoval(next *snapshotv1alpha1.SnapshotNodeCache, now time.Time) *snapshotv1alpha1.NodeCacheSnapshotStatus {
	var removing []*snapshotv1alpha1.NodeCacheSnapshotStatus
	for i := range next.Status.Snapshots {
		row := &next.Status.Snapshots[i]
		if row.State == snapshotv1alpha1.NodeCacheCopyRemoving && c.due(row.ContentUID, now) {
			removing = append(removing, row)
		}
	}
	if len(removing) == 0 {
		return nil
	}
	sort.Slice(removing, func(i, j int) bool { return removing[i].ContentUID < removing[j].ContentUID })
	for _, row := range removing {
		if row.ContentUID > c.lastRemoved {
			return row
		}
	}
	return removing[0]
}

// restoreView is what the restore path reads. It holds the last node cache
// object that the controller accepted, and takes reports of missing copies.
type restoreView struct {
	object   atomic.Pointer[snapshotv1alpha1.SnapshotNodeCache]
	synced   atomic.Bool
	overflow atomic.Bool
	missing  chan missingReport
	notify   func()
}

type missingReport struct {
	observed  localcopy.Decision
	container string
}

func (v *restoreView) publish(obj *snapshotv1alpha1.SnapshotNodeCache) {
	v.object.Store(obj)
	v.synced.Store(true)
}

// Lookup says whether a restore can use the copy of a content. A restore uses
// a copy only while it is selected and Ready.
func (v *restoreView) Lookup(contentUID string) localcopy.Decision {
	decision := localcopy.Decision{Synced: v.synced.Load(), ContentUID: contentUID}
	obj := v.object.Load()
	if obj == nil {
		return decision
	}
	decision.CacheUID = obj.UID
	selected := cacheSelection(obj, contentUID)
	if selected != nil {
		decision.Selected, decision.ContentName = true, selected.ContentName
	}
	if row := cacheRow(obj, contentUID); row != nil {
		decision.Tracked = true
		decision.ArtifactUID = cacheRowArtifactUID(row)
		decision.Ready = row.State == snapshotv1alpha1.NodeCacheCopyReady && selected != nil &&
			decision.ArtifactUID == selected.ArtifactUID
		decision.Removing = !decision.Selected || row.State == snapshotv1alpha1.NodeCacheCopyRemoving
	}
	return decision
}

// ReportMissing tells the controller that a restore did not find a container
// of a copy that the status reports as Ready.
func (v *restoreView) ReportMissing(observed localcopy.Decision, container string) {
	if !observed.Selected || !observed.Ready || observed.Removing || v.Lookup(observed.ContentUID) != observed {
		return
	}
	select {
	case v.missing <- missingReport{observed: observed, container: container}:
		v.notify()
	default:
		v.overflow.Store(true)
		v.notify()
	}
}

// RestoreAccess returns the view that restores read.
func (c *Controller) RestoreAccess() localcopy.Access { return c.view }

// deleteCopy deletes the directory of a Removing row, unless another selected
// copy uses the same directory.
func (c *Controller) deleteCopy(ctx context.Context, op *operation) outcome {
	removeCtx, cancel := context.WithTimeout(ctx, cacheBrokerCallTimeout)
	defer cancel()
	directory := cacheRowArtifactUID(&op.row)
	live, err := c.read(removeCtx)
	if err != nil {
		return outcome{err: err}
	}
	if live == nil || live.UID != op.cacheUID || !cacheRowsEqual(cacheRow(live, op.row.ContentUID), &op.row) {
		return outcome{err: errCacheWithdrawn}
	}
	for _, entry := range live.Spec.Snapshots {
		if directoryOwnerUnclear(entry, cacheRow(live, entry.ContentUID)) {
			return outcome{err: errCacheUnavailable}
		}
	}
	if err := artifact.ValidatePathElement("artifact owner UID", directory); err != nil {
		return outcome{err: errCacheInvalidCopy}
	}
	if directoryShared(live, op.row.ContentUID, directory) {
		// The directory stays. The row stays too while PageBroker still
		// deletes an earlier copy of this directory.
		if finished, err := localcopy.DirectoryAbsent(filepath.Join(c.basePath, cacheDeleteDirectory, directory)); err != nil || !finished {
			return outcome{err: errCacheUnavailable}
		}
		return outcome{}
	}
	err = c.broker.Delete(removeCtx, uuid.NewString(), directory)
	if err != nil && !errors.Is(err, errCacheCopyInUse) {
		err = cacheSafeFailure(err)
	}
	return outcome{err: err}
}

// A missing or conflicting UID can hide another owner of the directory.
func directoryOwnerUnclear(entry snapshotv1alpha1.NodeCacheSnapshot, row *snapshotv1alpha1.NodeCacheSnapshotStatus) bool {
	if entry.ArtifactUID == "" {
		return true
	}
	return row != nil && cacheRowHoldsDirectory(row) && cacheRowArtifactUID(row) != entry.ArtifactUID
}

// directoryShared reports that another selected copy has the same directory.
func directoryShared(obj *snapshotv1alpha1.SnapshotNodeCache, contentUID, directory string) bool {
	for i := range obj.Spec.Snapshots {
		selected := &obj.Spec.Snapshots[i]
		if selected.ContentUID != contentUID && selected.ArtifactUID == directory {
			return true
		}
	}
	return false
}

// Check all expected containers when reports were merged or the channel filled.
func (c *Controller) inspectMissing(ctx context.Context, target inspection) finding {
	names := []string{target.container}
	if target.container == "" {
		uid, expected, err := c.copyIdentity(ctx, *target.snapshot)
		if err != nil {
			return finding{state: copyUnknown, err: err}
		}
		if uid != target.artifactUID {
			return finding{state: copyUnknown, err: errCacheInvalidCopy}
		}
		names = expected
	}
	for _, name := range names {
		absent, err := localcopy.ArtifactAbsent(c.basePath, target.artifactUID, name)
		if err != nil {
			return finding{state: copyUnknown, err: err}
		}
		if absent {
			return finding{state: copyAbsent}
		}
	}
	return finding{state: copyPresent}
}
