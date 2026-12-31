// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"cmp"
	"context"
	"errors"
	"time"

	"github.com/ai-dynamo/snapshot/agent/internal/localcopy"
	"github.com/ai-dynamo/snapshot/agent/pkg/artifact"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// CopyStatus describes PageBroker's answer for one directory.
type CopyStatus struct {
	State CopyState
	Size  uint64
}

var (
	errInspectionDenied  = errors.New("node cache inspection: permission denied")
	errInspectionTimeout = errors.New("node cache inspection timed out")
)

// CopyState describes a directory at the time of an inspection or presence probe.
type CopyState int

const (
	// CopyUnknown means that PageBroker gave no conclusive answer.
	CopyUnknown CopyState = iota
	// CopyAbsent means that nothing is at the destination.
	CopyAbsent
	// CopyPresent means the path exists. Only Inspect establishes ownership.
	CopyPresent
	// CopyBlocked means that the destination holds something else.
	CopyBlocked
	// CopyUnreadable means that PageBroker could not read the directory.
	CopyUnreadable
	// A detached directory still occupies disk space.
	CopyRemoving
)

func (state CopyState) unresolved() bool {
	return state == CopyUnknown || state == CopyUnreadable || state == CopyRemoving
}

// finding is what PageBroker reports for one copy.
type finding struct {
	CopyStatus
	err error
}

// inspectCopy asks about the physical directory. An error never proves absence.
func (c *Controller) inspectCopy(ctx context.Context, uid string) finding {
	if artifact.ValidatePathElement("local content UID", uid) != nil {
		return finding{err: errCacheInvalidCopy}
	}
	probeCtx, cancel := context.WithTimeout(ctx, cacheBrokerCallTimeout)
	defer cancel()
	status, err := c.broker.Inspect(probeCtx, uid)
	if probeCtx.Err() != nil {
		err = probeCtx.Err()
	}
	if errors.Is(err, context.DeadlineExceeded) {
		err = errInspectionTimeout
	}
	var found finding
	switch {
	case errors.Is(err, errInspectionDenied):
		found.State, found.err = CopyUnreadable, err
	case errors.Is(err, errCacheInvalidCopy):
		found.State = CopyBlocked
	case err != nil:
		found.err = err
	case status.State == CopyAbsent || status.State == CopyBlocked || status.State == CopyRemoving:
		found.State = status.State
	case status.State != CopyPresent:
		found.err = errCacheUnavailable
	default:
		found.CopyStatus = status
	}
	return found
}

// inspect looks at one copy. It never changes the disk.
func (c *Controller) inspect(ctx context.Context, target *inspection) finding {
	if err := ctx.Err(); err != nil {
		return finding{err: err}
	}
	// Check source identity separately from the local directory name.
	artifactUID := target.artifactUID
	if artifactUID == "" && target.snapshot != nil {
		artifactUID = target.snapshot.ArtifactUID
	}
	if target.snapshot != nil && (artifactUID == "" || target.snapshot.ArtifactUID != artifactUID) {
		return finding{CopyStatus: CopyStatus{State: CopyUnknown}, err: errCacheInvalidCopy}
	}
	found := c.inspectCopy(ctx, target.uid)
	// A live fill already validated its source before Commit.
	if found.State != CopyPresent || target.snapshot == nil || target.commitFailure != nil {
		return found
	}
	content, err := c.readContent(ctx, target.snapshot.ContentName)
	if err != nil && !errors.Is(err, errCacheInvalidCopy) {
		return finding{err: err}
	}
	if err == nil && string(content.UID) == target.snapshot.ContentUID {
		if uid, _, err := cacheContentIdentity(content); err == nil && uid == artifactUID {
			return found
		}
	}
	return finding{CopyStatus: CopyStatus{State: CopyBlocked}}
}

func (c *Controller) readContent(ctx context.Context, name string) (*snapshotv1alpha1.PodSnapshotContent, error) {
	readCtx, cancel := context.WithTimeout(ctx, cacheReadTimeout)
	defer cancel()
	content := &snapshotv1alpha1.PodSnapshotContent{}
	err := c.client.Get(readCtx, client.ObjectKey{Name: name}, content)
	if err != nil && (errors.Is(err, context.DeadlineExceeded) || errors.Is(readCtx.Err(), context.DeadlineExceeded)) {
		return nil, errInspectionTimeout
	}
	return content, err
}

// cacheContentIdentity returns the source UID and, for an import, the
// container named by its artifact handle.
func cacheContentIdentity(content *snapshotv1alpha1.PodSnapshotContent) (string, string, error) {
	uid, importedContainer, err := localcopy.ArtifactIdentity(content)
	if err != nil || len(uid) > snapshotv1alpha1.NodeCacheMaxArtifactUIDLength {
		return "", "", errCacheInvalidCopy
	}
	if err := artifact.ValidatePathElement("artifact owner UID", uid); err != nil {
		return "", "", errCacheInvalidCopy
	}
	return uid, importedContainer, nil
}

// Only recorded rows can require recovery.
func (c *Controller) nextInspection(next *snapshotv1alpha1.SnapshotNodeCache) *inspection {
	for i := range next.Status.Snapshots {
		row := &next.Status.Snapshots[i]
		uid := row.ContentUID
		if row.State == snapshotv1alpha1.NodeCacheCopyFilling && !c.deferredInspection(uid, resolveFill) {
			return &inspection{purpose: resolveFill, uid: uid, from: row.State, commitFailure: c.commitFailure,
				artifactUID: cacheRowArtifactUID(row), snapshot: cacheSelection(next, uid).DeepCopy()}
		}
		if needsWithdrawalCheck(row) && !c.deferredInspection(uid, recoverWithdrawnCopy) && cacheSelection(next, uid) == nil {
			return &inspection{purpose: recoverWithdrawnCopy, uid: uid, from: row.State,
				artifactUID: cacheRowArtifactUID(row), withdrawnRow: row.DeepCopy()}
		}
	}
	return nil
}

// A result can outlive the status row or the selected directory it describes.
func (target inspection) matches(row *snapshotv1alpha1.NodeCacheSnapshotStatus, selected *snapshotv1alpha1.NodeCacheSnapshot) bool {
	var state snapshotv1alpha1.NodeCacheCopyState
	if row != nil {
		state = row.State
		if target.artifactUID != "" && target.artifactUID != cacheRowArtifactUID(row) {
			return false
		}
	}
	if state != target.from {
		return false
	}
	if target.purpose == recoverWithdrawnCopy {
		return selected == nil && cacheRowsEqual(row, target.withdrawnRow)
	}
	if target.snapshot == nil || selected == nil {
		// An interrupted fill can publish even after its selection is gone.
		return target.purpose == resolveFill
	}
	return sameSelection(target.snapshot, selected)
}

func (c *Controller) onCopyChecked(ctx context.Context, next *snapshotv1alpha1.SnapshotNodeCache, result *outcome, now time.Time) {
	target, found := result.op.target, result.found
	row, selected := cacheRow(next, target.uid), cacheSelection(next, target.uid)
	if !target.matches(row, selected) {
		return
	}
	var err error
	if found.State.unresolved() {
		err = cmp.Or(found.err, errCacheUnavailable)
	}
	c.recordLocalResult(ctx, opInspect, target.uid, err, result.at, target)
	if err != nil {
		return
	}
	switch target.purpose {
	case resolveFill:
		target.recoverFill(next, row, selected, found, now)
	case recoverWithdrawnCopy:
		recoverWithdrawnDirectory(next, row, found)
	}
}

// Only a managed copy can enter Removing.
func recoverWithdrawnDirectory(next *snapshotv1alpha1.SnapshotNodeCache, row *snapshotv1alpha1.NodeCacheSnapshotStatus, found finding) {
	switch found.State {
	case CopyPresent:
		removing := readyRow(*row, row.ArtifactUID, found.Size)
		removing.State = snapshotv1alpha1.NodeCacheCopyRemoving
		*row = removing
	case CopyAbsent, CopyBlocked:
		dropRow(next, row.ContentUID)
	}
}

func markCopyMissing(row *snapshotv1alpha1.NodeCacheSnapshotStatus) {
	row.State = snapshotv1alpha1.NodeCacheCopyFailed
	row.Reason = snapshotv1alpha1.NodeCacheCopyMissing
	row.ArtifactUID = cacheRowArtifactUID(row)
	row.Size = nil
	row.Message = "a restore found no local copy"
}
