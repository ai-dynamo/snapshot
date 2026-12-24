// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"cmp"
	"context"
	"errors"
	"sync/atomic"
	"time"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/google/uuid"
	ktypes "k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

// The directory UID must fit status.snapshots[].artifactUID.
const cacheArtifactUIDMaxLength = 36

// FillRequest names what PageBroker copies into the node cache.
type FillRequest struct {
	TransactionID, ArtifactUID string
	Binding                    *snapshotv1alpha1.CheckpointStorageBinding
	Publications               []snapshotv1alpha1.PublishedContainerArtifact
	Containers                 []string
	FreeBytes                  uint64
	Lifetime                   time.Duration
}

// Broker owns staging and publication. Abort also succeeds for an unknown transaction.
type Broker interface {
	// StoreReady reports that the snapshot stores are known.
	StoreReady() bool
	// Clean cancels and removes the fills of an earlier run.
	Clean(context.Context, string) error
	// Inspect returns an empty status only for confirmed absence.
	Inspect(context.Context, string) (CopyStatus, error)
	// Stage downloads a copy to a private directory and returns its size.
	Stage(context.Context, FillRequest) (uint64, error)
	// Commit publishes a staged copy in one step.
	Commit(context.Context, string) error
	Abort(context.Context, string) error
	// Probe reports whether the directory or a named container exists.
	Probe(context.Context, string, string) (bool, error)
	// Delete removes a published copy. It fails while a restore reads it.
	Delete(context.Context, string, string) error
}

type opKind int

const (
	opClean opKind = iota
	opInspect
	opFill
	opRemove
)

// operation is the one piece of disk or PageBroker work that runs now.
type operation struct {
	kind     opKind
	cacheUID ktypes.UID
	cancel   context.CancelCauseFunc

	// Inspection.
	targets []inspection

	// Fill.
	contact       atomic.Int64
	snapshot      snapshotv1alpha1.NodeCacheSnapshot
	artifactUID   string
	transactionID string
	free          uint64

	// Removal: the confirmed Removing row.
	row snapshotv1alpha1.NodeCacheSnapshotStatus
}

// inspection names one copy to look at.
type inspection struct {
	uid string
	// snapshot is set while the copy is selected. Its content names the
	// directory and the containers.
	snapshot    *snapshotv1alpha1.NodeCacheSnapshot
	artifactUID string
	// container is set to check only the container that a restore did not find.
	container    string
	checkMissing bool
	// from is the state of the row when the inspection was planned. The
	// finding is recorded only while the row still shows it.
	from snapshotv1alpha1.NodeCacheCopyState
	// forFill marks the inspection that runs before a fill attempt.
	forFill bool
}

// outcome is what an operation reports to Run.
type outcome struct {
	op *operation
	// err is the failure of a cleanup, a removal or a fill.
	err error
	// findings holds the result of an inspection, by content UID.
	findings map[string]finding

	// Fill.
	published bool
	size      uint64
	// unknown means that the disk could not say how the fill ended.
	unknown bool
	// abortFailed means that PageBroker can still hold the fill.
	abortFailed bool
	// cause is why the fill was cancelled, if it was.
	cause error
	// at is when the operation ended.
	at time.Time
}

func (c *Controller) start(ctx context.Context, op *operation) {
	opCtx, cancel := context.WithCancelCause(ctx)
	op.cancel = cancel
	op.cacheUID = c.cacheUID
	if op.kind == opFill {
		op.contact.Store(c.lastRead.UnixNano())
		c.fill = op
	} else {
		c.local = op
	}
	go func() {
		defer cancel(nil)
		result := c.run(opCtx, op)
		result.op, result.at = op, c.clock.Now()
		c.done <- result
	}()
}

func (c *Controller) run(ctx context.Context, op *operation) outcome {
	switch op.kind {
	case opClean:
		cleanCtx, cancel := context.WithTimeout(ctx, cacheBrokerCallTimeout)
		defer cancel()
		return outcome{err: c.broker.Clean(cleanCtx, uuid.NewString())}
	case opInspect:
		findings := make(map[string]finding, len(op.targets))
		for _, target := range op.targets {
			if ctx.Err() != nil {
				break
			}
			found := c.inspect(ctx, target)
			findings[target.uid] = found
			// Release the local worker after one timeout, even for a full table.
			if errors.Is(found.err, errInspectionTimeout) {
				break
			}
		}
		return outcome{findings: findings}
	case opFill:
		return c.runFill(ctx, op)
	default:
		return c.deleteCopy(ctx, op)
	}
}

// receive takes the result of an operation that ended. It updates what the
// controller remembers. The next pass records the result in the status.
func (c *Controller) receive(ctx context.Context, result outcome) {
	op := result.op
	if op.kind == opFill {
		c.fill = nil
	} else {
		c.local = nil
	}
	switch op.kind {
	case opClean:
		c.cleaned = result.err == nil
		c.settle(ctx, opClean, cacheCleanKey, cacheCleanKey, result.err, result.at)
		return
	case opFill:
		if result.abortFailed {
			// Clean before the next fill, as after a restart.
			c.cleaned = false
		}
	}
	if op.cacheUID != c.cacheUID {
		// The work belongs to a node cache object that is gone.
		return
	}
	switch op.kind {
	case opRemove:
		c.settle(ctx, opRemove, "delete/"+op.row.ContentUID, op.row.ContentUID, result.err, result.at)
	case opInspect:
		for _, target := range op.targets {
			found, inspected := result.findings[target.uid]
			if !inspected {
				continue
			}
			// A fill attempt fails on a destination that the agent cannot read.
			if found.state == copyUnknown || found.state == copyUnreadable && !target.forFill {
				c.settle(ctx, opInspect, "probe/"+target.uid, target.uid, cmp.Or(found.err, errCacheUnavailable), result.at)
				continue
			}
			c.settle(ctx, opInspect, "probe/"+target.uid, target.uid, nil, result.at)
			switch {
			case target.checkMissing:
				if found.state == copyPresent && c.missing[target.uid] == target.container {
					delete(c.missing, target.uid)
				}
			case target.from != snapshotv1alpha1.NodeCacheCopyFilling && !target.forFill && found.state != copyPresent:
				c.absent[target.uid] = true
			}
		}
	}
	c.finished = append(c.finished, result)
}

// Apply the result only to the row that authorized the operation.
func (c *Controller) applyResult(next *snapshotv1alpha1.SnapshotNodeCache, result *outcome, now time.Time) {
	switch result.op.kind {
	case opFill:
		c.applyFillResult(next, result, now)
	case opRemove:
		row := cacheRow(next, result.op.row.ContentUID)
		if result.err == nil && cacheRowsEqual(row, &result.op.row) {
			dropRow(next, row.ContentUID)
		}
	case opInspect:
		for _, target := range result.op.targets {
			if found, inspected := result.findings[target.uid]; inspected {
				applyFinding(next, target, found, now)
			}
		}
	}
}

// applyFinding changes a row as the disk says.
func applyFinding(next *snapshotv1alpha1.SnapshotNodeCache, target inspection, found finding, now time.Time) {
	row := cacheRow(next, target.uid)
	var state snapshotv1alpha1.NodeCacheCopyState
	if row != nil {
		state = row.State
	}
	if state != target.from || found.state == copyUnknown {
		return
	}
	selected := cacheSelection(next, target.uid)
	if target.snapshot != nil && selected != nil && (target.snapshot.ArtifactUID != selected.ArtifactUID || target.snapshot.ContentName != selected.ContentName) {
		return
	}
	if row != nil && target.artifactUID != "" && target.artifactUID != cacheRowArtifactUID(row) {
		return
	}
	present := found.state == copyPresent
	switch state {
	case snapshotv1alpha1.NodeCacheCopyReady:
		// A restore did not find a container of this copy.
		if found.state == copyAbsent {
			missing := *row
			missing.State = snapshotv1alpha1.NodeCacheCopyFailed
			missing.Reason = snapshotv1alpha1.NodeCacheCopyMissing
			missing.ArtifactUID = cacheRowArtifactUID(row)
			missing.Size = nil
			missing.Message = "a restore found no local copy"
			setRow(next, missing)
		}
	case snapshotv1alpha1.NodeCacheCopyFilling:
		recoverFill(next, row, selected, found, now)
	case snapshotv1alpha1.NodeCacheCopyFailed:
		// A missing copy that is no longer selected. PageBroker deletes what
		// is left of it.
		switch {
		case selected != nil || found.state == copyUnreadable:
		case present:
			setRow(next, readyRow(*row, found.artifactUID, found.size))
		default:
			dropRow(next, target.uid)
		}
	default:
		// A selected copy that is on disk already needs no fill.
		if row == nil && len(next.Status.Snapshots) >= snapshotv1alpha1.NodeCacheMaxSnapshots {
			return
		}
		if present && selected != nil && selected.ArtifactUID == found.artifactUID {
			setRow(next, readyRow(snapshotv1alpha1.NodeCacheSnapshotStatus{ContentUID: target.uid}, found.artifactUID, found.size))
		}
	}
}

// A fill can publish before the agent loses its reply or sees a withdrawal.
func recoverFill(next *snapshotv1alpha1.SnapshotNodeCache, row *snapshotv1alpha1.NodeCacheSnapshotStatus,
	selected *snapshotv1alpha1.NodeCacheSnapshot, found finding, now time.Time,
) {
	switch {
	case found.state == copyPresent:
		setRow(next, readyRow(*row, found.artifactUID, found.size))
	case found.state == copyUnreadable:
		return
	case selected == nil:
		dropRow(next, row.ContentUID)
	case found.state == copyBlocked:
		setRow(next, *failedRow(*selected, row, errCacheInvalidCopy, now))
	default:
		setRow(next, *failedRow(*selected, row, errCacheInterrupted, now))
	}
}

// cacheRetryDelay returns the wait after local work failed.
func cacheRetryDelay(kind opKind, failures int) time.Duration {
	switch kind {
	case opRemove:
		// A restore can read a copy for a long time. The delay grows in
		// steps of one second.
		return time.Duration(min(failures, cacheRemovalRetryMaxSteps)) * cacheRetryInterval
	case opClean:
		// PageBroker is not ready. The delay doubles up to one minute.
		return min(cacheProbeRetryInterval<<min(failures-1, 4), cacheCleanRetryMax)
	default:
		return cacheProbeRetryInterval
	}
}

// settle logs the result of local work. After a failure at the given time, it
// delays the next try.
func (c *Controller) settle(ctx context.Context, kind opKind, operation, key string, err error, at time.Time) {
	c.report(ctx, operation, err)
	if err == nil {
		delete(c.failures, key)
		delete(c.notBefore, key)
		return
	}
	c.failures[key]++
	c.notBefore[key] = at.Add(cacheRetryDelay(kind, c.failures[key]))
}

// report logs a failure once, and its recovery once.
func (c *Controller) report(ctx context.Context, operation string, err error) {
	message := ""
	if err != nil {
		message = err.Error()
	}
	if c.reported[operation] == message {
		return
	}
	if err != nil {
		c.reported[operation] = message
		log.FromContext(ctx).Error(err, "Node cache operation failed", "operation", operation)
		return
	}
	delete(c.reported, operation)
	log.FromContext(ctx).Info("Node cache operation recovered", "operation", operation)
}

func (c *Controller) due(key string, now time.Time) bool { return !now.Before(c.notBefore[key]) }
