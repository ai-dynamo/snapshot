// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	ktypes "k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

// FillRequest names what PageBroker copies into the node cache.
type FillRequest struct {
	TransactionID, ContentUID, ArtifactUID string
	Binding                                *snapshotv1alpha1.CheckpointStorageBinding
	Sources                                []snapshotv1alpha1.PublishedContainerArtifact
	FreeBytes                              uint64
	Lifetime                               time.Duration
}

// Broker owns staging and publication. Abort also succeeds for an unknown transaction.
type Broker interface {
	// StoreReady reports that the snapshot stores are known.
	StoreReady() bool
	// Clean cancels and removes the fills of an earlier run.
	Clean(context.Context) error
	ResetNodeCache(context.Context) error
	// Inspect reports ownership and size for one directory.
	Inspect(context.Context, string) (CopyStatus, error)
	// Delete removes a published copy. It fails while a restore reads it.
	Delete(context.Context, string) error
	// Stage downloads a copy to a private directory and returns its size.
	Stage(context.Context, FillRequest) (uint64, error)
	// Commit publishes a staged copy in one step.
	Commit(context.Context, string) error
	Abort(context.Context, string) error
}

var errCacheReplaced = errors.New("node cache object replaced or deleted")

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
	reset    bool
	cancel   context.CancelCauseFunc

	// Inspection.
	target *inspection

	// Fill.
	startedAt     time.Time
	contact       atomic.Int64
	snapshot      snapshotv1alpha1.NodeCacheSnapshot
	grantUID      string
	transactionID string
	free          uint64

	// Removal uses the confirmed Removing row.
	row snapshotv1alpha1.NodeCacheSnapshotStatus
}

type inspectionPurpose int

const (
	resolveFill inspectionPurpose = iota
	recoverWithdrawnCopy
)

// inspection names one copy to look at.
type inspection struct {
	commitFailure *commitFailure
	withdrawnRow  *snapshotv1alpha1.NodeCacheSnapshotStatus
	uid           string
	purpose       inspectionPurpose
	// snapshot is set while the copy is selected. Its content names the
	// source and the containers.
	snapshot    *snapshotv1alpha1.NodeCacheSnapshot
	artifactUID string
	// from is the state of the row when the inspection was planned. The
	// finding is recorded only while the row still shows it.
	from snapshotv1alpha1.NodeCacheCopyState
}

type fillOutcome int

const (
	// fillUncertain means the worker could not determine whether a copy was published.
	fillUncertain fillOutcome = iota
	fillPublished
	fillFailed
	fillCancelled
)

// outcome is what an operation reports to Run.
type outcome struct {
	op *operation
	// err is the failure of a cleanup, a removal or a fill.
	err   error
	found finding

	size uint64
	fill fillOutcome
	// Cleanup must confirm that a previous transfer has stopped before the next fill.
	abortFailed bool
	// at is when the operation ended.
	at time.Time
}

func (c *Controller) startOperation(ctx context.Context, op *operation) {
	opCtx, cancel := context.WithCancelCause(ctx)
	op.cancel = cancel
	op.cacheUID = c.cacheUID
	if op.kind == opFill {
		op.startedAt = c.clock.Now()
		op.contact.Store(c.lastRead.UnixNano())
		c.commitFailure = nil
		c.fill = op
	} else {
		c.local = op
	}
	go func() {
		defer cancel(nil)
		result := c.runOperation(opCtx, op)
		result.op, result.at = op, c.clock.Now()
		c.done <- result
	}()
}

// A reset belongs to one live object. Draining a failed Abort on an
// initialized cache must leave all published copies in place.
func (c *Controller) clean(ctx context.Context, op *operation) error {
	drainCtx, cancel := context.WithTimeout(ctx, cacheBrokerCallTimeout)
	err := c.broker.Clean(drainCtx)
	cancel()
	if err != nil {
		return fmt.Errorf("drain node cache fills: %w", err)
	}
	if !op.reset {
		return nil
	}
	obj, err := c.read(ctx)
	if err != nil {
		return fmt.Errorf("confirm node cache before reset: %w", err)
	}
	if obj == nil || obj.UID != op.cacheUID {
		return errCacheReplaced
	}
	if obj.Status.Initialized {
		return nil
	}
	resetCtx, stop := context.WithTimeout(ctx, cacheBrokerCallTimeout)
	defer stop()
	if err := c.broker.ResetNodeCache(resetCtx); err != nil {
		return fmt.Errorf("reset node cache %s/%s: %w", c.node, op.cacheUID, err)
	}
	return nil
}

func (c *Controller) runOperation(ctx context.Context, op *operation) outcome {
	switch op.kind {
	case opClean:
		return outcome{err: c.clean(ctx, op)}
	case opInspect:
		return outcome{found: c.inspect(ctx, op.target)}
	case opFill:
		return c.runFill(ctx, op)
	default:
		return c.deleteCopy(ctx, op)
	}
}

// Release the worker now. The next pass applies its result to the latest object.
func (c *Controller) onOperationCompleted(ctx context.Context, result outcome) {
	op := result.op
	if op.kind == opFill {
		c.fill = nil
		if result.abortFailed {
			// Clean before the next fill, even if the cache object changed.
			c.cleaned = false
		}
	} else {
		c.local = nil
	}
	if op.cacheUID != c.cacheUID {
		return
	}
	if op.kind == opClean {
		if result.err == nil {
			c.cleaned = true
		}
		c.recordLocalResult(ctx, opClean, cacheCleanKey, result.err, result.at, nil)
		return
	}
	switch op.kind {
	case opFill:
		// Leave uncertain results in Filling until inspection settles them.
		if result.fill == fillUncertain {
			if result.err != nil {
				c.commitFailure = &commitFailure{op.snapshot.ContentUID, op.snapshot.ArtifactUID, op.grantUID, result.err, result.at}
			}
			return
		}
		c.finished = append(c.finished, action{kind: actionFillFinished, result: &result})
	case opRemove:
		c.recordLocalResult(ctx, opRemove, op.row.ContentUID, result.err, result.at, nil)
		if result.err == nil {
			c.finished = append(c.finished, action{kind: actionRemovalFinished, result: &result})
		}
	case opInspect:
		c.finished = append(c.finished, action{kind: actionCopyChecked, result: &result})
	}
}

func operationLabel(kind opKind, key string) string {
	if kind == opRemove {
		return "delete/" + key
	}
	if kind == opClean {
		return cacheCleanKey
	}
	return "probe/" + key
}

func (c *Controller) recordLocalResult(ctx context.Context, kind opKind, key string, err error, at time.Time, target *inspection) {
	if err == nil {
		delete(c.failures, key)
		return
	}
	log.FromContext(ctx).Error(err, "Node cache operation failed", "operation", operationLabel(kind, key))
	failure := localFailure{kind: kind}
	if target != nil {
		failure.purpose = target.purpose
	}
	c.failures[key] = failure
	if c.retryAt.IsZero() {
		c.retryAt = at.Add(cacheLocalRetryInterval)
	}
}

// report logs a failure once, and its recovery once.
func report(ctx context.Context, operation string, err error, lastError *string) {
	message := ""
	if err != nil {
		message = err.Error()
	}
	if *lastError == message {
		return
	}
	*lastError = message
	if err != nil {
		log.FromContext(ctx).Error(err, "Node cache operation failed", "operation", operation)
		return
	}
	log.FromContext(ctx).Info("Node cache operation recovered", "operation", operation)
}

func (c *Controller) deferredInspection(uid string, purpose inspectionPurpose) bool {
	failure, deferred := c.failures[uid]
	return deferred && failure.kind == opInspect && failure.purpose == purpose
}
