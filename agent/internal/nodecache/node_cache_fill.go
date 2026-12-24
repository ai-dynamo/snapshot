// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"
	"errors"
	"time"

	"github.com/ai-dynamo/snapshot/api/storage/coordination"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/google/uuid"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

// confirmStart settles a fill whose Filling row was written without a reply. The
// object now says whether the write was applied.
func (c *Controller) confirmStart(ctx context.Context, obj *snapshotv1alpha1.SnapshotNodeCache) {
	op := c.unconfirmed
	c.unconfirmed = nil
	if op == nil || c.fill != nil {
		return
	}
	row := cacheRow(obj, op.snapshot.ContentUID)
	if row == nil || row.State != snapshotv1alpha1.NodeCacheCopyFilling || cacheRowArtifactUID(row) != op.artifactUID {
		return
	}
	if cacheGrantMatches(obj, op.snapshot) {
		c.start(ctx, op)
		return
	}
	// The source was withdrawn before the fill started. This costs no attempt.
	c.finished = append(c.finished, outcome{op: op, cause: errCacheWithdrawn})
}

// fillCandidate returns the granted copy when a fill attempt can start now.
func (c *Controller) fillCandidate(next *snapshotv1alpha1.SnapshotNodeCache, now time.Time) *snapshotv1alpha1.NodeCacheSnapshot {
	grant := cacheGrant(next)
	if grant == nil || grant.ArtifactUID == "" {
		return nil
	}
	if c.fill != nil || c.unconfirmed != nil || !c.cleaned {
		return nil
	}
	if !c.broker.StoreReady() || !c.due(grant.ContentUID, now) {
		return nil
	}
	row := cacheRow(next, grant.ContentUID)
	if row != nil && (row.State != snapshotv1alpha1.NodeCacheCopyPending || now.Before(cacheRetryAt(row))) {
		return nil
	}
	if row == nil && len(next.Status.Snapshots) >= snapshotv1alpha1.NodeCacheMaxSnapshots {
		return nil
	}
	for i := range next.Status.Snapshots {
		// One fill at a time. A Filling row waits for its result.
		if next.Status.Snapshots[i].State == snapshotv1alpha1.NodeCacheCopyFilling {
			return nil
		}
	}
	return grant
}

// Use a destination check only for the same grant in this pass.
func (c *Controller) prefill(grant *snapshotv1alpha1.NodeCacheSnapshot) (finding, bool) {
	for i := range c.finished {
		if c.finished[i].op.kind != opInspect {
			continue
		}
		for _, target := range c.finished[i].op.targets {
			if target.forFill && target.uid == grant.ContentUID && target.snapshot.ArtifactUID == grant.ArtifactUID && target.snapshot.ContentName == grant.ContentName {
				return c.finished[i].findings[target.uid], true
			}
		}
	}
	return finding{}, false
}

// admitFill records Filling for the granted copy and returns its fill. It
// returns nil when no attempt starts now.
func (c *Controller) admitFill(next *snapshotv1alpha1.SnapshotNodeCache, now time.Time) *operation {
	grant := c.fillCandidate(next, now)
	if grant == nil {
		return nil
	}
	row := cacheRow(next, grant.ContentUID)
	free, err := cacheFreeBytes(next, c.maxSize)
	if err != nil {
		return nil
	}
	if free == 0 {
		// A size refusal does not consume an attempt.
		setRow(next, *refusedRow(*grant, row))
		return nil
	}
	found, inspected := c.prefill(grant)
	if !inspected || found.state == copyUnknown {
		return nil
	}
	if found.artifactUID != "" && found.artifactUID != grant.ArtifactUID {
		return nil
	}
	if found.state != copyAbsent {
		// PageBroker never replaces what is at the destination.
		setRow(next, *failedRow(*grant, row, errCacheInvalidCopy, now))
		return nil
	}
	started := cachePending(*grant, row)
	started.State = snapshotv1alpha1.NodeCacheCopyFilling
	started.ArtifactUID = grant.ArtifactUID
	setRow(next, *started)
	return &operation{
		kind: opFill, snapshot: *grant.DeepCopy(), artifactUID: started.ArtifactUID,
		free: free, transactionID: uuid.NewString(),
	}
}

func (c *Controller) applyFillResult(next *snapshotv1alpha1.SnapshotNodeCache, result *outcome, now time.Time) {
	op := result.op
	row := cacheRow(next, op.snapshot.ContentUID)
	if row == nil || row.State != snapshotv1alpha1.NodeCacheCopyFilling || cacheRowArtifactUID(row) != op.artifactUID || result.unknown {
		// An inspection decides a fill whose end is not known.
		return
	}

	switch {
	case result.published:
		// A copy that is no longer selected is removed on the next pass.
		setRow(next, readyRow(*row, op.artifactUID, result.size))
	case cacheSelection(next, op.snapshot.ContentUID) == nil:
		dropRow(next, row.ContentUID)
	case result.stopped():
		// A cancellation costs no attempt.
		setRow(next, *cachePending(op.snapshot, row))
	case errors.Is(result.err, errCacheSizeLimit):
		if free, err := cacheFreeBytes(next, c.maxSize); err == nil && free > op.free {
			// A removal freed room during the fill. The copy can fit now.
			setRow(next, *cachePending(op.snapshot, row))
		} else {
			setRow(next, *refusedRow(op.snapshot, row))
		}
	default:
		setRow(next, *failedRow(op.snapshot, row, result.err, now))
	}
}

func (op *operation) contactRemaining(now time.Time) time.Duration {
	return cacheContactWindow - now.Sub(time.Unix(0, op.contact.Load()))
}

// A blocked API read must not extend the grant or the attempt deadline.
func (c *Controller) watchFill(ctx context.Context, op *operation, deadline time.Time) {
	for {
		now := c.clock.Now()
		remaining := op.contactRemaining(now)
		if remaining <= 0 {
			op.cancel(errCacheWithdrawn)
			return
		}
		if !now.Before(deadline) {
			op.cancel(context.DeadlineExceeded)
			return
		}
		timer := c.clock.NewTimer(min(remaining, deadline.Sub(now)))
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C():
		}
	}
}

// runFill stages and publishes one copy. The fill ends when its grant is
// withdrawn, when the attempt timeout expires, or when the agent stops.
func (c *Controller) runFill(ctx context.Context, op *operation) outcome {
	logger := log.FromContext(ctx).WithValues("contentUID", op.snapshot.ContentUID, "transactionID", op.transactionID)
	logger.Info("Node cache fill started", "freeBytes", op.free)
	deadline := c.clock.Now().Add(c.attemptTimeout)
	if earlier, ok := ctx.Deadline(); ok && earlier.Before(deadline) {
		deadline = earlier
	}
	go c.watchFill(ctx, op, deadline)

	request, err := c.fillRequest(ctx, op)
	if err == nil {
		err = c.checkDeadline(ctx, op, deadline)
	}
	if err != nil {
		return failedFill(ctx, op, err)
	}

	request.Lifetime = deadline.Sub(c.clock.Now())
	if request.Lifetime <= 0 {
		return failedFill(ctx, op, context.DeadlineExceeded)
	}
	size, err := c.broker.Stage(ctx, request)
	if err == nil {
		err = c.checkCapacity(op, size)
	}
	if err == nil {
		err = c.checkDeadline(ctx, op, deadline)
	}
	commitAttempted := err == nil
	if commitAttempted {
		err = c.broker.Commit(ctx, op.transactionID)
		if err == nil {
			logger.Info("Node cache fill ended", "reason", "published", "size", size)
			return outcome{published: true, size: size}
		}
	}
	result := failedFill(ctx, op, err)
	uncertain := commitAttempted || errors.Is(err, errCacheConflict)
	return c.abort(ctx, op, request.Containers, result, uncertain)
}

func (c *Controller) checkDeadline(ctx context.Context, op *operation, deadline time.Time) error {
	now := c.clock.Now()
	if op.contactRemaining(now) <= 0 {
		op.cancel(errCacheWithdrawn)
	}
	if !now.Before(deadline) {
		op.cancel(context.DeadlineExceeded)
	}
	return context.Cause(ctx)
}

func (result *outcome) stopped() bool {
	return errors.Is(result.cause, errCacheWithdrawn) || errors.Is(result.cause, errCacheShutdown) || errors.Is(result.cause, context.Canceled)
}

func failedFill(ctx context.Context, op *operation, err error) outcome {
	logger := log.FromContext(ctx).WithValues("contentUID", op.snapshot.ContentUID, "transactionID", op.transactionID)
	result := outcome{cause: context.Cause(ctx)}
	if errors.Is(result.cause, context.DeadlineExceeded) {
		err = context.DeadlineExceeded
	}
	result.err = cacheSafeFailure(err)
	if result.stopped() {
		logger.Info("Node cache fill ended", "reason", "stopped")
	} else {
		logger.Error(result.err, "Node cache fill ended")
	}
	return result
}

func (c *Controller) abort(ctx context.Context, op *operation, containers []string, result outcome, uncertain bool) outcome {
	abortCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cacheBrokerCallTimeout)
	defer cancel()
	if abortErr := c.broker.Abort(abortCtx, op.transactionID); abortErr != nil {
		logCacheBackendFailure(ctx, "Node cache abort failed", abortErr, "contentUID", op.snapshot.ContentUID)
		// A cleanup failure cannot change a known refusal into an interruption.
		result.abortFailed = true
		result.unknown = uncertain
		return result
	}
	if uncertain {
		// Commit can publish the copy before its reply is lost.
		switch found := inspectCopy(abortCtx, c.basePath, op.artifactUID, containers); found.state {
		case copyPresent:
			result.published, result.size = true, found.size
		case copyAbsent, copyBlocked:
		default:
			result.unknown = true
		}
	}
	return result
}

// Use the last acknowledged sizes. Commit never reads the grant from the API.
func (c *Controller) checkCapacity(op *operation, size uint64) error {
	obj := c.view.object.Load()
	if obj == nil || obj.UID != op.cacheUID || !cacheGrantMatches(obj, op.snapshot) {
		op.cancel(errCacheWithdrawn)
		return errCacheWithdrawn
	}
	free, err := cacheFreeBytes(obj, c.maxSize)
	if err != nil {
		return err
	}
	if size > min(free, op.free) {
		return errCacheSizeLimit
	}
	return nil
}

// fillRequest reads the content of the copy and names its artifacts.
func (c *Controller) fillRequest(ctx context.Context, op *operation) (FillRequest, error) {
	request := FillRequest{TransactionID: op.transactionID, ArtifactUID: op.artifactUID, FreeBytes: op.free}
	content := &snapshotv1alpha1.PodSnapshotContent{}
	readCtx, cancel := context.WithTimeout(ctx, cacheReadTimeout)
	defer cancel()
	if err := c.client.Get(readCtx, client.ObjectKey{Name: op.snapshot.ContentName}, content); err != nil {
		return request, errCacheUnavailable
	}
	if string(content.UID) != op.snapshot.ContentUID || !content.DeletionTimestamp.IsZero() || !snapshotv1alpha1.IsPodSnapshotContentSucceeded(content) {
		return request, errCacheUnavailable
	}
	artifactUID, containers, err := cacheContentIdentity(content)
	if err != nil || artifactUID != op.artifactUID {
		return request, errCacheUnavailable
	}
	request.Containers = append([]string(nil), containers...)
	if content.Spec.Storage == nil {
		// Content without a store binding is in the default PVC store.
		if content.Status.Storage != nil || content.IsImported() {
			return request, errCacheUnavailable
		}
		return request, nil
	}
	if content.Status.Storage == nil || content.Spec.Storage.StoreID == "" {
		return request, errCacheUnavailable
	}
	publications := make(map[string]snapshotv1alpha1.PublishedContainerArtifact)
	for _, published := range content.Status.Storage.Artifacts {
		if _, exists := publications[published.ContainerName]; exists || published.ContainerName == "" || published.ArtifactHandle == "" {
			return request, errCacheUnavailable
		}
		publications[published.ContainerName] = published
	}
	if len(publications) != len(containers) {
		return request, errCacheUnavailable
	}
	for _, container := range containers {
		published, ok := publications[container]
		if !ok || coordination.ValidateBinding(content.Spec.Storage.StoreID, artifactUID, container) != nil {
			return request, errCacheUnavailable
		}
		request.Publications = append(request.Publications, published)
	}
	request.Binding = content.Spec.Storage.DeepCopy()
	return request, nil
}
