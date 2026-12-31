// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"cmp"
	"context"
	"errors"
	"time"

	"github.com/ai-dynamo/snapshot/agent/pkg/artifact"
	"github.com/ai-dynamo/snapshot/api/storage/coordination"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/google/uuid"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

type commitFailure struct {
	contentUID, artifactUID, grantUID string
	err                               error
	at                                time.Time
}

// A late reply only applies to the same directory while it is still Filling.
func fillingRow(obj *snapshotv1alpha1.SnapshotNodeCache, contentUID, artifactUID, grantUID string) *snapshotv1alpha1.NodeCacheSnapshotStatus {
	row := cacheRow(obj, contentUID)
	if obj.Status.LastGrantUID != grantUID || row == nil || row.State != snapshotv1alpha1.NodeCacheCopyFilling || cacheRowArtifactUID(row) != artifactUID {
		return nil
	}
	return row
}

func (op *operation) matchesGrant(obj *snapshotv1alpha1.SnapshotNodeCache) bool {
	return cacheGrantMatches(obj, op.snapshot) && obj.Spec.Source.GrantUID == op.grantUID
}

// The operator grants each attempt separately.
func (c *Controller) fillCandidate(next *snapshotv1alpha1.SnapshotNodeCache) (*snapshotv1alpha1.NodeCacheSnapshot, uint64) {
	grant := freshGrant(next)
	if c.fill != nil || grant == nil {
		return nil, 0
	}
	row := cacheRow(next, grant.ContentUID)
	if row == nil && len(next.Status.Snapshots) >= snapshotv1alpha1.NodeCacheMaxSnapshots {
		return nil, 0
	}
	if row != nil && row.State != snapshotv1alpha1.NodeCacheCopyPending {
		return nil, 0
	}
	for i := range next.Status.Snapshots {
		// One fill at a time. A Filling row waits for its result.
		if next.Status.Snapshots[i].State == snapshotv1alpha1.NodeCacheCopyFilling {
			return nil, 0
		}
	}
	free, err := cacheFreeBytes(next, c.maxSize)
	if err != nil {
		return nil, 0
	}
	return grant, free
}

// Record Filling before starting the worker.
func (c *Controller) onFillGranted(next *snapshotv1alpha1.SnapshotNodeCache, grant *snapshotv1alpha1.NodeCacheSnapshot, free uint64) *operation {
	row := cacheRow(next, grant.ContentUID)
	next.Status.LastGrantUID = next.Spec.Source.GrantUID
	if free == 0 {
		// A size refusal does not consume an attempt.
		setRow(next, *refusedRow(*grant, row))
		return nil
	}
	delete(c.failures, grant.ContentUID)
	started := cachePending(*grant, row)
	started.State = snapshotv1alpha1.NodeCacheCopyFilling
	started.ArtifactUID = grant.ArtifactUID
	setRow(next, *started)
	return &operation{
		kind: opFill, grantUID: next.Status.LastGrantUID, snapshot: *grant.DeepCopy(),
		free: free, transactionID: uuid.NewString(),
	}
}

func (c *Controller) onFillFinished(next *snapshotv1alpha1.SnapshotNodeCache, result *outcome) {
	op := result.op
	row := fillingRow(next, op.snapshot.ContentUID, op.snapshot.ArtifactUID, op.grantUID)
	if row == nil {
		return
	}
	switch {
	case result.fill == fillPublished:
		*row = readyRow(*row, cacheRowArtifactUID(row), result.size)
	case cacheSelection(next, op.snapshot.ContentUID) == nil:
		dropRow(next, row.ContentUID)
	case result.fill == fillCancelled || !op.matchesGrant(next):
		pending := cachePending(op.snapshot, row)
		setRow(next, *pending)
	case errors.Is(result.err, errCacheSizeLimit):
		if free, err := cacheFreeBytes(next, c.maxSize); err == nil && free > op.free {
			// A removal freed room during the fill. The copy can fit now.
			setRow(next, *cachePending(op.snapshot, row))
		} else {
			setRow(next, *refusedRow(op.snapshot, row))
		}
	default:
		setRow(next, *failedRow(op.snapshot, row, result.err, result.at))
	}
}

func (target inspection) recoverFill(next *snapshotv1alpha1.SnapshotNodeCache, row *snapshotv1alpha1.NodeCacheSnapshotStatus,
	selected *snapshotv1alpha1.NodeCacheSnapshot, found finding, now time.Time,
) {
	switch {
	case found.State == CopyPresent:
		*row = readyRow(*row, cacheRowArtifactUID(row), found.Size)
	case selected == nil:
		dropRow(next, row.ContentUID)
	case found.State == CopyBlocked:
		setRow(next, *failedRow(*selected, row, errCacheInvalidCopy, now))
	case target.commitFailure == nil:
		setRow(next, *failedRow(*selected, row, errCacheInterrupted, now))
	case errors.Is(target.commitFailure.err, errCacheWithdrawn) || !cacheGrantMatches(next, *selected) || next.Spec.Source.GrantUID != target.commitFailure.grantUID:
		setRow(next, *cachePending(*selected, row))
	default:
		setRow(next, *failedRow(*selected, row, target.commitFailure.err, target.commitFailure.at))
	}
}

func (op *operation) contactRemaining(now time.Time) time.Duration {
	return cacheContactWindow - now.Sub(time.Unix(0, op.contact.Load()))
}

// A blocked API read must not extend the grant or the attempt deadline.
func (c *Controller) watchFill(ctx context.Context, op *operation, deadline time.Time) {
	for {
		wait, err := c.checkDeadline(ctx, op, deadline)
		if err != nil {
			return
		}
		timer := c.clock.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C():
		}
	}
}

// runFill owns the attempt deadline, including source resolution.
func (c *Controller) runFill(ctx context.Context, op *operation) outcome {
	logger := log.FromContext(ctx).WithValues("contentUID", op.snapshot.ContentUID, "transactionID", op.transactionID)
	logger.Info("Node cache fill started", "freeBytes", op.free)
	deadline := op.startedAt.Add(c.attemptTimeout)
	if earlier, ok := ctx.Deadline(); ok && earlier.Before(deadline) {
		deadline = earlier
	}
	go c.watchFill(ctx, op, deadline)

	result := c.transferCopy(ctx, op, deadline)
	switch result.fill {
	case fillPublished:
		logger.Info("Node cache fill ended", "reason", "published", "size", result.size)
	case fillCancelled:
		logger.Info("Node cache fill ended", "reason", "stopped")
	case fillFailed:
		logger.Error(result.err, "Node cache fill ended")
	case fillUncertain:
		logger.Info("Node cache fill needs recovery")
	}
	return result
}

func (c *Controller) transferCopy(ctx context.Context, op *operation, deadline time.Time) outcome {
	request, err := c.fillRequest(ctx, op)
	if _, expired := c.checkDeadline(ctx, op, deadline); expired != nil {
		return failedFill(ctx, expired)
	}
	if err != nil {
		return failedFill(ctx, err)
	}
	request.Lifetime = deadline.Sub(c.clock.Now())
	if request.Lifetime <= 0 {
		return failedFill(ctx, context.DeadlineExceeded)
	}
	size, err := c.broker.Stage(ctx, request)
	if err != nil {
		// These Stage replies rule out an active transfer. A lost reply does not.
		rejected := errors.Is(err, errCacheSizeLimit) || errors.Is(err, errCacheDiskFull) || errors.Is(err, errCacheCopyExists)
		result := c.abort(ctx, op, err, false)
		if rejected {
			result.abortFailed = false
		}
		return result
	}
	err = c.checkCapacity(op, size)
	if err == nil {
		_, err = c.checkDeadline(ctx, op, deadline)
	}
	commitAttempted := err == nil
	if commitAttempted {
		err = c.broker.Commit(ctx, op.transactionID)
		if err == nil {
			return outcome{fill: fillPublished, size: size}
		}
	}
	return c.abort(ctx, op, err, commitAttempted)
}

// Contact loss takes precedence when both deadlines expire together.
func (c *Controller) checkDeadline(ctx context.Context, op *operation, deadline time.Time) (time.Duration, error) {
	now := c.clock.Now()
	contact := op.contactRemaining(now)
	if contact <= 0 {
		op.cancel(errCacheWithdrawn)
	} else if !now.Before(deadline) {
		op.cancel(context.DeadlineExceeded)
	}
	return min(contact, deadline.Sub(now)), context.Cause(ctx)
}

func failedFill(ctx context.Context, err error) outcome {
	cause := context.Cause(ctx)
	switch {
	case errors.Is(cause, errCacheWithdrawn), errors.Is(cause, errCacheShutdown), errors.Is(cause, context.Canceled):
		return outcome{fill: fillCancelled}
	case errors.Is(cause, context.DeadlineExceeded):
		err = context.DeadlineExceeded
	}
	return outcome{fill: fillFailed, err: cacheSafeFailure(err)}
}

// Only a lost Commit can leave a new publication behind.
func (c *Controller) abort(ctx context.Context, op *operation, err error, commitAttempted bool) outcome {
	abortCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cacheBrokerCallTimeout)
	defer cancel()
	abortErr := c.broker.Abort(abortCtx, op.transactionID)
	if abortErr != nil {
		logCacheBackendFailure(ctx, "Node cache abort failed", abortErr, "contentUID", op.snapshot.ContentUID)
	}
	// A released transaction says nothing about publication. Reconcile the
	// Filling row through the same inspection used after an agent restart.
	if commitAttempted {
		return outcome{fill: fillUncertain, err: cacheSafeFailure(cmp.Or(context.Cause(ctx), err)), abortFailed: abortErr != nil}
	}
	result := failedFill(ctx, err)
	result.abortFailed = abortErr != nil
	return result
}

// Use the last acknowledged sizes. Commit never reads the grant from the API.
func (c *Controller) checkCapacity(op *operation, size uint64) error {
	obj := c.view.object.Load()
	if obj == nil || obj.UID != op.cacheUID || !op.matchesGrant(obj) {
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
	request := FillRequest{TransactionID: op.transactionID, ContentUID: op.snapshot.ContentUID, ArtifactUID: op.snapshot.ArtifactUID, FreeBytes: op.free}
	content, err := c.readContent(ctx, op.snapshot.ContentName)
	if err != nil {
		return request, errCacheUnavailable
	}
	if string(content.UID) != op.snapshot.ContentUID || !content.DeletionTimestamp.IsZero() || !snapshotv1alpha1.IsPodSnapshotContentSucceeded(content) {
		return request, errCacheUnavailable
	}
	artifactUID, importedContainer, err := cacheContentIdentity(content)
	if err != nil || artifactUID != op.snapshot.ArtifactUID {
		return request, errCacheUnavailable
	}
	var containers []string
	if content.IsImported() {
		containers = []string{importedContainer}
	} else {
		containers = content.Spec.Source.PodRef.Containers
	}
	if len(containers) == 0 {
		return request, errCacheInvalidCopy
	}
	seen := make(map[string]bool, len(containers))
	request.Sources = make([]snapshotv1alpha1.PublishedContainerArtifact, len(containers))
	for i, name := range containers {
		if artifact.ValidatePathElement("container", name) != nil || seen[name] {
			return request, errCacheInvalidCopy
		}
		seen[name] = true
		request.Sources[i].ContainerName = name
	}
	if content.Spec.Storage == nil {
		// Content without a store binding is in the default PVC store.
		if content.Status.Storage != nil || content.IsImported() {
			return request, errCacheUnavailable
		}
		return request, nil
	}
	if err := fillPublications(content, &request); err != nil {
		return request, err
	}
	return request, nil
}

// Match each container to one publication in the order expected by PageBroker.
func fillPublications(content *snapshotv1alpha1.PodSnapshotContent, request *FillRequest) error {
	if content.Status.Storage == nil || content.Spec.Storage.StoreID == "" {
		return errCacheUnavailable
	}
	publications := make(map[string]snapshotv1alpha1.PublishedContainerArtifact)
	for _, published := range content.Status.Storage.Artifacts {
		if _, exists := publications[published.ContainerName]; exists || published.ContainerName == "" || published.ArtifactHandle == "" {
			return errCacheUnavailable
		}
		publications[published.ContainerName] = published
	}
	if len(publications) != len(request.Sources) {
		return errCacheUnavailable
	}
	for i, source := range request.Sources {
		published, ok := publications[source.ContainerName]
		if !ok || coordination.ValidateBinding(content.Spec.Storage.StoreID, request.ArtifactUID, source.ContainerName) != nil {
			return errCacheUnavailable
		}
		request.Sources[i] = published
	}
	request.Binding = content.Spec.Storage.DeepCopy()
	return nil
}
