// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ai-dynamo/snapshot/agent/internal/localcopy"
	"github.com/ai-dynamo/snapshot/agent/pkg/artifact"
	"github.com/ai-dynamo/snapshot/api/storage/coordination"
	"github.com/google/uuid"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	ktypes "k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

// The physical UID must fit status.snapshots[].artifactUID.
const cacheArtifactUIDMaxLength = 36

type FillRequest struct {
	TransactionID, ArtifactUID string
	Binding                    *snapshotv1alpha1.CheckpointStorageBinding
	Publications               []snapshotv1alpha1.PublishedContainerArtifact
	Containers                 []string
	FreeBytes                  uint64
	Lifetime                   time.Duration
}

// The integration adapter maps PageBroker's typed wire failures to these agent-owned
// classifications. Unclassified backend errors are never copied into status.
// Abort succeeds for a transaction that PageBroker does not hold.
type Broker interface {
	// StoreReady reports that the resolver source has synchronized.
	StoreReady() bool
	Clean(context.Context, string) error
	Stage(context.Context, FillRequest) (uint64, error)
	Commit(context.Context, string) error
	Abort(context.Context, string) error
	Delete(context.Context, string, string) error
}

type cacheFill struct {
	artifactUID        string
	invalid            bool
	expectedContainers []string
	// Shutdown stops cleanup. Withdrawal only cancels the transfer.
	stop     context.Context
	cacheUID ktypes.UID
	snapshot snapshotv1alpha1.NodeCacheSnapshot
	// The confirmed Filling row anchors the final status update.
	started       *snapshotv1alpha1.NodeCacheSnapshotStatus
	transactionID string
	deadline      time.Time
	freeBytes     uint64
	cancel        context.CancelCauseFunc
}

type cacheWorkKind int

const (
	cacheWorkClean cacheWorkKind = iota
	cacheWorkProbe
	cacheWorkFill
	cacheWorkRemove
)

type cacheCapacity struct {
	free uint64
	err  error
}

type cacheWorkResult struct {
	owners      map[string]cacheProbeResult
	refusalFree uint64
	removal     *cacheRemoval
	kind        cacheWorkKind
	fill        *cacheFill
	probe       *cacheProbe
	inspection  cacheProbeResult
	size        uint64
	// An uncertain result needs inspection before another fill can start.
	published, uncertain bool
	// err is safe to report. cause records why the fill was cancelled.
	err, cause error
	errorType  string
}

func (c *Controller) startFill(ctx context.Context, fill *cacheFill) {
	fillCtx, cancel := context.WithCancelCause(context.WithoutCancel(ctx))
	fill.cancel = cancel
	fill.stop = ctx
	fill.deadline = c.clock.Now().Add(c.attemptTimeout)
	if deadline, ok := ctx.Deadline(); ok && deadline.Before(fill.deadline) {
		fill.deadline = deadline
	}
	c.fill = fill
	log.FromContext(ctx).Info("Node cache fill started", "contentUID", fill.snapshot.ContentUID, "transactionID", fill.transactionID, "freeBytes", fill.freeBytes)
	timer := c.clock.NewTimer(max(time.Nanosecond, fill.deadline.Sub(c.clock.Now())))
	go func() {
		defer timer.Stop()
		select {
		case <-timer.C():
			cancel(context.DeadlineExceeded)
		case <-fillCtx.Done():
		}
	}()
	go func() {
		result := c.runFill(fillCtx, fill)
		result.kind = cacheWorkFill
		result.fill = fill
		if cause := context.Cause(fillCtx); cause != nil {
			result.cause = cause
		}
		cancel(nil)
		c.results <- result
	}()
}

func (c *Controller) runFill(ctx context.Context, f *cacheFill) cacheWorkResult {
	result := cacheWorkResult{refusalFree: f.freeBytes}
	stageCalled, err := c.stageFill(ctx, f, &result)
	if err == nil {
		err = c.broker.Commit(ctx, f.transactionID)
		if err == nil {
			result.published = true
			return result
		}
		// Commit can publish the directory before its reply is lost.
		result.uncertain = true
	}
	if errors.Is(context.Cause(ctx), context.DeadlineExceeded) {
		err = context.DeadlineExceeded
	}
	result.err = cacheSafeFailure(err)
	result.errorType = fmt.Sprintf("%T", err)
	if errors.Is(err, errCacheWithdrawn) {
		result.cause = errCacheWithdrawn
	}
	if stageCalled && !c.abortFill(ctx, f) {
		result.uncertain = true
		return result
	}
	if result.uncertain || errors.Is(err, errCacheConflict) {
		c.resolveFillOutcome(ctx, f, &result)
	}
	return result
}

// Stage can fail after creating a transaction. The caller must still abort it.
func (c *Controller) stageFill(ctx context.Context, f *cacheFill, result *cacheWorkResult) (stageCalled bool, err error) {
	request, err := c.fillRequest(ctx, f)
	if f.invalid && !errors.Is(err, errCacheWithdrawn) {
		return false, errCacheInvalidCopy
	}
	if err != nil {
		return false, err
	}
	request.Lifetime = f.deadline.Sub(c.clock.Now())
	if request.Lifetime <= 0 {
		return false, context.DeadlineExceeded
	}
	stageCalled = true
	result.size, err = c.broker.Stage(ctx, request)
	if err != nil {
		return stageCalled, err
	}
	// The controller can recover another published copy while Stage runs.
	// Use its current accounting without fetching the assignment again.
	reply := make(chan cacheCapacity, 1)
	select {
	case c.capacityRequests <- reply:
		limit := <-reply
		if limit.err != nil {
			return stageCalled, limit.err
		} else if result.size > limit.free {
			result.refusalFree = limit.free
			return stageCalled, errCacheSizeLimit
		}
	case <-ctx.Done():
		return stageCalled, ctx.Err()
	}
	if !c.clock.Now().Before(f.deadline) {
		return stageCalled, context.DeadlineExceeded
	}
	if ctx.Err() != nil {
		return stageCalled, context.Cause(ctx)
	}
	return stageCalled, nil
}

// Keep the slot until Abort succeeds or shutdown stops cleanup.
func (c *Controller) abortFill(ctx context.Context, f *cacheFill) bool {
	lastAbortError := ""
	for {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cacheBrokerCallTimeout)
		abortErr := c.broker.Abort(cleanupCtx, f.transactionID)
		cancel()
		if abortErr == nil {
			if lastAbortError != "" {
				log.FromContext(ctx).Info("Node cache abort recovered",
					"contentUID", f.snapshot.ContentUID, "transactionID", f.transactionID)
			}
			return true
		}
		key := cacheSafeFailure(abortErr).Error() + fmt.Sprintf("%T", abortErr)
		if key != lastAbortError {
			logCacheBackendFailure(ctx, "Node cache abort failed", abortErr, "contentUID", f.snapshot.ContentUID, "transactionID", f.transactionID)
			lastAbortError = key
		}
		if f.stop.Err() != nil {
			return false
		}
		timer := c.clock.NewTimer(cacheRetryInterval)
		select {
		case <-timer.C():
		case <-f.stop.Done():
			timer.Stop()
			return false
		}
		timer.Stop()
	}
}

// A conflict alone cannot tell us whether a usable copy was published.
func (c *Controller) resolveFillOutcome(ctx context.Context, f *cacheFill, result *cacheWorkResult) {
	result.uncertain = true
	result.inspection = c.inspectCopy(context.WithoutCancel(ctx), f.snapshot, f.expectedContainers, f.artifactUID)
	if result.inspection.err == nil && !result.inspection.absent {
		result.published = true
		result.size = result.inspection.size
		result.uncertain = false
	} else if result.inspection.absent || errors.Is(result.inspection.err, errCacheInvalidCopy) {
		result.uncertain = false
	}
}

func (c *Controller) fillRequest(ctx context.Context, f *cacheFill) (FillRequest, error) {
	request := FillRequest{TransactionID: f.transactionID, FreeBytes: f.freeBytes}
	content := &snapshotv1alpha1.PodSnapshotContent{}
	readCtx, cancel := context.WithTimeout(ctx, min(cacheReadTimeout, max(time.Nanosecond, f.deadline.Sub(c.clock.Now()))))
	defer cancel()
	if err := c.client.Get(readCtx, client.ObjectKey{Name: f.snapshot.ContentName}, content); err != nil {
		live, liveErr := c.liveObject(ctx)
		if ctx.Err() != nil {
			return request, context.Cause(ctx)
		}
		if apierrors.IsNotFound(liveErr) || liveErr == nil && (live.UID != f.cacheUID || !cacheGrantMatches(live, f.snapshot)) {
			return request, errCacheWithdrawn
		}
		return request, cacheSafeFailure(err)
	}
	if string(content.UID) != f.snapshot.ContentUID || !content.DeletionTimestamp.IsZero() || !snapshotv1alpha1.IsPodSnapshotContentSucceeded(content) {
		return request, errCacheUnavailable
	}
	physicalUID, containers, identityErr := cacheContentIdentity(content)
	if identityErr != nil || physicalUID != f.artifactUID {
		return request, errCacheUnavailable
	}
	request.ArtifactUID = physicalUID
	request.Containers = append([]string(nil), containers...)
	f.expectedContainers = append([]string(nil), containers...)
	if content.Spec.Storage == nil {
		if content.Status.Storage != nil || content.IsImported() {
			return request, errCacheUnavailable
		}
		return request, nil
	}
	if content.Status.Storage == nil || content.Spec.Storage.StoreID == "" {
		return request, errCacheUnavailable
	}
	publications := make(map[string]snapshotv1alpha1.PublishedContainerArtifact)
	for _, p := range content.Status.Storage.Artifacts {
		if p.ContainerName == "" || p.ArtifactHandle == "" {
			return request, errCacheUnavailable
		}
		if _, exists := publications[p.ContainerName]; exists {
			return request, errCacheUnavailable
		}
		publications[p.ContainerName] = p
	}
	for _, container := range containers {
		if err := coordination.ValidateBinding(content.Spec.Storage.StoreID, physicalUID, container); err != nil {
			return request, errCacheUnavailable
		}
		p, ok := publications[container]
		if !ok {
			return request, errCacheUnavailable
		}
		delete(publications, container)
		request.Publications = append(request.Publications, p)
	}
	if len(publications) > 0 {
		return request, errCacheUnavailable
	}
	f.expectedContainers = append([]string(nil), containers...)
	request.ArtifactUID = f.artifactUID
	request.Binding = content.Spec.Storage.DeepCopy()
	return request, nil
}

// cacheContentIdentity shares import-handle validation with restore. The local
// UID remains the row key; only the physical UID names a directory or transfer.
func cacheContentIdentity(content *snapshotv1alpha1.PodSnapshotContent) (string, []string, error) {
	uid, err := localcopy.ArtifactUID(content)
	if err != nil || len(uid) > cacheArtifactUIDMaxLength {
		return "", nil, errCacheInvalidCopy
	}
	if err := artifact.ValidatePathElement("artifact owner UID", uid); err != nil {
		return "", nil, errCacheInvalidCopy
	}
	var containers []string
	if content.IsImported() {
		published, err := localcopy.ImportedArtifact(content)
		if err != nil {
			return "", nil, errCacheInvalidCopy
		}
		containers = []string{published.ContainerName}
	} else {
		containers = content.Spec.Source.PodRef.Containers
	}
	if len(containers) == 0 {
		return "", nil, errCacheInvalidCopy
	}
	seen := make(map[string]bool, len(containers))
	for _, name := range containers {
		if artifact.ValidatePathElement("container", name) != nil || seen[name] {
			return "", nil, errCacheInvalidCopy
		}
		seen[name] = true
	}
	return uid, containers, nil
}

func cacheSafeFailure(err error) error {
	for _, safe := range []error{
		errCacheSizeLimit, errCacheConflict, errCacheWithdrawn, errCacheLegacy, errCacheInvalidCopy, errCacheDiskFull,
		errCacheStorageRead, errCacheInterrupted, errCacheAccounting, context.DeadlineExceeded,
	} {
		if errors.Is(err, safe) {
			return safe
		}
	}
	return errCacheUnavailable
}

func (c *Controller) acceptWork(ctx context.Context, r cacheWorkResult) {
	switch r.kind {
	case cacheWorkClean:
		c.acceptClean(ctx, r)
	case cacheWorkProbe:
		c.acceptProbe(ctx, r)
	case cacheWorkFill:
		c.acceptFill(ctx, r)
	case cacheWorkRemove:
		c.acceptRemoval(ctx, r)
	}
}

func (c *Controller) acceptClean(ctx context.Context, r cacheWorkResult) {
	var safe error
	if r.err != nil {
		safe = fmt.Errorf("%s (%T)", cacheSafeFailure(r.err), r.err)
	}
	c.logFailure(ctx, "clean", safe)
	c.cleaning = false
	c.cleaned = r.err == nil
	if r.err != nil {
		// Back off to limit API reads when startup cleanup keeps failing.
		c.cleanDelay = min(max(2*c.cleanDelay, cacheProbeRetryInterval), cacheCleanRetryMax)
		c.cleanRetry = c.clock.Now().Add(c.cleanDelay)
	}
}

func (c *Controller) acceptProbe(ctx context.Context, r cacheWorkResult) {
	if c.probe != r.probe {
		return
	}
	c.probe.cancel()
	c.probe = nil
	if c.object == nil || c.identity != r.probe.cacheUID {
		return
	}
	r.inspection.contentName = r.probe.snapshot.ContentName
	var inspectionErr error
	if cacheProbeInconclusive(r.inspection) {
		inspectionErr = r.inspection.err
	}
	c.logFailure(ctx, "probe/"+r.probe.snapshot.ContentUID, inspectionErr, "contentUID", r.probe.snapshot.ContentUID)

	if r.probe.missing != nil {
		c.acceptMissing(ctx, r.probe, r.inspection)
		return
	}
	if cacheProbeInconclusive(r.inspection) {
		r.inspection.retryAt = c.clock.Now().Add(cacheProbeRetryInterval)
	}
	if recovery := r.probe.recovery; recovery != nil {
		c.acceptRecovery(recovery, r.inspection)
		return
	}
	if c.removalExcluded(r.probe.snapshot.ContentUID) {
		delete(c.probes, r.probe.snapshot.ContentUID)
		return
	}
	selected := cacheSelection(c.object, r.probe.snapshot.ContentUID)
	if selected == nil || selected.ContentName != r.probe.snapshot.ContentName {
		return
	}
	if !cacheRowsEqual(cacheRow(c.object, selected.ContentUID), r.probe.before) {
		return
	}
	if cacheProbeInconclusive(r.inspection) {
		if r.probe.attempt && !r.inspection.permissionDenied {
			r.inspection.attemptRetryAt = r.inspection.retryAt
		}
	}
	c.probes[selected.ContentUID] = r.inspection
	if c.removalExcluded(selected.ContentUID) {
		r.inspection.err = errCacheUnavailable
		r.inspection.retryAt = c.clock.Now().Add(cacheProbeRetryInterval)
		c.probes[selected.ContentUID] = r.inspection
		return
	}
	if r.inspection.err == nil && !r.inspection.absent {
		c.queueReady(*selected, r.probe.before, r.inspection.artifactUID, r.inspection.size, false)
	}
	if r.probe.attempt {
		c.admitAttempt(selected, r.probe.before, r.inspection)
	}
}

func (c *Controller) acceptRecovery(recovery *cacheWorkResult, inspection cacheProbeResult) {
	if cacheProbeInconclusive(inspection) {
		recovery.inspection = inspection
		return
	}
	c.unresolved = nil
	if recovery.fill.cacheUID != c.identity {
		return
	}
	if inspection.err == nil && !inspection.absent {
		filled := recovery.fill.transactionID != "" && !errors.Is(recovery.err, errCacheConflict)
		c.queueReady(recovery.fill.snapshot, recovery.fill.started, inspection.artifactUID, inspection.size, filled)
	} else if recovery.fill.started.Reason == snapshotv1alpha1.NodeCacheCopyMissing && cacheSelection(c.object, recovery.fill.snapshot.ContentUID) == nil {
		// Absence settles withdrawal without a second missing/failure charge.
		c.queueChange(recovery.fill.snapshot.ContentUID, &cacheStatusChange{cacheUID: c.identity, before: recovery.fill.started, withdrawn: true})
	} else if errors.Is(recovery.cause, errCacheWithdrawn) || errors.Is(recovery.cause, errCacheShutdown) {
		c.queueChange(recovery.fill.snapshot.ContentUID, &cacheStatusChange{
			cacheUID: c.identity, before: recovery.fill.started,
			after: cachePending(recovery.fill.snapshot, recovery.fill.started),
		})
	} else {
		c.queueFailure(recovery.fill.snapshot, recovery.fill.started, recovery.err, false)
	}
}

// Record the start of a fill only if inspection found no usable copy
// and the grant still permits the attempt.
func (c *Controller) admitAttempt(selected *snapshotv1alpha1.NodeCacheSnapshot, before *snapshotv1alpha1.NodeCacheSnapshotStatus, inspection cacheProbeResult) {
	needsFill := inspection.err == nil && inspection.absent ||
		errors.Is(inspection.err, errCacheInvalidCopy) || inspection.permissionDenied
	if !needsFill || c.changes[selected.ContentUID] != nil || !c.attemptEligible(*selected, c.clock.Now()) {
		return
	}
	free, err := cacheFreeBytes(c.object, c.maxSize)
	if err != nil {
		return
	}
	if free == 0 {
		c.queueFailure(*selected, before, errCacheSizeLimit, true)
		return
	}
	started := cachePending(*selected, before)
	started.State = snapshotv1alpha1.NodeCacheCopyFilling
	started.ArtifactUID = inspection.artifactUID
	fill := &cacheFill{
		cacheUID: c.identity, snapshot: *selected.DeepCopy(), transactionID: uuid.NewString(),
		freeBytes: free, invalid: inspection.err != nil, artifactUID: inspection.artifactUID,
	}
	c.queueChange(selected.ContentUID, &cacheStatusChange{
		cacheUID: c.identity, before: before.DeepCopy(), after: started, start: fill,
	})
}

func (c *Controller) acceptFill(ctx context.Context, r cacheWorkResult) {
	if c.fill != r.fill {
		return
	}
	c.fill = nil
	reason := "published"
	if r.err != nil {
		reason = r.err.Error()
	}
	fields := []any{"contentUID", r.fill.snapshot.ContentUID, "reason", reason, "size", r.size, "errorType", r.errorType}
	stopped := errors.Is(r.cause, errCacheShutdown) ||
		errors.Is(r.cause, errCacheWithdrawn) || errors.Is(r.err, errCacheWithdrawn)
	if r.err != nil && !stopped && !errors.Is(r.err, errCacheShutdown) {
		log.FromContext(ctx).Error(r.err, "Node cache fill ended", fields...)
	} else {
		log.FromContext(ctx).Info("Node cache fill ended", fields...)
	}

	if r.uncertain {
		// Preserve the durable start and recover only this UID. No new stage can
		// begin until a conclusive inspection resolves its outcome.
		delete(c.probes, r.fill.snapshot.ContentUID)
		r.inspection.retryAt = c.clock.Now().Add(cacheProbeRetryInterval)
		c.unresolved = &r
		return
	}
	if c.object == nil || c.identity != r.fill.cacheUID {
		return
	}
	before := r.fill.started
	if r.published {
		c.queueReady(r.fill.snapshot, before, r.fill.artifactUID, r.size, !errors.Is(r.err, errCacheConflict))
		return
	}
	if stopped {
		c.queueChange(r.fill.snapshot.ContentUID, &cacheStatusChange{cacheUID: c.identity, before: before, after: cachePending(r.fill.snapshot, before)})
		return
	}
	if errors.Is(r.err, errCacheSizeLimit) {
		c.queueFailure(r.fill.snapshot, before, errCacheSizeLimit, true)
		if change := c.changes[r.fill.snapshot.ContentUID]; change != nil {
			change.refusalFree = &r.refusalFree
		}
	} else {
		c.queueFailure(r.fill.snapshot, before, r.err, false)
	}
}
