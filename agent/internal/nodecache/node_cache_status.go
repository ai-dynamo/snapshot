// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"sync/atomic"
	"time"

	"github.com/ai-dynamo/snapshot/agent/internal/events"
	"github.com/ai-dynamo/snapshot/agent/internal/types"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ktypes "k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

const (
	eventCopyRemoved = "CopyRemoved"
	eventCopyMissing = "CopyMissing"
	eventCopyReady   = "CopyReady"
	eventCopyFailed  = "CopyFailed"
)

type cacheStatusChange struct {
	missing             *cacheMiss
	missingRetry        bool
	releaseCapacity     bool
	withdrawn           bool
	selectedContentName string
	// A size refusal applies only while free space has not increased.
	refusalFree *uint64
	cacheUID    ktypes.UID
	// Replace only a matching row. Retries reuse the transition time in after.
	before, after *snapshotv1alpha1.NodeCacheSnapshotStatus
	start         *cacheFill
	event         string
}

func cacheRow(obj *snapshotv1alpha1.SnapshotNodeCache, uid string) *snapshotv1alpha1.NodeCacheSnapshotStatus {
	for i := range obj.Status.Snapshots {
		if obj.Status.Snapshots[i].ContentUID == uid {
			return &obj.Status.Snapshots[i]
		}
	}
	return nil
}
func cachePending(s snapshotv1alpha1.NodeCacheSnapshot, previous *snapshotv1alpha1.NodeCacheSnapshotStatus) *snapshotv1alpha1.NodeCacheSnapshotStatus {
	row := &snapshotv1alpha1.NodeCacheSnapshotStatus{ContentUID: s.ContentUID, Namespace: s.Namespace, Name: s.Name, State: snapshotv1alpha1.NodeCacheCopyPending}
	if previous != nil {
		row.Attempts = previous.Attempts
		row.LastFailureTime = previous.LastFailureTime.DeepCopy()
		row.LastTransitionTime = previous.LastTransitionTime.DeepCopy()
		row.Message = previous.Message
	}
	return row
}

// queueChange fixes the transition timestamp once, before any conditional retry.
func (c *Controller) queueChange(uid string, change *cacheStatusChange) {
	if change.after != nil {
		change.after = c.transitionRow(change.before, change.after)
	}
	c.changes[uid] = change
	c.readNow()
}

func (c *Controller) transitionRow(before, after *snapshotv1alpha1.NodeCacheSnapshotStatus) *snapshotv1alpha1.NodeCacheSnapshotStatus {
	after = after.DeepCopy()
	if before == nil || before.State != after.State {
		now := metav1.NewTime(c.clock.Now()).Rfc3339Copy()
		after.LastTransitionTime = &now
	} else {
		after.LastTransitionTime = before.LastTransitionTime.DeepCopy()
	}
	if after.State != snapshotv1alpha1.NodeCacheCopyFailed {
		after.Reason = ""
	}
	return after
}

func cacheRetryAt(row *snapshotv1alpha1.NodeCacheSnapshotStatus) time.Time {
	if row.LastFailureTime == nil {
		return time.Time{}
	}
	delay := cacheFirstRetryDelay
	if row.Attempts >= 2 {
		delay = cacheLaterRetryDelay
	}
	return row.LastFailureTime.Add(delay)
}

// Display aliases do not define a transition's predecessor.
func cacheRowsEqual(a, b *snapshotv1alpha1.NodeCacheSnapshotStatus) bool {
	if a == nil || b == nil {
		return a == b
	}
	left, right := *a, *b
	left.Namespace, left.Name = "", ""
	right.Namespace, right.Name = "", ""
	return apiequality.Semantic.DeepEqual(left, right)
}

func cacheUsed(obj *snapshotv1alpha1.SnapshotNodeCache) (resource.Quantity, error) {
	used := resource.MustParse("0")
	for _, row := range obj.Status.Snapshots {
		if row.State != snapshotv1alpha1.NodeCacheCopyReady && row.State != snapshotv1alpha1.NodeCacheCopyRemoving {
			continue
		}
		if row.Size == nil {
			return used, errCacheAccounting
		}
		if _, err := cacheWholeBytes(*row.Size); err != nil {
			return used, errCacheAccounting
		}
		used.Add(*row.Size)
	}
	return used, nil
}
func cacheWholeBytes(q resource.Quantity) (uint64, error) {
	value, err := types.WholeBytes(q)
	if err != nil {
		return 0, errCacheAccounting
	}
	return value, nil
}
func cacheFreeBytes(obj *snapshotv1alpha1.SnapshotNodeCache, limit resource.Quantity) (uint64, error) {
	if _, err := cacheWholeBytes(limit); err != nil {
		return 0, err
	}
	used, err := cacheUsed(obj)
	if err != nil {
		return 0, err
	}
	remaining := limit.DeepCopy()
	remaining.Sub(used)
	if remaining.Sign() <= 0 {
		return 0, nil
	}
	return cacheWholeBytes(remaining)
}
func cacheNormalize(obj *snapshotv1alpha1.SnapshotNodeCache, limit resource.Quantity) error {
	if _, err := cacheWholeBytes(limit); err != nil {
		return err
	}
	used, err := cacheUsed(obj)
	if err != nil {
		return err
	}
	obj.Status.Used = &used
	maxSize := limit.DeepCopy()
	obj.Status.MaxSize = &maxSize
	for i := range obj.Status.Snapshots {
		row := &obj.Status.Snapshots[i]
		if !cacheRowHoldsDirectory(row) {
			row.ArtifactUID = ""
		}
		if selected := cacheSelection(obj, row.ContentUID); selected != nil {
			row.Namespace = selected.Namespace
			row.Name = selected.Name
		}
	}
	sort.Slice(obj.Status.Snapshots, func(i, j int) bool { return obj.Status.Snapshots[i].ContentUID < obj.Status.Snapshots[j].ContentUID })
	return nil
}

func cacheRowHoldsDirectory(row *snapshotv1alpha1.NodeCacheSnapshotStatus) bool {
	return row.State == snapshotv1alpha1.NodeCacheCopyReady ||
		row.State == snapshotv1alpha1.NodeCacheCopyFilling ||
		row.State == snapshotv1alpha1.NodeCacheCopyRemoving ||
		row.Reason == snapshotv1alpha1.NodeCacheCopyMissing
}
func cacheClearSizeLimits(obj *snapshotv1alpha1.SnapshotNodeCache) {
	obj.Status.Snapshots = slices.DeleteFunc(obj.Status.Snapshots, func(row snapshotv1alpha1.NodeCacheSnapshotStatus) bool {
		return row.Reason == snapshotv1alpha1.NodeCacheCopySizeLimit
	})
}

func (c *Controller) persistChange(ctx context.Context, uid string, change *cacheStatusChange) (done, accepted bool) {
	for range 3 {
		if c.object == nil {
			return true, false
		}
		live := c.object.DeepCopy()
		if live.UID != change.cacheUID || !live.DeletionTimestamp.IsZero() {
			return true, false
		}
		actual := cacheRow(live, uid)
		if change.missing != nil && change.missingRetry && cacheRowsEqual(actual, change.before) {
			return true, false
		}
		confirmed := cacheRowsEqual(actual, change.after)
		if change.refusalFree != nil {
			free, err := cacheFreeBytes(live, c.maxSize)
			if err != nil {
				return false, false
			}
			if free > *change.refusalFree {
				if !confirmed {
					if cacheRowsEqual(actual, change.before) && actual != nil && actual.State == snapshotv1alpha1.NodeCacheCopyFilling {
						// Capacity changed while Stage was in flight. Settle its
						// confirmed start before admitting another transfer.
						pending := actual.DeepCopy()
						pending.State = snapshotv1alpha1.NodeCacheCopyPending
						pending.ArtifactUID, pending.Size = "", nil
						change.after = c.transitionRow(actual, pending)
						change.refusalFree, change.event = nil, ""
						continue
					}
					return true, false
				}
				change.before, change.after, change.event = change.after, nil, ""
				change.refusalFree = nil
				continue
			}
		}
		if change.start != nil && confirmed && !cacheGrantMatches(live, change.start.snapshot) {
			// A confirmed start without permission to launch is undone through the
			// same conditional writer. Keep the saved backoff row and its timestamp.
			change.before = change.after
			change.after = c.transitionRow(change.after, cachePending(change.start.snapshot, change.after))
			change.start = nil
			continue
		}
		if !confirmed {
			allowed, err := c.changeAllowed(live, uid, actual, change)
			if err != nil {
				return false, false
			}
			if !allowed {
				return true, false
			}
			before := live
			live = live.DeepCopy()
			full, err := c.applyStatusChange(live, uid, change)
			if full {
				return false, false
			}
			c.logFailure(ctx, "normalize", err)
			if err != nil {
				return false, false
			}
			live, err = c.patchStatus(ctx, live, before)
			c.logFailure(ctx, "patch/"+uid, err, "contentUID", uid)
			if err != nil {
				if change.missing != nil {
					change.missingRetry = true
				}
				return false, false
			}
			c.installObject(live)
		}
		if change.event != "" {
			c.emitCacheEvent(ctx, live, change)
		}
		return true, true
	}
	return false, false
}

// A newly admitted fill uses the capacity available with this status update.
func (c *Controller) changeAllowed(
	live *snapshotv1alpha1.SnapshotNodeCache, uid string,
	actual *snapshotv1alpha1.NodeCacheSnapshotStatus, change *cacheStatusChange,
) (bool, error) {

	if change.withdrawn && cacheSelection(live, uid) != nil {
		return false, nil
	}
	if !cacheRowsEqual(actual, change.before) {
		return false, nil
	}
	if start := change.start; start != nil {
		if !c.attemptEligible(start.snapshot, c.clock.Now()) {
			return false, nil
		}
		free, err := cacheFreeBytes(live, c.maxSize)
		if err != nil {
			return false, err
		}
		if free == 0 {
			return false, nil
		}
		start.freeBytes = free
	}
	if change.missing != nil && c.restore.Lookup(uid) != change.missing.decision {
		return false, nil
	}
	if change.selectedContentName != "" {
		selected := cacheSelection(live, uid)
		if selected == nil || selected.ContentName != change.selectedContentName {
			return false, nil
		}
	}
	return true, nil
}

// Replace the old row before checking the limit so a full table can still change.
func (c *Controller) applyStatusChange(
	live *snapshotv1alpha1.SnapshotNodeCache, uid string, change *cacheStatusChange,
) (full bool, err error) {
	live.Status.Snapshots = slices.DeleteFunc(live.Status.Snapshots, func(row snapshotv1alpha1.NodeCacheSnapshotStatus) bool {
		return row.ContentUID == uid
	})
	if change.after != nil {
		if len(live.Status.Snapshots) >= snapshotv1alpha1.NodeCacheMaxSnapshots {
			return true, nil
		}
		live.Status.Snapshots = append(live.Status.Snapshots, *change.after.DeepCopy())
	}
	if change.releaseCapacity || live.Status.MaxSize != nil && live.Status.MaxSize.Cmp(c.maxSize) != 0 {
		cacheClearSizeLimits(live)
	}
	return false, cacheNormalize(live, c.maxSize)
}

func (c *Controller) liveObject(ctx context.Context) (*snapshotv1alpha1.SnapshotNodeCache, error) {
	readCtx, cancel := context.WithTimeout(ctx, cacheReadTimeout)
	defer cancel()
	live := &snapshotv1alpha1.SnapshotNodeCache{}
	err := c.client.Get(readCtx, client.ObjectKey{Name: c.node}, live)
	return live, err
}

func (c *Controller) refreshStatus(ctx context.Context) error {
	before := c.object
	if before.UID != c.identity || !before.DeletionTimestamp.IsZero() {
		return fmt.Errorf("node cache identity changed")
	}
	live := before.DeepCopy()
	if live.Status.MaxSize != nil && live.Status.MaxSize.Cmp(c.maxSize) != 0 {
		cacheClearSizeLimits(live)
	}
	err := cacheNormalize(live, c.maxSize)
	c.logFailure(ctx, "normalize", err)
	if err != nil {
		return err
	}
	heartbeat := c.heartbeatAllowed(live) && (live.Status.UpdatedAt == nil || c.clock.Now().Sub(live.Status.UpdatedAt.Time) >= cacheHeartbeat)
	changed := !apiequality.Semantic.DeepEqual(before.Status, live.Status)
	// An empty new object need not acquire an idle status solely for accounting.
	if len(live.Spec.Snapshots) == 0 && len(live.Status.Snapshots) == 0 && before.Status.UpdatedAt == nil {
		changed = false
	}
	if changed || heartbeat {
		written, err := c.patchStatus(ctx, live, before)
		c.logFailure(ctx, "heartbeat", err)
		if err != nil {
			return err
		}
		c.installObject(written)
	}
	return nil
}

func (c *Controller) queueFailure(s snapshotv1alpha1.NodeCacheSnapshot, before *snapshotv1alpha1.NodeCacheSnapshotStatus, cause error, sizeLimit bool) {
	after := cachePending(s, before)
	after.Message = cacheSafeFailure(cause).Error()
	if sizeLimit {
		after.State = snapshotv1alpha1.NodeCacheCopyFailed
		after.Reason = snapshotv1alpha1.NodeCacheCopySizeLimit
	} else {
		after.Attempts++
		now := metav1.NewTime(c.clock.Now()).Rfc3339Copy()
		after.LastFailureTime = &now
		if after.Attempts >= snapshotv1alpha1.NodeCacheMaxAttempts {
			after.Attempts = snapshotv1alpha1.NodeCacheMaxAttempts
			after.State = snapshotv1alpha1.NodeCacheCopyFailed
			after.Reason = snapshotv1alpha1.NodeCacheCopyRetriesExhausted
		}
	}
	change := &cacheStatusChange{cacheUID: c.identity, before: before.DeepCopy(), after: after, event: eventCopyFailed}
	if sizeLimit {
		if free, err := cacheFreeBytes(c.object, c.maxSize); err == nil {
			change.refusalFree = &free
		}
	}
	c.queueChange(s.ContentUID, change)
}

func (c *Controller) emitCacheEvent(ctx context.Context, obj *snapshotv1alpha1.SnapshotNodeCache, change *cacheStatusChange) {
	if c.events == nil {
		return
	}
	row := change.after
	if row == nil {
		row = change.before
	}
	if row == nil {
		return
	}
	eventType := corev1.EventTypeNormal
	message := fmt.Sprintf("Snapshot %s/%s, content %s: copy is ready", row.Namespace, row.Name, row.ContentUID)
	if change.event == eventCopyFailed {
		eventType = corev1.EventTypeWarning
		message = fmt.Sprintf("Snapshot %s/%s, content %s: attempt %d failed: %s", row.Namespace, row.Name, row.ContentUID, row.Attempts, row.Message)
		if row.Reason == snapshotv1alpha1.NodeCacheCopySizeLimit {
			message = fmt.Sprintf("Snapshot %s/%s, content %s: size refused after %d failed attempts; no attempt consumed",
				row.Namespace, row.Name, row.ContentUID, row.Attempts)
		}
	}
	if change.event == eventCopyRemoved {
		message = fmt.Sprintf("Snapshot %s/%s, content %s: copy removed", row.Namespace, row.Name, row.ContentUID)
	}
	if change.event == eventCopyMissing {
		eventType = corev1.EventTypeWarning
		message = fmt.Sprintf("Snapshot %s/%s, content %s: a restore found no local copy", row.Namespace, row.Name, row.ContentUID)
	}
	event := corev1.Event{ObjectMeta: metav1.ObjectMeta{Namespace: metav1.NamespaceDefault},
		InvolvedObject: corev1.ObjectReference{APIVersion: snapshotv1alpha1.GroupVersion.String(), Kind: "SnapshotNodeCache", Name: obj.Name, UID: obj.UID},
		Type:           eventType, Reason: change.event, Message: message, ReportingController: events.Component, ReportingInstance: c.node}
	if err := events.Emit(ctx, c.events, c.clock.Now(), event); err != nil {
		log.FromContext(ctx).Error(err, "Failed to report node cache transition", "reason", change.event)
	}
}

// Keep one bounded status I/O slot. Cancellation cannot interrupt a broken
// client or filesystem-backed transport; such a call keeps its slot until it
// returns, while the owner can still enforce contact loss and cancellation.
func (c *Controller) statusCall(ctx context.Context, call func() (*snapshotv1alpha1.SnapshotNodeCache, error)) (*snapshotv1alpha1.SnapshotNodeCache, error) {
	select {
	case c.statusSlot <- struct{}{}:
	default:
		return nil, context.DeadlineExceeded
	}
	results := make(chan cacheReadResult, 1)
	timer := c.clock.NewTimer(cacheReadTimeout)
	defer timer.Stop()
	var abandoned atomic.Bool
	go func() {
		obj, err := call()
		<-c.statusSlot
		results <- cacheReadResult{object: obj, err: err}
		if abandoned.Load() {
			c.notify()
		}
	}()
	select {
	case result := <-results:
		return result.object, result.err
	case <-ctx.Done():
		abandoned.Store(true)
		c.notify()
		return nil, ctx.Err()
	case <-timer.C():
		abandoned.Store(true)
		c.notify()
		return nil, context.DeadlineExceeded
	}
}
func (c *Controller) readStatusObject(ctx context.Context) (*snapshotv1alpha1.SnapshotNodeCache, error) {
	return c.statusCall(ctx, func() (*snapshotv1alpha1.SnapshotNodeCache, error) { return c.liveObject(ctx) })
}
func (c *Controller) patchStatus(ctx context.Context, obj, before *snapshotv1alpha1.SnapshotNodeCache) (*snapshotv1alpha1.SnapshotNodeCache, error) {
	c.statusPatched = true
	copy := obj.DeepCopy()
	now := metav1.NewTime(c.clock.Now())
	copy.Status.UpdatedAt = &now
	writeCtx, cancel := context.WithTimeout(ctx, cacheReadTimeout)
	defer cancel()
	return c.statusCall(writeCtx, func() (*snapshotv1alpha1.SnapshotNodeCache, error) {
		err := c.client.Status().Patch(writeCtx, copy, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{}))
		return copy, err
	})
}

// Startup prerequisites gate only heartbeat-only writes, never real changes.
func (c *Controller) heartbeatAllowed(obj *snapshotv1alpha1.SnapshotNodeCache) bool {
	grant := cacheGrant(obj)
	if grant == nil {
		return false
	}
	active := c.fill != nil && c.fill.cacheUID == obj.UID && cacheGrantMatches(obj, c.fill.snapshot)
	unresolved := c.unresolved != nil && c.unresolved.fill.cacheUID == obj.UID && cacheGrantMatches(obj, c.unresolved.fill.snapshot)
	return active || unresolved || c.cleaned && c.broker.StoreReady()
}
