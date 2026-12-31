// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"time"

	"github.com/ai-dynamo/snapshot/agent/internal/events"
	"github.com/ai-dynamo/snapshot/agent/internal/localcopy"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

const (
	eventCopyRemoved = "CopyRemoved"
	eventCopyMissing = "CopyMissing"
	eventCopyReady   = "CopyReady"
	eventCopyFailed  = "CopyFailed"
)

var (
	errCacheWithdrawn   = errors.New("copy is no longer authorized")
	errCacheShutdown    = errors.New("cache controller stopped")
	errCacheInterrupted = errors.New("fill interrupted by restart")
	errCacheSizeLimit   = errors.New("copy exceeds the node cache size limit")
	errCacheCopyExists  = errors.New("node cache destination exists")
	errCacheUnavailable = errors.New("copy transfer unavailable")
	errCacheDiskFull    = errors.New("not enough local disk space")
	errCacheStorageRead = errors.New("snapshot storage read failed")
	errCacheAccounting  = errors.New("node cache byte accounting is invalid")
	errCacheInvalidCopy = localcopy.ErrInvalidCopy
	errCacheLegacy      = errors.New("remote fill requires published artifacts")
	errCacheCopyInUse   = errors.New("a restore is using the node cache copy")
)

// cacheSafeFailure returns the error that status and events may show.
func cacheSafeFailure(err error) error {
	for _, safe := range []error{
		errCacheSizeLimit, errCacheCopyExists, errCacheWithdrawn, errCacheLegacy, errCacheInvalidCopy, errCacheDiskFull,
		errCacheStorageRead, errCacheInterrupted, errCacheAccounting, context.DeadlineExceeded,
	} {
		if errors.Is(err, safe) {
			return safe
		}
	}
	return errCacheUnavailable
}

func logCacheBackendFailure(ctx context.Context, message string, err error, fields ...any) {
	log.FromContext(ctx).Error(cacheSafeFailure(err), message, append(fields, "errorType", fmt.Sprintf("%T", err))...)
}

func cacheSelection(obj *snapshotv1alpha1.SnapshotNodeCache, uid string) *snapshotv1alpha1.NodeCacheSnapshot {
	if obj == nil {
		return nil
	}
	for i := range obj.Spec.Snapshots {
		if obj.Spec.Snapshots[i].ContentUID == uid {
			return &obj.Spec.Snapshots[i]
		}
	}
	return nil
}

func freshGrant(obj *snapshotv1alpha1.SnapshotNodeCache) *snapshotv1alpha1.NodeCacheSnapshot {
	grant := cacheGrant(obj)
	if grant == nil || grant.ArtifactUID == "" || obj.Spec.Source.GrantUID == obj.Status.LastGrantUID {
		return nil
	}
	return grant
}

// cacheGrant returns the selected copy that the Store source names, if any.
func cacheGrant(obj *snapshotv1alpha1.SnapshotNodeCache) *snapshotv1alpha1.NodeCacheSnapshot {
	source := obj.Spec.Source
	if source == nil || source.GrantUID == "" || source.From != snapshotv1alpha1.NodeCacheSourceFromStore {
		return nil
	}
	return cacheSelection(obj, source.ContentUID)
}

func cacheGrantMatches(obj *snapshotv1alpha1.SnapshotNodeCache, s snapshotv1alpha1.NodeCacheSnapshot) bool {
	grant := cacheGrant(obj)
	return grant != nil && sameSelection(grant, &s)
}

// Policy and display name changes do not change the requested copy.
func sameSelection(a, b *snapshotv1alpha1.NodeCacheSnapshot) bool {
	return a.ContentUID == b.ContentUID && a.ContentName == b.ContentName && a.ArtifactUID == b.ArtifactUID
}

func cacheRow(obj *snapshotv1alpha1.SnapshotNodeCache, uid string) *snapshotv1alpha1.NodeCacheSnapshotStatus {
	for i := range obj.Status.Snapshots {
		if obj.Status.Snapshots[i].ContentUID == uid {
			return &obj.Status.Snapshots[i]
		}
	}
	return nil
}

func setRow(obj *snapshotv1alpha1.SnapshotNodeCache, row snapshotv1alpha1.NodeCacheSnapshotStatus) {
	if existing := cacheRow(obj, row.ContentUID); existing != nil {
		*existing = row
		return
	}
	obj.Status.Snapshots = append(obj.Status.Snapshots, row)
}

func dropRow(obj *snapshotv1alpha1.SnapshotNodeCache, uid string) {
	obj.Status.Snapshots = slices.DeleteFunc(obj.Status.Snapshots, func(row snapshotv1alpha1.NodeCacheSnapshotStatus) bool {
		return row.ContentUID == uid
	})
}

// cachePending returns a Pending row that keeps the retry history of previous.
func cachePending(s snapshotv1alpha1.NodeCacheSnapshot, previous *snapshotv1alpha1.NodeCacheSnapshotStatus) *snapshotv1alpha1.NodeCacheSnapshotStatus {
	row := &snapshotv1alpha1.NodeCacheSnapshotStatus{ContentUID: s.ContentUID, Namespace: s.Namespace, Name: s.Name, State: snapshotv1alpha1.NodeCacheCopyPending}
	if previous != nil {
		row.Attempts = previous.Attempts
		row.LastFailureTime = previous.LastFailureTime.DeepCopy()
		row.Message = previous.Message
	}
	return row
}

// failedRow counts one failed attempt. The third failure stops the retries.
func failedRow(s snapshotv1alpha1.NodeCacheSnapshot, previous *snapshotv1alpha1.NodeCacheSnapshotStatus, cause error, now time.Time) *snapshotv1alpha1.NodeCacheSnapshotStatus {
	row := cachePending(s, previous)
	row.Message = cacheSafeFailure(cause).Error()
	row.Attempts++
	failed := metav1.NewTime(now).Rfc3339Copy()
	row.LastFailureTime = &failed
	if row.Attempts >= snapshotv1alpha1.NodeCacheMaxAttempts {
		row.Attempts = snapshotv1alpha1.NodeCacheMaxAttempts
		row.State = snapshotv1alpha1.NodeCacheCopyFailed
		row.Reason = snapshotv1alpha1.NodeCacheCopyRetriesExhausted
	}
	return row
}

// refusedRow reports a copy that does not fit. It costs no attempt.
func refusedRow(s snapshotv1alpha1.NodeCacheSnapshot, previous *snapshotv1alpha1.NodeCacheSnapshotStatus) *snapshotv1alpha1.NodeCacheSnapshotStatus {
	row := cachePending(s, previous)
	row.Message = errCacheSizeLimit.Error()
	row.State = snapshotv1alpha1.NodeCacheCopyFailed
	row.Reason = snapshotv1alpha1.NodeCacheCopySizeLimit
	return row
}

func readyRow(previous snapshotv1alpha1.NodeCacheSnapshotStatus, artifactUID string, size uint64) snapshotv1alpha1.NodeCacheSnapshotStatus {
	return snapshotv1alpha1.NodeCacheSnapshotStatus{
		ContentUID: previous.ContentUID, Namespace: previous.Namespace, Name: previous.Name,
		State: snapshotv1alpha1.NodeCacheCopyReady, ArtifactUID: artifactUID,
		Size: resource.NewQuantity(int64(size), resource.BinarySI),
	}
}

// cacheRowsEqual ignores the snapshot name, which follows the selection.
func cacheRowsEqual(a, b *snapshotv1alpha1.NodeCacheSnapshotStatus) bool {
	if a == nil || b == nil {
		return a == b
	}
	left, right := *a, *b
	left.Namespace, left.Name = "", ""
	right.Namespace, right.Name = "", ""
	return apiequality.Semantic.DeepEqual(left, right)
}

// cacheRowRecordsSource reports the rows that keep their source UID.
func cacheRowRecordsSource(row *snapshotv1alpha1.NodeCacheSnapshotStatus) bool {
	return row.State == snapshotv1alpha1.NodeCacheCopyReady ||
		row.State == snapshotv1alpha1.NodeCacheCopyFilling ||
		row.Reason == snapshotv1alpha1.NodeCacheCopyMissing
}

// A failed attempt can leave a pre-existing managed copy on the node.
func needsWithdrawalCheck(row *snapshotv1alpha1.NodeCacheSnapshotStatus) bool {
	return row.State == snapshotv1alpha1.NodeCacheCopyFailed &&
		(row.Reason == snapshotv1alpha1.NodeCacheCopyMissing || row.Reason == snapshotv1alpha1.NodeCacheCopyRetriesExhausted)
}

// Native copies use the content UID as their source UID.
func cacheRowArtifactUID(row *snapshotv1alpha1.NodeCacheSnapshotStatus) string {
	if row.ArtifactUID != "" {
		return row.ArtifactUID
	}
	return row.ContentUID
}

// cacheUsed adds the sizes of the copies that occupy the disk.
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
			return used, err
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

// A concurrent fill can hide freed space in the total.
func removalFinished(before, after *snapshotv1alpha1.SnapshotNodeCache) bool {
	for i := range before.Status.Snapshots {
		row := &before.Status.Snapshots[i]
		if row.State == snapshotv1alpha1.NodeCacheCopyRemoving && cacheRow(after, row.ContentUID) == nil {
			return true
		}
	}
	return false
}

// Update aliases and accounting. Only a state change resets the transition time.
func (c *Controller) normalize(before, next *snapshotv1alpha1.SnapshotNodeCache, now time.Time) error {
	if _, err := cacheWholeBytes(c.maxSize); err != nil {
		return err
	}
	used, err := cacheUsed(next)
	if err != nil {
		return err
	}
	limitChanged := before.Status.MaxSize != nil && before.Status.MaxSize.Cmp(c.maxSize) != 0
	released := before.Status.Used != nil && used.Cmp(*before.Status.Used) < 0
	if limitChanged || released || removalFinished(before, next) {
		next.Status.Snapshots = slices.DeleteFunc(next.Status.Snapshots, func(row snapshotv1alpha1.NodeCacheSnapshotStatus) bool {
			return row.Reason == snapshotv1alpha1.NodeCacheCopySizeLimit
		})
	}
	stamp := metav1.NewTime(now).Rfc3339Copy()
	for i := range next.Status.Snapshots {
		row := &next.Status.Snapshots[i]
		if old := cacheRow(before, row.ContentUID); old != nil && old.State == row.State {
			row.LastTransitionTime = old.LastTransitionTime.DeepCopy()
		} else {
			row.LastTransitionTime = &stamp
		}
		if row.State != snapshotv1alpha1.NodeCacheCopyFailed {
			row.Reason = ""
		}
		// A withdrawn failed copy can enter Removing without a known source.
		// Preserve the recorded UID, if any, until removal completes.
		if cacheRowRecordsSource(row) {
			row.ArtifactUID = cacheRowArtifactUID(row)
		} else if row.State != snapshotv1alpha1.NodeCacheCopyRemoving {
			row.ArtifactUID = ""
		}
		if selected := cacheSelection(next, row.ContentUID); selected != nil {
			row.Namespace, row.Name = selected.Namespace, selected.Name
		}
	}
	sort.Slice(next.Status.Snapshots, func(i, j int) bool {
		return next.Status.Snapshots[i].ContentUID < next.Status.Snapshots[j].ContentUID
	})
	maxSize := c.maxSize.DeepCopy()
	next.Status.Used, next.Status.MaxSize = &used, &maxSize
	return nil
}

// Only a claimed fill or its recovery holds the grant alive.
func heartbeatAllowed(obj *snapshotv1alpha1.SnapshotNodeCache) bool {
	grant := cacheGrant(obj)
	if grant == nil || obj.Spec.Source.GrantUID != obj.Status.LastGrantUID {
		return false
	}
	row := cacheRow(obj, grant.ContentUID)
	return row != nil && row.State == snapshotv1alpha1.NodeCacheCopyFilling
}

// Patch only a changed status or a due heartbeat. The response replaces next.
func (c *Controller) write(ctx context.Context, obj, next *snapshotv1alpha1.SnapshotNodeCache, now time.Time) (bool, error) {
	if !obj.Status.Initialized {
		if !c.cleaned {
			return false, nil
		}
		next.Status = snapshotv1alpha1.SnapshotNodeCacheStatus{Initialized: true}
	}
	if err := c.normalize(obj, next, now); err != nil {
		return false, err
	}
	changed := !apiequality.Semantic.DeepEqual(obj.Status, next.Status)

	heartbeat := heartbeatAllowed(obj) &&
		(obj.Status.UpdatedAt == nil || now.Sub(obj.Status.UpdatedAt.Time) >= cacheHeartbeat)
	if !changed && !heartbeat {
		return false, nil
	}
	stamp := metav1.NewTime(now)
	next.Status.UpdatedAt = &stamp
	writeCtx, cancel := context.WithTimeout(ctx, cacheReadTimeout)
	defer cancel()
	patch := client.MergeFromWithOptions(obj, client.MergeFromWithOptimisticLock{})
	return true, c.client.Status().Patch(writeCtx, next, patch)
}

// Compare observations so a lost patch reply cannot duplicate an event.
func (c *Controller) emitTransitions(ctx context.Context, before, after *snapshotv1alpha1.SnapshotNodeCache) {
	if c.events == nil {
		return
	}
	for i := range before.Status.Snapshots {
		old := &before.Status.Snapshots[i]
		if old.State == snapshotv1alpha1.NodeCacheCopyRemoving && cacheRow(after, old.ContentUID) == nil {
			c.emit(ctx, after, old, corev1.EventTypeNormal, eventCopyRemoved, "copy removed")
		}
	}
	for i := range after.Status.Snapshots {
		row := &after.Status.Snapshots[i]
		old := cacheRow(before, row.ContentUID)
		if old == nil {
			old = &snapshotv1alpha1.NodeCacheSnapshotStatus{}
		}
		switch {
		case old.State == snapshotv1alpha1.NodeCacheCopyFilling && row.State == snapshotv1alpha1.NodeCacheCopyReady:
			c.emit(ctx, after, row, corev1.EventTypeNormal, eventCopyReady, "copy is ready")
		case row.Reason == snapshotv1alpha1.NodeCacheCopyMissing && old.Reason != row.Reason:
			c.emit(ctx, after, row, corev1.EventTypeWarning, eventCopyMissing, "a restore found no local copy")
		case row.Reason == snapshotv1alpha1.NodeCacheCopySizeLimit && old.Reason != row.Reason:
			c.emit(ctx, after, row, corev1.EventTypeWarning, eventCopyFailed,
				fmt.Sprintf("size refused after %d failed attempts; no attempt consumed", row.Attempts))
		case row.Attempts > old.Attempts:
			c.emit(ctx, after, row, corev1.EventTypeWarning, eventCopyFailed,
				fmt.Sprintf("attempt %d failed: %s", row.Attempts, row.Message))
		}
	}
}

func (c *Controller) emit(ctx context.Context, obj *snapshotv1alpha1.SnapshotNodeCache, row *snapshotv1alpha1.NodeCacheSnapshotStatus, eventType, reason, what string) {
	event := corev1.Event{
		ObjectMeta: metav1.ObjectMeta{Namespace: metav1.NamespaceDefault},
		InvolvedObject: corev1.ObjectReference{
			APIVersion: snapshotv1alpha1.GroupVersion.String(), Kind: "SnapshotNodeCache", Name: obj.Name, UID: obj.UID,
		},
		Type: eventType, Reason: reason,
		Message:             fmt.Sprintf("Snapshot %s/%s, content %s: %s", row.Namespace, row.Name, row.ContentUID, what),
		ReportingController: events.Component, ReportingInstance: c.node,
	}
	select {
	case c.eventQueue <- event:
	default:
		log.FromContext(ctx).Info("Node cache event queue full", "reason", reason)
	}
}

// One slow Event request cannot delay a heartbeat or a withdrawal.
func (c *Controller) sendEvents(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case event := <-c.eventQueue:
			sendCtx, cancel := context.WithTimeout(ctx, cacheReadTimeout)
			err := events.Emit(sendCtx, c.events, c.clock.Now(), event)
			cancel()
			if err != nil {
				log.FromContext(ctx).Error(err, "Failed to report node cache transition", "reason", event.Reason)
			}
		}
	}
}
