// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"sync/atomic"
	"time"
	"unicode/utf8"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ktypes "k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

type cacheStatusChange struct {
	selectedContentName string
	cacheUID            ktypes.UID
	uid                 string
	before, after       *snapshotv1alpha1.NodeCacheSnapshotStatus
	start               *cacheFill
	event               string
}

func cacheRow(obj *snapshotv1alpha1.SnapshotNodeCache, uid string) *snapshotv1alpha1.NodeCacheSnapshotStatus {
	for i := range obj.Status.Snapshots {
		if obj.Status.Snapshots[i].ContentUID == uid {
			return &obj.Status.Snapshots[i]
		}
	}
	return nil
}
func cacheCloneRow(row *snapshotv1alpha1.NodeCacheSnapshotStatus) *snapshotv1alpha1.NodeCacheSnapshotStatus {
	if row == nil {
		return nil
	}
	return row.DeepCopy()
}
func cachePending(s snapshotv1alpha1.NodeCacheSnapshot, previous *snapshotv1alpha1.NodeCacheSnapshotStatus) *snapshotv1alpha1.NodeCacheSnapshotStatus {
	row := &snapshotv1alpha1.NodeCacheSnapshotStatus{ContentUID: s.ContentUID, Namespace: s.Namespace, Name: s.Name, State: snapshotv1alpha1.NodeCacheCopyPending}
	if previous != nil {
		row.Attempts = previous.Attempts
	}
	return row
}
func cacheRetryAt(row *snapshotv1alpha1.NodeCacheSnapshotStatus) time.Time {
	if row.LastFailureTime == nil {
		return time.Time{}
	}
	delay := time.Minute
	if row.Attempts >= 2 {
		delay = 5 * time.Minute
	}
	return row.LastFailureTime.Add(delay)
}

// Display aliases do not define a transition's predecessor.
func cacheRowsEqual(a, b *snapshotv1alpha1.NodeCacheSnapshotStatus) bool {
	a = cacheCloneRow(a)
	b = cacheCloneRow(b)
	if a != nil {
		a.Namespace = ""
		a.Name = ""
	}
	if b != nil {
		b.Namespace = ""
		b.Name = ""
	}
	return apiequality.Semantic.DeepEqual(a, b)
}

func cacheUsed(obj *snapshotv1alpha1.SnapshotNodeCache) (resource.Quantity, error) {
	used := resource.MustParse("0")
	seen := make(map[string]bool)
	for _, row := range obj.Status.Snapshots {
		if row.State != snapshotv1alpha1.NodeCacheCopyReady || seen[row.ContentUID] {
			continue
		}
		seen[row.ContentUID] = true
		if row.Size == nil {
			return used, errCacheAccounting
		}
		if _, err := cacheWholeBytes(*row.Size); err != nil {
			return used, fmt.Errorf("invalid Ready copy size")
		}
		used.Add(*row.Size)
	}
	if used.CmpInt64(math.MaxInt64) > 0 {
		return used, errCacheAccounting
	}
	return used, nil
}
func cacheWholeBytes(q resource.Quantity) (uint64, error) {
	if q.Sign() < 0 || q.CmpInt64(math.MaxInt64) > 0 {
		return 0, errCacheAccounting
	}
	value := q.Value()
	if q.CmpInt64(value) != 0 {
		return 0, errCacheAccounting
	}
	return uint64(value), nil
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
		if selected := cacheSelection(obj, row.ContentUID); selected != nil {
			row.Namespace = selected.Namespace
			row.Name = selected.Name
		}
	}
	sort.Slice(obj.Status.Snapshots, func(i, j int) bool { return obj.Status.Snapshots[i].ContentUID < obj.Status.Snapshots[j].ContentUID })
	return nil
}
func cacheClearSizeLimits(obj *snapshotv1alpha1.SnapshotNodeCache) {
	rows := obj.Status.Snapshots[:0]
	for _, row := range obj.Status.Snapshots {
		if row.Reason != snapshotv1alpha1.NodeCacheCopySizeLimit {
			rows = append(rows, row)
		}
	}
	obj.Status.Snapshots = rows
}

func (c *nodeCacheAgent) persistChange(ctx context.Context, change *cacheStatusChange) (done, accepted bool) {
	for range 3 {
		live, err := c.readStatusObject(ctx)
		if err != nil {
			return false, false
		}
		if live.UID != change.cacheUID || !live.DeletionTimestamp.IsZero() {
			return true, false
		}
		actual := cacheRow(live, change.uid)
		if change.start != nil && cacheRowsEqual(actual, change.after) && !cacheGrantMatches(live, change.start.snapshot) {
			// A confirmed start without permission to launch is undone through the
			// same conditional writer. Keep the saved backoff row and its timestamp.
			change.before = change.after
			change.after = change.start.previous
			change.start = nil
			continue
		}
		if !cacheRowsEqual(actual, change.after) {
			if !cacheRowsEqual(actual, change.before) {
				c.object = live
				return true, false
			}
			if change.start != nil && !cacheGrantMatches(live, change.start.snapshot) {
				c.object = live
				return true, false
			}
			if change.selectedContentName != "" {
				selected := cacheSelection(live, change.uid)
				if selected == nil || selected.ContentName != change.selectedContentName {
					c.object = live
					return true, false
				}
			}
			before := live.DeepCopy()
			rows := live.Status.Snapshots[:0]
			for _, row := range live.Status.Snapshots {
				if row.ContentUID != change.uid {
					rows = append(rows, row)
				}
			}
			live.Status.Snapshots = rows
			if change.after != nil {
				if len(rows) >= snapshotv1alpha1.NodeCacheMaxSnapshots {
					return false, false
				}
				live.Status.Snapshots = append(rows, *change.after.DeepCopy())
			}
			if err := cacheNormalize(live, c.maxSize); err != nil {
				return false, false
			}
			now := metav1.NewTime(c.clock.Now())
			live.Status.UpdatedAt = &now
			writeCtx, cancel := context.WithTimeout(ctx, cacheReadTimeout)
			live, err = c.patchStatus(writeCtx, live, before)
			cancel()
			if err != nil {
				continue
			}
		}
		c.object = live
		if change.event != "" {
			c.emitCacheEvent(ctx, live, change)
		}
		return true, true
	}
	return false, false
}

func (c *nodeCacheAgent) liveObject(ctx context.Context) (*snapshotv1alpha1.SnapshotNodeCache, error) {
	readCtx, cancel := context.WithTimeout(ctx, cacheReadTimeout)
	defer cancel()
	live := &snapshotv1alpha1.SnapshotNodeCache{}
	err := c.client.Get(readCtx, client.ObjectKey{Name: c.node}, live)
	return live, err
}

func (c *nodeCacheAgent) refreshStatus(ctx context.Context) error {
	live, err := c.readStatusObject(ctx)
	if err != nil {
		return err
	}
	if live.UID != c.identity || !live.DeletionTimestamp.IsZero() {
		return fmt.Errorf("node cache identity changed")
	}
	before := live.DeepCopy()
	if live.Status.MaxSize != nil && live.Status.MaxSize.Cmp(c.maxSize) != 0 {
		cacheClearSizeLimits(live)
	}
	if err := cacheNormalize(live, c.maxSize); err != nil {
		return err
	}
	pending := false
	for _, s := range live.Spec.Snapshots {
		row := cacheRow(live, s.ContentUID)
		if row == nil || row.State == snapshotv1alpha1.NodeCacheCopyPending {
			pending = true
			break
		}
	}
	heartbeat := pending && (live.Status.UpdatedAt == nil || c.clock.Now().Sub(live.Status.UpdatedAt.Time) >= cacheHeartbeat)
	changed := !apiequality.Semantic.DeepEqual(before.Status, live.Status)
	// An empty new object need not acquire an idle status solely for accounting.
	if len(live.Spec.Snapshots) == 0 && len(live.Status.Snapshots) == 0 && before.Status.UpdatedAt == nil {
		changed = false
	}
	if changed || heartbeat {
		now := metav1.NewTime(c.clock.Now())
		live.Status.UpdatedAt = &now
		writeCtx, cancel := context.WithTimeout(ctx, cacheReadTimeout)
		defer cancel()
		written, err := c.patchStatus(writeCtx, live, before)
		if err != nil {
			return err
		}
		live = written
	}
	c.object = live
	c.nextRead = c.clock.Now().Add(cacheHeartbeat)
	if pending || c.fill != nil || c.probe != nil || !c.cleaned || len(c.changes) > 0 {
		c.nextRead = c.clock.Now().Add(cacheRetryInterval)
	}
	if pending && (live.Status.UpdatedAt == nil || c.clock.Now().Sub(live.Status.UpdatedAt.Time) >= cacheHeartbeat) {
		c.nextRead = c.clock.Now()
	}
	return nil
}

func (c *nodeCacheAgent) queueFailure(s snapshotv1alpha1.NodeCacheSnapshot, before *snapshotv1alpha1.NodeCacheSnapshotStatus, cause error, sizeLimit bool) {
	after := cachePending(s, before)
	after.Message = cacheBoundMessage(cause.Error())
	if sizeLimit {
		after.State = snapshotv1alpha1.NodeCacheCopyFailed
		after.Reason = snapshotv1alpha1.NodeCacheCopySizeLimit
	} else {
		after.Attempts++
		now := metav1.NewTime(c.clock.Now())
		after.LastFailureTime = &now
		if after.Attempts >= snapshotv1alpha1.NodeCacheMaxAttempts {
			after.Attempts = snapshotv1alpha1.NodeCacheMaxAttempts
			after.State = snapshotv1alpha1.NodeCacheCopyFailed
			after.Reason = snapshotv1alpha1.NodeCacheCopyRetriesExhausted
		}
	}
	c.changes[s.ContentUID] = &cacheStatusChange{cacheUID: c.identity, uid: s.ContentUID, before: cacheCloneRow(before), after: after, event: "CopyFailed"}
	c.nextRead = c.clock.Now()
}

// Both limits include the truncation marker; JSON escaping can use six bytes
// for one input rune. No backend error text is passed to this writer.
func cacheBoundMessage(message string) string {
	message = string([]rune(message))
	fits := func(s string) bool {
		b, _ := json.Marshal(s)
		return len(b)-2 <= snapshotv1alpha1.NodeCacheMaxMessageLength && utf8.RuneCountInString(s) <= snapshotv1alpha1.NodeCacheMaxMessageLength
	}
	if fits(message) {
		return message
	}
	const marker = "..."
	for len(message) > 0 {
		_, size := utf8.DecodeLastRuneInString(message)
		message = message[:len(message)-size]
		if fits(message + marker) {
			return message + marker
		}
	}
	return marker
}

func (c *nodeCacheAgent) emitCacheEvent(ctx context.Context, obj *snapshotv1alpha1.SnapshotNodeCache, change *cacheStatusChange) {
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
	if change.event == "CopyFailed" {
		eventType = corev1.EventTypeWarning
		message = fmt.Sprintf("Snapshot %s/%s, content %s: attempt %d failed: %s", row.Namespace, row.Name, row.ContentUID, row.Attempts, row.Message)
		if row.Reason == snapshotv1alpha1.NodeCacheCopySizeLimit {
			message = fmt.Sprintf("Snapshot %s/%s, content %s: size refused after %d failed attempts; no attempt consumed", row.Namespace, row.Name, row.ContentUID, row.Attempts)
		}
	}
	now := c.clock.Now()
	event := &corev1.Event{ObjectMeta: metav1.ObjectMeta{GenerateName: c.node + "-", Namespace: metav1.NamespaceDefault},
		InvolvedObject: corev1.ObjectReference{APIVersion: snapshotv1alpha1.GroupVersion.String(), Kind: "SnapshotNodeCache", Name: obj.Name, UID: obj.UID},
		Type:           eventType, Reason: change.event, Message: truncateEventMessage(message), Source: corev1.EventSource{Component: snapshotEventComponent}, Count: 1,
		FirstTimestamp: metav1.NewTime(now), LastTimestamp: metav1.NewTime(now), EventTime: metav1.NewMicroTime(now), Action: change.event, ReportingController: snapshotEventComponent, ReportingInstance: truncateUTF8(c.node, eventReportingInstanceLengthLimit)}
	writeCtx, cancel := context.WithTimeout(ctx, eventWriteTimeout)
	defer cancel()
	if _, err := c.events.CoreV1().Events(metav1.NamespaceDefault).Create(writeCtx, event, metav1.CreateOptions{}); err != nil {
		log.FromContext(ctx).Error(err, "Failed to report node cache transition", "reason", change.event)
	}
}

// Keep one bounded status I/O slot. Cancellation cannot interrupt a broken
// client or filesystem-backed transport; such a call keeps its slot until it
// returns, while the owner can still enforce contact loss and cancellation.
func (c *nodeCacheAgent) statusCall(ctx context.Context, call func() (*snapshotv1alpha1.SnapshotNodeCache, error)) (*snapshotv1alpha1.SnapshotNodeCache, error) {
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
func (c *nodeCacheAgent) readStatusObject(ctx context.Context) (*snapshotv1alpha1.SnapshotNodeCache, error) {
	return c.statusCall(ctx, func() (*snapshotv1alpha1.SnapshotNodeCache, error) { return c.liveObject(ctx) })
}
func (c *nodeCacheAgent) patchStatus(ctx context.Context, obj, before *snapshotv1alpha1.SnapshotNodeCache) (*snapshotv1alpha1.SnapshotNodeCache, error) {
	copy := obj.DeepCopy()
	return c.statusCall(ctx, func() (*snapshotv1alpha1.SnapshotNodeCache, error) {
		err := c.client.Status().Patch(ctx, copy, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{}))
		return copy, err
	})
}
