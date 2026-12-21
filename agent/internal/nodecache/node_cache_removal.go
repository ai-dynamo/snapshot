// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/ai-dynamo/snapshot/agent/internal/localcopy"

	"github.com/ai-dynamo/snapshot/agent/internal/nsmount"
	"github.com/ai-dynamo/snapshot/agent/pkg/artifact"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/google/uuid"
	ktypes "k8s.io/apimachinery/pkg/types"
)

const cacheDeleteDirectory = ".delete"

var errCacheCopyInUse = errors.New("a restore is using the node cache copy")

type cacheMiss struct {
	decision  localcopy.Decision
	container string
	retryAt   time.Time
}

// Restore readers see values only. The lock never covers disk access, API or
// broker calls. A bounded set coalesces duplicate reports of the same copy.
type cacheRestoreState struct {
	mu          sync.Mutex
	synced      bool
	cacheUID    ktypes.UID
	nextVersion uint64
	entries     map[string]localcopy.Decision
	misses      map[string]cacheMiss
	notify      func()
}

func (s *cacheRestoreState) Lookup(uid string) localcopy.Decision {
	s.mu.Lock()
	defer s.mu.Unlock()
	if entry, ok := s.entries[uid]; ok {
		return entry
	}
	return localcopy.Decision{Synced: s.synced, CacheUID: s.cacheUID, ContentUID: uid}
}
func (s *cacheRestoreState) ReportMissing(observed localcopy.Decision, container string) {
	miss := cacheMiss{decision: observed, container: container}
	s.mu.Lock()
	entry, ok := s.entries[miss.decision.ContentUID]
	if !ok || entry != miss.decision || !entry.Ready || !entry.Selected || entry.Removing || len(s.misses) >= snapshotv1alpha1.NodeCacheMaxSnapshots {
		s.mu.Unlock()
		return
	}
	if previous, ok := s.misses[entry.ContentUID]; !ok || previous.decision != miss.decision {
		s.misses[entry.ContentUID] = miss
	}
	s.mu.Unlock()
	s.notify()
}

// nextMissTime returns when the earliest pending report is due.
func (s *cacheRestoreState) nextMissTime() (time.Time, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var next time.Time
	found := false
	for _, miss := range s.misses {
		if !found || miss.retryAt.Before(next) {
			next = miss.retryAt
			found = true
		}
	}
	return next, found
}

func (s *cacheRestoreState) nextMiss(now time.Time) (cacheMiss, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var next cacheMiss
	found := false
	for uid, miss := range s.misses {
		if s.entries[uid] != miss.decision {
			delete(s.misses, uid)
			continue
		}
		if now.Before(miss.retryAt) {
			continue
		}
		if !found || uid < next.decision.ContentUID {
			next = miss
			found = true
		}
	}
	return next, found
}
func (s *cacheRestoreState) deferMiss(miss cacheMiss, until time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if previous, ok := s.misses[miss.decision.ContentUID]; ok && previous.decision == miss.decision {
		previous.retryAt = until
		s.misses[miss.decision.ContentUID] = previous
	}
}
func (s *cacheRestoreState) forgetMiss(miss cacheMiss) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if existing, ok := s.misses[miss.decision.ContentUID]; ok && existing.decision == miss.decision {
		delete(s.misses, miss.decision.ContentUID)
	}
}
func (c *Controller) publishRestoreView() {
	s := c.restore
	s.mu.Lock()
	defer s.mu.Unlock()
	entries := make(map[string]localcopy.Decision)
	if c.object != nil {
		for _, snapshot := range c.object.Spec.Snapshots {
			entries[snapshot.ContentUID] = localcopy.Decision{Synced: true, CacheUID: c.identity, ContentUID: snapshot.ContentUID, ContentName: snapshot.ContentName, Selected: true}
		}
		for _, row := range c.object.Status.Snapshots {
			entry := entries[row.ContentUID]
			entry.Synced = true
			entry.CacheUID = c.identity
			entry.ContentUID = row.ContentUID
			entry.Tracked = true
			entry.Ready = row.State == snapshotv1alpha1.NodeCacheCopyReady
			entry.Removing = !entry.Selected || c.removalExcluded(row.ContentUID)
			entries[row.ContentUID] = entry
		}
	}
	// Physical deletion outlives API authority, even without an object or row.
	exclude := func(uid string) {
		entry := entries[uid]
		entry.Removing = true
		entry.Synced = true
		entry.CacheUID = c.identity
		entry.ContentUID = uid
		entries[uid] = entry
	}
	for uid := range c.removals {
		exclude(uid)
	}
	for uid := range c.unresolvedDeletes {
		exclude(uid)
	}
	if c.activeRemoval != nil {
		exclude(c.activeRemoval.uid)
	}
	for uid, entry := range entries {
		old := s.entries[uid]
		entry.Version = old.Version
		if old != entry {
			s.nextVersion++
			entry.Version = s.nextVersion
		}
		entries[uid] = entry
	}
	s.synced = true
	s.cacheUID = c.identity
	s.entries = entries
	for uid, miss := range s.misses {
		if entries[uid] != miss.decision {
			delete(s.misses, uid)
		}
	}
}

func (c *Controller) removalExcluded(uid string) bool {
	return c.removals[uid] != nil || c.activeRemoval != nil && c.activeRemoval.uid == uid || c.unresolvedDeletes[uid] != ""
}

type cacheRemoval struct {
	cacheUID       ktypes.UID
	uid            string
	before         *snapshotv1alpha1.NodeCacheSnapshotStatus
	accepted, done bool
	uncertain      bool
	retries        int
	next           time.Time
}

func (c *Controller) reconcileRemovals(ctx context.Context) {
	if c.activeRemoval != nil {
		return
	}
	now := c.clock.Now()
	var best *cacheRemoval
	for i := range c.object.Status.Snapshots {
		row := &c.object.Status.Snapshots[i]
		removal := c.removals[row.ContentUID]
		if removal == nil && cacheSelection(c.object, row.ContentUID) != nil {
			continue
		}
		if c.fill != nil && c.fill.snapshot.ContentUID == row.ContentUID || c.unresolved != nil && c.unresolved.fill.snapshot.ContentUID == row.ContentUID {
			continue
		}
		if _, pending := c.changes[row.ContentUID]; pending {
			continue
		}
		if removal == nil && row.State != snapshotv1alpha1.NodeCacheCopyReady {
			// A withdrawn interrupted start needs an inspection before removal.
			// Schedule that work after grant admission, using the shared disk slot.
			if row.State != snapshotv1alpha1.NodeCacheCopyPending || row.LastFailureTime != nil {
				c.changes[row.ContentUID] = &cacheStatusChange{cacheUID: c.identity, before: row.DeepCopy()}
			}
			continue
		}
		if removal == nil {
			removal = &cacheRemoval{cacheUID: c.identity, uid: row.ContentUID, before: row.DeepCopy()}
			c.removals[row.ContentUID] = removal
		}
		if !removal.done && !now.Before(removal.next) && (best == nil || removal.next.Before(best.next) || removal.next.Equal(best.next) && removal.uid < best.uid) {
			best = removal
		}
	}
	if best == nil {
		return
	}
	removal := best
	c.activeRemoval = removal
	c.publishRestoreView()
	accepted, uncertain := removal.accepted, removal.uncertain
	go func() {
		result := cacheWorkResult{kind: cacheWorkRemove, removal: removal}
		live, err := c.liveObject(ctx)
		if err == nil && live.UID == removal.cacheUID && live.DeletionTimestamp.IsZero() && cacheRowsEqual(cacheRow(live, removal.uid), removal.before) && (accepted || cacheSelection(live, removal.uid) == nil) {
			result.removalAccepted = true
			deleteCtx, cancel := context.WithTimeout(ctx, cacheBrokerCallTimeout)
			shared := cacheDirectoryShared(live, removal.uid, cacheRowArtifactUID(removal.before))
			if !shared {
				err = c.broker.Delete(deleteCtx, uuid.NewString(), cacheRowArtifactUID(removal.before))
			} else if uncertain {
				// A lost reply may have left detached bytes. Let managed recovery
				// finish those without authorizing deletion of a shared publication.
				var absent bool
				absent, err = c.detachedCopyAbsent(cacheRowArtifactUID(removal.before))
				if err == nil && !absent {
					err = errCacheUnavailable
				}
				if err == nil {
					err = deleteCtx.Err()
				}
			}
			cancel()
		} else if err == nil {
			err = errCacheWithdrawn
		}
		result.err = err
		select {
		case c.results <- result:
		case <-ctx.Done():
		}
	}()
}

// Inspect unseen withdrawn starts before retrying the oldest inconclusive check.
// Ready-copy deletion runs independently of this bounded disk worker.
func (c *Controller) inspectUnselectedCopy(ctx context.Context, now time.Time) {
	if c.probe != nil {
		return
	}
	var retry *snapshotv1alpha1.NodeCacheSnapshotStatus
	var retryAt time.Time
	for i := range c.object.Status.Snapshots {
		row := &c.object.Status.Snapshots[i]
		if row.State != snapshotv1alpha1.NodeCacheCopyPending || row.LastFailureTime != nil || cacheSelection(c.object, row.ContentUID) != nil || c.removalExcluded(row.ContentUID) {
			continue
		}
		if c.fill != nil && c.fill.snapshot.ContentUID == row.ContentUID || c.unresolved != nil && c.unresolved.fill.snapshot.ContentUID == row.ContentUID || c.changes[row.ContentUID] != nil {
			continue
		}
		checked, ok := c.unselectedChecks[row.ContentUID]
		if !ok {
			c.startUnselectedProbe(ctx, row)
			return
		}
		if cacheProbeInconclusive(checked) && !now.Before(checked.retryAt) && (retry == nil || checked.retryAt.Before(retryAt) || checked.retryAt.Equal(retryAt) && row.ContentUID < retry.ContentUID) {
			retry = row
			retryAt = checked.retryAt
		}
	}
	if retry != nil {
		c.startUnselectedProbe(ctx, retry)
	}
}

func (c *Controller) acceptRemoval(ctx context.Context, r cacheWorkResult) {
	if c.activeRemoval != r.removal {
		return
	}
	c.activeRemoval = nil
	removal := r.removal
	var safe error
	if r.err != nil {
		safe = fmt.Errorf("%s (%T)", cacheSafeFailure(r.err), r.err)
	}
	c.logFailure(ctx, "delete/"+removal.uid, safe, "contentUID", removal.uid)
	removal.uncertain = removal.uncertain || r.removalAccepted && r.err != nil && !errors.Is(r.err, errCacheCopyInUse)
	if c.object == nil || c.identity != r.removal.cacheUID {
		if r.err == nil {
			delete(c.unresolvedDeletes, removal.uid)
			delete(c.detachedChecks, removal.uid)
		} else if removal.uncertain {
			if c.unresolvedDeletes == nil {
				c.unresolvedDeletes = make(map[string]string)
			}
			c.unresolvedDeletes[r.removal.uid] = cacheRowArtifactUID(removal.before)
		}
		delete(c.probes, r.removal.uid)
		c.nextRead = c.clock.Now()
		return
	}
	if !r.removalAccepted && errors.Is(r.err, errCacheWithdrawn) {
		if removal.uncertain {
			if c.unresolvedDeletes == nil {
				c.unresolvedDeletes = make(map[string]string)
			}
			c.unresolvedDeletes[removal.uid] = cacheRowArtifactUID(removal.before)
		}
		delete(c.removals, removal.uid)
		return
	}
	removal.accepted = removal.accepted || r.removalAccepted
	if r.err != nil {
		removal.retries++
		removal.next = c.clock.Now().Add(time.Duration(min(removal.retries, 30)) * cacheRetryInterval)
		return
	}
	removal.uncertain = false
	removal.done = true
	log.FromContext(ctx).Info("Node cache removal ended", "contentUID", removal.uid)
	c.changes[removal.uid] = &cacheStatusChange{cacheUID: c.identity, before: removal.before, removal: removal, event: eventCopyRemoved, releaseCapacity: removal.before.State == snapshotv1alpha1.NodeCacheCopyReady}
}

// This check establishes local identity for removal only. The names on disk
// cannot prove which containers the original content was expected to contain.
func (c *Controller) inspectWithdrawnCopy(ctx context.Context, uid string) cacheProbeResult {
	result := cacheProbeResult{}
	root, err := artifact.ResolveContentRoot(c.basePath, uid)
	if err != nil {
		result.err = errCacheInvalidCopy
		return result
	}
	// A detached tree records an already authorized removal. Its manifest may
	// have been unlinked, so do not require published-copy identity there.
	detachedAbsent, err := c.detachedCopyAbsent(uid)
	if err != nil {
		result.err = err
		return result
	}
	if err := ctx.Err(); err != nil {
		result.err = err
		return result
	}
	result.absent, result.err = localcopy.DirectoryAbsent(root)
	if !detachedAbsent && result.err == nil {
		if !result.absent {
			result.err = errCacheUnavailable // Preserve both sides of a conflict.
		}
		result.absent = false
		return result
	}
	if result.absent && result.err == nil && detachedAbsent {
		// A broker that survived the agent can rename between the two probes.
		// Confirm both paths are absent after observing publication absence.
		result.absent, result.err = c.detachedCopyAbsent(uid)
		return result
	}
	if result.absent || result.err != nil {
		return result
	}
	containers, err := nsmount.ResolveContainersPath(c.basePath, uid)
	if err != nil {
		result.err = errCacheInvalidCopy
		return result
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		result.err = err
		return result
	}
	// ReadDir sorts the marker before containers. inspectCopy checks its type and size.
	if len(entries) != 2 || entries[0].Name() != managedCopyMarker ||
		entries[1].Name() != filepath.Base(containers) || !entries[1].IsDir() {
		result.err = errCacheInvalidCopy
		return result
	}
	entries, err = os.ReadDir(containers)
	if err != nil {
		result.err = err
		return result
	}
	if len(entries) == 0 {
		result.err = errCacheInvalidCopy
		return result
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			result.err = err
			return result
		}
		if !entry.IsDir() || entry.Type()&os.ModeSymlink != 0 {
			result.err = errCacheInvalidCopy
			return result
		}
		names = append(names, entry.Name())
	}
	result = c.inspectCopy(ctx, snapshotv1alpha1.NodeCacheSnapshot{}, names, uid)
	if result.absent && result.err == nil {
		result.absent, result.err = c.detachedCopyAbsent(uid)
	}
	return result
}
func (c *Controller) startUnselectedProbe(ctx context.Context, row *snapshotv1alpha1.NodeCacheSnapshotStatus) {
	c.launchProbe(ctx, &cacheProbe{cacheUID: c.identity, before: row.DeepCopy(), artifactUID: cacheRowArtifactUID(row), snapshot: snapshotv1alpha1.NodeCacheSnapshot{ContentUID: row.ContentUID}, unselected: true})
}
func (c *Controller) reconcileMisses(ctx context.Context) {
	if c.probe != nil {
		return
	}
	if miss, ok := c.restore.nextMiss(c.clock.Now()); ok {
		c.launchProbe(ctx, &cacheProbe{cacheUID: c.identity, snapshot: snapshotv1alpha1.NodeCacheSnapshot{ContentUID: miss.decision.ContentUID}, before: cacheRow(c.object, miss.decision.ContentUID).DeepCopy(), missing: &miss})
	}
}

// inspectMissing rechecks live authority and disk independently of the restore reader.
func (c *Controller) inspectMissing(ctx context.Context, p *cacheProbe) cacheProbeResult {
	miss := p.missing
	live, err := c.liveObject(ctx)
	absent := false
	if err == nil {
		selected := cacheSelection(live, miss.decision.ContentUID)
		if live.UID != miss.decision.CacheUID || !live.DeletionTimestamp.IsZero() || selected == nil || !cacheRowsEqual(cacheRow(live, miss.decision.ContentUID), p.before) {
			err = errCacheWithdrawn
		} else {
			absent, err = localcopy.ArtifactAbsent(c.basePath, cacheRowArtifactUID(p.before), miss.container)
		}
	}
	return cacheProbeResult{absent: absent, err: err}
}

// RestoreAccess returns the read-only view and bounded missing-report sink.
func (c *Controller) RestoreAccess() localcopy.Access { return c.restore }

func (c *Controller) acceptMissing(ctx context.Context, p *cacheProbe, result cacheProbeResult) {
	miss := *p.missing
	if result.err != nil {
		if errors.Is(result.err, errCacheWithdrawn) {
			c.restore.forgetMiss(miss)
		} else {
			c.restore.deferMiss(miss, c.clock.Now().Add(cacheProbeRetryInterval))
		}
		return
	}
	if c.restore.Lookup(miss.decision.ContentUID) != miss.decision || !result.absent {
		c.restore.forgetMiss(miss)
		return
	}
	log.FromContext(ctx).Info("Missing node cache copy confirmed", "contentUID", miss.decision.ContentUID)
	row := p.before.DeepCopy()
	row.ArtifactUID = ""
	row.State = snapshotv1alpha1.NodeCacheCopyFailed
	row.Reason = snapshotv1alpha1.NodeCacheCopyMissing
	row.Size = nil
	row.Message = "a restore found no local copy"
	c.changes[row.ContentUID] = &cacheStatusChange{cacheUID: c.identity, before: p.before, after: row, missing: &miss, selectedContentName: miss.decision.ContentName, event: eventCopyMissing, releaseCapacity: true}
}

// Only the reserved UID path is inspected. A replacement object never grants
// permission to remove a newly published tree on behalf of an old request.
func (c *Controller) detachedCopyAbsent(uid string) (bool, error) {
	if _, err := artifact.ResolveContentRoot(c.basePath, uid); err != nil {
		return false, errCacheInvalidCopy
	}
	return localcopy.DirectoryAbsent(filepath.Join(c.basePath, cacheDeleteDirectory, uid))
}

func (c *Controller) inspectUnresolvedDeletes(ctx context.Context, now time.Time) {
	if c.probe != nil {
		return
	}
	for uid, artifactUID := range c.unresolvedDeletes {
		if c.activeRemoval != nil && c.activeRemoval.uid == uid {
			continue
		}
		if checked := c.detachedChecks[uid]; now.Before(checked.retryAt) {
			continue
		}
		c.launchProbe(ctx, &cacheProbe{cacheUID: c.identity, snapshot: snapshotv1alpha1.NodeCacheSnapshot{ContentUID: uid}, artifactUID: artifactUID, detachedOnly: true})
		return
	}
}

// The row owns the path after its content disappears. Older rows used the
// content UID implicitly and remain removable during the transition.
// For a Failed/Missing row this fallback is correct only while the UIDs are equal;
// Stage 2 must retain the directory UID of a partly present copy.
func cacheRowArtifactUID(row *snapshotv1alpha1.NodeCacheSnapshotStatus) string {
	if row.ArtifactUID != "" {
		return row.ArtifactUID
	}
	return row.ContentUID
}

// Stage 1 uses the selected content UID when no directory was recorded. Stage 2
// replaces that fallback with the artifact UID helper applied to its content.
func cacheDirectoryShared(obj *snapshotv1alpha1.SnapshotNodeCache, contentUID, artifactUID string) bool {
	for _, selected := range obj.Spec.Snapshots {
		if selected.ContentUID == contentUID {
			continue
		}
		directoryUID := selected.ContentUID
		if row := cacheRow(obj, selected.ContentUID); row != nil {
			directoryUID = cacheRowArtifactUID(row)
		}
		if directoryUID == artifactUID {
			return true
		}
	}
	return false
}
