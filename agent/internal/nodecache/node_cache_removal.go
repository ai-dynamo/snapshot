// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/ai-dynamo/snapshot/agent/internal/localcopy"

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
			entry.ArtifactUID = cacheRowArtifactUID(&row)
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
	for uid := range c.detached {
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
	if c.removals[uid] != nil || c.activeRemoval != nil && c.activeRemoval.uid == uid || c.detached[uid] != nil {
		return true
	}
	physicalUID := ""
	if c.object != nil {
		if row := cacheRow(c.object, uid); row != nil {
			if row.State == snapshotv1alpha1.NodeCacheCopyRemoving {
				return true
			}
			physicalUID = cacheRowArtifactUID(row)
		}
	}
	if physicalUID == "" {
		physicalUID = c.probes[uid].artifactUID
	}
	if c.activeRemoval != nil && physicalUID != "" && cacheRowArtifactUID(c.activeRemoval.before) == physicalUID {
		return true
	}
	for _, pending := range c.detached {
		if physicalUID != "" && pending.artifactUID == physicalUID {
			return true
		}
	}
	return false
}

type cacheRemoval struct {
	cacheUID  ktypes.UID
	uid       string
	before    *snapshotv1alpha1.NodeCacheSnapshotStatus
	uncertain bool
	retries   int
	next      time.Time
}

type cacheDetached struct {
	artifactUID string
	next        time.Time
}

func (c *Controller) rememberDetached(uid, physicalUID string) {
	if c.detached == nil {
		c.detached = make(map[string]*cacheDetached)
	}
	if c.detached[uid] == nil {
		c.detached[uid] = &cacheDetached{artifactUID: physicalUID}
	}
}

func (c *Controller) reconcileRemovals(ctx context.Context) {
	if c.activeRemoval != nil {
		return
	}
	now := c.clock.Now()
	var best *cacheRemoval
	for i := range c.object.Status.Snapshots {
		row := &c.object.Status.Snapshots[i]
		selected := cacheSelection(c.object, row.ContentUID) != nil
		if selected && row.State != snapshotv1alpha1.NodeCacheCopyRemoving {
			continue
		}
		if c.fill != nil && c.fill.snapshot.ContentUID == row.ContentUID || c.unresolved != nil && c.unresolved.fill.snapshot.ContentUID == row.ContentUID || c.changes[row.ContentUID] != nil {
			continue
		}
		switch row.State {
		case snapshotv1alpha1.NodeCacheCopyFilling:
			// The shared recovery worker must resolve publication first.
			continue
		case snapshotv1alpha1.NodeCacheCopyReady:
			after := row.DeepCopy()
			after.State = snapshotv1alpha1.NodeCacheCopyRemoving
			after.ArtifactUID = cacheRowArtifactUID(row)
			c.queueChange(row.ContentUID, &cacheStatusChange{cacheUID: c.identity, before: row.DeepCopy(), after: after, withdrawn: true})
			continue
		case snapshotv1alpha1.NodeCacheCopyRemoving:
		default:
			if row.Reason == snapshotv1alpha1.NodeCacheCopyMissing {
				continue // Shared recovery verifies a partly present publication.
			}
			c.queueChange(row.ContentUID, &cacheStatusChange{cacheUID: c.identity, before: row.DeepCopy(), withdrawn: true})
			continue
		}
		removal := c.removals[row.ContentUID]
		if removal == nil {
			// Replacement objects cannot accumulate an unbounded cleanup ledger.
			if len(c.removals)+len(c.detached) >= snapshotv1alpha1.NodeCacheMaxSnapshots {
				continue
			}
			removal = &cacheRemoval{cacheUID: c.identity, uid: row.ContentUID, before: row.DeepCopy()}
		}
		if !now.Before(removal.next) && (best == nil || removal.next.Before(best.next) || removal.next.Equal(best.next) && removal.uid < best.uid) {
			best = removal
		}
	}
	if best == nil {
		return
	}
	removal := best
	c.removals[removal.uid] = removal
	c.activeRemoval = removal
	uncertain := removal.uncertain
	// Reuse immutable, validated publication identities from this selection pass.
	// A retry re-resolves unknown owners against its new live API snapshot.
	owners := make(map[string]cacheProbeResult)
	if removal.retries == 0 {
		for uid, probe := range c.probes {
			owners[uid] = probe
		}
	}
	go func() {
		result := cacheWorkResult{kind: cacheWorkRemove, removal: removal, owners: owners}
		live, err := c.liveObject(ctx)
		if err == nil && live.UID == removal.cacheUID && live.DeletionTimestamp.IsZero() && cacheRowsEqual(cacheRow(live, removal.uid), removal.before) && removal.before.State == snapshotv1alpha1.NodeCacheCopyRemoving {
			deleteCtx, cancel := context.WithTimeout(ctx, cacheBrokerCallTimeout)
			shared, shareErr := c.cacheDirectoryShared(deleteCtx, live, removal.uid, cacheRowArtifactUID(removal.before), owners)
			err = shareErr
			if err == nil && !shared {
				err = c.broker.Delete(deleteCtx, uuid.NewString(), cacheRowArtifactUID(removal.before))
			} else if err == nil && uncertain {
				var absent bool
				absent, err = c.detachedCopyAbsent(cacheRowArtifactUID(removal.before))
				if err == nil && !absent {
					err = errCacheUnavailable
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

func (c *Controller) acceptRemoval(ctx context.Context, result cacheWorkResult) {
	if c.activeRemoval != result.removal {
		return
	}
	c.activeRemoval = nil
	removal := result.removal
	var safe error
	if result.err != nil {
		safe = fmt.Errorf("%s (%T)", cacheSafeFailure(result.err), result.err)
	}
	c.logFailure(ctx, "delete/"+removal.uid, safe, "contentUID", removal.uid)
	removal.uncertain = removal.uncertain || result.err != nil && !errors.Is(result.err, errCacheWithdrawn) && !errors.Is(result.err, errCacheCopyInUse)
	if c.object == nil || c.identity != removal.cacheUID {
		if result.err == nil {
			delete(c.detached, removal.uid)
		} else if removal.uncertain {
			c.rememberDetached(removal.uid, cacheRowArtifactUID(removal.before))
		}
		return
	}
	for uid, owner := range result.owners {
		selected := cacheSelection(c.object, uid)
		if selected != nil && selected.ContentName == owner.contentName && c.probes[uid].artifactUID == "" {
			// Metadata alone does not prove a local copy. The normal async probe
			// still verifies its marker, manifests and size before adoption.
			owner.err = errCacheUnavailable
			owner.retryAt = c.clock.Now()
			c.probes[uid] = owner
		}
	}
	if errors.Is(result.err, errCacheWithdrawn) {
		if removal.uncertain {
			c.rememberDetached(removal.uid, cacheRowArtifactUID(removal.before))
		}
		delete(c.removals, removal.uid)
		return
	}
	if result.err != nil {
		removal.retries++
		removal.next = c.clock.Now().Add(time.Duration(min(removal.retries, 30)) * cacheRetryInterval)
		return
	}
	delete(c.removals, removal.uid)
	log.FromContext(ctx).Info("Node cache removal ended", "contentUID", removal.uid)
	c.queueChange(removal.uid, &cacheStatusChange{cacheUID: c.identity, before: removal.before.DeepCopy(), event: eventCopyRemoved, releaseCapacity: true})
}

// This check establishes local identity for removal only. The names on disk
// cannot prove which containers the original content was expected to contain.
func (c *Controller) inspectWithdrawnCopy(ctx context.Context, uid string) cacheProbeResult {
	result := cacheProbeResult{artifactUID: uid}
	// A detached tree is not a publication. Only a confirmed Removing row
	// authorizes its cleanup; Filling recovery must keep waiting.
	detachedAbsent, err := c.detachedCopyAbsent(uid)
	if err != nil || !detachedAbsent {
		result.err = errCacheUnavailable
		return result
	}
	result = c.inspectOwnedCopy(ctx, uid)
	if result.absent && result.err == nil {
		// A surviving broker can rename between the two probes. Confirm the
		// private path is absent after observing publication absence.
		result.absent, result.err = c.detachedCopyAbsent(uid)
		if result.err == nil && !result.absent {
			result.err = errCacheUnavailable
		}
	}
	return result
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
	row.ArtifactUID = cacheRowArtifactUID(p.before)
	row.State = snapshotv1alpha1.NodeCacheCopyFailed
	row.Reason = snapshotv1alpha1.NodeCacheCopyMissing
	row.Size = nil
	row.Message = "a restore found no local copy"
	c.queueChange(row.ContentUID, &cacheStatusChange{cacheUID: c.identity, before: p.before, after: row, missing: &miss, selectedContentName: miss.decision.ContentName, event: eventCopyMissing, releaseCapacity: true})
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
	for uid, cleanup := range c.detached {
		if c.activeRemoval != nil && c.activeRemoval.uid == uid || now.Before(cleanup.next) {
			continue
		}
		c.launchProbe(ctx, &cacheProbe{cacheUID: c.identity, snapshot: snapshotv1alpha1.NodeCacheSnapshot{ContentUID: uid}, artifactUID: cleanup.artifactUID, detached: cleanup})
		return
	}
}

// The row owns the path after its content disappears. Older rows used the
// content UID implicitly and remain removable during the transition.
func cacheRowArtifactUID(row *snapshotv1alpha1.NodeCacheSnapshotStatus) string {
	if row.ArtifactUID != "" {
		return row.ArtifactUID
	}
	return row.ContentUID
}

// Resolve every possible selected owner before authorizing removal. Unknown
// identities block deletion rather than treating the local UID as a directory.
func (c *Controller) cacheDirectoryShared(ctx context.Context, obj *snapshotv1alpha1.SnapshotNodeCache, contentUID, physicalUID string, owners map[string]cacheProbeResult) (bool, error) {
	for _, selected := range obj.Spec.Snapshots {
		if selected.ContentUID == contentUID {
			continue
		}
		// Matching the selected local UID is sufficient to preserve a path,
		// including a native selection that has not acquired a row yet.
		if selected.ContentUID == physicalUID {
			return true, nil
		}
		uid := ""
		if row := cacheRow(obj, selected.ContentUID); row != nil {
			uid = row.ArtifactUID
		}
		if cached := owners[selected.ContentUID]; uid == "" && cached.contentName == selected.ContentName {
			uid = cached.artifactUID
		}
		if uid == "" {
			content := &snapshotv1alpha1.PodSnapshotContent{}
			if err := c.client.Get(ctx, client.ObjectKey{Name: selected.ContentName}, content); err != nil {
				return false, err
			}
			if string(content.UID) != selected.ContentUID || !content.DeletionTimestamp.IsZero() || !snapshotv1alpha1.IsPodSnapshotContentSucceeded(content) {
				return false, errCacheUnavailable
			}
			var err error
			uid, _, err = cacheContentIdentity(content)
			if err != nil {
				return false, err
			}
		}
		owners[selected.ContentUID] = cacheProbeResult{contentName: selected.ContentName, artifactUID: uid}
		if uid == physicalUID {
			return true, nil
		}
	}
	return false, nil
}
