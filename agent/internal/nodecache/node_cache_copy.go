// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"
	"errors"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"syscall"
	"time"

	"github.com/ai-dynamo/snapshot/agent/internal/localcopy"
	"github.com/ai-dynamo/snapshot/agent/pkg/artifact"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"k8s.io/apimachinery/pkg/api/resource"
	ktypes "k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// PageBroker creates this empty file before publishing a managed copy.
// A manual copy has the same manifests, but Snapshot must never adopt it.
const managedCopyMarker = ".snapshot-managed"

type cacheProbeResult struct {
	artifactUID      string
	permissionDenied bool
	attemptChecked   bool
	size             uint64
	absent           bool
	err              error
	at               time.Time
	retryAt          time.Time
}
type cacheProbe struct {
	artifactUID  string
	attempt      bool
	missing      *cacheMiss
	unselected   bool
	detachedOnly bool
	recovery     *cacheWorkResult
	expected     []string
	cacheUID     ktypes.UID
	snapshot     snapshotv1alpha1.NodeCacheSnapshot
	before       *snapshotv1alpha1.NodeCacheSnapshotStatus
	cancel       context.CancelFunc
}

func (c *Controller) inspectCopy(ctx context.Context, s snapshotv1alpha1.NodeCacheSnapshot, expected []string, artifactUID string) cacheProbeResult {
	result := cacheProbeResult{}
	if artifactUID == "" {
		// Stage 2 must find the directory of an imported content before this check.
		artifactUID = s.ContentUID
	}
	root, err := artifact.ResolveContentRoot(c.basePath, artifactUID)
	if err != nil {
		result.err = errCacheInvalidCopy
		return result
	}
	// Check lexical ancestors before interpreting absence. A dangling root or
	// ancestor symlink is an invalid target, not an empty destination.
	result.absent, result.err = localcopy.DirectoryAbsent(root)
	result.permissionDenied = errors.Is(result.err, os.ErrPermission)
	if result.absent || result.err != nil {
		return result
	}
	if expected == nil {
		content := &snapshotv1alpha1.PodSnapshotContent{}
		readCtx, cancel := context.WithTimeout(ctx, cacheReadTimeout)
		err := c.client.Get(readCtx, client.ObjectKey{Name: s.ContentName}, content)
		cancel()
		if err != nil {
			result.err = err
			return result
		}
		if string(content.UID) != s.ContentUID || len(content.Spec.Source.PodRef.Containers) == 0 {
			result.err = errCacheInvalidCopy
			return result
		}
		artifactUID = cacheArtifactUID(content)
		expected = content.Spec.Source.PodRef.Containers
	}
	marker, err := os.Lstat(filepath.Join(root, managedCopyMarker))
	if err != nil {
		return cacheInspectionFailure(root, result, err)
	}
	if !marker.Mode().IsRegular() || marker.Size() != 0 {
		result.err = errCacheInvalidCopy
		return result
	}
	result.artifactUID = artifactUID
	seen := make(map[string]bool)
	for _, container := range expected {
		if err := ctx.Err(); err != nil {
			result.err = err
			return result
		}
		if seen[container] {
			result.err = errCacheInvalidCopy
			return result
		}
		seen[container] = true
		if _, err := localcopy.Read(c.basePath, artifactUID, container); err != nil {
			return cacheInspectionFailure(root, result, err)
		}
	}
	directory, err := os.OpenRoot(root)
	if err != nil {
		return cacheInspectionFailure(root, result, err)
	}
	defer directory.Close()
	err = fs.WalkDir(directory.FS(), ".", func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if entry.Type()&os.ModeSymlink != 0 {
			return errCacheInvalidCopy
		}
		if entry.IsDir() {
			return nil
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() || info.Size() < 0 {
			return errCacheInvalidCopy
		}
		if uint64(info.Size()) > math.MaxInt64-result.size {
			return errCacheInvalidCopy
		}
		result.size += uint64(info.Size())
		return nil
	})
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		return cacheInspectionFailure(root, result, err)
	}
	return result
}

// A failed read is not evidence of an invalid publication. Only a confirmed
// missing child, malformed data or a forbidden layout is definitive. Recheck
// this root when a child disappears so a vanished publication is not misread.
func cacheInspectionFailure(root string, result cacheProbeResult, err error) cacheProbeResult {
	if errors.Is(err, os.ErrNotExist) {
		absent, rootErr := localcopy.DirectoryAbsent(root)
		if rootErr == nil && absent {
			result.absent = true
			result.err = nil
			return result
		}
		if rootErr != nil {
			err = rootErr
		} else {
			err = errCacheInvalidCopy
		}
	}
	result.permissionDenied = errors.Is(err, os.ErrPermission)
	switch {
	case errors.Is(err, errCacheInvalidCopy), errors.Is(err, syscall.ELOOP), errors.Is(err, syscall.ENOTDIR):
		result.err = errCacheInvalidCopy
	case errors.Is(err, os.ErrPermission), errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		result.err = err
	default:
		var pathError *os.PathError
		var syscallError *os.SyscallError
		var errno syscall.Errno
		if errors.As(err, &pathError) || errors.As(err, &syscallError) || errors.As(err, &errno) {
			result.err = err
		} else {
			result.err = errCacheInvalidCopy
		}
	}
	return result
}

func cacheProbeInconclusive(result cacheProbeResult) bool {
	return result.err != nil && !errors.Is(result.err, errCacheInvalidCopy)
}
func (c *Controller) startProbe(ctx context.Context, s snapshotv1alpha1.NodeCacheSnapshot, row *snapshotv1alpha1.NodeCacheSnapshotStatus, attempt bool) {
	c.launchProbe(ctx, &cacheProbe{cacheUID: c.identity, snapshot: *s.DeepCopy(), before: row.DeepCopy(), attempt: attempt})
}
func (c *Controller) startRecoveryProbe(ctx context.Context, recovery *cacheWorkResult) {
	c.launchProbe(ctx, &cacheProbe{cacheUID: c.identity, snapshot: *recovery.fill.snapshot.DeepCopy(), recovery: recovery, expected: append([]string(nil), recovery.fill.expectedContainers...), artifactUID: recovery.fill.artifactUID})
}
func (c *Controller) launchProbe(ctx context.Context, p *cacheProbe) {
	probeCtx, cancel := context.WithCancel(ctx)
	p.cancel = cancel
	c.probe = p
	go func() {
		var result cacheProbeResult
		switch {
		case p.detachedOnly:
			result.absent, result.err = c.detachedCopyAbsent(p.artifactUID)
		case p.missing != nil:
			result = c.inspectMissing(probeCtx, p)
		case p.unselected:
			result = c.inspectWithdrawnCopy(probeCtx, p.artifactUID)
		default:
			result = c.inspectCopy(probeCtx, p.snapshot, p.expected, p.artifactUID)
		}
		if probeCtx.Err() != nil {
			result.err = probeCtx.Err()
		}
		select {
		case c.results <- cacheWorkResult{kind: cacheWorkProbe, probe: p, inspection: result}:
		case <-ctx.Done():
		}
	}()
}
func (c *Controller) queueReady(s snapshotv1alpha1.NodeCacheSnapshot, before *snapshotv1alpha1.NodeCacheSnapshotStatus, artifactUID string, size uint64, filled bool) {
	if c.removalExcluded(s.ContentUID) {
		delete(c.probes, s.ContentUID)
		return
	}
	row := cachePending(s, nil)
	row.State = snapshotv1alpha1.NodeCacheCopyReady
	row.ArtifactUID = artifactUID
	row.Size = resource.NewQuantity(int64(size), resource.BinarySI)
	event := ""
	if filled {
		event = eventCopyReady
	}
	change := &cacheStatusChange{cacheUID: c.identity, before: before.DeepCopy(), after: row, event: event}
	if !filled {
		change.selectedContentName = s.ContentName
	}
	c.changes[s.ContentUID] = change
}
