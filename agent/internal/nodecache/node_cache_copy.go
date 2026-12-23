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
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	ktypes "k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// PageBroker creates this empty file before publishing a managed copy.
// A manual copy has the same manifests, but Snapshot must never adopt it.
const managedCopyMarker = ".snapshot-managed"

type cacheProbeResult struct {
	contentName      string
	artifactUID      string
	permissionDenied bool
	size             uint64
	absent           bool
	err              error
	// Earliest retry of an inconclusive inspection.
	retryAt time.Time
	// Optional inspections must not delay a newly eligible transfer attempt.
	attemptRetryAt time.Time
}

type cacheProbe struct {
	artifactUID string
	// Only an inspection for a granted attempt can start a transfer.
	attempt  bool
	missing  *cacheMiss
	recovery *cacheWorkResult
	expected []string
	cacheUID ktypes.UID
	snapshot snapshotv1alpha1.NodeCacheSnapshot
	before   *snapshotv1alpha1.NodeCacheSnapshotStatus
	cancel   context.CancelFunc
}

func (c *Controller) inspectCopy(ctx context.Context, s snapshotv1alpha1.NodeCacheSnapshot,
	expected []string, artifactUID string,
) (result cacheProbeResult) {
	resolve := func() error {
		uid, containers, err := c.copyIdentity(ctx, s)
		if err != nil {
			return err
		}
		if artifactUID != "" && artifactUID != uid {
			return errCacheInvalidCopy
		}
		artifactUID, expected = uid, containers
		return nil
	}
	// An unknown local UID may name an import. Resolve its physical directory
	// before treating absence of any path as conclusive.
	if artifactUID == "" {
		if err := resolve(); err != nil {
			result.err = err
			return result
		}
	}
	result.artifactUID = artifactUID
	// PageBroker owns detached cleanup across object replacement and restart.
	// Neither a publication nor its absence is conclusive while this path remains.
	checkDetached := func() bool {
		absent, err := c.detachedCopyAbsent(artifactUID)
		if err != nil || !absent {
			result.err = errCacheUnavailable
			result.permissionDenied = false
			result.absent = false
			return false
		}
		return true
	}
	if !checkDetached() {
		return result
	}
	defer checkDetached()
	root, err := artifact.ResolveContentRoot(c.basePath, artifactUID)
	if err != nil {
		result.err = errCacheInvalidCopy
		return result
	}
	result.absent, result.err = localcopy.DirectoryAbsent(root)
	result.permissionDenied = errors.Is(result.err, os.ErrPermission)
	if result.absent || result.err != nil {
		return result
	}
	// With no content to read, the names on disk are the only record of the
	// containers. Only the recovery of a copy whose content is gone uses them.
	fromDisk := expected == nil && s.ContentName == ""
	if expected == nil && !fromDisk {
		if err := resolve(); err != nil {
			result.err = err
			return result
		}
	}
	marker, err := os.Lstat(filepath.Join(root, managedCopyMarker))
	if err != nil {
		return cacheInspectionFailure(root, result, err)
	}
	if !marker.Mode().IsRegular() || marker.Size() != 0 {
		result.err = errCacheInvalidCopy
		return result
	}
	actual, err := cacheManagedContainers(root)
	if err != nil {
		return cacheInspectionFailure(root, result, err)
	}
	if fromDisk {
		for name := range actual {
			expected = append(expected, name)
		}
	}
	if len(actual) != len(expected) {
		result.err = errCacheInvalidCopy
		return result
	}
	for _, name := range expected {
		if !actual[name] {
			result.err = errCacheInvalidCopy
			return result
		}
	}

	if err := c.checkManifests(ctx, artifactUID, expected); err != nil {
		return cacheInspectionFailure(root, result, err)
	}
	result.size, err = copySize(ctx, root)
	if err != nil {
		return cacheInspectionFailure(root, result, err)
	}
	return result
}

func (c *Controller) copyIdentity(ctx context.Context, s snapshotv1alpha1.NodeCacheSnapshot) (string, []string, error) {
	if s.ContentName == "" {
		return "", nil, errCacheUnavailable
	}
	content := &snapshotv1alpha1.PodSnapshotContent{}
	readCtx, cancel := context.WithTimeout(ctx, cacheReadTimeout)
	defer cancel()
	if err := c.client.Get(readCtx, client.ObjectKey{Name: s.ContentName}, content); err != nil {
		return "", nil, err
	}
	if string(content.UID) != s.ContentUID {
		return "", nil, errCacheInvalidCopy
	}
	uid, containers, err := cacheContentIdentity(content)

	if err != nil {
		return "", nil, errCacheInvalidCopy
	}
	return uid, containers, nil
}

func (c *Controller) checkManifests(ctx context.Context, artifactUID string, expected []string) error {
	seen := make(map[string]bool)
	for _, container := range expected {
		if err := ctx.Err(); err != nil {
			return err
		}
		if seen[container] {
			return errCacheInvalidCopy
		}
		seen[container] = true
		if _, err := localcopy.Read(c.basePath, artifactUID, container); err != nil {
			return err
		}
	}

	return nil
}

func copySize(ctx context.Context, root string) (uint64, error) {
	var size uint64
	directory, err := os.OpenRoot(root)
	if err != nil {
		return 0, err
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
		if uint64(info.Size()) > math.MaxInt64-size {
			return errCacheInvalidCopy
		}
		size += uint64(info.Size())
		return nil
	})
	if err == nil {
		err = ctx.Err()
	}
	return size, err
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
	snapshot := *recovery.fill.snapshot.DeepCopy()
	if cacheSelection(c.object, snapshot.ContentUID) == nil {
		snapshot.ContentName = ""
	}
	c.launchProbe(ctx, &cacheProbe{
		cacheUID: c.identity, snapshot: snapshot,
		recovery: recovery, expected: append([]string(nil), recovery.fill.expectedContainers...),
		artifactUID: recovery.fill.artifactUID,
	})
}
func (c *Controller) launchProbe(ctx context.Context, p *cacheProbe) {
	probeCtx, cancel := context.WithCancel(ctx)
	p.cancel = cancel
	c.probe = p
	go func() {
		var result cacheProbeResult
		canRecover := p.recovery != nil && p.artifactUID != ""
		switch {
		case p.missing != nil:
			result = c.inspectMissing(probeCtx, p)
		case canRecover && p.snapshot.ContentName == "":
			result = c.inspectOwnedCopy(probeCtx, p.artifactUID)
		default:
			result = c.inspectCopy(probeCtx, p.snapshot, p.expected, p.artifactUID)
			if canRecover && apierrors.IsNotFound(result.err) {
				result = c.inspectOwnedCopy(probeCtx, p.artifactUID)
			}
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
func (c *Controller) queueReady(
	s snapshotv1alpha1.NodeCacheSnapshot, before *snapshotv1alpha1.NodeCacheSnapshotStatus,
	artifactUID string, size uint64, filled bool,
) {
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
	if !filled && cacheSelection(c.object, s.ContentUID) != nil {
		change.selectedContentName = s.ContentName
	}
	c.queueChange(s.ContentUID, change)
}

// inspectOwnedCopy recovers only a managed root whose manifests establish the
// recorded physical identity. It grants no permission to alter the tree.
func (c *Controller) inspectOwnedCopy(ctx context.Context, uid string) cacheProbeResult {
	return c.inspectCopy(ctx, snapshotv1alpha1.NodeCacheSnapshot{}, nil, uid)
}

func cacheManagedContainers(root string) (map[string]bool, error) {
	entries, err := os.ReadDir(root)
	if err != nil {
		return nil, err
	}
	if len(entries) != 2 || entries[0].Name() != managedCopyMarker || entries[1].Name() != artifact.ContainersDirectoryName || !entries[1].IsDir() {
		return nil, errCacheInvalidCopy
	}
	entries, err = os.ReadDir(filepath.Join(root, artifact.ContainersDirectoryName))
	if err != nil {
		return nil, err
	}
	if len(entries) == 0 {
		return nil, errCacheInvalidCopy
	}
	containers := make(map[string]bool, len(entries))
	for _, entry := range entries {
		if !entry.IsDir() || entry.Type()&os.ModeSymlink != 0 {
			return nil, errCacheInvalidCopy
		}
		containers[entry.Name()] = true
	}
	return containers, nil
}
