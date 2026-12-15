// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/ai-dynamo/snapshot/agent/internal/nsmount"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
	"github.com/ai-dynamo/snapshot/agent/pkg/artifact"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"k8s.io/apimachinery/pkg/api/resource"
	ktypes "k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type cacheProbeResult struct {
	permissionDenied bool
	attemptChecked   bool
	size             uint64
	absent           bool
	err              error
	at               time.Time
	retryAt          time.Time
}
type cacheProbe struct {
	attempt  bool
	recovery *cacheWorkResult
	expected []string
	cacheUID ktypes.UID
	snapshot snapshotv1alpha1.NodeCacheSnapshot
	before   *snapshotv1alpha1.NodeCacheSnapshotStatus
	cancel   context.CancelFunc
}

func (c *nodeCacheAgent) inspectCopy(ctx context.Context, s snapshotv1alpha1.NodeCacheSnapshot, expected []string) cacheProbeResult {
	result := cacheProbeResult{at: c.clock.Now()}
	root, err := artifact.ResolveContentRoot(c.basePath, s.ContentUID)
	if err != nil {
		result.err = errCacheInvalidCopy
		return result
	}
	// Check lexical ancestors before interpreting absence. A dangling root or
	// ancestor symlink is an invalid target, not an empty destination.
	result.absent, result.err = cacheDirectoryAbsent(root)
	result.permissionDenied = errors.Is(result.err, os.ErrPermission)
	if result.absent || result.err != nil {
		return result
	}
	if expected == nil {
		content := &snapshotv1alpha1.PodSnapshotContent{}
		readCtx, cancel := context.WithTimeout(ctx, cacheReadTimeout)
		err = c.client.Get(readCtx, client.ObjectKey{Name: s.ContentName}, content)
		cancel()
		if err != nil {
			result.err = err
			return result
		}
		if string(content.UID) != s.ContentUID || len(content.Spec.Source.PodRef.Containers) == 0 {
			result.err = errCacheInvalidCopy
			return result
		}
		expected = content.Spec.Source.PodRef.Containers
	}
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
		path, err := nsmount.ResolveArtifact(c.basePath, s.ContentUID, container)
		if err != nil {
			return cacheInspectionFailure(root, result, err)
		}
		manifest, err := types.ReadManifest(path)
		if err != nil {
			return cacheInspectionFailure(root, result, err)
		}
		if manifest.Artifact.ContentUID != s.ContentUID || manifest.Artifact.ContainerName != container {
			result.err = errCacheInvalidCopy
			return result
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
		absent, rootErr := cacheDirectoryAbsent(root)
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

// cacheDirectoryAbsent rejects a link at any component, including a dangling
// link. Callers construct this absolute path through the artifact layout API.
func cacheDirectoryAbsent(path string) (bool, error) {
	current := string(filepath.Separator)
	for _, part := range strings.Split(strings.TrimPrefix(path, current), string(filepath.Separator)) {
		current = filepath.Join(current, part)
		info, err := os.Lstat(current)
		if errors.Is(err, os.ErrNotExist) {
			return true, nil
		}
		if err != nil {
			return false, err
		}
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return false, errCacheInvalidCopy
		}
	}
	return false, nil
}
func cacheProbeInconclusive(result cacheProbeResult) bool {
	return result.err != nil && !errors.Is(result.err, errCacheInvalidCopy)
}
func (c *nodeCacheAgent) startProbe(ctx context.Context, s snapshotv1alpha1.NodeCacheSnapshot, row *snapshotv1alpha1.NodeCacheSnapshotStatus, attempt bool) {
	c.launchProbe(ctx, &cacheProbe{cacheUID: c.identity, snapshot: *s.DeepCopy(), before: cacheCloneRow(row), attempt: attempt})
}
func (c *nodeCacheAgent) startRecoveryProbe(ctx context.Context, recovery *cacheWorkResult) {
	c.launchProbe(ctx, &cacheProbe{cacheUID: c.identity, snapshot: *recovery.fill.snapshot.DeepCopy(), before: cacheCloneRow(recovery.fill.started), recovery: recovery, expected: append([]string(nil), recovery.fill.expectedContainers...)})
}
func (c *nodeCacheAgent) launchProbe(ctx context.Context, p *cacheProbe) {
	probeCtx, cancel := context.WithCancel(ctx)
	p.cancel = cancel
	c.probe = p
	go func() {
		result := c.inspectCopy(probeCtx, p.snapshot, p.expected)
		select {
		case c.results <- cacheWorkResult{kind: cacheWorkProbe, probe: p, inspection: result}:
		case <-ctx.Done():
		}
	}()
}
func (c *nodeCacheAgent) queueReady(s snapshotv1alpha1.NodeCacheSnapshot, before *snapshotv1alpha1.NodeCacheSnapshotStatus, size uint64, filled bool) {
	row := cachePending(s, nil)
	row.State = snapshotv1alpha1.NodeCacheCopyReady
	row.Size = resource.NewQuantity(int64(size), resource.BinarySI)
	event := ""
	if filled {
		event = "CopyReady"
	}
	change := &cacheStatusChange{cacheUID: c.identity, uid: s.ContentUID, before: cacheCloneRow(before), after: row, event: event}
	if !filled {
		change.selectedContentName = s.ContentName
	}
	c.changes[s.ContentUID] = change
}
