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
	size   uint64
	absent bool
	err    error
	at     time.Time
}
type cacheProbe struct {
	recovery *cacheWorkResult
	cacheUID ktypes.UID
	snapshot snapshotv1alpha1.NodeCacheSnapshot
	before   *snapshotv1alpha1.NodeCacheSnapshotStatus
	cancel   context.CancelFunc
}

func (c *nodeCacheAgent) inspectCopy(ctx context.Context, s snapshotv1alpha1.NodeCacheSnapshot) cacheProbeResult {
	result := cacheProbeResult{at: c.clock.Now()}
	root, err := artifact.ResolveContentRoot(c.basePath, s.ContentUID)
	if err != nil {
		result.err = errCacheInvalidCopy
		return result
	}
	// Only the content root's absence proves a missing copy. A missing manifest
	// or child is an invalid existing tree, never a missing managed directory.
	if _, err = os.Lstat(root); err != nil {
		result.absent = errors.Is(err, os.ErrNotExist)
		if !result.absent {
			result.err = err
		}
		return result
	}
	resolved, err := filepath.EvalSymlinks(root)
	if err != nil {
		result.err = err
		return result
	}
	if resolved != root {
		result.err = errCacheInvalidCopy
		return result
	}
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
	seen := make(map[string]bool)
	for _, container := range content.Spec.Source.PodRef.Containers {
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
			result.err = errCacheInvalidCopy
			return result
		}
		manifest, err := types.ReadManifest(path)
		if err != nil || manifest.Artifact.ContentUID != s.ContentUID || manifest.Artifact.ContainerName != container {
			result.err = errCacheInvalidCopy
			return result
		}
	}
	directory, err := os.OpenRoot(root)
	if err != nil {
		result.err = err
		return result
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
	if errors.Is(err, os.ErrPermission) {
		err = errCacheInvalidCopy
	}
	result.err = err
	return result
}
func (c *nodeCacheAgent) startProbe(ctx context.Context, s snapshotv1alpha1.NodeCacheSnapshot, row *snapshotv1alpha1.NodeCacheSnapshotStatus) {
	probeCtx, cancel := context.WithCancel(ctx)
	p := &cacheProbe{cacheUID: c.identity, snapshot: *s.DeepCopy(), before: cacheCloneRow(row), cancel: cancel}
	c.probe = p
	go func() {
		result := c.inspectCopy(probeCtx, p.snapshot)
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
