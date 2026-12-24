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
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	// PageBroker creates this empty file before it publishes a managed copy.
	// A manual copy has the same manifests, and Snapshot never adopts it.
	managedCopyMarker = ".snapshot-managed"
	// PageBroker moves a copy here before it deletes the files.
	cacheDeleteDirectory = ".delete"
)

type copyState int

const (
	// copyUnknown means that the disk gave no answer now.
	copyUnknown copyState = iota
	// copyAbsent means that nothing is at the destination.
	copyAbsent
	// copyPresent means that a complete managed copy is at the destination.
	copyPresent
	// copyBlocked means that the destination holds something else.
	copyBlocked
	// copyUnreadable means that the agent may not read the destination.
	copyUnreadable
)

// finding is what the disk shows for one copy.
type finding struct {
	state       copyState
	artifactUID string
	size        uint64
	err         error
}

// Verify the managed layout and manifests before counting bytes.
func inspectCopy(ctx context.Context, basePath, artifactUID string, expected []string) finding {
	root, err := artifact.ResolveContentRoot(basePath, artifactUID)
	if err != nil {
		return finding{state: copyBlocked}
	}
	// A removal that PageBroker has not finished still owns this UID.
	if finished, err := localcopy.DirectoryAbsent(filepath.Join(basePath, cacheDeleteDirectory, artifactUID)); err != nil || !finished {
		return finding{state: copyUnknown, err: errCacheUnavailable}
	}
	absent, err := localcopy.DirectoryAbsent(root)
	switch {
	case err != nil:
		return inspectionFailure(root, err)
	case absent:
		return finding{state: copyAbsent}
	}
	marker, err := os.Lstat(filepath.Join(root, managedCopyMarker))
	if err != nil {
		return inspectionFailure(root, err)
	}
	if !marker.Mode().IsRegular() || marker.Size() != 0 {
		return finding{state: copyBlocked}
	}
	containers, err := cacheManagedContainers(root)
	if err != nil {
		return inspectionFailure(root, err)
	}
	if expected != nil && len(expected) != len(containers) {
		return finding{state: copyBlocked}
	}
	for _, name := range expected {
		if !containers[name] {
			return finding{state: copyBlocked}
		}
	}
	for name := range containers {
		if err := ctx.Err(); err != nil {
			return finding{state: copyUnknown, err: err}
		}
		if _, err := localcopy.Read(basePath, artifactUID, name); err != nil {
			return inspectionFailure(root, err)
		}
	}
	size, err := copySize(ctx, root)
	if err != nil {
		return inspectionFailure(root, err)
	}
	return finding{state: copyPresent, size: size}
}

// copyGone reports that neither a copy nor an unfinished removal holds the UID.
func copyGone(basePath, artifactUID string) bool {
	root, err := artifact.ResolveContentRoot(basePath, artifactUID)
	if err != nil {
		return false
	}
	for _, path := range []string{filepath.Join(basePath, cacheDeleteDirectory, artifactUID), root} {
		if absent, err := localcopy.DirectoryAbsent(path); err != nil || !absent {
			return false
		}
	}
	return true
}

// cacheManagedContainers lists the containers of a managed copy. The root
// holds the marker and the containers directory, and nothing else.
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

// copySize adds the sizes of the files of a copy. A copy holds only
// directories and regular files.
func copySize(ctx context.Context, root string) (uint64, error) {
	var size uint64
	directory, err := os.OpenRoot(root)
	if err != nil {
		return 0, err
	}
	defer directory.Close()
	err = fs.WalkDir(directory.FS(), ".", func(_ string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() || uint64(info.Size()) > math.MaxInt64-size {
			return errCacheInvalidCopy
		}
		size += uint64(info.Size())
		return nil
	})
	return size, err
}

// A failed read leaves ownership unresolved. A missing child may mean the whole copy disappeared.
func inspectionFailure(root string, err error) finding {
	if errors.Is(err, os.ErrNotExist) {
		absent, rootErr := localcopy.DirectoryAbsent(root)
		switch {
		case rootErr == nil && absent:
			return finding{state: copyAbsent}
		case rootErr != nil:
			err = rootErr
		default:
			err = errCacheInvalidCopy
		}
	}
	var pathError *os.PathError
	var syscallError *os.SyscallError
	var errno syscall.Errno
	switch {
	case errors.Is(err, errCacheInvalidCopy), errors.Is(err, syscall.ELOOP), errors.Is(err, syscall.ENOTDIR):
		return finding{state: copyBlocked}
	case errors.Is(err, os.ErrPermission):
		return finding{state: copyUnreadable, err: err}
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded),
		errors.As(err, &pathError), errors.As(err, &syscallError), errors.As(err, &errno):
		return finding{state: copyUnknown, err: err}
	}
	// A manifest that does not parse is not a managed copy.
	return finding{state: copyBlocked}
}

// inspect looks at one copy. It never changes the disk.
func (c *Controller) inspect(ctx context.Context, target inspection) finding {
	if target.checkMissing {
		return c.inspectMissing(ctx, target)
	}
	// A row that holds a directory names it. Otherwise the selection does.
	artifactUID := target.artifactUID
	if artifactUID == "" && target.snapshot != nil {
		artifactUID = target.snapshot.ArtifactUID
	}
	if artifactUID == "" || target.snapshot != nil && target.snapshot.ArtifactUID != artifactUID {
		return finding{state: copyUnknown, err: errCacheInvalidCopy}
	}
	if copyGone(c.basePath, artifactUID) {
		// An absent directory needs no content read.
		return finding{state: copyAbsent, artifactUID: artifactUID}
	}
	var containers []string
	if target.snapshot != nil {
		// Something is at the destination. The content names the containers
		// that a complete copy holds.
		uid, names, err := c.copyIdentity(ctx, *target.snapshot)
		switch {
		case errors.Is(err, errCacheInvalidCopy), err == nil && uid != artifactUID:
			return finding{state: copyBlocked, artifactUID: artifactUID}
		case err == nil:
			containers = names
		case apierrors.IsNotFound(err) && target.artifactUID != "":
			// The content is gone. The names on disk are the only record.
		default:
			return finding{state: copyUnknown, err: err}
		}
	}
	found := inspectCopy(ctx, c.basePath, artifactUID, containers)
	found.artifactUID = artifactUID
	return found
}

// copyIdentity reads the content of a selected copy for the UID of its
// directory and for its containers.
func (c *Controller) copyIdentity(ctx context.Context, s snapshotv1alpha1.NodeCacheSnapshot) (string, []string, error) {
	content := &snapshotv1alpha1.PodSnapshotContent{}
	readCtx, cancel := context.WithTimeout(ctx, cacheReadTimeout)
	defer cancel()
	if err := c.client.Get(readCtx, client.ObjectKey{Name: s.ContentName}, content); err != nil {
		return "", nil, err
	}
	if string(content.UID) != s.ContentUID {
		return "", nil, errCacheInvalidCopy
	}
	return cacheContentIdentity(content)
}

// cacheContentIdentity returns the UID of the directory of a content, and its
// containers. For an imported content the UID is the one in its artifact handle.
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

// During a fill, only inspect copies that cannot increase usage.
func (c *Controller) inspections(next *snapshotv1alpha1.SnapshotNodeCache, now time.Time) []inspection {
	var targets []inspection
	add := func(target inspection) {
		if !c.due(target.uid, now) || target.snapshot != nil && target.snapshot.ArtifactUID == "" {
			return
		}
		if row := cacheRow(next, target.uid); row != nil {
			target.from = row.State
			if cacheRowHoldsDirectory(row) {
				target.artifactUID = cacheRowArtifactUID(row)
			}
		}
		targets = append(targets, target)
	}
	idle := c.fill == nil && c.unconfirmed == nil
	candidate := c.fillCandidate(next, now)
	if candidate != nil {
		// A fill always inspects its destination first.
		if _, inspected := c.prefill(candidate); !inspected {
			add(inspection{uid: candidate.ContentUID, snapshot: candidate.DeepCopy(), forFill: true})
		}
	}
	for i := range next.Status.Snapshots {
		row := &next.Status.Snapshots[i]
		selected := cacheSelection(next, row.ContentUID)
		switch {
		case idle && (row.State == snapshotv1alpha1.NodeCacheCopyFilling ||
			row.Reason == snapshotv1alpha1.NodeCacheCopyMissing && selected == nil):
			// No fill runs, so the disk says how the fill ended. A missing copy
			// can still hold other containers that PageBroker must delete.
			add(inspection{uid: row.ContentUID, snapshot: selected.DeepCopy()})
		case row.State == snapshotv1alpha1.NodeCacheCopyReady && selected != nil:
			if container, reported := c.missing[row.ContentUID]; reported {
				add(inspection{uid: row.ContentUID, snapshot: selected.DeepCopy(), container: container, checkMissing: true})
			}
		}
	}
	// Settle earlier attempts and missing reports before optional discovery.
	if len(targets) > 0 && candidate == nil {
		return targets
	}
	full := len(next.Status.Snapshots) >= snapshotv1alpha1.NodeCacheMaxSnapshots
	for i := range next.Spec.Snapshots {
		s := &next.Spec.Snapshots[i]
		// A selected copy with no row can be on disk already.
		if idle && !full && s != candidate && !c.absent[s.ContentUID] && cacheRow(next, s.ContentUID) == nil {
			add(inspection{uid: s.ContentUID, snapshot: s.DeepCopy()})
		}
	}
	return targets
}
