// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package backends implements maintenance.Backend for each supported store.
package backends

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/ai-dynamo/snapshot/agent/pkg/artifact"
	"github.com/ai-dynamo/snapshot/api/podcontract"
	"github.com/go-logr/logr"
)

// ErrMarkerNotSupported signals that the store cannot create a marker without replacing one: an
// S3-compatible service that does not support a conditional write.
var ErrMarkerNotSupported = errors.New("the store cannot create a marker without replacing one")

// ErrUnsafeArtifact signals a backend refused to touch what it found.
var ErrUnsafeArtifact = errors.New("artifact root is not an ordinary directory")

const NamePVC = "PVC"

// PVCBackend implements maintenance.Backend against a shared PVC mounted at basePath.
type PVCBackend struct {
	basePath string
}

func NewPVCBackend(basePath string) *PVCBackend {
	return &PVCBackend{basePath: basePath}
}

func (b *PVCBackend) Name() string {
	return NamePVC
}

func (b *PVCBackend) Delete(_ context.Context, contentUID string) error {
	return removeArtifactRoot(b.basePath, contentUID)
}

// DeleteHandles removes the directories that the handles name below the
// content's directory. It leaves the markers and everything else; the next
// sweep removes what remains. A handle outside the directory is skipped.
func (b *PVCBackend) DeleteHandles(_ context.Context, contentUID string, handles []string) error {
	for _, handle := range handles {
		rest, ok := handleSubpath(contentUID, handle)
		if !ok {
			continue
		}
		if err := removeOwnedSubpath(b.basePath, contentUID, rest); err != nil {
			return err
		}
	}
	return nil
}

func (b *PVCBackend) Candidates(_ context.Context, logger logr.Logger) (map[string]struct{}, error) {
	return enumerateSweepCandidates(b.basePath, logger)
}

// NonTargetArtifactCandidates enumerates only the reserved SnapshotJob non-target artifact namespace.
func (b *PVCBackend) NonTargetArtifactCandidates(_ context.Context, logger logr.Logger) (map[string]struct{}, error) {
	return enumerateOwnedRoots(b.basePath, podcontract.NonTargetArtifactsDirectory, logger)
}

// DeleteNonTargetArtifacts removes the whole directory of one positively failed attempt.
// The maintenance caller must first prove the writers have stopped.
func (b *PVCBackend) DeleteNonTargetArtifacts(_ context.Context, jobUID string) error {
	if _, err := podcontract.NonTargetArtifactSubdir(jobUID); err != nil {
		return err
	}
	return removeOwnedRoot(b.basePath, podcontract.NonTargetArtifactsDirectory, jobUID)
}

// removeArtifactRoot refuses non-ordinary (e.g. symlinked) directories.
func removeArtifactRoot(basePath, contentUID string) error {
	return removeOwnedRoot(basePath, "", contentUID)
}

func resolveOwnedParent(basePath, directory string) (string, error) {
	if directory == "" {
		return artifact.ResolveRoot(basePath)
	}
	if err := artifact.ValidateBasePath(basePath); err != nil {
		return "", err
	}
	if err := artifact.ValidatePathElement("artifact directory", directory); err != nil {
		return "", err
	}
	root := filepath.Join(basePath, directory)
	if err := artifact.ValidateContainment(basePath, root); err != nil {
		return "", err
	}
	return root, nil
}

func resolveOwnedRoot(basePath, directory, uid string) (string, string, error) {
	root, err := resolveOwnedParent(basePath, directory)
	if err != nil {
		return "", "", err
	}
	if err := artifact.ValidatePathElement("artifact owner UID", uid); err != nil {
		return "", "", err
	}
	owned := filepath.Join(root, uid)
	if err := artifact.ValidateContainment(root, owned); err != nil {
		return "", "", err
	}
	return root, owned, nil
}

func removeOwnedRoot(basePath, directory, uid string) error {
	artifactsRoot, root, err := resolveOwnedRoot(basePath, directory, uid)
	if err != nil {
		return err
	}
	if err := artifact.ValidateDirectory(artifactsRoot); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("%w: %w", ErrUnsafeArtifact, err)
	}
	if err := artifact.ValidateDirectory(root); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("%w: %w", ErrUnsafeArtifact, err)
	}
	if err := os.RemoveAll(root); err != nil {
		return fmt.Errorf("remove artifact root %q: %w", root, err)
	}
	return nil
}

func removeOwnedSubpath(basePath, uid, subpath string) error {
	artifactsRoot, root, err := resolveOwnedRoot(basePath, "", uid)
	if err != nil {
		return err
	}
	if err := artifact.ValidateDirectory(artifactsRoot); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("%w: %w", ErrUnsafeArtifact, err)
	}
	if err := artifact.ValidateDirectory(root); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("%w: %w", ErrUnsafeArtifact, err)
	}
	target := filepath.Join(root, filepath.FromSlash(subpath))
	if err := artifact.ValidateContainment(root, target); err != nil {
		return err
	}
	// The path is checked as text above, so a symlinked directory on it could still lead out of the
	// content directory. Refuse such a link, and remove through a root that cannot be left either.
	directory := root
	elements := strings.Split(subpath, "/")
	for _, element := range elements[:len(elements)-1] {
		directory = filepath.Join(directory, element)
		if err := artifact.ValidateDirectory(directory); err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil
			}
			return fmt.Errorf("%w: %w", ErrUnsafeArtifact, err)
		}
	}
	contentRoot, err := os.OpenRoot(root)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("open artifact root %q: %w", root, err)
	}
	defer contentRoot.Close()
	if err := contentRoot.RemoveAll(filepath.FromSlash(subpath)); err != nil {
		return fmt.Errorf("remove artifact %q: %w", target, err)
	}
	return nil
}

// enumerateSweepCandidates skips unsafe entries rather than deleting them.
func enumerateSweepCandidates(basePath string, logger logr.Logger) (map[string]struct{}, error) {
	return enumerateOwnedRoots(basePath, "", logger)
}

func enumerateOwnedRoots(basePath, directory string, logger logr.Logger) (map[string]struct{}, error) {
	artifactsRoot, err := resolveOwnedParent(basePath, directory)
	if err != nil {
		return nil, err
	}
	if err := artifact.ValidateDirectory(artifactsRoot); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return map[string]struct{}{}, nil
		}
		return nil, err
	}
	entries, err := os.ReadDir(artifactsRoot)
	if err != nil {
		if os.IsNotExist(err) {
			return map[string]struct{}{}, nil
		}
		return nil, fmt.Errorf("enumerate artifact roots: %w", err)
	}
	candidates := make(map[string]struct{}, len(entries))
	for _, entry := range entries {
		name := entry.Name()
		if err := artifact.ValidatePathElement("artifact directory entry", name); err != nil {
			logger.Error(err, "Ignoring unsafe artifact directory entry", "entry", name)
			continue
		}
		_, path, err := resolveOwnedRoot(basePath, directory, name)
		if err != nil {
			logger.Error(err, "Ignoring unresolved artifact directory entry", "entry", name)
			continue
		}
		if err := artifact.ValidateDirectory(path); err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				logger.Error(err, "Ignoring unexpected artifact directory entry", "entry", name)
			}
			continue
		}
		candidates[name] = struct{}{}
	}
	return candidates, nil
}

// ReadMarker returns the marker of one content directory. It reports false
// when the directory or the marker is absent.
func (b *PVCBackend) ReadMarker(_ context.Context, contentUID, name string) ([]byte, bool, error) {
	if err := validateMarkerName(name); err != nil {
		return nil, false, err
	}
	artifactsRoot, root, err := resolveOwnedRoot(b.basePath, "", contentUID)
	if err != nil {
		return nil, false, err
	}
	for _, dir := range []string{artifactsRoot, root} {
		if err := artifact.ValidateDirectory(dir); err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil, false, nil
			}
			return nil, false, fmt.Errorf("%w: %w", ErrUnsafeArtifact, err)
		}
	}
	file := filepath.Join(root, name)
	info, err := os.Lstat(file)
	if errors.Is(err, os.ErrNotExist) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("inspect marker %q: %w", file, err)
	}
	if !info.Mode().IsRegular() || info.Size() > maxMarkerSize {
		return nil, false, fmt.Errorf("%w: marker %q is not a small regular file", ErrUnsafeArtifact, file)
	}
	data, err := os.ReadFile(file)
	if err != nil {
		return nil, false, fmt.Errorf("read marker %q: %w", file, err)
	}
	return data, true, nil
}

// PublicationExists reports whether the store holds a complete publication at
// the artifact handle. It reports false when a directory on the path or the
// mark of the publication is absent. A symlink on the path is an error: it
// could lead out of the store.
func (b *PVCBackend) PublicationExists(_ context.Context, handle string) (bool, error) {
	uid, container, err := publicationHandle(handle)
	if err != nil {
		return false, err
	}
	artifactsRoot, root, err := resolveOwnedRoot(b.basePath, "", uid)
	if err != nil {
		return false, err
	}
	containers := filepath.Join(root, containersDirectory)
	publication := filepath.Join(containers, container)
	for _, dir := range []string{artifactsRoot, root, containers, publication} {
		if err := artifact.ValidateDirectory(dir); err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return false, nil
			}
			return false, fmt.Errorf("%w: %w", ErrUnsafeArtifact, err)
		}
	}
	mark := filepath.Join(publication, pvcPublicationMark)
	info, err := os.Lstat(mark)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("inspect %q: %w", mark, err)
	}
	if !info.Mode().IsRegular() {
		return false, fmt.Errorf("%w: %q is not a regular file", ErrUnsafeArtifact, mark)
	}
	return true, nil
}

// WriteMarker creates the marker of one content directory, and the directory
// when it is absent. It never changes a marker that exists and reports
// whether it created one.
func (b *PVCBackend) WriteMarker(_ context.Context, contentUID, name string, data []byte) (bool, error) {
	if err := validateMarkerName(name); err != nil {
		return false, err
	}
	artifactsRoot, root, err := resolveOwnedRoot(b.basePath, "", contentUID)
	if err != nil {
		return false, err
	}
	if err := os.MkdirAll(artifactsRoot, 0o755); err != nil {
		return false, fmt.Errorf("create artifacts directory %q: %w", artifactsRoot, err)
	}
	if err := artifact.ValidateDirectory(artifactsRoot); err != nil {
		return false, fmt.Errorf("%w: %w", ErrUnsafeArtifact, err)
	}
	if err := os.Mkdir(root, 0o755); err != nil && !errors.Is(err, os.ErrExist) {
		return false, fmt.Errorf("create artifact root %q: %w", root, err)
	}
	if err := artifact.ValidateDirectory(root); err != nil {
		return false, fmt.Errorf("%w: %w", ErrUnsafeArtifact, err)
	}
	file := filepath.Join(root, name)
	if _, err := os.Lstat(file); err == nil {
		return false, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return false, fmt.Errorf("inspect marker %q: %w", file, err)
	}
	// The marker is written in full under a private name and then published, so that
	// a reader never sees a partial record and a crash never leaves one under the name.
	temporary, err := writeTemporaryMarker(root, name, data)
	if err != nil {
		return false, err
	}
	defer func() { _ = os.Remove(temporary) }()
	err = linkFile(temporary, file)
	switch {
	case err == nil:
		return true, nil
	case errors.Is(err, os.ErrExist):
		return false, nil
	case !noHardLinks(err):
		return false, fmt.Errorf("publish marker %q: %w", file, err)
	}
	// A filesystem without hard links gets the complete file by a rename that does not replace.
	// Without that, the marker is not published: a plain rename could replace the marker of
	// another writer, and a marker that names another cluster protects the data of that cluster.
	err = renameNoReplaceFile(temporary, file)
	switch {
	case err == nil:
		return true, nil
	case errors.Is(err, os.ErrExist):
		return false, nil
	case noAtomicRename(err):
		return false, fmt.Errorf("publish marker %q: %w", file, ErrNoAtomicMarker)
	}
	return false, fmt.Errorf("publish marker %q: %w", file, err)
}

// ErrNoAtomicMarker means that the filesystem supports neither a hard link nor a rename that
// does not replace, so a marker cannot be published without a risk of replacing another one.
var ErrNoAtomicMarker = errors.New("the filesystem has no atomic way to publish a marker without replacing one")

// linkFile and renameNoReplaceFile are variables so that a test can stand in for a filesystem
// with other abilities.
var (
	linkFile            = os.Link
	renameNoReplaceFile = renameNoReplace
)

// noAtomicRename reports whether err says that the filesystem cannot do a rename that does not replace.
func noAtomicRename(err error) bool {
	return errors.Is(err, syscall.EINVAL) || errors.Is(err, syscall.ENOSYS) ||
		errors.Is(err, syscall.ENOTSUP) || errors.Is(err, syscall.EOPNOTSUPP)
}

// noHardLinks reports whether err says that the filesystem cannot make a hard link.
func noHardLinks(err error) bool {
	return errors.Is(err, syscall.EPERM) || errors.Is(err, syscall.ENOTSUP) ||
		errors.Is(err, syscall.EOPNOTSUPP) || errors.Is(err, syscall.ENOSYS)
}

func writeTemporaryMarker(root, name string, data []byte) (string, error) {
	f, err := os.CreateTemp(root, "."+name+".tmp-*")
	if err != nil {
		return "", fmt.Errorf("create temporary marker in %q: %w", root, err)
	}
	path := f.Name()
	fail := func(err error) (string, error) {
		_ = f.Close()
		_ = os.Remove(path)
		return "", fmt.Errorf("write temporary marker %q: %w", path, err)
	}
	if _, err := f.Write(data); err != nil {
		return fail(err)
	}
	if err := f.Chmod(0o644); err != nil {
		return fail(err)
	}
	if err := f.Sync(); err != nil {
		return fail(err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(path)
		return "", fmt.Errorf("write temporary marker %q: %w", path, err)
	}
	return path, nil
}
