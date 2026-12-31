// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package localcopy

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/ai-dynamo/snapshot/agent/internal/nsmount"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
	"github.com/ai-dynamo/snapshot/agent/pkg/artifact"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

var ErrInvalidCopy = errors.New("existing local copy is unusable")

type Copy struct {
	Path     string
	Manifest *types.CheckpointManifest
}

// Read reads one identity-checked manifest. On manifest errors the partial
// result retains its resolved path; an identity mismatch also retains the
// observed manifest for diagnostics. Only a nil error makes the copy usable.
func Read(basePath, contentUID, container string) (Copy, error) {
	path, err := nsmount.ResolveArtifact(basePath, contentUID, container)
	if err != nil {
		return Copy{}, err
	}
	return readManifest(path, contentUID, container)
}

// A managed restore must distinguish a missing directory from a dangling link.
func readManaged(basePath, contentUID, artifactUID, container string) (Copy, error) {
	path, err := nsmount.ResolveArtifactPath(basePath, contentUID, container)
	if err != nil {
		return Copy{}, err
	}
	absent, err := directoryAbsent(path, basePath)
	if err != nil {
		return Copy{}, err
	}
	if absent {
		return Copy{}, os.ErrNotExist
	}
	return readManifest(path, artifactUID, container)
}

func readManifest(path, contentUID, container string) (Copy, error) {
	manifest, err := types.ReadManifest(path)
	copy := Copy{Path: path, Manifest: manifest}
	if err != nil {
		return copy, err
	}
	if !manifest.Artifact.Matches(contentUID, container) {
		return copy, ErrInvalidCopy
	}
	return copy, nil
}

func directoryAbsent(path, root string) (bool, error) {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return false, ErrInvalidCopy
	}
	// Check each path prefix once, including the final directory.
	for end := 1; end <= len(path); end++ {
		if end < len(path) && path[end] != filepath.Separator {
			continue
		}
		info, err := os.Lstat(path[:end])
		if errors.Is(err, os.ErrNotExist) {
			// A missing cache mount tells us nothing about this copy.
			if end <= len(root) {
				return false, errors.New("node cache root unavailable")
			}
			return true, nil
		}
		if err != nil {
			return false, err
		}
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return false, ErrInvalidCopy
		}
	}
	return false, nil
}

// ImportedArtifact returns the one artifact that imported content records in
// status.storage. An import holds the checkpoint of one container.
func ImportedArtifact(content *snapshotv1alpha1.PodSnapshotContent) (*snapshotv1alpha1.PublishedContainerArtifact, error) {
	count := 0
	if content.Status.Storage != nil {
		count = len(content.Status.Storage.Artifacts)
	}
	if count != 1 {
		return nil, fmt.Errorf("imported PodSnapshotContent %s must record exactly one published artifact, got %d", content.Name, count)
	}
	published := &content.Status.Storage.Artifacts[0]
	if strings.TrimSpace(published.ContainerName) == "" {
		return nil, fmt.Errorf("the published artifact of imported PodSnapshotContent %s names no container", content.Name)
	}
	return published, nil
}

// ArtifactUID identifies the source recorded in the checkpoint manifest.
func ArtifactUID(content *snapshotv1alpha1.PodSnapshotContent) (string, error) {
	uid, _, err := ArtifactIdentity(content)
	return uid, err
}

// ArtifactIdentity also returns the container named in an import's handle.
// Native content can have several containers, so it returns no single name.
func ArtifactIdentity(content *snapshotv1alpha1.PodSnapshotContent) (string, string, error) {
	if !content.IsImported() {
		return string(content.UID), "", nil
	}
	published, err := ImportedArtifact(content)
	if err != nil {
		return "", "", err
	}
	// The handle can be long, so the error does not repeat it.
	uid, container, err := artifact.ParseHandle(published.ArtifactHandle)
	if err != nil || container != published.ContainerName {
		return "", "", fmt.Errorf("the artifact handle of imported PodSnapshotContent %s does not have the form %s/<uid>/%s/%s",
			content.Name, artifact.DirectoryName, artifact.ContainersDirectoryName, published.ContainerName)
	}
	return uid, container, nil
}
