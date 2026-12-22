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

// DirectoryAbsent rejects a link at any component, including a dangling
// link. Callers construct this absolute path through the artifact layout API.
func DirectoryAbsent(path string) (bool, error) {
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

// ArtifactUID returns the UID that names the artifact of the content:
// in the snapshot store, in the node cache and in the checkpoint manifest. It
// is the UID of the content that took the checkpoint. Imported content has
// another UID, so for it the UID is the one in its artifact handle. The
// manifest checks then confirm that the artifact at the handle records the
// same UID. They do not tie the artifact to the imported content: for an
// import, the store and the handle are the identity of the artifact.
func ArtifactUID(content *snapshotv1alpha1.PodSnapshotContent) (string, error) {
	if !content.IsImported() {
		return string(content.UID), nil
	}
	published, err := ImportedArtifact(content)
	if err != nil {
		return "", err
	}
	// The handle can be long, so the error does not repeat it.
	segments := strings.Split(published.ArtifactHandle, "/")
	if len(segments) != 4 || segments[0] != artifact.DirectoryName ||
		segments[2] != artifact.ContainersDirectoryName || segments[3] != published.ContainerName {
		return "", fmt.Errorf("the artifact handle of imported PodSnapshotContent %s does not have the form %s/<uid>/%s/%s",
			content.Name, artifact.DirectoryName, artifact.ContainersDirectoryName, published.ContainerName)
	}
	if err := artifact.ValidatePathElement("artifact owner UID", segments[1]); err != nil {
		return "", fmt.Errorf("the artifact handle of imported PodSnapshotContent %s: %w", content.Name, err)
	}
	return segments[1], nil
}
