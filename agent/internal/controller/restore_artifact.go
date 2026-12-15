// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/go-logr/logr"

	"github.com/ai-dynamo/snapshot/agent/internal/nsmount"
	"github.com/ai-dynamo/snapshot/agent/internal/pagebroker"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
	"github.com/ai-dynamo/snapshot/agent/pkg/artifact"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// handleContainersDirectory is the third segment of an artifact handle, which
// has the form artifacts/<uid>/containers/<container>.
const handleContainersDirectory = "containers"

// capturedContainer returns the name of the container that the checkpoint of
// the content holds. Content that took the checkpoint names it in
// spec.source. Imported content has no source: the container is the one that
// its published artifact names.
func capturedContainer(content *snapshotv1alpha1.PodSnapshotContent) (string, error) {
	if !content.IsImported() {
		return singleTargetContainer(content.Spec.Source.PodRef.Containers)
	}
	published, err := importedArtifact(content)
	if err != nil {
		return "", err
	}
	return published.ContainerName, nil
}

// importedArtifact returns the one artifact that imported content records in
// status.storage. An import holds the checkpoint of one container.
func importedArtifact(content *snapshotv1alpha1.PodSnapshotContent) (*snapshotv1alpha1.PublishedContainerArtifact, error) {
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

// restoreArtifactUID returns the UID that names the artifact of the content:
// in the snapshot store, in the node cache and in the checkpoint manifest. It
// is the UID of the content that took the checkpoint. Imported content has
// another UID, so for it the UID is the one in its artifact handle. The
// manifest checks then confirm that the artifact at the handle records the
// same UID. They do not tie the artifact to the imported content: for an
// import, the store and the handle are the identity of the artifact.
func restoreArtifactUID(content *snapshotv1alpha1.PodSnapshotContent) (string, error) {
	if !content.IsImported() {
		return string(content.UID), nil
	}
	published, err := importedArtifact(content)
	if err != nil {
		return "", err
	}
	// The handle can be long, so the error does not repeat it.
	segments := strings.Split(published.ArtifactHandle, "/")
	if len(segments) != 4 || segments[0] != artifact.DirectoryName ||
		segments[2] != handleContainersDirectory || segments[3] != published.ContainerName {
		return "", fmt.Errorf("the artifact handle of imported PodSnapshotContent %s does not have the form %s/<uid>/%s/%s",
			content.Name, artifact.DirectoryName, handleContainersDirectory, published.ContainerName)
	}
	if err := artifact.ValidatePathElement("artifact owner UID", segments[1]); err != nil {
		return "", fmt.Errorf("the artifact handle of imported PodSnapshotContent %s: %w", content.Name, err)
	}
	return segments[1], nil
}

// restoreArtifacts selects a checkpoint in the node cache or snapshot store.
type restoreArtifacts struct {
	storage *storeAccess
	config  *types.AgentConfig
	log     logr.Logger
	// nodeCacheBasePath is where node cache copies are read. Empty when off.
	nodeCacheBasePath string
}

// resolveRestoreArtifact returns the checkpoint a restore reads: a usable copy
// in the node cache, otherwise the one in the snapshot store.
func (w restoreArtifacts) resolveRestoreArtifact(
	ctx context.Context,
	podKey string,
	target *restoreTarget,
	content *snapshotv1alpha1.PodSnapshotContent,
) (*restoreArtifact, error) {
	cached, miss := w.resolveNodeCacheArtifact(podKey, target)
	if cached != nil {
		return cached, nil
	}
	artifact, err := w.resolveStoreArtifact(ctx, podKey, target, content)
	if err != nil {
		return nil, err
	}
	artifact.BasePath = w.config.Storage.BasePath
	artifact.RestoreMode = w.config.PageBroker.RestoreMode
	artifact.NodeCacheMiss = miss
	return artifact, nil
}

// resolveNodeCacheArtifact looks for a copy in the node cache. It never fails
// a restore: an absent or unusable copy is reported as a miss.
func (w restoreArtifacts) resolveNodeCacheArtifact(podKey string, target *restoreTarget) (*restoreArtifact, string) {
	basePath := w.nodeCacheBasePath
	if basePath == "" {
		return nil, ""
	}
	path, err := nsmount.ResolveArtifact(basePath, target.ContentUID, target.SourceContainerName)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, "this node holds no copy"
		}
		w.log.Error(err, "Unable to inspect node cache copy; restoring from the snapshot store", "pod", podKey)
		return nil, "the copy on this node could not be read"
	}
	manifest, err := types.ReadManifest(path)
	if err != nil {
		w.log.Error(err, "Node cache copy has no readable manifest; restoring from the snapshot store", "pod", podKey, "artifact_path", path)
		return nil, "the copy on this node has no readable manifest"
	}
	if manifest.Artifact.ContentUID != target.ContentUID || manifest.Artifact.ContainerName != target.SourceContainerName {
		w.log.Info("Node cache copy belongs to another checkpoint; restoring from the snapshot store",
			"pod", podKey, "artifact_path", path,
			"manifest_content_uid", manifest.Artifact.ContentUID, "manifest_container", manifest.Artifact.ContainerName)
		return nil, "the copy on this node belongs to another checkpoint"
	}
	return &restoreArtifact{
		SnapshotName:        target.SnapshotName,
		ContentUID:          target.ContentUID,
		SourceContainerName: target.SourceContainerName,
		Path:                path,
		NodeCache:           true,
		BasePath:            w.nodeCacheBasePath,
		RestoreMode:         restoreModeDirect,
		Manifest:            manifest,
	}, ""
}

// resolveStoreArtifact resolves the checkpoint in the snapshot store: legacy
// content by its directory, bound content by its published container.
func (w restoreArtifacts) resolveStoreArtifact(
	ctx context.Context,
	podKey string,
	target *restoreTarget,
	content *snapshotv1alpha1.PodSnapshotContent,
) (*restoreArtifact, error) {
	if content.Spec.Storage != nil {
		return w.resolveBoundRestoreArtifact(ctx, target, content)
	}
	path, err := nsmount.ResolveArtifactPath(w.config.Storage.BasePath, target.ContentUID, target.SourceContainerName)
	if err != nil {
		return nil, err
	}
	ready, err := w.restoreArtifactReady(w.log, podKey, path)
	if err != nil {
		var pathErr *os.PathError
		if errors.As(err, &pathErr) {
			w.log.Error(err, "Unable to inspect restore artifact", "pod", podKey, "artifact_path", path)
			return nil, newRestorePendingError(artifactPendingReason, fmt.Sprintf("Unable to inspect artifact %s; retrying", path))
		}
		return nil, err
	}
	if !ready {
		// Ready guarantees a usable artifact; absence is stale state, not a retryable dependency.
		return nil, fmt.Errorf("artifact %s for Ready PodSnapshotContent %s is missing", path, content.Name)
	}
	return &restoreArtifact{
		SnapshotName:        target.SnapshotName,
		ContentUID:          target.ContentUID,
		SourceContainerName: target.SourceContainerName,
		Path:                path,
	}, nil
}

func (w restoreArtifacts) resolveBoundRestoreArtifact(
	ctx context.Context,
	target *restoreTarget,
	content *snapshotv1alpha1.PodSnapshotContent,
) (*restoreArtifact, error) {
	storage, err := w.storage.resolveStorage(ctx, content.Spec.Storage)
	if err != nil {
		return nil, err
	}
	if content.Status.Storage != nil {
		for _, published := range content.Status.Storage.Artifacts {
			if published.ContainerName != target.SourceContainerName {
				continue
			}
			return &restoreArtifact{
				SnapshotName:        target.SnapshotName,
				ContentUID:          target.ContentUID,
				SourceContainerName: target.SourceContainerName,
				PublishedArtifact: &pagebroker.PublishedArtifact{
					StoreId:        content.Spec.Storage.StoreID,
					ArtifactHandle: published.ArtifactHandle,
					Storage:        storage,
				},
			}, nil
		}
	}
	return nil, newRestorePendingError(artifactPendingReason,
		fmt.Sprintf("Waiting for a published artifact for container %s", target.SourceContainerName))
}

func (w restoreArtifacts) restoreArtifactReady(log logr.Logger, podKey, artifactPath string) (bool, error) {
	info, err := os.Stat(artifactPath)
	if err != nil {
		if os.IsNotExist(err) {
			log.V(1).Info("Artifact not ready on disk, skipping restore", "pod", podKey, "artifact_path", artifactPath)
			return false, nil
		}
		return false, fmt.Errorf("stat artifact path %s: %w", artifactPath, err)
	}
	if !info.IsDir() {
		return false, fmt.Errorf("artifact path %s is not a directory", artifactPath)
	}
	return true, nil
}
