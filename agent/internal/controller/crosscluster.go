// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	corev1 "k8s.io/api/core/v1"

	"github.com/ai-dynamo/snapshot/agent/internal/types"
	"github.com/ai-dynamo/snapshot/api/podcontract"
)

// A cross-cluster restore reads a checkpoint that was imported from another
// cluster's store. There are no local PodSnapshot/PodSnapshotContent objects —
// the importing cluster may not run the operator at all — so the checkpoint
// manifest is the identity: the artifact's content UID and captured container
// name come from it, not from a CR chain.
//
// Discovery walks the snapshot store for container manifests and keeps their
// common content UID. A candidate counts only when its directory carries the
// UID its manifest records, with no symlinked component — the same layout
// guarantee ordinary restores get from nsmount, applied at whichever of the
// two supported layouts the import landed in:
//
//	<store>/<content-uid>/containers/<container>        (source store layout)
//	<store>/artifacts/<content-uid>/containers/<container> (bound-store layout)

const (
	// maxCrossClusterContentRoots bounds the store scan. A store holding more
	// candidates than this is ambiguous by construction — the operator should
	// import one snapshot per store — and scanning it unbounded would let one
	// large import turn every restore preflight into a full-store walk.
	maxCrossClusterContentRoots = 256

	// maxCrossClusterContainerManifests bounds the manifests one scan reads,
	// across all content roots.
	maxCrossClusterContainerManifests = 256

	// maxCrossClusterConflictListing bounds the identities named in an
	// ambiguity error, so a store full of imports cannot produce a
	// kilobyte-long restore failure message.
	maxCrossClusterConflictListing = 3
)

// errCrossClusterCheckpointNotFound reports that the store holds no readable,
// layout-consistent checkpoint manifest. The controller turns this into an
// ArtifactPending error: the import may simply not have landed yet.
var errCrossClusterCheckpointNotFound = errors.New("no imported checkpoint manifest found in the snapshot store")

// crossClusterCheckpoint is the one imported snapshot a scan found: its
// manifest identity, one parsed manifest per captured container, and the
// on-disk artifact directory each manifest was found at.
type crossClusterCheckpoint struct {
	contentUID string
	manifests  map[string]*types.CheckpointManifest
	paths      map[string]string
}

// importedArtifactDir accepts a candidate container directory for one
// imported container: its content root must be named after the UID the
// manifest records, and the directory must contain no symlinked component.
// It returns the accepted directory, or "" when the candidate does not
// describe a usable imported artifact.
func importedArtifactDir(contentRoot, uid, container string) string {
	if filepath.Base(contentRoot) != uid {
		return ""
	}
	containerDir := filepath.Join(contentRoot, "containers", container)
	resolved, err := filepath.EvalSymlinks(containerDir)
	if err != nil || resolved != containerDir {
		return ""
	}
	info, err := os.Stat(containerDir)
	if err != nil || !info.IsDir() {
		return ""
	}
	return containerDir
}

// discoverCrossClusterCheckpoint scans the snapshot store for imported
// container manifests. It returns an error when the store holds checkpoints
// from more than one content — the caller decides which error a missing
// checkpoint becomes.
func discoverCrossClusterCheckpoint(storeRoot string) (*crossClusterCheckpoint, error) {
	checkpoints := make(map[string]*crossClusterCheckpoint)
	manifestsRead := 0

	addManifest := func(manifest *types.CheckpointManifest, artifactDir string) error {
		uid := strings.TrimSpace(manifest.Artifact.ContentUID)
		container := strings.TrimSpace(manifest.Artifact.ContainerName)
		if uid == "" || container == "" || artifactDir == "" {
			// A manifest that cannot identify its own artifact, or one whose
			// directory does not match that identity, is not a candidate.
			return nil
		}
		if _, known := checkpoints[uid]; !known && len(checkpoints) == 1 {
			uids := make([]string, 0, 2)
			for knownUID := range checkpoints {
				uids = append(uids, knownUID)
			}
			uids = append(uids, uid)
			sort.Strings(uids)
			return fmt.Errorf("the snapshot store holds imported checkpoints from %d contents (%s); import one snapshot per store",
				len(uids), boundedUIDListing(uids))
		}
		checkpoint := checkpoints[uid]
		if checkpoint == nil {
			checkpoint = &crossClusterCheckpoint{
				contentUID: uid,
				manifests:  make(map[string]*types.CheckpointManifest),
				paths:      make(map[string]string),
			}
			checkpoints[uid] = checkpoint
		}
		checkpoint.manifests[container] = manifest
		checkpoint.paths[container] = artifactDir
		return nil
	}

	rootsErr := eachCrossClusterContentRoot(storeRoot, func(contentRoot string) error {
		containersDir := filepath.Join(contentRoot, "containers")
		entries, err := os.ReadDir(containersDir)
		if err != nil {
			// A content root without a containers directory is not a
			// checkpoint; other read errors are handled the same way, by
			// skipping a candidate the agent cannot parse right now.
			return nil
		}
		for _, entry := range entries {
			if !entry.IsDir() {
				continue
			}
			if manifestsRead >= maxCrossClusterContainerManifests {
				return fmt.Errorf("the snapshot store holds more than %d candidate container manifests; import one snapshot per store", maxCrossClusterContainerManifests)
			}
			manifestsRead++
			manifest, err := types.ReadManifest(filepath.Join(containersDir, entry.Name()))
			if err != nil {
				continue
			}
			// The manifest must name the directory it was found in: a
			// containers/main/manifest.yaml claiming "sidecar" would
			// otherwise be read as a sidecar artifact and could select the
			// wrong container.
			if strings.TrimSpace(manifest.Artifact.ContainerName) != entry.Name() {
				continue
			}
			artifactDir := importedArtifactDir(contentRoot,
				strings.TrimSpace(manifest.Artifact.ContentUID),
				strings.TrimSpace(manifest.Artifact.ContainerName))
			if err := addManifest(manifest, artifactDir); err != nil {
				return err
			}
		}
		return nil
	})
	if rootsErr != nil {
		return nil, rootsErr
	}

	for _, checkpoint := range checkpoints {
		return checkpoint, nil
	}
	return nil, errCrossClusterCheckpointNotFound
}

// eachCrossClusterContentRoot calls fn for every directory under storeRoot
// that could be an imported content root: the store's own directories, plus
// the per-content directories of a bound (artifacts/) store layout. Dotted
// names are agent bookkeeping, never checkpoints.
func eachCrossClusterContentRoot(storeRoot string, fn func(contentRoot string) error) error {
	roots := make([]string, 0, maxCrossClusterContentRoots)
	entries, err := os.ReadDir(storeRoot)
	if err != nil {
		return fmt.Errorf("read snapshot store %s for imported checkpoints: %w", storeRoot, err)
	}
	for _, entry := range entries {
		if !entry.IsDir() || strings.HasPrefix(entry.Name(), ".") {
			continue
		}
		if entry.Name() == "artifacts" {
			boundEntries, err := os.ReadDir(filepath.Join(storeRoot, entry.Name()))
			if err != nil {
				continue
			}
			for _, bound := range boundEntries {
				if bound.IsDir() && !strings.HasPrefix(bound.Name(), ".") {
					roots = append(roots, filepath.Join(storeRoot, entry.Name(), bound.Name()))
				}
			}
			continue
		}
		roots = append(roots, filepath.Join(storeRoot, entry.Name()))
	}
	if len(roots) > maxCrossClusterContentRoots {
		return fmt.Errorf("the snapshot store holds more than %d candidate content roots; import one snapshot per store", maxCrossClusterContentRoots)
	}
	for _, root := range roots {
		if err := fn(root); err != nil {
			return err
		}
	}
	return nil
}

// boundedUIDListing names up to maxCrossClusterConflictListing identities and
// summarizes the rest, so an ambiguous store cannot produce a kilobyte-long
// restore failure.
func boundedUIDListing(uids []string) string {
	sort.Strings(uids)
	shown := uids
	if len(shown) > maxCrossClusterConflictListing {
		shown = append(append([]string{}, shown[:maxCrossClusterConflictListing]...),
			fmt.Sprintf("%d more", len(uids)-maxCrossClusterConflictListing))
	}
	return strings.Join(shown, ", ")
}

// sourceContainer picks the captured container a restore reads. An explicit
// container map names it; without one, the checkpoint must hold exactly one
// container, because the CR that used to answer this question does not exist.
func (c *crossClusterCheckpoint) sourceContainer(podAnnotations map[string]string) (string, error) {
	if _, mapped := podAnnotations[podcontract.RestoreContainerMapAnnotation]; mapped {
		mappings, err := podcontract.ContainerMappingsFromAnnotations(podAnnotations, "")
		if err != nil {
			return "", err
		}
		sources := make(map[string]struct{}, len(mappings))
		for _, mapping := range mappings {
			if _, ok := c.manifests[mapping.Source]; !ok {
				return "", fmt.Errorf("%s maps container %q, which the imported checkpoint does not contain (has %s)",
					podcontract.RestoreContainerMapAnnotation, mapping.Source, sortedContainerNames(c.manifests))
			}
			sources[mapping.Source] = struct{}{}
		}
		if len(sources) != 1 {
			return "", fmt.Errorf("%s must map the one captured container, got %d distinct sources",
				podcontract.RestoreContainerMapAnnotation, len(sources))
		}
		for source := range sources {
			return source, nil
		}
	}
	if len(c.manifests) == 1 {
		for name := range c.manifests {
			return name, nil
		}
	}
	return "", fmt.Errorf("the imported checkpoint holds %d containers (%s); map one with %s",
		len(c.manifests), sortedContainerNames(c.manifests), podcontract.RestoreContainerMapAnnotation)
}

func sortedContainerNames(manifests map[string]*types.CheckpointManifest) string {
	names := make([]string, 0, len(manifests))
	for name := range manifests {
		names = append(names, name)
	}
	sort.Strings(names)
	if len(names) > maxCrossClusterConflictListing {
		names = append(names[:maxCrossClusterConflictListing], fmt.Sprintf("%d more", len(names)-maxCrossClusterConflictListing))
	}
	return strings.Join(names, ", ")
}

// crossClusterRestoreRequested reports whether this Pod asks for a
// cross-cluster restore, and whether the agent's config admits it. The config
// gate comes first: an agent with allowCrossCluster disabled ignores the
// annotation entirely — including a misspelled one — so its restores fall
// back to the local CR chain and that chain's own validation.
func (w *NodeController) crossClusterRestoreRequested(podAnnotations map[string]string) (bool, error) {
	if !w.config.Restore.CrossClusterRestoreEnabled() {
		w.log.V(1).Info("Ignoring cross-cluster restore annotation; disabled by restore.allowCrossCluster")
		return false, nil
	}
	return podcontract.GetRestoreCrossCluster(podAnnotations)
}

// resolveCrossClusterArtifact locates the imported checkpoint for a restore
// and returns the artifact preflight would have built from local CRs.
func (w *NodeController) resolveCrossClusterArtifact(podKey string, pod *corev1.Pod) (*restoreArtifact, error) {
	checkpoint, err := discoverCrossClusterCheckpoint(w.config.Storage.BasePath)
	if errors.Is(err, errCrossClusterCheckpointNotFound) {
		return nil, newRestorePendingError("ArtifactPending",
			fmt.Sprintf("Waiting for an imported checkpoint manifest in the snapshot store"))
	}
	if err != nil {
		return nil, err
	}
	sourceContainer, err := checkpoint.sourceContainer(pod.Annotations)
	if err != nil {
		return nil, err
	}
	snapshotName, err := podcontract.GetRestoreFromSnapshotName(pod.Annotations)
	if err != nil {
		return nil, err
	}
	return &restoreArtifact{
		SnapshotName:        snapshotName,
		ContentUID:          checkpoint.contentUID,
		SourceContainerName: sourceContainer,
		Path:                checkpoint.paths[sourceContainer],
		BasePath:            w.config.Storage.BasePath,
		// Store-sourced, like a local store restore: the configured
		// pageBroker.restoreMode applies to imported artifacts too.
		RestoreMode:  w.config.PageBroker.RestoreMode,
		Manifest:     checkpoint.manifests[sourceContainer],
		CrossCluster: true,
	}, nil
}
