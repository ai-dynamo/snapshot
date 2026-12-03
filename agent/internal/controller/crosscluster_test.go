// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ai-dynamo/snapshot/agent/internal/executor"
	"github.com/ai-dynamo/snapshot/agent/internal/nsmount"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
	"github.com/ai-dynamo/snapshot/api/podcontract"
)

const importedContentUID = "imported-content-uid-1"

func crossClusterPodAnnotations(snapshotName string) map[string]string {
	return map[string]string{
		podcontract.RestoreFromAnnotation:         snapshotName,
		podcontract.RestoreCrossClusterAnnotation: "true",
	}
}

// writeImportedContainer writes one container's checkpoint into the agent's
// store with the source-store layout the contract requires: content UID
// directory, containers directory, manifest naming both. The returned path is
// where discovery must find it.
func writeImportedContainer(t *testing.T, basePath, contentUID, containerName string) string {
	t.Helper()
	path := filepath.Join(basePath, contentUID, "containers", containerName)
	require.NoError(t, os.MkdirAll(path, 0o700))
	require.NoError(t, types.WriteManifest(path, &types.CheckpointManifest{
		Artifact: types.ArtifactManifest{ContentUID: contentUID, ContainerName: containerName},
	}))
	return path
}

// A bound-store import keeps its artifacts/ level; discovery must accept the
// UID-keyed directory at that layout too.
func TestDiscoverCrossClusterCheckpointAcceptsBoundLayout(t *testing.T) {
	storeRoot := t.TempDir()
	boundPath := filepath.Join(storeRoot, "artifacts", importedContentUID, "containers", "main")
	require.NoError(t, os.MkdirAll(boundPath, 0o700))
	require.NoError(t, types.WriteManifest(boundPath, &types.CheckpointManifest{
		Artifact: types.ArtifactManifest{ContentUID: importedContentUID, ContainerName: "main"},
	}))

	checkpoint, err := discoverCrossClusterCheckpoint(storeRoot)
	require.NoError(t, err)
	assert.Equal(t, importedContentUID, checkpoint.contentUID)
	assert.Equal(t, boundPath, checkpoint.paths["main"])
}

func TestPreflightRestoreCrossClusterReadsTheManifest(t *testing.T) {
	pod := restorePod(crossClusterPodAnnotations("imported-snapshot"))
	w := makeTestController(t, pod)
	path := writeImportedContainer(t, w.config.Storage.BasePath, importedContentUID, "main")

	plan, err := w.preflightRestore(context.Background(), pod)
	require.NoError(t, err)
	require.NotNil(t, plan)

	assert.Equal(t, "imported-snapshot", plan.artifact.SnapshotName)
	assert.Equal(t, importedContentUID, plan.artifact.ContentUID)
	assert.Equal(t, "main", plan.artifact.SourceContainerName)
	assert.Equal(t, path, plan.artifact.Path)
	assert.NotNil(t, plan.artifact.Manifest)
	require.Len(t, plan.mappings, 1)
	assert.Equal(t, "main", plan.mappings[0].Source)
	assert.Equal(t, "main", plan.mappings[0].Destination)
}

func TestPreflightRestoreCrossClusterSkipsLocalCRs(t *testing.T) {
	// Local CRs exist and are Ready, but they describe a different checkpoint.
	// The annotation says the artifact was imported, so the CR chain is noise
	// and the manifest is the identity.
	pod := restorePod(crossClusterPodAnnotations("imported-snapshot"))
	snapshot, content := readySnapshotObjects()
	w := makeTestController(t, pod, snapshot, content)
	path := writeImportedContainer(t, w.config.Storage.BasePath, importedContentUID, "main")

	plan, err := w.preflightRestore(context.Background(), pod)
	require.NoError(t, err)
	require.NotNil(t, plan)

	assert.NotEqual(t, string(content.UID), plan.artifact.ContentUID)
	assert.Equal(t, importedContentUID, plan.artifact.ContentUID)
	assert.Equal(t, "imported-snapshot", plan.artifact.SnapshotName)
	assert.Equal(t, path, plan.artifact.Path)
}

func TestPreflightRestoreCrossClusterWaitsForTheImport(t *testing.T) {
	pod := restorePod(crossClusterPodAnnotations("imported-snapshot"))
	w := makeTestController(t, pod)

	plan, err := w.preflightRestore(context.Background(), pod)

	assert.Nil(t, plan)
	require.Error(t, err)
	assert.Equal(t, "ArtifactPending", pendingRestoreReason(t, err))
}

func TestPreflightRestoreCrossClusterRefusesAnAmbiguousStore(t *testing.T) {
	pod := restorePod(crossClusterPodAnnotations("imported-snapshot"))
	w := makeTestController(t, pod)
	writeImportedContainer(t, w.config.Storage.BasePath, "imported-content-uid-1", "main")
	writeImportedContainer(t, w.config.Storage.BasePath, "imported-content-uid-2", "main")

	_, err := w.preflightRestore(context.Background(), pod)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "import one snapshot per store")
	assert.Contains(t, err.Error(), "imported-content-uid-1")
	assert.Contains(t, err.Error(), "imported-content-uid-2")
}

func TestPreflightRestoreCrossClusterNeedsAMapForSeveralContainers(t *testing.T) {
	pod := restorePod(crossClusterPodAnnotations("imported-snapshot"))
	w := makeTestController(t, pod)
	writeImportedContainer(t, w.config.Storage.BasePath, importedContentUID, "main")
	writeImportedContainer(t, w.config.Storage.BasePath, importedContentUID, "sidecar")

	_, err := w.preflightRestore(context.Background(), pod)
	require.Error(t, err)
	assert.Contains(t, err.Error(), podcontract.RestoreContainerMapAnnotation)

	mappedPod := restorePod(map[string]string{
		podcontract.RestoreFromAnnotation:         "imported-snapshot",
		podcontract.RestoreCrossClusterAnnotation: "true",
		podcontract.RestoreContainerMapAnnotation: "main=app-0,main=app-1",
	})
	// restorePod skips the control volume for pods with an explicit mapping;
	// build the two-destination shape the mapping names, as multiRestorePod
	// does for the local case.
	mappedPod.Spec.Volumes = []corev1.Volume{{
		Name:         podcontract.SnapshotControlVolumeName,
		VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
	}}
	mappedPod.Spec.Containers = []corev1.Container{
		{Name: "app-0", Env: []corev1.EnvVar{{Name: podcontract.SnapshotControlDirEnv, Value: podcontract.SnapshotControlMountPath}},
			VolumeMounts: []corev1.VolumeMount{{
				Name: podcontract.SnapshotControlVolumeName, MountPath: podcontract.SnapshotControlMountPath, SubPath: "app-0",
			}}},
		{Name: "app-1", Env: []corev1.EnvVar{{Name: podcontract.SnapshotControlDirEnv, Value: podcontract.SnapshotControlMountPath}},
			VolumeMounts: []corev1.VolumeMount{{
				Name: podcontract.SnapshotControlVolumeName, MountPath: podcontract.SnapshotControlMountPath, SubPath: "app-1",
			}}},
	}
	mappedPod.Status.ContainerStatuses = []corev1.ContainerStatus{
		{Name: "app-0", ContainerID: "containerd://app-0-id", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}},
		{Name: "app-1", ContainerID: "containerd://app-1-id", State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}},
	}
	plan, err := w.preflightRestore(context.Background(), mappedPod)
	require.NoError(t, err)
	require.NotNil(t, plan)
	assert.Equal(t, "main", plan.artifact.SourceContainerName)
	require.Len(t, plan.mappings, 2)
	assert.Equal(t, "app-0", plan.mappings[0].Destination)
	assert.Equal(t, "app-1", plan.mappings[1].Destination)
}

func TestPreflightRestoreCrossClusterRejectsAMisspelledAnnotation(t *testing.T) {
	pod := restorePod(map[string]string{
		podcontract.RestoreFromAnnotation:         "imported-snapshot",
		podcontract.RestoreCrossClusterAnnotation: "ture",
	})
	w := makeTestController(t, pod)

	_, err := w.preflightRestore(context.Background(), pod)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "must be a boolean")
}

func TestPreflightRestoreCrossClusterConfigGateFallsBackToLocalCRs(t *testing.T) {
	pod := restorePod(crossClusterPodAnnotations("snapshot-a"))
	snapshot, content := readySnapshotObjects()
	w := makeTestController(t, pod, snapshot, content)
	disabled := false
	w.config.Restore.AllowCrossCluster = &disabled
	path, err := nsmount.ResolveArtifactPath(w.config.Storage.BasePath, string(content.UID), "main")
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(path, 0o700))
	require.NoError(t, types.WriteManifest(path, &types.CheckpointManifest{
		Artifact: types.ArtifactManifest{ContentUID: string(content.UID), ContainerName: "main"},
	}))

	plan, err := w.preflightRestore(context.Background(), pod)

	// With the gate off the annotation is ignored — including a misspelled
	// one — so the restore reads the local CR chain exactly as it did before
	// the feature existed.
	require.NoError(t, err)
	require.NotNil(t, plan)
	assert.Equal(t, string(content.UID), plan.artifact.ContentUID)
	assert.Equal(t, "snapshot-a", plan.artifact.SnapshotName)
}

func TestPreflightRestoreCrossClusterGateOffIgnoresAMisspelledAnnotation(t *testing.T) {
	pod := restorePod(map[string]string{
		podcontract.RestoreFromAnnotation:         "imported-snapshot",
		podcontract.RestoreCrossClusterAnnotation: "ture",
	})
	w := makeTestController(t, pod)
	disabled := false
	w.config.Restore.AllowCrossCluster = &disabled

	plan, err := w.preflightRestore(context.Background(), pod)

	// Validation stays with the enabled agents: a disabled agent treats the
	// annotation as absent, so a local restore is never failed by a typo.
	assert.Nil(t, plan)
	require.Error(t, err)
	assert.Equal(t, "SnapshotPending", pendingRestoreReason(t, err))
}

func TestDiscoverCrossClusterCheckpointRejectsAMisattributedManifest(t *testing.T) {
	storeRoot := t.TempDir()
	mainDir := filepath.Join(storeRoot, importedContentUID, "containers", "main")
	require.NoError(t, os.MkdirAll(mainDir, 0o700))
	// A manifest in main/ that claims to be sidecar must not be read as a
	// sidecar artifact: sidecar's directory exists, but carries no manifest.
	require.NoError(t, types.WriteManifest(mainDir, &types.CheckpointManifest{
		Artifact: types.ArtifactManifest{ContentUID: importedContentUID, ContainerName: "sidecar"},
	}))
	require.NoError(t, os.MkdirAll(filepath.Join(storeRoot, importedContentUID, "containers", "sidecar"), 0o700))

	_, err := discoverCrossClusterCheckpoint(storeRoot)
	require.ErrorIs(t, err, errCrossClusterCheckpointNotFound)
}

func TestRestoreRequestCarriesTheDiscoveredArtifactPath(t *testing.T) {
	pod := restorePod(crossClusterPodAnnotations("imported-snapshot"))
	w := makeTestController(t, pod)
	path := writeImportedContainer(t, w.config.Storage.BasePath, importedContentUID, "main")
	var captured *executor.RestoreRequest
	w.restoreFn = func(_ context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
		captured = &req
		return executor.RestoreResult{}, nil
	}

	requeue := w.reconcileRestorePod(context.Background(), pod)

	assert.False(t, requeue)
	require.NotNil(t, captured, "the restore must run, not stop at preflight")
	// Replay must open the directory discovery accepted: a direct-layout
	// import does not exist at the path the executor would derive itself.
	assert.Equal(t, path, captured.ArtifactPath)
	assert.Equal(t, importedContentUID, captured.ContentUID)
	assert.Equal(t, "main", captured.ArtifactContainerName)
}

// A local store restore must not hand the executor a pre-resolved path: the
// executor's own ResolveArtifact symlink rejection has to keep applying.
func TestRestoreRequestDerivesLocalStoreArtifactPath(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	snapshot, content := readySnapshotObjects()
	w := makeTestController(t, pod, snapshot, content)
	path, err := nsmount.ResolveArtifactPath(w.config.Storage.BasePath, string(content.UID), "main")
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(path, 0o700))
	require.NoError(t, types.WriteManifest(path, &types.CheckpointManifest{
		Artifact: types.ArtifactManifest{ContentUID: string(content.UID), ContainerName: "main"},
	}))
	var captured *executor.RestoreRequest
	w.restoreFn = func(_ context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
		captured = &req
		return executor.RestoreResult{}, nil
	}

	requeue := w.reconcileRestorePod(context.Background(), pod)

	assert.False(t, requeue)
	require.NotNil(t, captured)
	assert.Empty(t, captured.ArtifactPath)
	assert.Equal(t, string(content.UID), captured.ContentUID)
}

func TestRestoreDestinationsCrossClusterUsesTheManifest(t *testing.T) {
	pod := restorePod(crossClusterPodAnnotations("imported-snapshot"))
	w := makeTestController(t, pod)
	writeImportedContainer(t, w.config.Storage.BasePath, importedContentUID, "main")

	destinations, err := w.RestoreDestinations(context.Background(), pod)
	require.NoError(t, err)
	assert.Equal(t, []string{"main"}, destinations)

	mappedPod := restorePod(map[string]string{
		podcontract.RestoreFromAnnotation:         "imported-snapshot",
		podcontract.RestoreCrossClusterAnnotation: "true",
		podcontract.RestoreContainerMapAnnotation: "main=app-0,main=app-1",
	})
	destinations, err = w.RestoreDestinations(context.Background(), mappedPod)
	require.NoError(t, err)
	assert.Equal(t, []string{"app-0", "app-1"}, destinations)
}

func TestDiscoverCrossClusterCheckpointIgnoresUnrelatedStoreEntries(t *testing.T) {
	storeRoot := t.TempDir()
	writeImportedContainer(t, storeRoot, importedContentUID, "main")
	// Agent bookkeeping and non-checkpoint directories must not read as
	// candidates, and a manifest claiming a UID its directory does not match
	// is skipped rather than trusted.
	for _, name := range []string{".staging", "artifacts", "not-a-checkpoint"} {
		require.NoError(t, os.MkdirAll(strings.Join([]string{storeRoot, name}, string(os.PathSeparator)), 0o700))
	}
	claimingManifest := strings.Join([]string{storeRoot, "not-a-checkpoint", "containers", "main"}, string(os.PathSeparator))
	require.NoError(t, os.MkdirAll(claimingManifest, 0o700))
	require.NoError(t, types.WriteManifest(claimingManifest, &types.CheckpointManifest{
		Artifact: types.ArtifactManifest{ContentUID: importedContentUID, ContainerName: "main"},
	}))

	checkpoint, err := discoverCrossClusterCheckpoint(storeRoot)
	require.NoError(t, err)
	assert.Equal(t, importedContentUID, checkpoint.contentUID)
	assert.Len(t, checkpoint.manifests, 1)
}
