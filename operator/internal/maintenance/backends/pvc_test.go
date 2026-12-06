// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package backends_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/ai-dynamo/snapshot/operator/internal/maintenance/backends"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPVCBackendName(t *testing.T) {
	assert.Equal(t, "PVC", backends.NewPVCBackend("").Name())
}

func TestPVCBackendDeleteHandlesLeavesTheMarkersAndOtherDirectories(t *testing.T) {
	base := t.TempDir()
	root := filepath.Join(base, "artifacts", "uid-1")
	for _, dir := range []string{"containers/main", "containers/sidecar", "other"} {
		require.NoError(t, os.MkdirAll(filepath.Join(root, dir), 0o750))
	}
	require.NoError(t, os.WriteFile(filepath.Join(root, ".origin"), []byte("{}"), 0o600))
	foreign := filepath.Join(base, "artifacts", "uid-2", "containers", "main")
	require.NoError(t, os.MkdirAll(foreign, 0o750))

	err := backends.NewPVCBackend(base).DeleteHandles(context.Background(), "uid-1", []string{
		"artifacts/uid-1/containers/main",
		"artifacts/uid-1/.origin",
		"artifacts/uid-2/containers/main",
		"artifacts/uid-1/containers/../../uid-2/containers/main",
	})

	require.NoError(t, err)
	assert.NoDirExists(t, filepath.Join(root, "containers", "main"))
	assert.DirExists(t, filepath.Join(root, "containers", "sidecar"))
	assert.DirExists(t, filepath.Join(root, "other"))
	assert.FileExists(t, filepath.Join(root, ".origin"))
	assert.DirExists(t, foreign, "a handle below another content's directory is not this content's to delete")
}

func TestPVCBackendDeleteHandlesIsANoopWithNoHandles(t *testing.T) {
	base := t.TempDir()
	root := filepath.Join(base, "artifacts", "uid-1", "containers", "main")
	require.NoError(t, os.MkdirAll(root, 0o750))

	require.NoError(t, backends.NewPVCBackend(base).DeleteHandles(context.Background(), "uid-1", nil))

	assert.DirExists(t, root)
}

func TestPVCBackendDeleteHandlesRefusesASymlinkedDirectoryOnThePath(t *testing.T) {
	base := t.TempDir()
	outside := t.TempDir()
	victim := filepath.Join(outside, "main")
	require.NoError(t, os.MkdirAll(victim, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(victim, "kept"), []byte("x"), 0o600))
	root := filepath.Join(base, "artifacts", "uid-1")
	require.NoError(t, os.MkdirAll(root, 0o750))
	require.NoError(t, os.Symlink(outside, filepath.Join(root, "containers")))

	err := backends.NewPVCBackend(base).DeleteHandles(context.Background(), "uid-1",
		[]string{"artifacts/uid-1/containers/main"})

	require.ErrorIs(t, err, backends.ErrUnsafeArtifact)
	assert.FileExists(t, filepath.Join(victim, "kept"), "nothing outside the store is removed")
}

func TestPVCBackendDeleteHandlesRemovesASymlinkAtTheEndOfThePathWithoutItsTarget(t *testing.T) {
	base := t.TempDir()
	outside := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(outside, "kept"), []byte("x"), 0o600))
	containers := filepath.Join(base, "artifacts", "uid-1", "containers")
	require.NoError(t, os.MkdirAll(containers, 0o750))
	require.NoError(t, os.Symlink(outside, filepath.Join(containers, "main")))

	err := backends.NewPVCBackend(base).DeleteHandles(context.Background(), "uid-1",
		[]string{"artifacts/uid-1/containers/main"})

	require.NoError(t, err)
	assert.NoFileExists(t, filepath.Join(containers, "main"), "the link itself is removed")
	assert.FileExists(t, filepath.Join(outside, "kept"), "the target of the link stays")
}
