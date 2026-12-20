// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package backends_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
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

// writeArtifact writes a complete artifact of one container and returns its
// directory.
func writeArtifact(t *testing.T, base, uid, container string) string {
	t.Helper()
	directory := filepath.Join(base, "artifacts", uid, "containers", container)
	require.NoError(t, os.MkdirAll(directory, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(directory, "manifest.yaml"), []byte("x"), 0o600))
	return directory
}

func TestPVCBackendArtifactExists(t *testing.T) {
	const handle = "artifacts/uid-1/containers/main"
	for _, tc := range []struct {
		name    string
		prepare func(t *testing.T, base string)
		exists  bool
		unsafe  bool
	}{
		{name: "a complete artifact", exists: true, prepare: func(t *testing.T, base string) {
			writeArtifact(t, base, "uid-1", "main")
		}},
		{name: "an empty store", prepare: func(*testing.T, string) {}},
		{name: "another container of the content", prepare: func(t *testing.T, base string) {
			writeArtifact(t, base, "uid-1", "sidecar")
		}},
		{name: "an artifact of another content", prepare: func(t *testing.T, base string) {
			writeArtifact(t, base, "uid-2", "main")
		}},
		{name: "a directory with no manifest", prepare: func(t *testing.T, base string) {
			require.NoError(t, os.Remove(filepath.Join(writeArtifact(t, base, "uid-1", "main"), "manifest.yaml")))
		}},
		{name: "a manifest that is a link", unsafe: true, prepare: func(t *testing.T, base string) {
			manifest := filepath.Join(writeArtifact(t, base, "uid-1", "main"), "manifest.yaml")
			require.NoError(t, os.Remove(manifest))
			require.NoError(t, os.Symlink(filepath.Join(writeArtifact(t, base, "uid-2", "main"), "manifest.yaml"), manifest))
		}},
		{name: "a manifest that is a directory", unsafe: true, prepare: func(t *testing.T, base string) {
			manifest := filepath.Join(writeArtifact(t, base, "uid-1", "main"), "manifest.yaml")
			require.NoError(t, os.Remove(manifest))
			require.NoError(t, os.Mkdir(manifest, 0o750))
		}},
		{name: "a container directory that is a link", unsafe: true, prepare: func(t *testing.T, base string) {
			containers := filepath.Join(base, "artifacts", "uid-1", "containers")
			require.NoError(t, os.MkdirAll(containers, 0o750))
			require.NoError(t, os.Symlink(writeArtifact(t, t.TempDir(), "uid-1", "main"), filepath.Join(containers, "main")))
		}},
		{name: "a containers directory that is a link", unsafe: true, prepare: func(t *testing.T, base string) {
			outside := t.TempDir()
			writeArtifact(t, outside, "uid-1", "main")
			root := filepath.Join(base, "artifacts", "uid-1")
			require.NoError(t, os.MkdirAll(root, 0o750))
			require.NoError(t, os.Symlink(filepath.Join(outside, "artifacts", "uid-1", "containers"), filepath.Join(root, "containers")))
		}},
		{name: "an artifacts directory that is a link", unsafe: true, prepare: func(t *testing.T, base string) {
			outside := t.TempDir()
			writeArtifact(t, outside, "uid-1", "main")
			require.NoError(t, os.Symlink(filepath.Join(outside, "artifacts"), filepath.Join(base, "artifacts")))
		}},
		{name: "a content directory that is a link", unsafe: true, prepare: func(t *testing.T, base string) {
			outside := t.TempDir()
			writeArtifact(t, outside, "uid-1", "main")
			require.NoError(t, os.MkdirAll(filepath.Join(base, "artifacts"), 0o750))
			require.NoError(t, os.Symlink(filepath.Join(outside, "artifacts", "uid-1"), filepath.Join(base, "artifacts", "uid-1")))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := t.TempDir()
			tc.prepare(t, base)

			exists, err := backends.NewPVCBackend(base).ArtifactExists(context.Background(), handle)

			if tc.unsafe {
				require.ErrorIs(t, err, backends.ErrUnsafeArtifact)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.exists, exists)
		})
	}
}

// A handle that an administrator wrote must not reach a path outside the
// artifacts of the store.
func TestPVCBackendArtifactExistsRefusesAHandleThatDoesNotNameAnArtifact(t *testing.T) {
	base := t.TempDir()
	writeArtifact(t, base, "uid-1", "main")
	// PageBroker keeps an artifact that is not complete beside the place
	// of the complete one. It has a manifest too.
	writeArtifact(t, base, "uid-1", "main.pagebroker-partial")
	writeArtifact(t, base, "uid-1", "Main")
	backend := backends.NewPVCBackend(base)

	for _, handle := range []string{
		"artifacts/uid-1/containers/main.pagebroker-partial",
		"artifacts/uid-1/containers/Main",
		"artifacts/uid-1/containers/-main",
		"artifacts/uid-1/containers/main-",
		"artifacts/uid-1/containers/main_1",
		"artifacts/uid-1/containers/" + strings.Repeat("a", 64),
		"artifacts/" + strings.Repeat("a", 257) + "/containers/main",
		"",
		"artifacts",
		"artifacts/uid-1",
		"artifacts/uid-1/containers",
		"artifacts/uid-1/containers/main/",
		"artifacts/uid-1/containers/main/data",
		"/artifacts/uid-1/containers/main",
		"artifacts//containers/main",
		"artifacts/../containers/main",
		"artifacts/uid-1/containers/..",
		"artifacts/uid-1/containers/.",
		"artifacts/uid-1/../../uid-1/containers/main",
		"other/uid-1/containers/main",
		"artifacts/uid-1/files/main",
		"artifacts/uid 1/containers/main",
		"artifacts/uid-1/containers/ma\\in",
		"artifacts/uid-1/containers/ma\x00in",
	} {
		exists, err := backend.ArtifactExists(context.Background(), handle)

		require.ErrorIs(t, err, backends.ErrInvalidHandle, "handle %q", handle)
		assert.False(t, exists, "handle %q", handle)
	}
}
