// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package backends

import (
	"context"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func markerFiles(t *testing.T, root string) []string {
	t.Helper()
	entries, err := os.ReadDir(root)
	require.NoError(t, err)
	var names []string
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names
}

func TestPVCWriteMarkerPublishesTheCompleteRecordAndNeverChangesIt(t *testing.T) {
	base := t.TempDir()
	b := NewPVCBackend(base)
	root := filepath.Join(base, "artifacts", "uid-1")

	created, err := b.WriteMarker(context.Background(), "uid-1", MarkerOrigin, []byte(`{"version":1}`))
	require.NoError(t, err)
	assert.True(t, created)
	data, err := os.ReadFile(filepath.Join(root, MarkerOrigin))
	require.NoError(t, err)
	assert.Equal(t, `{"version":1}`, string(data))
	assert.Equal(t, []string{MarkerOrigin}, markerFiles(t, root), "no temporary file stays")

	created, err = b.WriteMarker(context.Background(), "uid-1", MarkerOrigin, []byte(`{"version":2}`))
	require.NoError(t, err)
	assert.False(t, created)
	data, err = os.ReadFile(filepath.Join(root, MarkerOrigin))
	require.NoError(t, err)
	assert.Equal(t, `{"version":1}`, string(data), "an existing marker is never changed")
}

func TestPVCWriteMarkerOnAFilesystemWithoutHardLinksStillPublishesTheCompleteRecord(t *testing.T) {
	linkFile = func(string, string) error { return syscall.ENOTSUP }
	t.Cleanup(func() { linkFile = os.Link })
	base := t.TempDir()
	b := NewPVCBackend(base)
	root := filepath.Join(base, "artifacts", "uid-1")

	created, err := b.WriteMarker(context.Background(), "uid-1", MarkerOrigin, []byte(`{"version":1}`))

	require.NoError(t, err)
	assert.True(t, created)
	data, err := os.ReadFile(filepath.Join(root, MarkerOrigin))
	require.NoError(t, err)
	assert.Equal(t, `{"version":1}`, string(data))
	assert.Equal(t, []string{MarkerOrigin}, markerFiles(t, root))
}

func TestPVCWriteMarkerOnAFilesystemWithoutHardLinksKeepsAnExistingMarker(t *testing.T) {
	linkFile = func(string, string) error { return syscall.ENOTSUP }
	t.Cleanup(func() { linkFile = os.Link })
	base := t.TempDir()
	b := NewPVCBackend(base)
	root := filepath.Join(base, "artifacts", "uid-1")
	require.NoError(t, os.MkdirAll(root, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(root, MarkerOrigin), []byte("kept"), 0o644))

	created, err := b.WriteMarker(context.Background(), "uid-1", MarkerOrigin, []byte("other"))

	require.NoError(t, err)
	assert.False(t, created)
	data, err := os.ReadFile(filepath.Join(root, MarkerOrigin))
	require.NoError(t, err)
	assert.Equal(t, "kept", string(data))
	assert.Equal(t, []string{MarkerOrigin}, markerFiles(t, root))
}
