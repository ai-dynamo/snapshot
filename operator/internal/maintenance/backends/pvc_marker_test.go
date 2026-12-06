// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package backends

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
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

// noReplaceByLink stands in for a rename that does not replace, with the same atomic effect.
func noReplaceByLink(oldpath, newpath string) error {
	if err := os.Link(oldpath, newpath); err != nil {
		return err
	}
	return os.Remove(oldpath)
}

func withoutHardLinks(t *testing.T, noReplace func(string, string) error) {
	t.Helper()
	linkFile = func(string, string) error { return syscall.ENOTSUP }
	renameNoReplaceFile = noReplace
	t.Cleanup(func() { linkFile, renameNoReplaceFile = os.Link, renameNoReplace })
}

func TestPVCWriteMarkerWithoutHardLinksPublishesByARenameThatDoesNotReplace(t *testing.T) {
	withoutHardLinks(t, noReplaceByLink)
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

	created, err = b.WriteMarker(context.Background(), "uid-1", MarkerOrigin, []byte("other"))
	require.NoError(t, err)
	assert.False(t, created, "an existing marker is never replaced")
	data, err = os.ReadFile(filepath.Join(root, MarkerOrigin))
	require.NoError(t, err)
	assert.Equal(t, `{"version":1}`, string(data))
	assert.Equal(t, []string{MarkerOrigin}, markerFiles(t, root))
}

func TestPVCWriteMarkerFailsClosedWhenNoAtomicPublicationExists(t *testing.T) {
	withoutHardLinks(t, func(string, string) error { return syscall.ENOTSUP })
	base := t.TempDir()
	b := NewPVCBackend(base)
	root := filepath.Join(base, "artifacts", "uid-1")

	created, err := b.WriteMarker(context.Background(), "uid-1", MarkerOrigin, []byte(`{"version":1}`))

	require.ErrorIs(t, err, ErrNoAtomicMarker)
	assert.False(t, created)
	assert.Empty(t, markerFiles(t, root), "neither the marker nor a temporary file stays")
}

// Writers of different records race for one marker. Exactly one record wins, it is
// complete, and no other writer replaces it, with a hard link and with a rename that
// does not replace.
func TestPVCWriteMarkerWithRacingWritersKeepsOneCompleteRecord(t *testing.T) {
	for name, setup := range map[string]func(*testing.T){
		"hard link":                  func(*testing.T) {},
		"rename without replacement": func(t *testing.T) { withoutHardLinks(t, noReplaceByLink) },
	} {
		t.Run(name, func(t *testing.T) {
			setup(t)
			for round := 0; round < 20; round++ {
				base := t.TempDir()
				b := NewPVCBackend(base)
				root := filepath.Join(base, "artifacts", "uid-1")
				const writers = 8
				records := make([]string, writers)
				created := make([]bool, writers)
				var wg sync.WaitGroup
				for i := range writers {
					records[i] = strings.Repeat(string(rune('a'+i)), 4096)
					wg.Go(func() {
						ok, err := b.WriteMarker(context.Background(), "uid-1", MarkerOrigin, []byte(records[i]))
						assert.NoError(t, err)
						created[i] = ok
					})
				}
				wg.Wait()

				winners := 0
				winner := -1
				for i, ok := range created {
					if ok {
						winners++
						winner = i
					}
				}
				require.Equal(t, 1, winners, "exactly one writer creates the marker")
				data, err := os.ReadFile(filepath.Join(root, MarkerOrigin))
				require.NoError(t, err)
				assert.Equal(t, records[winner], string(data), "the file holds the complete record of the writer that won")
				assert.Equal(t, []string{MarkerOrigin}, markerFiles(t, root))
			}
		})
	}
}
