// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package testutil

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ai-dynamo/snapshot/agent/internal/localcopy"
	"github.com/ai-dynamo/snapshot/agent/internal/nsmount"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
	"github.com/stretchr/testify/require"
)

// WriteNodeCacheCopy places a checkpoint copy where an administrator would,
// recording manifestUID as the checkpoint it was taken for.
func WriteNodeCacheCopy(t *testing.T, basePath, contentUID, manifestUID, container string) string {
	t.Helper()
	path, err := nsmount.ResolveArtifactPath(basePath, contentUID, container)
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(path, 0o700))
	if manifestUID != "" {
		require.NoError(t, types.WriteManifest(path, &types.CheckpointManifest{
			Artifact: types.ArtifactManifest{ContentUID: manifestUID, ContainerName: container},
		}))
	}
	return path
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
			return false, localcopy.ErrInvalidCopy
		}
	}
	return false, nil
}
