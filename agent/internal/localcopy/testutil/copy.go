// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package testutil

import (
	"os"
	"testing"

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
