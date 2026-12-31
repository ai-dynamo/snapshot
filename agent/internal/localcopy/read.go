// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package localcopy

import (
	"errors"

	"github.com/ai-dynamo/snapshot/agent/internal/nsmount"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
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
