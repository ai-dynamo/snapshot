// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package localcopy

import (
	"errors"
	"os"

	"github.com/go-logr/logr"
)

// ForRestore looks for one local copy and returns a safe store-fallback reason.
func ForRestore(log logr.Logger, podKey, basePath, uid, container string) (*Copy, string) {
	if basePath == "" {
		return nil, ""
	}
	copy, err := Read(basePath, uid, container)
	if err == nil {
		return &copy, ""
	}
	if errors.Is(err, ErrInvalidCopy) && copy.Manifest != nil {
		log.Info("Node cache copy belongs to another checkpoint; restoring from the snapshot store", "pod", podKey, "artifact_path", copy.Path, "manifest_content_uid", copy.Manifest.Artifact.ContentUID, "manifest_container", copy.Manifest.Artifact.ContainerName)
		return nil, "the copy on this node belongs to another checkpoint"
	}
	if copy.Path != "" {
		log.Error(err, "Node cache copy has no readable manifest; restoring from the snapshot store", "pod", podKey, "artifact_path", copy.Path)
		return nil, "the copy on this node has no readable manifest"
	}
	if errors.Is(err, os.ErrNotExist) {
		return nil, "this node holds no copy"
	}
	log.Error(err, "Unable to inspect node cache copy; restoring from the snapshot store", "pod", podKey)
	return nil, "the copy on this node could not be read"
}
