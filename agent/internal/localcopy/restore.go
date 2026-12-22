// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package localcopy

import (
	"errors"
	"os"

	"github.com/ai-dynamo/snapshot/agent/internal/nsmount"
	ktypes "k8s.io/apimachinery/pkg/types"

	"github.com/go-logr/logr"
)

// Access supplies the current managed view and accepts observations of missing copies.
type Access interface {
	Lookup(contentUID string) Decision
	ReportMissing(observed Decision, container string)
}

// Decision is an immutable, comparable observation of one managed copy.
type Decision struct {
	Synced                               bool
	CacheUID                             ktypes.UID
	ContentUID, ContentName, ArtifactUID string
	Selected, Tracked, Ready, Removing   bool
	Version                              uint64
}

// ArtifactAbsent confirms a missing container path without following links.
func ArtifactAbsent(basePath, uid, container string) (bool, error) {
	path, err := nsmount.ResolveArtifactPath(basePath, uid, container)
	if err != nil {
		return false, err
	}
	return DirectoryAbsent(path)
}

// ForRestore looks for one local copy and returns a safe store-fallback reason.
func ForRestore(log logr.Logger, podKey, basePath, contentUID, artifactUID, container string, access Access) (*Copy, string) {
	if basePath == "" {
		return nil, ""
	}
	var decision Decision
	if access != nil {
		decision = access.Lookup(contentUID)
		if !decision.Synced {
			return nil, "node cache state is not available"
		}
		if decision.Removing {
			return nil, "the copy on this node is being removed"
		}
		if !decision.Selected || !decision.Tracked || !decision.Ready || decision.ContentUID != contentUID || decision.ArtifactUID != artifactUID {
			return nil, "this node holds no copy"
		}
	}
	copy, err := Read(basePath, artifactUID, container)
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
		if access != nil {
			if absent, checkErr := ArtifactAbsent(basePath, artifactUID, container); checkErr == nil && absent {
				access.ReportMissing(decision, container)
			}
		}
		return nil, "this node holds no copy"
	}
	log.Error(err, "Unable to inspect node cache copy; restoring from the snapshot store", "pod", podKey)
	return nil, "the copy on this node could not be read"
}
