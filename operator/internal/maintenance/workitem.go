// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package maintenance runs PodSnapshotContent artifact cleanup through an
// in-process, rate-limiting workqueue instead of per-task Kubernetes Jobs.
package maintenance

import "k8s.io/apimachinery/pkg/types"

// PodSnapshotContentArtifactCleanupFinalizer blocks deletion until artifacts are removed.
const PodSnapshotContentArtifactCleanupFinalizer = "nvidia.com/podsnapshotcontent-artifact-cleanup"

// ArtifactCleanupBlockedReason is the Warning Event reason for an unsafe artifact root.
const ArtifactCleanupBlockedReason = "ArtifactCleanupBlocked"

// SnapshotsRetainedReason is the Event reason for a deletion that leaves the
// data of a snapshot in its store.
const SnapshotsRetainedReason = "SnapshotsRetained"

// OtherClusterSnapshotsSkippedReason is the Warning Event reason for a deletion
// that leaves a directory which names another cluster.
const OtherClusterSnapshotsSkippedReason = "OtherClusterSnapshotsSkipped"

// Mode selects which maintenance operation a work item performs.
type Mode string

const (
	ModeDeleteContent  Mode = "delete-content"
	ModeSweep          Mode = "sweep"
	ModeNonTargetSweep Mode = "non-target-sweep"
	// ModeEnsureOrigin writes `.origin` for a content whose directory has none.
	ModeEnsureOrigin Mode = "ensure-origin"
)

// Enqueuer is the subset of Queue used to schedule work, so callers (and
// their tests) don't depend on the workqueue implementation directly.
type Enqueuer interface {
	EnqueueDeleteContent(name string, uid types.UID)
	EnqueueEnsureOrigin(name string, uid types.UID)
}

// WorkItemKey identifies one unit of maintenance work; it is comparable so
// the workqueue deduplicates repeated enqueues.
//
// Name/UID matter only for ModeDeleteContent: the worker re-reads the object
// and compares UID, so a content deleted and recreated under the same name
// never matches a stale key. Sweep modes carry no identity, so duplicate
// triggers for either sweep coalesce into one key.
type WorkItemKey struct {
	Mode Mode
	Name string
	UID  types.UID
}

func newDeleteContentKey(name string, uid types.UID) WorkItemKey {
	return WorkItemKey{Mode: ModeDeleteContent, Name: name, UID: uid}
}

func newEnsureOriginKey(name string, uid types.UID) WorkItemKey {
	return WorkItemKey{Mode: ModeEnsureOrigin, Name: name, UID: uid}
}

func newSweepKey() WorkItemKey {
	return WorkItemKey{Mode: ModeSweep}
}

func newNonTargetSweepKey() WorkItemKey {
	return WorkItemKey{Mode: ModeNonTargetSweep}
}
