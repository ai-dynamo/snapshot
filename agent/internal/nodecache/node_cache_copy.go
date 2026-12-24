// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/ai-dynamo/snapshot/agent/internal/localcopy"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
	"github.com/ai-dynamo/snapshot/agent/pkg/artifact"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// CopyStatus describes a managed copy whose manifests have been validated.
// A successful inspection with no containers means the directory is absent.
type CopyStatus struct {
	Size       uint64
	Containers []string
}

var (
	errInspectionDenied  = errors.New("node cache inspection: permission denied")
	errInspectionTimeout = errors.New("node cache inspection timed out")
)

func validateCacheManifest(uid, container string, data []byte) error {
	manifest, err := types.ParseManifest(data)
	if err != nil || !manifest.Artifact.Matches(uid, container) {
		return errCacheInvalidCopy
	}
	return nil
}

type copyState int

const (
	// copyUnknown means that the disk gave no answer now.
	copyUnknown copyState = iota
	// copyAbsent means that nothing is at the destination.
	copyAbsent
	// copyPresent means that a complete managed copy is at the destination.
	copyPresent
	// copyBlocked means that the destination holds something else.
	copyBlocked
	// copyUnreadable means that the agent may not read the destination.
	copyUnreadable
)

// finding is what the disk shows for one copy.
type finding struct {
	state       copyState
	artifactUID string
	size        uint64
	containers  []string
	err         error
}

// inspectCopy asks about the physical directory. An error never proves absence.
func (c *Controller) inspectCopy(ctx context.Context, uid string, expected []string) finding {
	probeCtx, cancel := context.WithTimeout(ctx, cacheBrokerCallTimeout)
	defer cancel()
	status, err := c.broker.Inspect(probeCtx, uid)
	if probeCtx.Err() != nil {
		err = probeCtx.Err()
	}
	if errors.Is(err, context.DeadlineExceeded) {
		err = errInspectionTimeout
	}
	found := finding{artifactUID: uid}
	switch {
	case errors.Is(err, errInspectionDenied):
		found.state, found.err = copyUnreadable, err
	case errors.Is(err, errCacheInvalidCopy):
		found.state = copyBlocked
	case err != nil:
		found.err = err
	case len(status.Containers) == 0:
		found.state = copyAbsent
	case expected != nil && !sameContainers(expected, status.Containers):
		found.state = copyBlocked
	default:
		found.state, found.size = copyPresent, status.Size
		found.containers = status.Containers
	}
	return found
}

// PageBroker returns unique names in sorted order. Kubernetes can list them in any order.
func sameContainers(expected, actual []string) bool {
	names := slices.Clone(expected)
	slices.Sort(names)
	return slices.Equal(names, actual)
}

// inspect looks at one copy. It never changes the disk.
func (c *Controller) inspect(ctx context.Context, target inspection) finding {
	if target.checkMissing {
		return c.inspectMissing(ctx, target)
	}
	// A row that holds a directory names it. Otherwise the selection does.
	artifactUID := target.artifactUID
	if artifactUID == "" && target.snapshot != nil {
		artifactUID = target.snapshot.ArtifactUID
	}
	if artifactUID == "" || target.snapshot != nil && target.snapshot.ArtifactUID != artifactUID {
		return finding{state: copyUnknown, err: errCacheInvalidCopy}
	}
	found := c.inspectCopy(ctx, artifactUID, nil)
	if found.state != copyPresent {
		return found
	}
	if target.snapshot != nil {
		// Something is at the destination. The content names the containers
		// that a complete copy holds.
		uid, names, err := c.copyIdentity(ctx, *target.snapshot)
		switch {
		case errors.Is(err, errCacheInvalidCopy), err == nil && uid != artifactUID:
			return finding{state: copyBlocked, artifactUID: artifactUID}
		case err == nil:
			if !sameContainers(names, found.containers) {
				return finding{state: copyBlocked, artifactUID: artifactUID}
			}
		case apierrors.IsNotFound(err) && target.artifactUID != "":
			// The content is gone. The names on disk are the only record.
		default:
			return finding{state: copyUnknown, err: err}
		}
	}
	return found
}

// copyIdentity reads the content of a selected copy for the UID of its
// directory and for its containers.
func (c *Controller) copyIdentity(ctx context.Context, s snapshotv1alpha1.NodeCacheSnapshot) (string, []string, error) {
	content := &snapshotv1alpha1.PodSnapshotContent{}
	readCtx, cancel := context.WithTimeout(ctx, cacheReadTimeout)
	defer cancel()
	if err := c.client.Get(readCtx, client.ObjectKey{Name: s.ContentName}, content); err != nil {
		return "", nil, err
	}
	if string(content.UID) != s.ContentUID {
		return "", nil, errCacheInvalidCopy
	}
	return cacheContentIdentity(content)
}

// cacheContentIdentity returns the UID of the directory of a content, and its
// containers. For an imported content the UID is the one in its artifact handle.
func cacheContentIdentity(content *snapshotv1alpha1.PodSnapshotContent) (string, []string, error) {
	uid, err := localcopy.ArtifactUID(content)
	if err != nil || len(uid) > cacheArtifactUIDMaxLength {
		return "", nil, errCacheInvalidCopy
	}
	if err := artifact.ValidatePathElement("artifact owner UID", uid); err != nil {
		return "", nil, errCacheInvalidCopy
	}
	var containers []string
	if content.IsImported() {
		published, err := localcopy.ImportedArtifact(content)
		if err != nil {
			return "", nil, errCacheInvalidCopy
		}
		containers = []string{published.ContainerName}
	} else {
		containers = content.Spec.Source.PodRef.Containers
	}
	if len(containers) == 0 {
		return "", nil, errCacheInvalidCopy
	}
	seen := make(map[string]bool, len(containers))
	for _, name := range containers {
		if artifact.ValidatePathElement("container", name) != nil || seen[name] {
			return "", nil, errCacheInvalidCopy
		}
		seen[name] = true
	}
	return uid, containers, nil
}

// During a fill, only inspect copies that cannot increase usage.
func (c *Controller) inspections(next *snapshotv1alpha1.SnapshotNodeCache, now time.Time) []inspection {
	var targets []inspection
	add := func(target inspection) {
		if !c.due(target.uid, now) || target.snapshot != nil && target.snapshot.ArtifactUID == "" {
			return
		}
		if row := cacheRow(next, target.uid); row != nil {
			target.from = row.State
			if cacheRowHoldsDirectory(row) {
				target.artifactUID = cacheRowArtifactUID(row)
			}
		}
		targets = append(targets, target)
	}
	idle := c.fill == nil && c.unconfirmed == nil
	candidate := c.fillCandidate(next, now)
	if candidate != nil {
		// A fill always inspects its destination first.
		if _, inspected := c.prefill(candidate); !inspected {
			add(inspection{uid: candidate.ContentUID, snapshot: candidate.DeepCopy(), forFill: true})
		}
	}
	for i := range next.Status.Snapshots {
		row := &next.Status.Snapshots[i]
		selected := cacheSelection(next, row.ContentUID)
		switch {
		case idle && (row.State == snapshotv1alpha1.NodeCacheCopyFilling ||
			row.Reason == snapshotv1alpha1.NodeCacheCopyMissing && selected == nil):
			// No fill runs, so the disk says how the fill ended. A missing copy
			// can still hold other containers that PageBroker must delete.
			add(inspection{uid: row.ContentUID, snapshot: selected.DeepCopy()})
		case row.State == snapshotv1alpha1.NodeCacheCopyReady && selected != nil:
			if container, reported := c.missing[row.ContentUID]; reported {
				add(inspection{uid: row.ContentUID, snapshot: selected.DeepCopy(), container: container, checkMissing: true})
			}
		}
	}
	// Settle earlier attempts and missing reports before optional discovery.
	if len(targets) > 0 && candidate == nil {
		return targets
	}
	full := len(next.Status.Snapshots) >= snapshotv1alpha1.NodeCacheMaxSnapshots
	for i := range next.Spec.Snapshots {
		s := &next.Spec.Snapshots[i]
		// A selected copy with no row can be on disk already.
		if idle && !full && s != candidate && !c.absent[s.ContentUID] && cacheRow(next, s.ContentUID) == nil {
			add(inspection{uid: s.ContentUID, snapshot: s.DeepCopy()})
		}
	}
	return targets
}
