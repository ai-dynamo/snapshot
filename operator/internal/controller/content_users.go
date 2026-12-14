// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"fmt"

	"sigs.k8s.io/controller-runtime/pkg/client"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// This file holds the rules for status.boundPodSnapshots of a
// PodSnapshotContent. The list is the record of which PodSnapshots can use the
// content. The operator is its only writer.

// maxBoundPodSnapshots is the CRD limit on status.boundPodSnapshots.
const maxBoundPodSnapshots = 64

// listCheckpointPodSnapshot adds the PodSnapshot that asked for the checkpoint
// to status.boundPodSnapshots of its content. It is a no-op when the content
// already lists the PodSnapshot. It refuses any other PodSnapshot: the rule
// reads spec.snapshotRef of the content, which is immutable, and never the
// status of the PodSnapshot.
//
// The write carries the resource version of the content. A status write by the
// agent between the read and this write gives a conflict, and the reconcile
// runs again.
func (sr *PodSnapshotReconciler) listCheckpointPodSnapshot(
	ctx context.Context, snap *snapshotv1alpha1.PodSnapshot, content *snapshotv1alpha1.PodSnapshotContent,
) error {
	if content.ListsPodSnapshot(snap) {
		return nil
	}
	if err := verifyCheckpointContent(snap, content); err != nil {
		return err
	}
	if len(content.Status.BoundPodSnapshots) >= maxBoundPodSnapshots {
		return fmt.Errorf("PodSnapshotContent %q already lists %d PodSnapshots", content.Name, maxBoundPodSnapshots)
	}
	original := content.DeepCopy()
	content.Status.BoundPodSnapshots = append(content.Status.BoundPodSnapshots, snapshotv1alpha1.BoundPodSnapshot{
		Namespace: snap.Namespace, Name: snap.Name, UID: snap.UID,
	})
	if err := sr.Status().Patch(ctx, content, client.MergeFromWithOptions(original, client.MergeFromWithOptimisticLock{})); err != nil {
		content.Status.BoundPodSnapshots = original.Status.BoundPodSnapshots
		return fmt.Errorf("list PodSnapshot %s/%s on PodSnapshotContent %q: %w", snap.Namespace, snap.Name, content.Name, err)
	}
	return nil
}
