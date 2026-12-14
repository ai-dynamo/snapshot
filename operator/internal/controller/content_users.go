// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"fmt"
	"slices"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// This file holds the rules for status.boundPodSnapshots of a
// PodSnapshotContent. The list is the record of which PodSnapshots can use the
// content. The operator is its only writer.

// maxBoundPodSnapshots is the CRD limit on status.boundPodSnapshots.
const maxBoundPodSnapshots = 64

// addBoundPodSnapshot adds the PodSnapshot that asked for the checkpoint
// to status.boundPodSnapshots of its content. It is a no-op when the content
// already lists the PodSnapshot. It refuses any other PodSnapshot: the rule
// reads spec.snapshotRef of the content, which is immutable, and never the
// status of the PodSnapshot. It also refuses content that is being deleted,
// so content that lost its last user does not get a new one.
//
// The write carries the resource version of the content. A status write by the
// agent between the read and this write gives a conflict, and the reconcile
// runs again.
func (sr *PodSnapshotReconciler) addBoundPodSnapshot(
	ctx context.Context, snap *snapshotv1alpha1.PodSnapshot, content *snapshotv1alpha1.PodSnapshotContent,
) error {
	if content.ListsPodSnapshot(snap) {
		return nil
	}
	if err := verifyCheckpointContent(snap, content); err != nil {
		return err
	}
	if !content.DeletionTimestamp.IsZero() {
		return fmt.Errorf("PodSnapshotContent %q is being deleted", content.Name)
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
		return fmt.Errorf("add PodSnapshot %s/%s to the list of PodSnapshotContent %q: %w", snap.Namespace, snap.Name, content.Name, err)
	}
	return nil
}

// podSnapshotBoundContentField indexes PodSnapshots by the PodSnapshotContent
// that their status names.
const podSnapshotBoundContentField = "status.boundPodSnapshotContentName"

func podSnapshotBoundContentIndexValues(obj client.Object) []string {
	snap, ok := obj.(*snapshotv1alpha1.PodSnapshot)
	if !ok {
		return nil
	}
	name := ptr.Deref(snap.Status.BoundPodSnapshotContentName, "")
	if name == "" {
		return nil
	}
	return []string{name}
}

// removeBoundPodSnapshot removes the PodSnapshot from status.boundPodSnapshots
// of the content. It is a no-op when the list does not have it, which is the
// case for content from before the list existed.
//
// The write carries the resource version of the content, as the write in
// addBoundPodSnapshot does.
func (sr *PodSnapshotReconciler) removeBoundPodSnapshot(
	ctx context.Context, snap *snapshotv1alpha1.PodSnapshot, content *snapshotv1alpha1.PodSnapshotContent,
) error {
	listed := func(bound snapshotv1alpha1.BoundPodSnapshot) bool { return bound.UID == snap.UID }
	if snap.UID == "" || !slices.ContainsFunc(content.Status.BoundPodSnapshots, listed) {
		return nil
	}
	original := content.DeepCopy()
	content.Status.BoundPodSnapshots = slices.DeleteFunc(slices.Clone(content.Status.BoundPodSnapshots), listed)
	if err := sr.Status().Patch(ctx, content, client.MergeFromWithOptions(original, client.MergeFromWithOptimisticLock{})); err != nil {
		content.Status.BoundPodSnapshots = original.Status.BoundPodSnapshots
		return fmt.Errorf("remove PodSnapshot %s/%s from the list of PodSnapshotContent %q: %w", snap.Namespace, snap.Name, content.Name, err)
	}
	return nil
}

// contentHasUser reports whether an object other than the PodSnapshot that is
// leaving still uses the content. The operator deletes content only when this
// is false.
//
// The stored lists are not the only input. Content from before the lists
// existed, and content that lost its status, has empty lists while a
// PodSnapshot still uses it. The cluster objects are therefore read too:
//
//   - An entry of status.boundPodSnapshots counts while its PodSnapshot exists
//     with the same UID and is not being deleted. A PodSnapshot that is being
//     deleted removes its own entry and runs this check itself.
//   - Each entry of status.sharedSnapshots counts.
//   - A PodSnapshot whose status names the content counts while it is not
//     being deleted, also when the list does not have it. Such a PodSnapshot
//     only keeps the content. The list alone decides who can restore.
func (sr *PodSnapshotReconciler) contentHasUser(
	ctx context.Context, content *snapshotv1alpha1.PodSnapshotContent, leaving *snapshotv1alpha1.PodSnapshot,
) (bool, error) {
	if len(content.Status.SharedSnapshots) > 0 {
		return true, nil
	}
	for _, bound := range content.Status.BoundPodSnapshots {
		if bound.UID == leaving.UID {
			continue
		}
		user := &snapshotv1alpha1.PodSnapshot{}
		err := sr.Get(ctx, client.ObjectKey{Namespace: bound.Namespace, Name: bound.Name}, user)
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return false, fmt.Errorf("get PodSnapshot %s/%s of PodSnapshotContent %q: %w", bound.Namespace, bound.Name, content.Name, err)
		}
		if user.UID == bound.UID && user.DeletionTimestamp.IsZero() {
			return true, nil
		}
	}
	named := &snapshotv1alpha1.PodSnapshotList{}
	if err := sr.List(ctx, named, client.MatchingFields{podSnapshotBoundContentField: content.Name}); err != nil {
		return false, fmt.Errorf("list PodSnapshots that name PodSnapshotContent %q: %w", content.Name, err)
	}
	for i := range named.Items {
		if named.Items[i].UID != leaving.UID && named.Items[i].DeletionTimestamp.IsZero() {
			return true, nil
		}
	}
	return false, nil
}
