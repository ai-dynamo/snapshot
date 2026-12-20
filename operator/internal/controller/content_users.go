// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// This file holds the rules for status.boundPodSnapshots and
// status.sharedSnapshots of a PodSnapshotContent. The first list is the record
// of which PodSnapshots can use the content. The second one names the
// SharedSnapshots that resolve to it. The operator is the only writer of both.

const (
	// maxBoundPodSnapshots is the CRD limit on status.boundPodSnapshots.
	maxBoundPodSnapshots = 64
	// maxBoundSharedSnapshots is the CRD limit on status.sharedSnapshots.
	maxBoundSharedSnapshots = 64
)

// errSharedSnapshotLimit means that status.sharedSnapshots of the content is
// full.
var errSharedSnapshotLimit = errors.New("the content already lists the maximum number of SharedSnapshots")

// errPodSnapshotLimit means that status.boundPodSnapshots of the content is
// full.
var errPodSnapshotLimit = errors.New("the content already lists the maximum number of PodSnapshots")

// addBoundPodSnapshot adds the PodSnapshot that asked for the checkpoint
// to status.boundPodSnapshots of its content. It is a no-op when the content
// already lists the PodSnapshot. It refuses any other PodSnapshot: the rule
// reads spec.snapshotRef of the content, which is immutable, and never the
// status of the PodSnapshot.
func (sr *PodSnapshotReconciler) addBoundPodSnapshot(
	ctx context.Context, snap *snapshotv1alpha1.PodSnapshot, content *snapshotv1alpha1.PodSnapshotContent,
) error {
	if content.ListsPodSnapshot(snap) {
		return nil
	}
	if err := verifyCheckpointContent(snap, content); err != nil {
		return err
	}
	return sr.addPodSnapshotToContent(ctx, snap, content)
}

// addPodSnapshotToContent adds the PodSnapshot to status.boundPodSnapshots of
// the content. The caller has decided that the PodSnapshot can use the
// content: it took the checkpoint, or a SharedSnapshot admitted it. It is a
// no-op when the content already lists the PodSnapshot. It refuses content
// that is being deleted, so content that lost its last user does not get a
// new one.
//
// The write carries the resource version of the content. A status write by the
// agent between the read and this write gives a conflict, and the reconcile
// runs again.
func (sr *PodSnapshotReconciler) addPodSnapshotToContent(
	ctx context.Context, snap *snapshotv1alpha1.PodSnapshot, content *snapshotv1alpha1.PodSnapshotContent,
) error {
	if content.ListsPodSnapshot(snap) {
		return nil
	}
	if !content.DeletionTimestamp.IsZero() {
		return fmt.Errorf("PodSnapshotContent %q is being deleted", content.Name)
	}
	if len(content.Status.BoundPodSnapshots) >= maxBoundPodSnapshots {
		return fmt.Errorf("PodSnapshotContent %q already lists %d PodSnapshots: %w",
			content.Name, maxBoundPodSnapshots, errPodSnapshotLimit)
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

// addBoundSharedSnapshot adds the SharedSnapshot to status.sharedSnapshots of
// the content it resolves to. For imported content that records no artifact
// yet, the same write records the artifact handles of the SharedSnapshot in
// status.storage. It is a no-op when the content already has both. It returns
// errSharedSnapshotLimit when the list is full, and it refuses content that is
// being deleted, so content that lost its last user does not get a new one.
//
// The write carries the resource version of the content, as the write in
// addBoundPodSnapshot does. A delete of the content that read an older version
// fails on its precondition.
func addBoundSharedSnapshot(
	ctx context.Context, writer client.Client, shared *snapshotv1alpha1.SharedSnapshot, content *snapshotv1alpha1.PodSnapshotContent,
) error {
	listed := slices.ContainsFunc(content.Status.SharedSnapshots, func(bound snapshotv1alpha1.BoundSharedSnapshot) bool {
		return bound.UID == shared.UID
	})
	recordArtifacts := content.IsImported() && content.Status.Storage == nil && shared.Spec.Source.Storage != nil
	if listed && !recordArtifacts {
		return nil
	}
	if !content.DeletionTimestamp.IsZero() {
		return fmt.Errorf("PodSnapshotContent %q is being deleted", content.Name)
	}
	if !listed && len(content.Status.SharedSnapshots) >= maxBoundSharedSnapshots {
		return errSharedSnapshotLimit
	}
	original := content.DeepCopy()
	if recordArtifacts {
		content.Status.Storage = &snapshotv1alpha1.CheckpointStorageStatus{
			Artifacts: slices.Clone(shared.Spec.Source.Storage.Artifacts),
		}
	}
	if !listed {
		content.Status.SharedSnapshots = append(content.Status.SharedSnapshots, snapshotv1alpha1.BoundSharedSnapshot{
			Name: shared.Name, UID: shared.UID,
		})
	}
	if err := writer.Status().Patch(ctx, content, client.MergeFromWithOptions(original, client.MergeFromWithOptimisticLock{})); err != nil {
		content.Status = original.Status
		return fmt.Errorf("add SharedSnapshot %q to the list of PodSnapshotContent %q: %w", shared.Name, content.Name, err)
	}
	return nil
}

// removeBoundSharedSnapshot removes the SharedSnapshot from
// status.sharedSnapshots of the content. It is a no-op when the list does not
// have it.
func removeBoundSharedSnapshot(
	ctx context.Context, writer client.Client, shared *snapshotv1alpha1.SharedSnapshot, content *snapshotv1alpha1.PodSnapshotContent,
) error {
	listed := func(bound snapshotv1alpha1.BoundSharedSnapshot) bool { return bound.UID == shared.UID }
	if shared.UID == "" || !slices.ContainsFunc(content.Status.SharedSnapshots, listed) {
		return nil
	}
	original := content.DeepCopy()
	content.Status.SharedSnapshots = slices.DeleteFunc(slices.Clone(content.Status.SharedSnapshots), listed)
	if err := writer.Status().Patch(ctx, content, client.MergeFromWithOptions(original, client.MergeFromWithOptimisticLock{})); err != nil {
		content.Status.SharedSnapshots = original.Status.SharedSnapshots
		return fmt.Errorf("remove SharedSnapshot %q from the list of PodSnapshotContent %q: %w", shared.Name, content.Name, err)
	}
	return nil
}

// contentHasUser reports whether an object other than the one that is leaving
// still uses the content. leaving is the UID of a PodSnapshot or of a
// SharedSnapshot. The operator deletes content only when this is false.
//
// The stored lists are not the only input. Content from before the lists
// existed, and content that lost its status, has empty lists while an object
// still uses it. The cluster objects are therefore read too:
//
//   - An entry of status.boundPodSnapshots counts while its PodSnapshot exists
//     with the same UID and is not being deleted. A PodSnapshot that is being
//     deleted removes its own entry and runs this check itself.
//   - A PodSnapshot whose status names the content counts while it is not
//     being deleted, also when the list does not have it. Such a PodSnapshot
//     only keeps the content. The list alone decides who can restore.
//   - A SharedSnapshot counts while it is not being deleted and either its
//     status names the content or status.sharedSnapshots lists it. A
//     SharedSnapshot records the name of its content before the content lists
//     it, so the first rule also covers the time between the two writes.
//
// The PodSnapshots come from reader, which can be a cache with the index
// podSnapshotBoundContentField. The SharedSnapshots come from apiReader, with
// no cache: a cache that is behind would miss one that resolved to the content
// a moment ago.
func contentHasUser(
	ctx context.Context, reader, apiReader client.Reader, content *snapshotv1alpha1.PodSnapshotContent, leaving types.UID,
) (bool, error) {
	for _, bound := range content.Status.BoundPodSnapshots {
		if bound.UID == leaving {
			continue
		}
		user := &snapshotv1alpha1.PodSnapshot{}
		err := reader.Get(ctx, client.ObjectKey{Namespace: bound.Namespace, Name: bound.Name}, user)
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
	if err := reader.List(ctx, named, client.MatchingFields{podSnapshotBoundContentField: content.Name}); err != nil {
		return false, fmt.Errorf("list PodSnapshots that name PodSnapshotContent %q: %w", content.Name, err)
	}
	for i := range named.Items {
		if named.Items[i].UID != leaving && named.Items[i].DeletionTimestamp.IsZero() {
			return true, nil
		}
	}
	shared := &snapshotv1alpha1.SharedSnapshotList{}
	if err := apiReader.List(ctx, shared); err != nil {
		return false, fmt.Errorf("list SharedSnapshots for PodSnapshotContent %q: %w", content.Name, err)
	}
	for i := range shared.Items {
		user := &shared.Items[i]
		if user.UID == leaving || !user.DeletionTimestamp.IsZero() {
			continue
		}
		if user.Status.ContentName == content.Name ||
			slices.ContainsFunc(content.Status.SharedSnapshots, func(bound snapshotv1alpha1.BoundSharedSnapshot) bool {
				return bound.UID == user.UID
			}) {
			return true, nil
		}
	}
	return false, nil
}
