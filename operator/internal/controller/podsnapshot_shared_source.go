// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// This file binds a PodSnapshot whose source is a SharedSnapshot. Such a
// PodSnapshot checkpoints no pod: it uses the content that the SharedSnapshot
// resolves to.

const (
	// ReasonSharedSnapshotNotFound means that the SharedSnapshot that the
	// PodSnapshot names does not exist.
	ReasonSharedSnapshotNotFound = "SharedSnapshotNotFound"
	// ReasonSharedSnapshotNotReady means that the SharedSnapshot is not Ready
	// or is being deleted.
	ReasonSharedSnapshotNotReady = "SharedSnapshotNotReady"
	// ReasonPodSnapshotLimitReached means that the content already lists the
	// maximum number of PodSnapshots.
	ReasonPodSnapshotLimitReached = "PodSnapshotLimitReached"
	// ReasonSharedSnapshotBound is the reason of the Event that a PodSnapshot
	// gets when it is bound through a SharedSnapshot.
	ReasonSharedSnapshotBound = "SharedSnapshotBound"

	// podSnapshotSharedSnapshotField indexes PodSnapshots by the SharedSnapshot
	// that their source names.
	podSnapshotSharedSnapshotField = "spec.source.sharedSnapshotRef.name"
	// contentBoundPodSnapshotField indexes PodSnapshotContents by the UID of
	// each PodSnapshot in status.boundPodSnapshots.
	contentBoundPodSnapshotField = "status.boundPodSnapshots.uid"
)

// podSnapshotPending says why a PodSnapshot is not bound or not Ready.
type podSnapshotPending struct {
	reason  string
	message string
}

// reconcileSharedSnapshotSource binds a PodSnapshot to the content of the
// SharedSnapshot that it names, and mirrors the Ready condition of that
// content.
//
// The list on the content is the record that the PodSnapshot was admitted.
// The SharedSnapshot is read only for a PodSnapshot that no content lists.
// A binding therefore stays when the SharedSnapshot is changed or deleted.
// The content is written before the PodSnapshot: if the operator stops between
// the two writes, the next pass finds the content by the list and completes
// the binding.
func (sr *PodSnapshotReconciler) reconcileSharedSnapshotSource(
	ctx context.Context, snap *snapshotv1alpha1.PodSnapshot,
) (ctrl.Result, error) {
	content, pending, err := sr.contentThatLists(ctx, snap)
	if err != nil {
		return ctrl.Result{}, err
	}
	if content == nil && pending == nil {
		content, pending, err = sr.admitThroughSharedSnapshot(ctx, snap)
		if err != nil {
			return ctrl.Result{}, err
		}
	}
	if pending != nil {
		return ctrl.Result{}, sr.recordPendingReason(ctx, snap, pending.reason, pending.message)
	}

	if ptr.Deref(snap.Status.BoundPodSnapshotContentName, "") == "" {
		snap.Status.BoundPodSnapshotContentName = ptr.To(content.Name)
		if err := sr.Status().Update(ctx, snap); err != nil {
			return ctrl.Result{}, fmt.Errorf("record bound PodSnapshotContent %q: %w", content.Name, err)
		}
		sr.Recorder.Eventf(snap, corev1.EventTypeNormal, ReasonSharedSnapshotBound,
			"Bound to PodSnapshotContent %q through SharedSnapshot %q",
			content.Name, snap.Spec.Source.SharedSnapshotRef.Name)
	}
	return ctrl.Result{}, sr.mirrorSharedContent(ctx, snap, content)
}

// contentThatLists returns the content that lists the PodSnapshot in
// status.boundPodSnapshots, or nil when the PodSnapshot must be admitted.
//
// A bound PodSnapshot names its content, and that name does not change. When
// the content does not list the PodSnapshot, its status was lost, and the
// PodSnapshot is admitted again. When the content is gone, the PodSnapshot
// cannot be used.
func (sr *PodSnapshotReconciler) contentThatLists(
	ctx context.Context, snap *snapshotv1alpha1.PodSnapshot,
) (*snapshotv1alpha1.PodSnapshotContent, *podSnapshotPending, error) {
	if boundName := ptr.Deref(snap.Status.BoundPodSnapshotContentName, ""); boundName != "" {
		// The cache can be behind the list write of this binding, so the API
		// server decides that the entry was lost. Content that the cache does
		// not have is reported at once: if the cache was behind, the event of
		// the content runs the next pass.
		for _, reader := range []client.Reader{sr.Client, sr.NonCacheReadClient} {
			content := &snapshotv1alpha1.PodSnapshotContent{}
			if err := reader.Get(ctx, client.ObjectKey{Name: boundName}, content); apierrors.IsNotFound(err) {
				return nil, &podSnapshotPending{
					reason:  ReasonContentNotReady,
					message: fmt.Sprintf("bound PodSnapshotContent %q does not exist", boundName),
				}, nil
			} else if err != nil {
				return nil, nil, fmt.Errorf("get bound PodSnapshotContent %q: %w", boundName, err)
			}
			if content.ListsPodSnapshot(snap) {
				return content, nil, nil
			}
		}
		return nil, nil, nil
	}
	// The PodSnapshot is not bound. A content lists it when an earlier pass
	// stopped between the two writes.
	contents := &snapshotv1alpha1.PodSnapshotContentList{}
	if err := sr.List(ctx, contents, client.MatchingFields{contentBoundPodSnapshotField: string(snap.UID)}); err != nil {
		return nil, nil, fmt.Errorf("list PodSnapshotContents that list PodSnapshot %s/%s: %w", snap.Namespace, snap.Name, err)
	}
	for i := range contents.Items {
		if contents.Items[i].ListsPodSnapshot(snap) {
			return &contents.Items[i], nil, nil
		}
	}
	return nil, nil, nil
}

// admitThroughSharedSnapshot checks the PodSnapshot against its SharedSnapshot
// and adds it to status.boundPodSnapshots of the content. It returns the
// content, or the reason why the PodSnapshot waits.
//
// The SharedSnapshot is read from the API server. This read decides who can
// restore from the snapshot, so it does not use a cache that can be behind a
// change of allowedNamespaces. allowedNamespaces of the SnapshotStore is not
// checked: the SharedSnapshot is the grant.
func (sr *PodSnapshotReconciler) admitThroughSharedSnapshot(
	ctx context.Context, snap *snapshotv1alpha1.PodSnapshot,
) (*snapshotv1alpha1.PodSnapshotContent, *podSnapshotPending, error) {
	name := snap.Spec.Source.SharedSnapshotRef.Name
	wait := func(reason, format string, args ...any) (*snapshotv1alpha1.PodSnapshotContent, *podSnapshotPending, error) {
		return nil, &podSnapshotPending{reason: reason, message: fmt.Sprintf(format, args...)}, nil
	}

	shared := &snapshotv1alpha1.SharedSnapshot{}
	if err := sr.NonCacheReadClient.Get(ctx, client.ObjectKey{Name: name}, shared); apierrors.IsNotFound(err) {
		return wait(ReasonSharedSnapshotNotFound, "SharedSnapshot %q does not exist", name)
	} else if err != nil {
		return nil, nil, fmt.Errorf("get SharedSnapshot %q: %w", name, err)
	}
	switch {
	case !shared.DeletionTimestamp.IsZero():
		return wait(ReasonSharedSnapshotNotReady, "SharedSnapshot %q is being deleted", name)
	case !meta.IsStatusConditionTrue(shared.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionReady),
		shared.Status.ContentName == "":
		return wait(ReasonSharedSnapshotNotReady, "SharedSnapshot %q is not Ready", name)
	case !shared.Spec.AllowedNamespaces.Admits(snap.Namespace):
		return wait(ReasonNamespaceNotAllowed, "SharedSnapshot %q does not allow namespace %q in allowedNamespaces",
			name, snap.Namespace)
	}

	// A bound PodSnapshot keeps its content. It is not moved to other content
	// when the SharedSnapshot was created again and resolves to another one.
	contentName := shared.Status.ContentName
	if boundName := ptr.Deref(snap.Status.BoundPodSnapshotContentName, ""); boundName != "" && boundName != contentName {
		return wait(ReasonContentNotUsable,
			"SharedSnapshot %q resolves to PodSnapshotContent %q, and this PodSnapshot is bound to %q; "+
				"delete this PodSnapshot and create it again", name, contentName, boundName)
	}
	content := &snapshotv1alpha1.PodSnapshotContent{}
	if err := sr.Get(ctx, client.ObjectKey{Name: contentName}, content); apierrors.IsNotFound(err) {
		return wait(ReasonContentNotReady, "PodSnapshotContent %q does not exist", contentName)
	} else if err != nil {
		return nil, nil, fmt.Errorf("get PodSnapshotContent %q: %w", contentName, err)
	}
	switch {
	case !content.DeletionTimestamp.IsZero():
		return wait(ReasonContentNotReady, "PodSnapshotContent %q is being deleted", contentName)
	case !snapshotv1alpha1.IsPodSnapshotContentSucceeded(content):
		return wait(ReasonContentNotReady, "PodSnapshotContent %q is not Ready", contentName)
	}
	if err := sr.addPodSnapshotToContent(ctx, snap, content); errors.Is(err, errPodSnapshotLimit) {
		return wait(ReasonPodSnapshotLimitReached, "PodSnapshotContent %q already lists %d PodSnapshots",
			contentName, maxBoundPodSnapshots)
	} else if err != nil {
		return nil, nil, err
	}
	return content, nil, nil
}

// mirrorSharedContent copies the Ready condition of the content to the
// PodSnapshot. A PodSnapshot that names a SharedSnapshot never fails for good:
// it took no checkpoint, so it is Ready or it waits.
func (sr *PodSnapshotReconciler) mirrorSharedContent(
	ctx context.Context, snap *snapshotv1alpha1.PodSnapshot, content *snapshotv1alpha1.PodSnapshotContent,
) error {
	if !snapshotv1alpha1.IsPodSnapshotContentSucceeded(content) || !content.DeletionTimestamp.IsZero() {
		return sr.recordPendingReason(ctx, snap, ReasonContentNotReady,
			fmt.Sprintf("PodSnapshotContent %q is not Ready", content.Name))
	}
	ready := meta.FindStatusCondition(content.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionReady)
	if !sr.markReady(snap, ready.Reason, ready.Message) {
		return nil
	}
	if err := sr.Status().Update(ctx, snap); err != nil {
		return fmt.Errorf("update snapshot status: %w", err)
	}
	return nil
}

// contentOfUnboundSharedPodSnapshot returns the name of the content that lists
// a PodSnapshot which names a SharedSnapshot and has no bound content in its
// status. That is the state after the operator stopped between the two writes
// of a binding. It returns "" when no content lists the PodSnapshot.
//
// The delete path calls it, and the contents are read from the API server. A
// cache that is behind the list write would release the PodSnapshot and leave
// its entry in the list for as long as the content lives. The SharedSnapshot
// is not used to find the content, because it can be gone or name other
// content by now.
func (sr *PodSnapshotReconciler) contentOfUnboundSharedPodSnapshot(
	ctx context.Context, snap *snapshotv1alpha1.PodSnapshot,
) (string, error) {
	if snap.Spec.Source.SharedSnapshotRef == nil {
		return "", nil
	}
	contents := &snapshotv1alpha1.PodSnapshotContentList{}
	if err := sr.NonCacheReadClient.List(ctx, contents); err != nil {
		return "", fmt.Errorf("list PodSnapshotContents that list PodSnapshot %s/%s: %w", snap.Namespace, snap.Name, err)
	}
	for i := range contents.Items {
		if contents.Items[i].ListsPodSnapshot(snap) {
			return contents.Items[i].Name, nil
		}
	}
	return "", nil
}

func podSnapshotSharedSnapshotIndexValues(obj client.Object) []string {
	snap, ok := obj.(*snapshotv1alpha1.PodSnapshot)
	if !ok || snap.Spec.Source.SharedSnapshotRef == nil {
		return nil
	}
	return []string{snap.Spec.Source.SharedSnapshotRef.Name}
}

func contentBoundPodSnapshotIndexValues(obj client.Object) []string {
	content, ok := obj.(*snapshotv1alpha1.PodSnapshotContent)
	if !ok {
		return nil
	}
	values := make([]string, 0, len(content.Status.BoundPodSnapshots))
	for _, bound := range content.Status.BoundPodSnapshots {
		values = append(values, string(bound.UID))
	}
	return values
}

// sharedSnapshotToPodSnapshots returns the PodSnapshots that name the
// SharedSnapshot that changed. A PodSnapshot that waits for the SharedSnapshot
// is among them.
func (sr *PodSnapshotReconciler) sharedSnapshotToPodSnapshots(ctx context.Context, obj client.Object) []reconcile.Request {
	return sr.podSnapshotsOfSharedSnapshot(ctx, obj.GetName())
}

func (sr *PodSnapshotReconciler) podSnapshotsOfSharedSnapshot(ctx context.Context, name string) []reconcile.Request {
	snaps := &snapshotv1alpha1.PodSnapshotList{}
	if err := sr.List(ctx, snaps, client.MatchingFields{podSnapshotSharedSnapshotField: name}); err != nil {
		log.FromContext(ctx).Error(err, "Unable to list PodSnapshots of a SharedSnapshot", "sharedSnapshot", name)
		return nil
	}
	requests := make([]reconcile.Request, 0, len(snaps.Items))
	for i := range snaps.Items {
		requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&snaps.Items[i])})
	}
	return requests
}

// contentToPodSnapshots returns the PodSnapshots that an event on a
// PodSnapshotContent wakes: the ones that the content names, and the ones
// that name a SharedSnapshot of the content. The second group includes a
// PodSnapshot that the content does not list yet, such as one that waits for
// a place in the list or for the content to become Ready.
func (sr *PodSnapshotReconciler) contentToPodSnapshots(ctx context.Context, obj client.Object) []reconcile.Request {
	content, ok := obj.(*snapshotv1alpha1.PodSnapshotContent)
	if !ok {
		return nil
	}
	requests := podSnapshotContentToPodSnapshot(ctx, obj)
	for _, shared := range content.Status.SharedSnapshots {
		requests = append(requests, sr.podSnapshotsOfSharedSnapshot(ctx, shared.Name)...)
	}
	return requests
}
