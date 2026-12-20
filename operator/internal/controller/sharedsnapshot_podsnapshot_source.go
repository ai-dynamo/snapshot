// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

const (
	// ReasonSnapshotNotFound is on a SharedSnapshot whose source.podSnapshotRef
	// names a PodSnapshot that does not exist.
	ReasonSnapshotNotFound = "SnapshotNotFound"
	// ReasonSnapshotNotReady is on a SharedSnapshot whose source.podSnapshotRef
	// names a PodSnapshot that is not Ready and bound, or that is being deleted.
	ReasonSnapshotNotReady = "SnapshotNotReady"

	// sharedSnapshotPodSnapshotField indexes SharedSnapshots by the namespace
	// and name of the PodSnapshot in source.podSnapshotRef.
	sharedSnapshotPodSnapshotField = "spec.source.podSnapshotRef"
	// sharedSnapshotContentField indexes SharedSnapshots by status.contentName.
	sharedSnapshotContentField = "status.contentName"
)

// reconcilePodSnapshotSource shares the snapshot of a PodSnapshot of this
// cluster. The SharedSnapshot becomes one more user of the content that the
// PodSnapshot is bound to. The operator creates no content and reads no store.
func (r *SharedSnapshotReconciler) reconcilePodSnapshotSource(
	ctx context.Context, shared *snapshotv1alpha1.SharedSnapshot,
) (ctrl.Result, error) {
	content, pending, err := r.contentOfPodSnapshotSource(ctx, shared)
	if err != nil {
		return ctrl.Result{}, err
	}
	if pending == nil {
		pending, err = r.addSharedSnapshotToContent(ctx, shared, content)
		if err != nil {
			return ctrl.Result{}, err
		}
	}
	if pending == nil && !snapshotv1alpha1.IsPodSnapshotContentSucceeded(content) {
		pending = contentNotReady(content)
	}
	if pending != nil {
		return r.notReady(ctx, shared, pending)
	}
	r.resetRetry(shared.Name)
	return ctrl.Result{}, r.setReady(ctx, shared, metav1.ConditionTrue, ReasonSnapshotReady,
		fmt.Sprintf("PodSnapshotContent %q is Ready", content.Name))
}

// contentOfPodSnapshotSource returns the content in status.contentName, or the
// reason why the SharedSnapshot cannot use it. The first pass resolves the
// PodSnapshot to its content and records the name.
func (r *SharedSnapshotReconciler) contentOfPodSnapshotSource(
	ctx context.Context, shared *snapshotv1alpha1.SharedSnapshot,
) (*snapshotv1alpha1.PodSnapshotContent, *sharedSnapshotPending, error) {
	name := shared.Status.ContentName
	if name == "" {
		var pending *sharedSnapshotPending
		var err error
		if name, pending, err = r.resolvePodSnapshot(ctx, shared); err != nil || pending != nil {
			return nil, pending, err
		}
	}
	content := &snapshotv1alpha1.PodSnapshotContent{}
	key := client.ObjectKey{Name: name}
	err := r.Get(ctx, key, content)
	if apierrors.IsNotFound(err) {
		// The cache can be behind content that is new.
		err = r.APIReader.Get(ctx, key, content)
	}
	if apierrors.IsNotFound(err) {
		// The name is fixed on the SharedSnapshot, and the operator does not
		// create content that takes a checkpoint.
		return nil, &sharedSnapshotPending{
			reason: ReasonContentNotUsable,
			message: fmt.Sprintf("PodSnapshotContent %q does not exist; delete this SharedSnapshot and create it again",
				name),
		}, nil
	}
	if err != nil {
		return nil, nil, fmt.Errorf("get PodSnapshotContent %q: %w", name, err)
	}
	switch {
	case !content.DeletionTimestamp.IsZero():
		return nil, &sharedSnapshotPending{
			reason:  ReasonContentNotReady,
			message: fmt.Sprintf("PodSnapshotContent %q is being deleted", name),
		}, nil
	case content.Spec.PodGroup != nil:
		return nil, &sharedSnapshotPending{
			reason:  ReasonContentNotUsable,
			message: fmt.Sprintf("PodSnapshotContent %q is a member of a pod group, which cannot be shared", name),
		}, nil
	}
	return content, nil, nil
}

// resolvePodSnapshot records the content of the PodSnapshot in
// status.contentName and returns its name. It waits until the PodSnapshot is
// Ready and bound.
//
// The reference is resolved one time, and status.contentName is write-once.
// After that the SharedSnapshot refers to the content. A PodSnapshot that is
// created later with the same name does not change it.
//
// The PodSnapshot and its content are read from the API server. This read
// decides which snapshot the SharedSnapshot opens to other namespaces, so it
// must not see a PodSnapshot that was deleted and created again.
func (r *SharedSnapshotReconciler) resolvePodSnapshot(
	ctx context.Context, shared *snapshotv1alpha1.SharedSnapshot,
) (string, *sharedSnapshotPending, error) {
	ref := shared.Spec.Source.PodSnapshotRef
	key := client.ObjectKey{Namespace: ref.Namespace, Name: ref.Name}
	wait := func(reason, format string, args ...any) (string, *sharedSnapshotPending, error) {
		return "", &sharedSnapshotPending{reason: reason, message: fmt.Sprintf(format, args...)}, nil
	}

	snap := &snapshotv1alpha1.PodSnapshot{}
	if err := r.APIReader.Get(ctx, key, snap); apierrors.IsNotFound(err) {
		return wait(ReasonSnapshotNotFound, "PodSnapshot %q does not exist", key)
	} else if err != nil {
		return "", nil, fmt.Errorf("get PodSnapshot %q: %w", key, err)
	}
	contentName := ""
	if snap.Status.BoundPodSnapshotContentName != nil {
		contentName = *snap.Status.BoundPodSnapshotContentName
	}
	switch {
	case !snap.DeletionTimestamp.IsZero():
		return wait(ReasonSnapshotNotReady, "PodSnapshot %q is being deleted", key)
	case snap.Spec.PodGroup != nil:
		return wait(ReasonContentNotUsable, "PodSnapshot %q is a member of a pod group, which cannot be shared", key)
	case isPodSnapshotTerminal(snap):
		return wait(ReasonSnapshotNotReady, "PodSnapshot %q failed", key)
	case contentName == "" || !meta.IsStatusConditionTrue(snap.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionReady):
		return wait(ReasonSnapshotNotReady, "PodSnapshot %q is not Ready", key)
	}

	content := &snapshotv1alpha1.PodSnapshotContent{}
	if err := r.APIReader.Get(ctx, client.ObjectKey{Name: contentName}, content); apierrors.IsNotFound(err) {
		return wait(ReasonSnapshotNotReady, "PodSnapshotContent %q of PodSnapshot %q does not exist", contentName, key)
	} else if err != nil {
		return "", nil, fmt.Errorf("get PodSnapshotContent %q: %w", contentName, err)
	}
	// The status of a PodSnapshot is not proof that it can use the content.
	// The content decides.
	if !content.AdmitsPodSnapshot(snap) {
		return wait(ReasonContentNotUsable, "PodSnapshotContent %q does not list PodSnapshot %q", contentName, key)
	}

	base := shared.DeepCopy()
	shared.Status.ContentName = contentName
	if err := r.Status().Patch(ctx, shared, client.MergeFrom(base)); err != nil {
		return "", nil, fmt.Errorf("record PodSnapshotContent %q on SharedSnapshot %q: %w", contentName, shared.Name, err)
	}
	return contentName, nil, nil
}

func sharedSnapshotContentIndexValues(obj client.Object) []string {
	shared, ok := obj.(*snapshotv1alpha1.SharedSnapshot)
	if !ok || shared.Status.ContentName == "" {
		return nil
	}
	return []string{shared.Status.ContentName}
}

func podSnapshotRefIndexKey(namespace, name string) string {
	return namespace + "/" + name
}

func sharedSnapshotPodSnapshotIndexValues(obj client.Object) []string {
	shared, ok := obj.(*snapshotv1alpha1.SharedSnapshot)
	if !ok || shared.Spec.Source.PodSnapshotRef == nil {
		return nil
	}
	ref := shared.Spec.Source.PodSnapshotRef
	return []string{podSnapshotRefIndexKey(ref.Namespace, ref.Name)}
}

// podSnapshotToSharedSnapshots returns the SharedSnapshots that wait for the
// PodSnapshot that changed. A SharedSnapshot that recorded its content does
// not read the PodSnapshot again.
func (r *SharedSnapshotReconciler) podSnapshotToSharedSnapshots(ctx context.Context, obj client.Object) []reconcile.Request {
	shared := &snapshotv1alpha1.SharedSnapshotList{}
	key := podSnapshotRefIndexKey(obj.GetNamespace(), obj.GetName())
	if err := r.List(ctx, shared, client.MatchingFields{sharedSnapshotPodSnapshotField: key}); err != nil {
		log.FromContext(ctx).Error(err, "Unable to list SharedSnapshots of a PodSnapshot", "podSnapshot", key)
		return nil
	}
	names := map[string]struct{}{}
	for i := range shared.Items {
		if shared.Items[i].Status.ContentName == "" {
			names[shared.Items[i].Name] = struct{}{}
		}
	}
	return sharedSnapshotRequests(names)
}
