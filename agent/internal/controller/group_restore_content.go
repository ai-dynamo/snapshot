// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

type groupRestoreReader struct{ client client.Reader }

// resolveDeclaredGroupMapping resolves the container while NRI is creating it.
// The operator claims the Pod and saves its mapping separately.
func (w groupRestoreReader) resolveDeclaredGroupMapping(ctx context.Context, pod *corev1.Pod) (podcontract.ContainerMapping, error) {
	decl, err := podcontract.ParseGroupRestoreDeclaration(pod.Annotations, pod.Labels)
	if err != nil {
		return podcontract.ContainerMapping{}, err
	}
	if _, explicit := pod.Annotations[podcontract.RestoreContainerMapAnnotation]; explicit {
		return podcontract.ResolveGroupRestoreMapping(pod.Annotations, "")
	}

	snapshot := &snapshotv1alpha1.PodGroupSnapshot{}
	key := client.ObjectKey{Namespace: pod.Namespace, Name: decl.SnapshotName}
	if err := w.client.Get(ctx, key, snapshot); err != nil {
		return podcontract.ContainerMapping{}, fmt.Errorf("read PodGroupSnapshot %s: %w", key, err)
	}
	if snapshot.Status.BoundGroupContentRef == nil {
		return podcontract.ContainerMapping{}, fmt.Errorf("PodGroupSnapshot %s has no bound group content", key)
	}
	groupContent, err := w.readGroupRestoreContent(ctx, *snapshot.Status.BoundGroupContentRef)
	if err != nil {
		return podcontract.ContainerMapping{}, err
	}
	content, err := w.readGroupMemberContent(ctx, groupContent, decl.MemberID)
	if err != nil {
		return podcontract.ContainerMapping{}, err
	}
	source, err := singleTargetContainer(content.Spec.Source.PodRef.Containers)
	if err != nil {
		return podcontract.ContainerMapping{}, err
	}
	return podcontract.ResolveGroupRestoreMapping(pod.Annotations, source)
}

// readGroupRestoreContent follows a name and UID to the captured group record.
func (w groupRestoreReader) readGroupRestoreContent(ctx context.Context, ref snapshotv1alpha1.ObjectIdentity) (*snapshotv1alpha1.PodGroupSnapshotContent, error) {
	content := &snapshotv1alpha1.PodGroupSnapshotContent{}
	if err := w.client.Get(ctx, client.ObjectKey{Name: ref.Name}, content); err != nil {
		return nil, groupRestoreContentReadError("PodGroupSnapshotContent", ref.Name, err)
	}
	if content.UID != ref.UID {
		return nil, fmt.Errorf("PodGroupSnapshotContent %s has UID %s, not %s: %w", ref.Name, content.UID, ref.UID,
			apierrors.NewNotFound(snapshotv1alpha1.GroupVersion.WithResource("podgroupsnapshotcontents").GroupResource(), ref.Name))
	}
	return content, nil
}

// readGroupMemberContent follows the captured group's binding for one member.
func (w groupRestoreReader) readGroupMemberContent(ctx context.Context, groupContent *snapshotv1alpha1.PodGroupSnapshotContent, id string) (*snapshotv1alpha1.PodSnapshotContent, error) {
	for _, member := range groupContent.Status.Members {
		if member.ID != id {
			continue
		}
		content := &snapshotv1alpha1.PodSnapshotContent{}
		ref := member.Content
		if err := w.client.Get(ctx, client.ObjectKey{Name: ref.Name}, content); err != nil {
			return nil, groupRestoreContentReadError("PodSnapshotContent", ref.Name, err)
		}
		if content.UID != ref.UID {
			return nil, fmt.Errorf("PodSnapshotContent %s has UID %s, not %s: %w", ref.Name, content.UID, ref.UID,
				apierrors.NewNotFound(snapshotv1alpha1.GroupVersion.WithResource("podsnapshotcontents").GroupResource(), ref.Name))
		}
		// A member took a checkpoint, so it names its source pod. The callers
		// read that source. Imported content has none and is never a member.
		if content.IsImported() {
			return nil, fmt.Errorf("PodSnapshotContent %s has no source pod, so it is not a member of a pod group", ref.Name)
		}
		return content, nil
	}
	return nil, fmt.Errorf("PodGroupSnapshotContent %s has no bound content for member %q", groupContent.Name, id)
}

// A missing bound artifact fails the member. A transient API error retries.
func groupRestoreContentReadError(kind, name string, err error) error {
	if apierrors.IsNotFound(err) {
		return fmt.Errorf("%s %s is gone: %w", kind, name, err)
	}
	pending := newRestorePendingError(podcontract.RestoreReasonGroupPending, fmt.Sprintf("Unable to read %s %s; retrying", kind, name))
	return fmt.Errorf("%w: %w", pending, err)
}
