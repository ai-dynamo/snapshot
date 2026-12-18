// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"cmp"
	"context"
	"fmt"
	"slices"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	runtimeapi "k8s.io/cri-api/pkg/apis/runtime/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// recordNonTargetArtifactTermination publishes durable evidence only after the
// source node's CRI reports every declared non-target artifact container as
// exited. The immutable Pod and node identities make the evidence unusable on
// a same-named replacement node. Absence of any input retains the artifacts.
func (w *NodeController) recordNonTargetArtifactTermination(ctx context.Context, content *snapshotv1alpha1.PodSnapshotContent) error {
	if content.Status.NonTargetArtifactsStopped != nil || content.Spec.Source.NodeUID == "" ||
		content.Spec.Source.PodRef.UID == "" {
		return nil
	}

	pod, err := readCapturePod(ctx, w.client, content)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return fmt.Errorf("read source Pod for non-target artifact termination evidence: %w", err)
	}
	if pod.UID != content.Spec.Source.PodRef.UID || pod.Spec.NodeName != content.Spec.Source.NodeName ||
		pod.Spec.RestartPolicy != corev1.RestartPolicyNever ||
		(pod.Status.Phase != corev1.PodFailed && pod.Status.Phase != corev1.PodSucceeded) {
		return nil
	}

	names, err := podcontract.NonTargetArtifactContainers(pod.Annotations)
	if err != nil {
		return fmt.Errorf("read non-target artifact declaration from source Pod: %w", err)
	}
	if len(names) == 0 {
		return nil
	}

	node := &corev1.Node{}
	if err := w.client.Get(ctx, client.ObjectKey{Name: content.Spec.Source.NodeName}, node); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return fmt.Errorf("read source Node for non-target artifact termination evidence: %w", err)
	}
	if node.UID != content.Spec.Source.NodeUID {
		return nil
	}

	containers := make([]snapshotv1alpha1.NonTargetArtifactContainerTermination, 0, len(names))
	for _, name := range names {
		status := containerStatus(pod, name)
		if status == nil || status.ContainerID == "" {
			return nil
		}
		state, err := w.runtime.ContainerState(ctx, snapshotruntime.StripCRIScheme(status.ContainerID))
		if err != nil {
			return fmt.Errorf("read runtime state of non-target artifact container %q: %w", name, err)
		}
		if state != runtimeapi.ContainerState_CONTAINER_EXITED {
			return nil
		}
		containers = append(containers, snapshotv1alpha1.NonTargetArtifactContainerTermination{
			Name: name, ContainerID: status.ContainerID,
		})
	}
	slices.SortFunc(containers, func(a, b snapshotv1alpha1.NonTargetArtifactContainerTermination) int {
		return cmp.Compare(a.Name, b.Name)
	})

	updated := content.DeepCopy()
	base := updated.DeepCopy()
	updated.Status.NonTargetArtifactsStopped = &snapshotv1alpha1.NonTargetArtifactTermination{
		SourcePodUID:  content.Spec.Source.PodRef.UID,
		SourceNodeUID: content.Spec.Source.NodeUID,
		Containers:    containers,
		ObservedAt:    metav1.NewTime(w.nowFn()),
	}
	if err := w.client.Status().Patch(ctx, updated,
		client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
		return fmt.Errorf("record non-target artifact container termination: %w", err)
	}
	return nil
}
