// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

const (
	podGroupRestoreSourceField         = "metadata.annotations." + podcontract.RestoreFromGroupAnnotation
	podGroupRestoreUIDField            = "metadata.uid"
	podGroupRestoreSnapshotUIDField    = "spec.snapshotRef.uid"
	podGroupRestoreRecordedPodUIDField = "status.pods.uid"
)

// IndexPodGroupRestores registers the indexes shared by the pod group controllers.
// The manager calls it once before it sets up the controllers.
func IndexPodGroupRestores(ctx context.Context, indexer client.FieldIndexer) error {
	for _, index := range []struct {
		object client.Object
		field  string
		values client.IndexerFunc
	}{
		{&corev1.Pod{}, podGroupRestoreSourceField, podGroupRestoreSourceIndex},
		{&snapshotv1alpha1.PodGroupRestore{}, podGroupRestoreUIDField, podGroupRestoreUIDIndex},
		{&snapshotv1alpha1.PodGroupRestore{}, podGroupRestoreSnapshotUIDField, podGroupRestoreSnapshotUIDIndex},
		{&snapshotv1alpha1.PodGroupRestore{}, podGroupRestoreRecordedPodUIDField, podGroupRestoreRecordedPodUIDIndex},
	} {
		if err := indexer.IndexField(ctx, index.object, index.field, index.values); err != nil {
			return fmt.Errorf("index %T by %s: %w", index.object, index.field, err)
		}
	}
	return nil
}

// podGroupRestoreSourceIndex indexes declared Pods by snapshot name. Trim
// whitespace the same way ParseGroupRestoreDeclaration does.
func podGroupRestoreSourceIndex(obj client.Object) []string {
	name := strings.TrimSpace(obj.GetAnnotations()[podcontract.RestoreFromGroupAnnotation])
	if name == "" {
		return nil
	}
	return []string{name}
}

// podGroupRestoreUIDIndex finds the attempt named by a Pod's claim.
func podGroupRestoreUIDIndex(obj client.Object) []string {
	return []string{string(obj.GetUID())}
}

// podGroupRestoreSnapshotUIDIndex finds attempts that reference a snapshot.
func podGroupRestoreSnapshotUIDIndex(obj client.Object) []string {
	return []string{string(obj.(*snapshotv1alpha1.PodGroupRestore).Spec.SnapshotRef.UID)}
}

// podGroupRestoreRecordedPodUIDIndex finds attempts that recorded a Pod.
func podGroupRestoreRecordedPodUIDIndex(obj client.Object) []string {
	pods := obj.(*snapshotv1alpha1.PodGroupRestore).Status.Pods
	uids := make([]string, len(pods))
	for i := range pods {
		uids[i] = string(pods[i].UID)
	}
	return uids
}
