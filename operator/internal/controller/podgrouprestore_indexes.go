// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

const (
	podGroupRestoreSourceField         = "metadata.annotations." + podcontract.RestoreFromGroupAnnotation
	podGroupUIDField                   = "metadata.uid"
	podGroupRestoreSnapshotUIDField    = "spec.snapshotRef.uid"
	podGroupRestoreRecordedPodUIDField = "status.pods.uid"
	podGroupSnapshotSourceField        = "spec.members.source.podRef.name"
	podGroupAgentWaitField             = "status.agentWait"
)

// IndexPodGroups registers the indexes shared by the pod group controllers.
// The manager calls it once before it sets up the controllers.
func IndexPodGroups(ctx context.Context, indexer client.FieldIndexer) error {
	for _, index := range []struct {
		object client.Object
		field  string
		values client.IndexerFunc
	}{
		{&corev1.Pod{}, podGroupRestoreSourceField, podGroupRestoreSourceIndex},
		{&snapshotv1alpha1.PodGroupRestore{}, podGroupUIDField, podGroupUIDIndex},
		{&snapshotv1alpha1.PodGroupRestore{}, podGroupRestoreSnapshotUIDField, podGroupRestoreSnapshotUIDIndex},
		{&snapshotv1alpha1.PodGroupRestore{}, podGroupRestoreRecordedPodUIDField, podGroupRestoreRecordedPodUIDIndex},
		{&snapshotv1alpha1.PodGroupSnapshot{}, podGroupBoundContentField, podGroupBoundContentIndex},
		{&snapshotv1alpha1.PodGroupSnapshot{}, podGroupUIDField, podGroupUIDIndex},
		{&snapshotv1alpha1.PodGroupSnapshot{}, podGroupSnapshotSourceField, podGroupSnapshotSourceIndex},
		{&snapshotv1alpha1.PodGroupSnapshot{}, podGroupAgentWaitField, podGroupSnapshotAgentWaitIndex},
		{&snapshotv1alpha1.PodGroupRestore{}, podGroupAgentWaitField, podGroupRestoreAgentWaitIndex},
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

// podGroupUIDIndex finds an exact group incarnation.
func podGroupUIDIndex(obj client.Object) []string {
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

// podGroupSnapshotSourceIndex finds groups that name a source Pod.
func podGroupSnapshotSourceIndex(obj client.Object) []string {
	members := obj.(*snapshotv1alpha1.PodGroupSnapshot).Spec.Members
	names := make([]string, 0, len(members))
	for _, member := range members {
		// A panic in an index function stops the operator.
		if member.Source.PodRef != nil {
			names = append(names, member.Source.PodRef.Name)
		}
	}
	return names
}

func podGroupSnapshotAgentWaitIndex(obj client.Object) []string {
	group := obj.(*snapshotv1alpha1.PodGroupSnapshot)
	return podGroupAgentWaitIndex(group.Status.Conditions, snapshotv1alpha1.PodGroupConditionAdmitted, snapshotv1alpha1.PodGroupReasonAgentNotReady)
}

func podGroupRestoreAgentWaitIndex(obj client.Object) []string {
	restore := obj.(*snapshotv1alpha1.PodGroupRestore)
	return podGroupAgentWaitIndex(restore.Status.Conditions, snapshotv1alpha1.PodGroupConditionFormed, snapshotv1alpha1.PodGroupReasonNodeNotGroupCapable)
}

// podGroupAgentWaitIndex selects a group whose last status was blocked by agents.
func podGroupAgentWaitIndex(conditions []metav1.Condition, kind, reason string) []string {
	if cond := meta.FindStatusCondition(conditions, kind); cond != nil && cond.Status == metav1.ConditionFalse && cond.Reason == reason {
		return []string{"true"}
	}
	return nil
}
