// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	corev1 "k8s.io/api/core/v1"

	"github.com/ai-dynamo/snapshot/api/podcontract"
)

// TrimPodForCache keeps the fields the controllers read when they watch Pods.
// Restore Pods retain their full spec for contract validation. Other Pods
// retain the node name. All Pods retain phase, reason, primary IP, container
// statuses, agent readiness, and restore conditions. The operator claims a
// cached Pod with an optimistic MergeFrom patch between copies of the same
// object. Cached Pods are never sent to Update or Apply.
func TrimPodForCache(obj any) (any, error) {
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return obj, nil
	}
	var conditions []corev1.PodCondition
	for _, c := range pod.Status.Conditions {
		switch c.Type {
		case corev1.PodReady,
			podcontract.RestoreStartedCondition,
			podcontract.RestoredCondition,
			podcontract.GroupRestoreFailedCondition:
			conditions = append(conditions, c)
		}
	}
	pod.ManagedFields = nil
	if _, restore := pod.Annotations[podcontract.RestoreFromGroupAnnotation]; !restore {
		pod.Spec = corev1.PodSpec{NodeName: pod.Spec.NodeName}
	}
	pod.Status = corev1.PodStatus{
		Phase:                 pod.Status.Phase,
		Reason:                pod.Status.Reason,
		Conditions:            conditions,
		PodIP:                 pod.Status.PodIP,
		ContainerStatuses:     pod.Status.ContainerStatuses,
		InitContainerStatuses: pod.Status.InitContainerStatuses,
	}
	return pod, nil
}

// isPodReady reports whether the Pod's Ready condition is True. TrimPodForCache
// keeps that condition, so this works on cached Pods.
func isPodReady(pod *corev1.Pod) bool {
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}
