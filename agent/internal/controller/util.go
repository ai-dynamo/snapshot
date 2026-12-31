// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"fmt"
	"time"

	"github.com/ai-dynamo/snapshot/agent/internal/events"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
)

func podFromInformerObj(obj interface{}) (*corev1.Pod, bool) {
	if pod, ok := obj.(*corev1.Pod); ok {
		return pod, true
	}
	tombstone, ok := obj.(cache.DeletedFinalStateUnknown)
	if !ok {
		return nil, false
	}
	pod, ok := tombstone.Obj.(*corev1.Pod)
	return pod, ok
}

func emitPodEvent(ctx context.Context, clientset kubernetes.Interface, log logr.Logger, pod *corev1.Pod, component, eventType, reason, message string) {
	event := corev1.Event{
		ObjectMeta:     metav1.ObjectMeta{Namespace: pod.Namespace},
		InvolvedObject: corev1.ObjectReference{Kind: "Pod", Namespace: pod.Namespace, Name: pod.Name, UID: pod.UID, APIVersion: "v1"},
		Type:           eventType, Reason: reason, Message: message,
		ReportingController: component, ReportingInstance: pod.Spec.NodeName,
	}
	if err := events.Emit(ctx, clientset, time.Now(), event); err != nil {
		log.Error(err, "Failed to create event", "pod", fmt.Sprintf("%s/%s", pod.Namespace, pod.Name), "reason", reason, "message", message)
	}
}

func setPodCondition(status *corev1.PodStatus, condition corev1.PodCondition) {
	condition.LastTransitionTime = metav1.Now()
	for i := range status.Conditions {
		existing := &status.Conditions[i]
		if existing.Type != condition.Type {
			continue
		}
		if existing.Status == condition.Status && !existing.LastTransitionTime.IsZero() {
			condition.LastTransitionTime = existing.LastTransitionTime
		}
		condition.LastProbeTime = existing.LastProbeTime
		*existing = condition
		return
	}
	status.Conditions = append(status.Conditions, condition)
}
