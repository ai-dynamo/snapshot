// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"testing"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func TestEmitPodEventReferenceAndInstance(t *testing.T) {
	for _, node := range []string{"node-a", ""} {
		t.Run(node, func(t *testing.T) {
			client := fake.NewClientset()
			pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "pod", Namespace: "work", UID: "pod-uid"}, Spec: corev1.PodSpec{NodeName: node}}
			emitPodEvent(context.Background(), client, logr.Discard(), pod, snapshotEventComponent, corev1.EventTypeWarning, "Failed", "message")
			list, err := client.CoreV1().Events("work").List(context.Background(), metav1.ListOptions{})
			require.NoError(t, err)
			require.Len(t, list.Items, 1)
			got := list.Items[0]
			assert.Equal(t, corev1.ObjectReference{Kind: "Pod", Namespace: "work", Name: "pod", UID: "pod-uid", APIVersion: "v1"}, got.InvolvedObject)
			want := node
			if want == "" {
				want = snapshotEventComponent
			}
			assert.Equal(t, want, got.ReportingInstance)
			assert.Equal(t, "work", got.Namespace)
			assert.Equal(t, "pod-", got.GenerateName)
		})
	}
}
