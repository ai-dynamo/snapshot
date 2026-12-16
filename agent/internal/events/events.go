// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package events

import (
	"context"
	"time"
	"unicode/utf8"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

// core/v1 Event field limits the API server enforces once eventTime is set.
// A node name may be up to 253 characters, so ReportingInstance needs the cap.
const (
	Component                         = "snapshot"
	eventMessageLengthLimit           = 1024
	eventReportingInstanceLengthLimit = 128
)

// eventWriteTimeout bounds one best-effort event write. The agent's in-cluster
// client sets no request timeout, so an API server that stalls would otherwise
// block the caller for as long as the stall lasts — and the callers here are
// holding things that cannot wait, a capture with a suspended workload most of
// all. An event nobody can write is worth less than the work it would hold up.
//
// A var so a test does not have to wait out the real bound.
var eventWriteTimeout = 10 * time.Second

// Emit writes one bounded, best-effort event using the caller's reference and message.
func Emit(ctx context.Context, client kubernetes.Interface, now time.Time, event corev1.Event) error {
	event.GenerateName = event.InvolvedObject.Name + "-"
	if event.ReportingInstance == "" {
		event.ReportingInstance = event.ReportingController
	}
	event.ReportingInstance = TruncateUTF8(event.ReportingInstance, eventReportingInstanceLengthLimit)
	event.Message = truncateEventMessage(event.Message)
	event.Source.Component = event.ReportingController
	event.Action = event.Reason
	event.Count = 1
	event.FirstTimestamp = metav1.NewTime(now)
	event.LastTimestamp = metav1.NewTime(now)
	event.EventTime = metav1.NewMicroTime(now)
	writeCtx, cancel := context.WithTimeout(ctx, eventWriteTimeout)
	defer cancel()
	_, err := client.CoreV1().Events(event.Namespace).Create(writeCtx, &event, metav1.CreateOptions{})
	return err
}

func truncateEventMessage(message string) string {
	if len(message) <= eventMessageLengthLimit {
		return message
	}
	const marker = "..."
	return TruncateUTF8(message, eventMessageLengthLimit-len(marker)) + marker
}

// TruncateUTF8 cuts s to at most limit bytes without splitting a rune.
func TruncateUTF8(s string, limit int) string {
	if len(s) <= limit {
		return s
	}
	cut := s[:limit]
	for len(cut) > 0 && !utf8.RuneStart(s[len(cut)]) {
		cut = cut[:len(cut)-1]
	}
	return cut
}
