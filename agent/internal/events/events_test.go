// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package events

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/client-go/kubernetes/fake"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

func TestTruncateEventMessage(t *testing.T) {
	short := strings.Repeat("a", eventMessageLengthLimit)
	if got := truncateEventMessage(short); got != short {
		t.Fatalf("message at the limit was altered: len %d", len(got))
	}

	long := strings.Repeat("a", eventMessageLengthLimit+50)
	got := truncateEventMessage(long)
	if len(got) != eventMessageLengthLimit || !strings.HasSuffix(got, "...") {
		t.Fatalf("got len %d, suffix %q", len(got), got[len(got)-3:])
	}

	// eventMessageLengthLimit-3 is odd, so a 2-byte rune straddles the cut.
	multibyte := strings.Repeat("é", eventMessageLengthLimit)
	got = truncateEventMessage(multibyte)
	if !utf8.ValidString(got) {
		t.Fatalf("truncation split a rune: %q", got[len(got)-6:])
	}
	if len(got) > eventMessageLengthLimit || !strings.HasSuffix(got, "...") {
		t.Fatalf("got len %d", len(got))
	}
}

func TestTruncateUTF8(t *testing.T) {
	if got := TruncateUTF8("abc", 3); got != "abc" {
		t.Fatalf("got %q", got)
	}
	if got := TruncateUTF8("abcd", 3); got != "abc" {
		t.Fatalf("got %q", got)
	}
	// "é" is 2 bytes; a 3-byte limit must not keep half of the second rune.
	if got := TruncateUTF8("éé", 3); got != "é" {
		t.Fatalf("got %q", got)
	}
	if got := TruncateUTF8("é", 1); got != "" {
		t.Fatalf("got %q", got)
	}

	node := strings.Repeat("n", eventReportingInstanceLengthLimit+100)
	if got := TruncateUTF8(node, eventReportingInstanceLengthLimit); len(got) != eventReportingInstanceLengthLimit {
		t.Fatalf("reporting instance not capped: len %d", len(got))
	}
}

// The agent's in-cluster client sets no request timeout, so an API server that
// stalls on an event would hold whatever its caller was doing — a capture with
// a suspended workload, among others — for as long as the stall lasted. The
// fake clientset ignores the request context, so this needs a real one.
func TestEmitDoesNotOutliveItsTimeout(t *testing.T) {
	original := eventWriteTimeout
	t.Cleanup(func() { eventWriteTimeout = original })
	eventWriteTimeout = 50 * time.Millisecond

	// Answers far later than the bound under test, and later than the window the
	// assertion allows, so an unbounded write would miss it. It gives up on its
	// own so the server can still close.
	const stall = 2 * time.Second
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(stall):
		}
	}))
	t.Cleanup(server.Close)

	clientset, err := kubernetes.NewForConfig(&rest.Config{Host: server.URL})
	if err != nil {
		t.Fatalf("build client: %v", err)
	}

	event := corev1.Event{ObjectMeta: metav1.ObjectMeta{Namespace: "ns"}, InvolvedObject: corev1.ObjectReference{Name: "p"}, ReportingController: Component, Type: corev1.EventTypeWarning, Reason: "StalledOnPurpose", Message: "message"}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = Emit(context.Background(), clientset, time.Now(), event)
	}()

	select {
	case <-done:
	case <-time.After(750 * time.Millisecond):
		t.Fatal("Emit did not return; a stalled API server blocks its caller")
	}
}

func TestEmitFieldsAndCallerOwnership(t *testing.T) {
	for _, instance := range []string{"", strings.Repeat("é", 128)} {
		t.Run(instance, func(t *testing.T) {
			client := fake.NewClientset()
			now := time.Date(2026, 12, 15, 10, 0, 0, 123456789, time.UTC)
			event := corev1.Event{ObjectMeta: metav1.ObjectMeta{Namespace: "work"}, InvolvedObject: corev1.ObjectReference{Kind: "Pod", APIVersion: "v1", Namespace: "work", Name: "pod", UID: "uid"}, Type: "Warning", Reason: "Failure", Message: strings.Repeat("é", 1024), ReportingController: Component, ReportingInstance: instance}
			before := event.DeepCopy()
			require.NoError(t, Emit(context.Background(), client, now, event))
			assert.Equal(t, *before, event)
			list, err := client.CoreV1().Events("work").List(context.Background(), metav1.ListOptions{})
			require.NoError(t, err)
			require.Len(t, list.Items, 1)
			got := list.Items[0]
			assert.Equal(t, event.InvolvedObject, got.InvolvedObject)
			assert.Equal(t, "pod-", got.GenerateName)
			assert.Equal(t, event.Type, got.Type)
			assert.Equal(t, event.Reason, got.Reason)
			assert.Equal(t, event.Reason, got.Action)
			assert.Equal(t, Component, got.Source.Component)
			assert.EqualValues(t, 1, got.Count)
			assert.Equal(t, metav1.NewTime(now), got.FirstTimestamp)
			assert.Equal(t, metav1.NewTime(now), got.LastTimestamp)
			assert.Equal(t, metav1.NewMicroTime(now), got.EventTime)
			assert.LessOrEqual(t, len(got.Message), 1024)
			assert.True(t, utf8.ValidString(got.Message))
			if instance == "" {
				assert.Equal(t, Component, got.ReportingInstance)
			} else {
				assert.Len(t, got.ReportingInstance, 128)
				assert.True(t, utf8.ValidString(got.ReportingInstance))
			}
		})
	}
}

func TestEmitRespectsEarlierParentDeadline(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(2 * time.Second):
		}
	}))
	defer server.Close()
	client, err := kubernetes.NewForConfig(&rest.Config{Host: server.URL})
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- Emit(ctx, client, time.Now(), corev1.Event{ObjectMeta: metav1.ObjectMeta{Namespace: "work"}, InvolvedObject: corev1.ObjectReference{Name: "pod"}})
	}()
	select {
	case err := <-done:
		assert.True(t, errors.Is(err, context.DeadlineExceeded))
	case <-time.After(750 * time.Millisecond):
		t.Fatal("event write ignored the earlier caller deadline")
	}
}
