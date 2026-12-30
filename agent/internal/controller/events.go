// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

// core/v1 Event field limits the API server enforces once eventTime is set.
// A node name may be up to 253 characters, so ReportingInstance needs the cap.
const (
	eventMessageLengthLimit           = 1024
	eventReportingInstanceLengthLimit = 128
)

// maxWaitingEvents is how many events can wait for their write. It is more
// than a restore produces, so the burst one ends with fits and still leaves
// room.
const maxWaitingEvents = 64

// eventWriteTimeout bounds one best-effort event write. The agent's in-cluster
// client sets no request timeout, so an API server that stalls would otherwise
// block the caller for as long as the stall lasts — and the callers here are
// holding things that cannot wait, a capture with a suspended workload most of
// all. An event nobody can write is worth less than the work it would hold up.
//
// A var so a test does not have to wait out the real bound.
var eventWriteTimeout = 10 * time.Second

// eventWriter records events about Pods. Until Start it writes each one where
// it is emitted, which is what a caller without a running agent — every test
// that does not run the controller — relies on to see an event as soon as the
// call that emits it returns. After Start a worker writes the events the queue
// accepts, and the caller carries a write only when it has to.
type eventWriter struct {
	clientset kubernetes.Interface
	waiting   chan waitingEvent
	// running guards the queue: nothing is queued before Start or after Stop.
	// The lock is what keeps a send off a channel Stop has closed.
	//
	// done is the worker's: Start makes it and the worker closes it on its way
	// out, so it is nil until one has run and stays closed once one has. Drain
	// waits on it.
	mu      sync.RWMutex
	running bool
	done    chan struct{}
	// pending counts the events the queue accepted and the worker has not
	// written.
	pending atomic.Int32
}

type waitingEvent struct {
	log   logr.Logger
	event *corev1.Event
}

func newEventWriter(clientset kubernetes.Interface) *eventWriter {
	return &eventWriter{
		clientset: clientset,
		waiting:   make(chan waitingEvent, maxWaitingEvents),
	}
}

// Start takes over the writing of the events the queue accepts, until Stop.
func (e *eventWriter) Start() {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.running {
		return
	}
	e.running = true
	e.done = make(chan struct{})
	go e.run(e.done)
}

// Stop hands the writing back to the callers. The worker still writes what it
// has already accepted, so Drain after it to know those writes happened.
func (e *eventWriter) Stop() {
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.running {
		return
	}
	e.running = false
	close(e.waiting)
}

// Drain waits for the worker to write what it accepted and end, or for ctx to
// end first. Call Stop before it: a queue that still accepts events does not
// empty while the node is still restoring.
func (e *eventWriter) Drain(ctx context.Context) error {
	e.mu.RLock()
	done := e.done
	e.mu.RUnlock()
	if done == nil {
		// No worker ever ran, so every event was written where it was emitted
		// and there is nothing outstanding to wait for.
		return nil
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// run writes the events the queue accepted, one at a time, until Stop. A write
// outlives the context of the caller that queued it: a restore that has ended,
// or a Pod that is gone, still has its event.
func (e *eventWriter) run(done chan<- struct{}) {
	defer close(done)
	for queued := range e.waiting {
		e.write(context.Background(), queued.log, queued.event)
		e.pending.Add(-1)
	}
}

// queue takes the event if there is room for it. A full queue means the writes
// are not keeping up with the events, so the caller writes this one: that costs
// what it costs today, which beats dropping an event someone is waiting to see.
func (e *eventWriter) queue(log logr.Logger, event *corev1.Event) bool {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if !e.running {
		return false
	}
	e.pending.Add(1)
	select {
	case e.waiting <- waitingEvent{log: log, event: event}:
		return true
	default:
		// TODO: count this in the agent's metrics once it has them, so a node
		// whose events are backing up shows up without reading its logs.
		e.pending.Add(-1)
		log.Info("Warning: event written on the path that produced it",
			"reason", fmt.Sprintf("%d events already wait to be written", maxWaitingEvents),
			"event_reason", event.Reason)
		return false
	}
}

// emit records an event about pod. A Normal event is queued, so the restore or
// capture that produced it does not wait for the write. A Warning explains a
// failure the user is about to see, and is written in place so it cannot be
// lost: its caller carries the cost.
func (e *eventWriter) emit(
	ctx context.Context, log logr.Logger, pod *corev1.Pod, eventType, reason, message string,
) {
	event := newEvent(pod, eventType, reason, message)
	if eventType == corev1.EventTypeNormal && e.queue(log, event) {
		return
	}
	e.write(ctx, log, event)
}

// write makes one bounded, best-effort attempt to record event.
func (e *eventWriter) write(ctx context.Context, log logr.Logger, event *corev1.Event) {
	writeCtx, cancel := context.WithTimeout(ctx, eventWriteTimeout)
	defer cancel()
	if _, err := e.clientset.CoreV1().Events(event.Namespace).Create(writeCtx, event, metav1.CreateOptions{}); err != nil {
		log.Error(err, "Failed to create event",
			"pod", fmt.Sprintf("%s/%s", event.InvolvedObject.Namespace, event.InvolvedObject.Name),
			"reason", event.Reason,
			"message", event.Message,
		)
	}
}

// newEvent describes what happened to pod now, whenever the write lands.
func newEvent(pod *corev1.Pod, eventType, reason, message string) *corev1.Event {
	now := time.Now()
	reportingInstance := pod.Spec.NodeName
	if reportingInstance == "" {
		reportingInstance = snapshotEventComponent
	}
	reportingInstance = truncateUTF8(reportingInstance, eventReportingInstanceLengthLimit)
	return &corev1.Event{
		ObjectMeta: metav1.ObjectMeta{
			GenerateName: fmt.Sprintf("%s-", pod.Name),
			Namespace:    pod.Namespace,
		},
		InvolvedObject: corev1.ObjectReference{
			Kind:       "Pod",
			Namespace:  pod.Namespace,
			Name:       pod.Name,
			UID:        pod.UID,
			APIVersion: "v1",
		},
		Type:    eventType,
		Reason:  reason,
		Message: truncateEventMessage(message),
		Source: corev1.EventSource{
			Component: snapshotEventComponent,
		},
		Count:               1,
		FirstTimestamp:      metav1.NewTime(now),
		LastTimestamp:       metav1.NewTime(now),
		EventTime:           metav1.NewMicroTime(now),
		Action:              reason,
		ReportingController: snapshotEventComponent,
		ReportingInstance:   reportingInstance,
	}
}

func truncateEventMessage(message string) string {
	if len(message) <= eventMessageLengthLimit {
		return message
	}
	const marker = "..."
	return truncateUTF8(message, eventMessageLengthLimit-len(marker)) + marker
}

// drainEvents gives the events queued by the restores that ended at shutdown
// time their write. A terminal event, RestoreSucceeded most of all, is queued
// as the agent stops.
func (w *NodeController) drainEvents(ctx context.Context, deadline time.Time) {
	drainCtx, cancel := context.WithDeadline(context.WithoutCancel(ctx), deadline)
	defer cancel()
	// Stop first, so the drain waits on a worker that is ending. Draining a
	// queue that still accepts would wait for a quiet moment the restores
	// still ending need not give it. An event emitted after Stop is written by
	// its caller, which is slower but loses nothing.
	w.events.Stop()
	if err := w.events.Drain(drainCtx); err != nil {
		w.log.Error(err, "Stopping before every queued event was written")
	}
}
