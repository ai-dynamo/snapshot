// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	"github.com/go-logr/logr/testr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
)

func eventTestPod() *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: "ns", UID: "uid-1"}}
}

// newEventClientset returns a fake that names each event from its
// GenerateName, as the API server does. The fake stores the name it is given,
// so without this every event after the first collides with it.
func newEventClientset() *k8sfake.Clientset {
	clientset := k8sfake.NewClientset()
	var created atomic.Int64
	clientset.PrependReactor("create", "events", func(action k8stesting.Action) (bool, runtime.Object, error) {
		event, ok := action.(k8stesting.CreateAction).GetObject().(*corev1.Event)
		if ok && event.Name == "" {
			event.Name = fmt.Sprintf("%s%d", event.GenerateName, created.Add(1))
		}
		return false, nil, nil
	})
	return clientset
}

// stopAndDrain ends the worker and waits for it. Every test that starts one
// needs this before it takes away what the worker writes through: the fake it
// calls, the server behind it, or eventWriteTimeout.
func stopAndDrain(t *testing.T, writer *eventWriter) {
	t.Helper()
	writer.Stop()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	require.NoError(t, writer.Drain(ctx), "the worker did not end")
}

// runningEventWriter returns a writer whose worker is running, as
// [NodeController.Run] leaves it in the agent. Its cleanup waits for the
// worker, so a test that holds a write has to release it first — register
// that release after this call, and it runs before this one.
func runningEventWriter(t *testing.T, clientset kubernetes.Interface) *eventWriter {
	t.Helper()
	writer := newEventWriter(clientset)
	writer.Start()
	t.Cleanup(func() { stopAndDrain(t, writer) })
	return writer
}

// blockingEvents makes every event write wait for the returned release, so a
// test can hold the worker on one event. The returned channel closes once a
// write is waiting, which is when the worker is known to be held.
func blockingEvents(clientset *k8sfake.Clientset) (held <-chan struct{}, release func()) {
	blocked := make(chan struct{})
	writing := make(chan struct{})
	entered := sync.OnceFunc(func() { close(writing) })
	clientset.PrependReactor("create", "events",
		func(k8stesting.Action) (bool, runtime.Object, error) {
			entered()
			<-blocked
			return false, nil, nil
		})
	return writing, sync.OnceFunc(func() { close(blocked) })
}

func eventsWithReason(t *testing.T, clientset kubernetes.Interface, reason string) []corev1.Event {
	t.Helper()
	events, err := clientset.CoreV1().Events("ns").List(context.Background(), metav1.ListOptions{})
	require.NoError(t, err)
	var found []corev1.Event
	for _, event := range events.Items {
		if event.Reason == reason {
			found = append(found, event)
		}
	}
	return found
}

// TestANormalEventIsNotWrittenWhenItReturns is the point of the queue: the
// restore that emitted the event carries on while the write is still outstanding.
func TestANormalEventIsNotWrittenWhenItReturns(t *testing.T) {
	clientset := newEventClientset()
	held, release := blockingEvents(clientset)
	writer := runningEventWriter(t, clientset)
	t.Cleanup(release)

	// Every write is blocked, so an emit that waited for one would not return
	// and this test would time out.
	writer.emit(context.Background(), testr.New(t), eventTestPod(),
		corev1.EventTypeNormal, "RestoreRequested", "message")
	// It returned, and the write it handed over is in flight: the event was
	// not already written, it is the worker's to finish.
	<-held

	release()
	stopAndDrain(t, writer)
	assert.Len(t, eventsWithReason(t, clientset, "RestoreRequested"), 1, "the queued event was never written")
}

// TestAWarningIsWrittenBeforeItReturns is the other half: a Warning explains a
// failure the user is about to see, so its caller waits for the write.
//
// The worker is running, and the emit still happens on this goroutine: that is
// the behaviour under test, so there is nothing to wait for. The event is
// listable on the line after the call because the same goroutine wrote it
// before returning. A Warning that went to the queue instead would leave the
// write to the worker, and this reads the store before the worker could have
// run.
func TestAWarningIsWrittenBeforeItReturns(t *testing.T) {
	clientset := newEventClientset()
	writer := runningEventWriter(t, clientset)
	require.Zero(t, writer.pending.Load(), "the queue is empty, so a queued Warning would still be in it")

	writer.emit(context.Background(), testr.New(t), eventTestPod(),
		corev1.EventTypeWarning, "RestoreFailed", "message")

	assert.Len(t, eventsWithReason(t, clientset, "RestoreFailed"), 1,
		"a Warning returned before its write; a queue could lose it")
}

func TestQueuedNormalEventIsWrittenUnchanged(t *testing.T) {
	clientset := newEventClientset()
	writer := runningEventWriter(t, clientset)

	writer.emit(context.Background(), testr.New(t), eventTestPod(),
		corev1.EventTypeNormal, "RestoreRequested", "Restore requested from PodSnapshot s")
	stopAndDrain(t, writer)

	written := eventsWithReason(t, clientset, "RestoreRequested")
	require.Len(t, written, 1)
	assert.Equal(t, corev1.EventTypeNormal, written[0].Type)
	assert.Equal(t, "Restore requested from PodSnapshot s", written[0].Message)
	assert.Equal(t, "p", written[0].InvolvedObject.Name)
	assert.Equal(t, snapshotEventComponent, written[0].ReportingController)
}

func TestQueuedEventKeepsTheTimeOfWhatHappened(t *testing.T) {
	clientset := newEventClientset()
	held, release := blockingEvents(clientset)
	writer := runningEventWriter(t, clientset)
	t.Cleanup(release)

	// Hold the worker on an event of its own, so the measured one can only be
	// written after it waited in the queue.
	writer.emit(context.Background(), testr.New(t), eventTestPod(),
		corev1.EventTypeNormal, "HoldingTheWorker", "message")
	<-held

	before := time.Now()
	writer.emit(context.Background(), testr.New(t), eventTestPod(),
		corev1.EventTypeNormal, "RestoreRequested", "message")
	queued := time.Now()

	// The write can only happen now, after the window the timestamp has to
	// fall in has closed.
	release()
	stopAndDrain(t, writer)

	written := eventsWithReason(t, clientset, "RestoreRequested")
	require.Len(t, written, 1)
	// Benchmarks and the e2e time a restore from this event, so it has to say
	// when the restore started, not when its write landed.
	assert.False(t, written[0].EventTime.Time.Before(before), "event timed before it happened")
	assert.False(t, written[0].EventTime.Time.After(queued), "event timed at its write, not at what it records")
}

func TestEventsAreWrittenInPlaceWithoutTheWorker(t *testing.T) {
	clientset := newEventClientset()
	// Built but never started, as in a test that does not run the controller.
	writer := newEventWriter(clientset)

	writer.emit(context.Background(), testr.New(t), eventTestPod(),
		corev1.EventTypeNormal, "RestoreRequested", "message")

	assert.Len(t, eventsWithReason(t, clientset, "RestoreRequested"), 1,
		"an event is written in place until the worker runs")
	assert.Zero(t, writer.pending.Load())
}

func TestAFullQueueWritesOnTheCallersPath(t *testing.T) {
	clientset := newEventClientset()
	// Queueing without a worker, so nothing leaves the queue and it fills on
	// the event that does not fit.
	writer := newEventWriter(clientset)
	writer.running = true
	t.Cleanup(writer.Stop)

	for range maxWaitingEvents {
		writer.emit(context.Background(), testr.New(t), eventTestPod(),
			corev1.EventTypeNormal, "RestoreRequested", "queued")
	}
	require.Equal(t, int32(maxWaitingEvents), writer.pending.Load(), "the queue did not fill")
	require.Empty(t, eventsWithReason(t, clientset, "RestoreRequested"), "a queued event was written")

	// The writes are already behind the events, so the next one is written
	// rather than dropped — and says so.
	var saturation strings.Builder
	log := funcr.New(func(_, args string) { saturation.WriteString(args) }, funcr.Options{})
	writer.emit(context.Background(), log, eventTestPod(),
		corev1.EventTypeNormal, "RestoreSucceeded", "written in place")

	assert.Len(t, eventsWithReason(t, clientset, "RestoreSucceeded"), 1, "the event was lost to a full queue")
	assert.Contains(t, saturation.String(), "already wait to be written",
		"a full queue has to be visible in the log")
	assert.Equal(t, int32(maxWaitingEvents), writer.pending.Load(), "the event that did not fit is still counted")
}

func TestDrainEndsWithItsContext(t *testing.T) {
	clientset := newEventClientset()
	_, release := blockingEvents(clientset)
	writer := runningEventWriter(t, clientset)
	t.Cleanup(release)

	writer.emit(context.Background(), testr.New(t), eventTestPod(),
		corev1.EventTypeNormal, "RestoreRequested", "message")
	writer.Stop()

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	assert.Error(t, writer.Drain(ctx), "a drain that cannot finish must end with its deadline")
}

func TestConcurrentEmitsAreAllWritten(t *testing.T) {
	const (
		emitters = 8
		each     = 16
	)
	clientset := newEventClientset()
	writer := runningEventWriter(t, clientset)

	var wg sync.WaitGroup
	for range emitters {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range each {
				writer.emit(context.Background(), logr.Discard(), eventTestPod(),
					corev1.EventTypeNormal, "RestoreRequested", "message")
				writer.emit(context.Background(), logr.Discard(), eventTestPod(),
					corev1.EventTypeWarning, "RestoreFailed", "message")
			}
		}()
	}
	wg.Wait()
	stopAndDrain(t, writer)

	assert.Len(t, eventsWithReason(t, clientset, "RestoreRequested"), emitters*each)
	assert.Len(t, eventsWithReason(t, clientset, "RestoreFailed"), emitters*each)
	assert.Zero(t, writer.pending.Load())
}

// TestDrainEventsWritesEveryAcceptedEvent covers the shutdown gap: a restore
// still emitting as the agent stops loses no event, whether the queue took it
// or the caller wrote it after Stop closed the queue.
func TestDrainEventsWritesEveryAcceptedEvent(t *testing.T) {
	const emitters = 2
	clientset := newEventClientset()
	writer := runningEventWriter(t, clientset)
	controller := &NodeController{clientset: clientset, events: writer, log: testr.New(t)}

	var emitted atomic.Int64
	var running sync.WaitGroup
	stop := make(chan struct{})
	started := make(chan struct{}, emitters)
	for range emitters {
		running.Add(1)
		go func() {
			defer running.Done()
			first := sync.OnceFunc(func() { started <- struct{}{} })
			for {
				select {
				case <-stop:
					return
				default:
				}
				writer.emit(context.Background(), logr.Discard(), eventTestPod(),
					corev1.EventTypeNormal, "RestoreRequested", "message")
				emitted.Add(1)
				first()
			}
		}()
	}
	// Both are emitting when the drain starts, so it stops the queue under
	// them rather than finding it idle.
	for range emitters {
		<-started
	}

	controller.drainEvents(context.Background(), time.Now().Add(30*time.Second))
	close(stop)
	running.Wait()

	assert.Zero(t, writer.pending.Load(), "an event was accepted and never written")
	assert.Len(t, eventsWithReason(t, clientset, "RestoreRequested"), int(emitted.Load()))
}

// The agent's in-cluster client sets no request timeout, so an API server that
// stalls on an event would hold whatever its caller was doing — a capture with
// a suspended workload, among others — for as long as the stall lasted. The
// fake clientset ignores the request context, so this needs a real one.
func TestAWriteDoesNotOutliveItsTimeout(t *testing.T) {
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
	require.NoError(t, err)

	// Not started, so the Warning below is written where it is emitted.
	writer := newEventWriter(clientset)
	done := make(chan struct{})
	go func() {
		defer close(done)
		writer.emit(context.Background(), logr.Discard(), eventTestPod(),
			corev1.EventTypeWarning, "StalledOnPurpose", "message")
	}()

	select {
	case <-done:
	case <-time.After(750 * time.Millisecond):
		t.Fatal("the write did not return; a stalled API server blocks its caller")
	}
}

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
