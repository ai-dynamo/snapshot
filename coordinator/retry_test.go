// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package coordinator

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ai-dynamo/snapshot/coordinator/internal/backoff"
	"github.com/ai-dynamo/snapshot/coordinator/session"
	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/semaphore"
)

// testClient returns a client that has joined a session of the default
// limits, over a connection never made, which retries an operation that fails
// as the test makes it.
func testClient(t *testing.T) *client {
	s := &client{nc: &nats.Conn{}, done: make(chan struct{}), joined: true,
		replayed: true, wake: make(chan struct{}),
		budget: semaphore.NewWeighted(session.ReadBudget(int64(session.MaxPayload(session.MaxValue)))),
		slots:  semaphore.NewWeighted(session.MaxConcurrentGets)}
	s.life, s.endLife = context.WithCancel(context.Background())
	t.Cleanup(s.endLife)
	return s
}

// TestDoWaitsLongerEachTry covers an operation that fails transiently: a write
// the server drops because the stream's ingest queue is full, a watch refused
// at its bucket's consumer limit, and an answer the broken connection lost. do
// sends it again, each time after a longer wait, until it succeeds.
func TestDoWaitsLongerEachTry(t *testing.T) {
	for name, fail := range map[string]error{
		"a full ingest queue":   &jetstream.APIError{ErrorCode: jsTooManyRequests},
		"a bucket at its limit": &nats.APIError{ErrorCode: jsMaximumConsumers},
		"a broken connection":   errRetry,
	} {
		t.Run(name, func(t *testing.T) {
			s := testClient(t)
			var tries []time.Time
			err := s.do(context.Background(), func(context.Context) error {
				tries = append(tries, time.Now())
				if len(tries) <= 3 {
					return fail
				}
				return nil
			})
			require.NoError(t, err)
			require.Len(t, tries, 4)
			first := backoff.New().Duration
			for i, want := range []time.Duration{first, 2 * first, 4 * first} {
				assert.GreaterOrEqual(t, tries[i+1].Sub(tries[i]), want, "the wait before try %d", i+2)
			}
		})
	}
}

// TestDoStopsRetryingWhenContextEnds checks that a busy coordinator does not
// keep a caller whose context is done.
func TestDoStopsRetryingWhenContextEnds(t *testing.T) {
	s := testClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	err := s.do(ctx, func(context.Context) error { return &jetstream.APIError{ErrorCode: jsTooManyRequests} })
	require.ErrorIs(t, err, context.DeadlineExceeded)
}

// TestDoDoesNotRetryAFullBucket checks that an error that waiting does not
// cure is reported at once.
func TestDoDoesNotRetryAFullBucket(t *testing.T) {
	s := testClient(t)
	tries := 0
	err := s.do(context.Background(), func(context.Context) error {
		tries++
		return &jetstream.APIError{ErrorCode: jsStoreFailed}
	})
	require.ErrorIs(t, err, session.ErrTooMany)
	assert.Equal(t, 1, tries)
}

// TestInsertStopsBeforeDeduplicationExpires keeps every positive ack from the
// client while the real stream retains its first write's message ID.
func TestInsertStopsBeforeDeduplicationExpires(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	b := testBucket(t)
	cfg := b.stream.CachedInfo().Config
	cfg.Duplicates = 2 * time.Second
	var err error
	b.stream, err = b.js.UpdateStream(ctx, cfg)
	require.NoError(t, err)

	reader := testStore(t, b)
	writer := testStore(t, b)
	held := &heldInsertAcks{JetStream: b.js, consume: func(writeCtx context.Context) {
		deadline, ok := writeCtx.Deadline()
		require.True(t, ok)
		assert.LessOrEqual(t, time.Until(deadline), cfg.Duplicates/2, "the actual publish has time left in the window")
		got, err := reader.Get(ctx, "reply", 0)
		require.NoError(t, err)
		require.Equal(t, "reply", string(got))
		require.NoError(t, reader.Delete(ctx, "reply"))
	}}
	writer.b.js = held

	require.ErrorIs(t, writer.Insert(ctx, "reply", []byte("reply")), session.ErrInsertOutcomeUnknown)
	require.NoError(t, ctx.Err(), "the stream's window bounds the retries before the caller's deadline")
	require.NotNil(t, held.last)
	assert.True(t, held.last.Duplicate, "the retry reached JetStream while the first message ID was still known")
	_, err = reader.Get(ctx, "reply", 0)
	require.ErrorIs(t, err, session.ErrNotFound, "expiry leaves the consumed reply absent")
}

type heldInsertAcks struct {
	jetstream.JetStream
	consume func(context.Context)
	last    *jetstream.PubAck
}

// Publish leaves server errors visible and simulates a timeout for every ack.
func (s *heldInsertAcks) Publish(ctx context.Context, subject string, payload []byte,
	opts ...jetstream.PublishOpt,
) (*jetstream.PubAck, error) {
	ack, err := s.JetStream.Publish(ctx, subject, payload, opts...)
	if err != nil {
		return nil, err
	}
	if s.last == nil {
		s.consume(ctx)
	}
	s.last = ack
	return nil, context.DeadlineExceeded
}

// TestWriteWaitsWhileReconnecting checks that a write is not sent while the
// client reconnects, even before nats.go has counted an attempt to reconnect.
// Such a send could wait on the connection through the next attempt's
// handshake, and go out over the new connection before its verification.
func TestWriteWaitsWhileReconnecting(t *testing.T) {
	ns, err := natsserver.NewServer(&natsserver.Options{Host: "127.0.0.1", Port: natsserver.RANDOM_PORT,
		NoLog: true, NoSigs: true})
	require.NoError(t, err)
	ns.Start()
	require.True(t, ns.ReadyForConnections(10*time.Second), "the server did not start")
	// The client tries to reconnect only after an hour, so it counts no
	// attempt while the test runs.
	nc, err := nats.Connect(ns.ClientURL(), nats.MaxReconnects(-1), nats.ReconnectWait(time.Hour),
		nats.ReconnectBufSize(-1))
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	ns.Shutdown()
	ns.WaitForShutdown()
	require.Eventually(t, nc.IsReconnecting, 10*time.Second, 5*time.Millisecond)

	s := testClient(t)
	s.nc, s.wake = nc, make(chan struct{})
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	sent := false
	err = s.do(ctx, func(context.Context) error {
		sent = true
		return nil
	})
	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.False(t, sent, "the write was sent while the client reconnected")
}

// TestOperationsWaitForReplay checks that a fresh operation stays blocked
// until the connection has replayed its initial control records.
func TestOperationsWaitForReplay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := testClient(t)
		s.replayed = false
		called := false
		done := make(chan error, 1)
		go func() {
			done <- s.do(t.Context(), func(context.Context) error {
				called = true
				return nil
			})
		}()
		synctest.Wait()
		assert.False(t, called)
		s.replayedControl(0, nil)
		require.NoError(t, <-done)
		assert.True(t, called)
	})
}

// TestReadWaitsForReplayAfterTakingBudget closes the gate on the same
// connection while the read is waiting for room.
func TestReadWaitsForReplayAfterTakingBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := testClient(t)
		s.watchChanged = make(chan struct{})
		s.budget = semaphore.NewWeighted(1)
		require.True(t, s.budget.TryAcquire(1))
		sent := false
		done := make(chan error, 1)
		go func() {
			done <- s.read(t.Context(), readCost{bytes: 1}, func(context.Context) error {
				sent = true
				return nil
			})
		}()

		synctest.Wait()
		assert.False(t, sent, "the read is waiting for budget")
		s.resetControlGate()
		s.budget.Release(1)
		synctest.Wait()
		assert.False(t, sent, "the read is waiting for the new replay")

		s.replayedControl(0, s.watchChanged)
		require.NoError(t, <-done)
		assert.True(t, sent)
	})
}

// TestGetReportsKnownEndAtExpiry checks an absent key whose wait expires
// just as the session learns its outcome.
func TestGetReportsKnownEndAtExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := testClient(t)
		ended := &session.AbortError{Reason: session.ReasonRefused}
		st := &store{s: s, ns: session.NamespaceSnapshot, cost: readCost{bytes: 1},
			b: bucket{kv: expiringWatch{end: func() {
				// Publish the result before session cancellation, as finish does.
				s.err = ended
				close(s.done)
			}}, stream: missingRecord{}}}
		_, err := st.Get(t.Context(), "key", time.Second)
		require.ErrorIs(t, err, ended)
	})
}

type expiringWatch struct {
	jetstream.KeyValue
	end func()
}

func (expiringWatch) Bucket() string { return "snapshot" }

func (w expiringWatch) WatchFiltered(
	ctx context.Context, _ []string, _ ...jetstream.WatchOpt,
) (jetstream.KeyWatcher, error) {
	<-ctx.Done()
	w.end()
	return nil, ctx.Err()
}

type missingRecord struct{ jetstream.Stream }

func (missingRecord) GetLastMsgForSubject(context.Context, string) (*jetstream.RawStreamMsg, error) {
	return nil, jetstream.ErrMsgNotFound
}

// TestFailReportsObservedOutcome covers both recording an end and reading
// an existing one before the ordered watch can report it.
func TestFailReportsObservedOutcome(t *testing.T) {
	for _, tt := range []struct {
		name     string
		existing string
		stored   string
	}{
		{"successful write", "", session.ReasonRefused},
		{"existing different reason", session.ReasonCancelled, session.ReasonCancelled},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := testClient(t)
				control := &recordedEnd{reason: tt.existing}
				s.control = bucket{kv: control, stream: recordedEndStream{end: control}}
				done := make(chan error, 1)
				go func() { done <- s.Fail(t.Context(), session.ReasonRefused) }()
				synctest.Wait()
				require.Equal(t, session.KeyEnded, control.key)
				require.Equal(t, tt.stored, control.reason)
				select {
				case err := <-done:
					t.Fatalf("Fail returned before the observed outcome: %v", err)
				default:
				}
				// No operation is using the connection after the write or read replied.
				s.nc = nil
				s.finish(&session.AbortError{Reason: session.ReasonDeadlineExceeded})
				require.ErrorIs(t, s.Err(), &session.AbortError{Reason: session.ReasonDeadlineExceeded})
				require.ErrorIs(t, <-done, s.Err())
			})
		})
	}
}

type recordedEnd struct {
	jetstream.KeyValue
	key, reason string
}

func (kv *recordedEnd) Bucket() string { return "control" }

func (kv *recordedEnd) Update(_ context.Context, key string, value []byte, _ uint64) (uint64, error) {
	kv.key = key
	if kv.reason != "" {
		return 0, jetstream.ErrKeyExists
	}
	kv.reason = string(value)
	return 1, nil
}

type recordedEndStream struct {
	jetstream.Stream
	end *recordedEnd
}

func (s recordedEndStream) GetLastMsgForSubject(context.Context, string) (*jetstream.RawStreamMsg, error) {
	return &jetstream.RawStreamMsg{Sequence: 1, Data: []byte(s.end.reason)}, nil
}
