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

// TestInsertStopsBeforeDeduplicationExpires holds all publish replies, including
// revision conflicts, so the client cannot settle the write before its cutoff.
func TestInsertStopsBeforeDeduplicationExpires(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	b := testInsertBucket(t, ctx)

	reader, writer := testStore(t, b), testStore(t, b)
	const key = "reply"
	value := []byte("round complete")
	sends := 0
	writer.b.js = insertPublisher{JetStream: b.js, publish: func(writeCtx context.Context, subject string,
		data []byte, opts ...jetstream.PublishOpt,
	) (*jetstream.PubAck, error) {
		sends++
		ack, err := b.js.Publish(writeCtx, subject, data, opts...)
		if sends == 1 {
			require.NoError(t, err)
			require.False(t, ack.Duplicate)
			deadline, ok := writeCtx.Deadline()
			require.True(t, ok)
			assert.LessOrEqual(t, time.Until(deadline), insertTestWindow/2, "the publish has time left in the window")
			require.NoError(t, reader.Delete(ctx, key))
		} else {
			assert.Error(t, err, "the original revision no longer matches")
		}
		return nil, context.DeadlineExceeded
	}}

	require.ErrorIs(t, writer.Insert(ctx, key, value), session.ErrInsertOutcomeUnknown)
	require.NoError(t, ctx.Err(), "the stream's window bounds retries before the caller's deadline")
	require.Greater(t, sends, 1, "the client retried while replies were held")
	_, err := reader.Get(ctx, key, 0)
	require.ErrorIs(t, err, session.ErrNotFound, "expiry leaves the consumed reply absent")
}

// TestDelayedInsertRetryCannotRestoreAConsumedReply lets JetStream process
// buffered publishes after the client and the deduplication window have expired.
func TestDelayedInsertRetryCannotRestoreAConsumedReply(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	b := testInsertBucket(t, ctx)

	reader, writer := testStore(t, b), testStore(t, b)
	const key = "reply"
	value := []byte("round complete")
	var stored time.Time
	var delayed []func() error
	sends := 0
	writer.b.js = insertPublisher{JetStream: b.js, publish: func(writeCtx context.Context, subject string,
		data []byte, opts ...jetstream.PublishOpt,
	) (*jetstream.PubAck, error) {
		sends++
		switch sends {
		case 1:
			_, err := b.js.Publish(writeCtx, subject, data, opts...)
			require.NoError(t, err)
			stored = time.Now()
			require.NoError(t, reader.Delete(ctx, key))
		case 3:
			// Deliver this retry so the client sees the revision conflict.
			_, err := b.js.Publish(writeCtx, subject, data, opts...)
			require.ErrorIs(t, err, jetstream.ErrKeyExists)
			return nil, err
		default:
			// The transport holds these already-sent requests past the
			// caller's deadline. Deliver them with an independent context.
			delayed = append(delayed, func() error {
				_, err := b.js.Publish(ctx, subject, data, opts...)
				return err
			})
		}
		return nil, context.DeadlineExceeded
	}}

	require.ErrorIs(t, writer.Insert(ctx, key, value), session.ErrInsertOutcomeUnknown)
	require.GreaterOrEqual(t, sends, 3, "the client must see the revision conflict")
	require.NotEmpty(t, delayed, "a publish must be in flight before the client returns")
	select {
	case <-time.After(time.Until(stored.Add(insertTestWindow + 100*time.Millisecond))):
	case <-ctx.Done():
		t.Fatal("the test ended before JetStream's deduplication window expired")
	}
	for _, deliver := range delayed {
		assert.ErrorIs(t, deliver(), jetstream.ErrKeyExists, "late retry must still carry the original revision")
	}
	_, err := reader.Get(ctx, key, 0)
	require.ErrorIs(t, err, session.ErrNotFound, "the late retry must not restore the consumed reply")
}

type insertPublisher struct {
	jetstream.JetStream
	publish func(context.Context, string, []byte, ...jetstream.PublishOpt) (*jetstream.PubAck, error)
}

func (p insertPublisher) Publish(ctx context.Context, subject string, value []byte,
	opts ...jetstream.PublishOpt,
) (*jetstream.PubAck, error) {
	return p.publish(ctx, subject, value, opts...)
}

const insertTestWindow = 2 * time.Second

func testInsertBucket(t *testing.T, ctx context.Context) bucket {
	t.Helper()
	b := testBucket(t)
	cfg := b.stream.CachedInfo().Config
	cfg.Duplicates = insertTestWindow
	var err error
	b.stream, err = b.js.UpdateStream(ctx, cfg)
	require.NoError(t, err)
	return b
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
