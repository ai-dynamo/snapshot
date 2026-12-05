// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package sessiontest

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ai-dynamo/snapshot/coordinator"
	"github.com/ai-dynamo/snapshot/coordinator/internal/backoff"
	"github.com/ai-dynamo/snapshot/coordinator/server"
	"github.com/ai-dynamo/snapshot/coordinator/session"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/types"
)

// TestReconnect breaks a member's connection while it waits: the client
// reconnects on its own, and the wait completes.
func TestReconnect(t *testing.T) {
	h := newHarness(t, withTestMaxValue)

	t.Run("a waiting Get completes after reconnecting", func(t *testing.T) {
		ctx := within(t)
		ses := h.session(t, 2)
		sessions := ses.connectAll(t)
		type result struct {
			value []byte
			err   error
		}
		got := make(chan result, 1)
		go func() {
			value, err := sessions[0].CuInterpose().Get(ctx, "command", time.Minute)
			got <- result{value, err}
		}()
		ses.awaitWait(t, session.NamespaceCuInterpose)
		ses.cut(0)
		// Inserted while the waiting member is most likely still away: its
		// watch resumes from the revision it had reached.
		require.NoError(t, sessions[1].CuInterpose().Insert(ctx, "command", []byte("dump")))
		r := <-got
		require.NoError(t, r.err)
		assert.Equal(t, "dump", string(r.value))
	})

	t.Run("a waiting Barrier completes after reconnecting", func(t *testing.T) {
		ctx := within(t)
		ses := h.session(t, 2)
		sessions := ses.connectAll(t)
		wait := barrier(ctx, sessions[0], "admitted")
		requireWaiting(t, wait)
		ses.cut(0)
		require.NoError(t, sessions[1].Barrier(ctx, "admitted"))
		require.NoError(t, <-wait)
	})

	t.Run("a write sent while reconnecting is delivered", func(t *testing.T) {
		ctx := within(t)
		ses := h.session(t, 2)
		sessions := ses.connectAll(t)
		ses.cut(0)
		require.NoError(t, sessions[0].Snapshot().Insert(ctx, "ip.0", []byte("10.0.0.1")))
		require.NoError(t, sessions[0].Leave(ctx))
		got, err := sessions[1].Snapshot().Get(ctx, "ip.0", time.Minute)
		require.NoError(t, err)
		assert.Equal(t, "10.0.0.1", string(got))
	})

	t.Run("the largest write sent while the coordinator refuses the member completes once it is admitted",
		func(t *testing.T) {
			ctx := within(t)
			ses := h.session(t, 2)
			sessions := ses.connectAll(t)
			h.auth.Unavailable.Store(true)
			defer h.auth.Unavailable.Store(false)
			ses.cut(0)
			value := make([]byte, testMaxValue)
			inserted := make(chan error, 1)
			go func() { inserted <- sessions[0].Snapshot().Insert(ctx, "big", value) }()
			// Longer than the round trip the client gives an operation before
			// sending it again.
			requireWaitingFor(t, inserted, 4*time.Second)
			h.auth.Unavailable.Store(false)
			select {
			case err := <-inserted:
				require.NoError(t, err)
			case <-ctx.Done():
				t.Fatal("the Insert did not return once the member was admitted")
			}
			require.NoError(t, sessions[0].Leave(ctx), "the next write")
			got, err := sessions[1].Snapshot().Get(ctx, "big", 0)
			require.NoError(t, err)
			assert.Len(t, got, len(value))
		})

	t.Run("the session survives repeated breaks", func(t *testing.T) {
		ctx := within(t)
		ses := h.session(t, 2)
		sessions := ses.connectAll(t)
		for i := range 3 {
			ses.cut(0)
			ses.cut(1)
			name := []string{"admitted", "net-freeze", "release"}[i]
			wait := barrier(ctx, sessions[0], name)
			require.NoError(t, sessions[1].Barrier(ctx, name))
			require.NoError(t, <-wait)
		}
		for _, s := range sessions {
			require.NoError(t, s.Err())
		}
	})

	t.Run("the most a member waits on at once stays within its buckets' consumer limits across breaks",
		func(t *testing.T) {
			ctx := within(t)
			ses := h.session(t, 2)
			sessions := ses.connectAll(t)
			get := func(ns session.Namespace, key string) <-chan error {
				out := make(chan error, 1)
				go func() {
					_, err := in(sessions[0], ns).Get(ctx, key, time.Minute)
					out <- err
				}()
				return out
			}
			// What session.MaxConsumersPerMember is sized for on the control
			// and Snapshot buckets: the shared barrier and end watch, and a Get
			// by the agent and one by its relay; and a Get
			// on the library bucket.
			waits := []<-chan error{
				barrier(ctx, sessions[0], "admitted"),
				get(session.NamespaceSnapshot, "ip.1"),
				get(session.NamespaceCuInterpose, "command"),
				get(session.NamespaceLibrary, "comm"),
			}
			for _, wait := range waits {
				requireWaiting(t, wait)
			}
			// Each break replaces every one of the member's consumers; a write
			// completes only once the member has reconnected.
			for i := range 2 {
				ses.cut(0)
				require.NoError(t, sessions[0].Snapshot().Insert(ctx,
					fmt.Sprintf("break.%d", i), nil))
			}
			require.NoError(t, sessions[1].Barrier(ctx, "admitted"))
			for ns, key := range map[session.Namespace]string{session.NamespaceSnapshot: "ip.1",
				session.NamespaceCuInterpose: "command", session.NamespaceLibrary: "comm"} {
				require.NoError(t, in(sessions[1], ns).Insert(ctx, key, []byte("v")))
			}
			for _, wait := range waits {
				require.NoError(t, <-wait)
			}
		})
}

// TestBarrierReleasedWhileDisconnected checks that replay preserves the order
// of a release and the session's end.
func TestBarrierReleasedWhileDisconnected(t *testing.T) {
	h := newHarness(t)
	ctx := within(t)
	ses := h.session(t, 2)
	members := ses.connectAll(t)
	wait := barrier(ctx, members[0], "admitted")
	awaitKey(t, ses.raw(t, 1), session.BarrierKey("admitted", ses.spec.Members[0].ID))

	proxy := ses.proxies[0]
	proxy.retarget("127.0.0.1:0")
	proxy.cut()
	require.NoError(t, members[1].Barrier(ctx, "admitted"))
	require.NoError(t, members[1].Fail(ctx, session.ReasonRefused))
	proxy.retarget(h.srv.Addr().String())

	select {
	case err := <-wait:
		require.NoError(t, err, "the barrier released before the session ended")
	case <-ctx.Done():
		t.Fatal("the barrier did not return after reconnecting")
	}
	awaitDone(t, members[0])
	require.ErrorIs(t, members[0].Err(), &session.AbortError{Reason: session.ReasonRefused})
}

// TestCoordinatorLost restarts the coordinator under a session: a member that
// reconnects to a session recreated with another epoch, or to none, reports
// ErrCoordinatorLost.
func TestCoordinatorLost(t *testing.T) {
	t.Run("the session was recreated with another epoch", func(t *testing.T) {
		h := newHarness(t)
		ctx := within(t)
		ses := h.session(t, 2)
		sessions := ses.connectAll(t)
		got := make(chan error, 1)
		go func() {
			_, err := sessions[0].Snapshot().Get(ctx, "k", time.Minute)
			got <- err
		}()
		ses.awaitWait(t, session.NamespaceSnapshot)
		h.restart(ses.spec)

		require.ErrorIs(t, <-got, session.ErrCoordinatorLost)
		for _, s := range sessions {
			awaitDone(t, s)
			require.ErrorIs(t, s.Err(), session.ErrCoordinatorLost)
		}
		assert.Equal(t, "failed "+session.ReasonCoordinatorLost, ses.awaitOutcome(t),
			"the recreated session must be failed")
	})

	t.Run("the session is gone", func(t *testing.T) {
		h := newHarness(t)
		s := h.session(t, 1).connect(t, 0)
		// The coordinator admits a member of an attempt it holds no session
		// for only if the member presents an epoch, so this also shows the
		// client presents the epoch it read when it reconnects.
		h.restart()
		awaitDone(t, s)
		require.ErrorIs(t, s.Err(), session.ErrCoordinatorLost)
		var abort *session.AbortError
		require.ErrorAs(t, s.Err(), &abort)
		assert.Equal(t, session.ReasonCoordinatorLost, abort.Reason)
	})

	t.Run("a member that reconnects before its session is recreated never writes to it", func(t *testing.T) {
		for _, tt := range []struct {
			name  string
			write func(context.Context, coordinator.Session) error
			// bucket and key are where the write would land.
			bucket func(attempt string) string
			key    string
		}{
			{"Barrier", func(ctx context.Context, s coordinator.Session) error { return s.Barrier(ctx, "admitted") },
				session.ControlBucket, session.BarrierKey("admitted", "member-0")},
			{"Leave", func(ctx context.Context, s coordinator.Session) error { return s.Leave(ctx) },
				session.ControlBucket, session.LeftKey("member-0")},
			{"Fail", func(ctx context.Context, s coordinator.Session) error { return s.Fail(ctx, session.ReasonRefused) },
				session.ControlBucket, session.KeyEnded},
			{"Insert", func(ctx context.Context, s coordinator.Session) error {
				return s.Snapshot().Insert(ctx, "ip.0", []byte("10.0.0.1"))
			}, session.SnapshotBucket, string(session.NamespaceSnapshot) + ".ip.0"},
		} {
			t.Run(tt.name, func(t *testing.T) {
				h, ses, err := writeBeforeRecreated(t, tt.write)
				_, got := ses.rawBucket(t, 1, tt.bucket(string(ses.spec.UID))).Get(within(t), tt.key)
				require.ErrorIs(t, got, jetstream.ErrKeyNotFound, "the write reached the recreated session")
				h.clock.Step(server.DefaultGrace)
				assert.Equal(t, []string{"opened"}, h.events(ses.spec),
					"the recreated session must stay open: the member reconnected before it existed")
				require.ErrorIs(t, err, session.ErrCoordinatorLost)
			})
		}
	})

	t.Run("a member cannot report an absent key from a recreated session", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			run  func(context.Context, coordinator.Session) error
		}{
			{"get", func(ctx context.Context, s coordinator.Session) error {
				_, err := s.Snapshot().Get(ctx, "missing", 0)
				return err
			}},
			{"delete", func(ctx context.Context, s coordinator.Session) error {
				return s.Snapshot().Delete(ctx, "missing")
			}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				_, _, err := writeBeforeRecreated(t, tc.run)
				require.ErrorIs(t, err, session.ErrCoordinatorLost)
			})
		}
	})

	t.Run("a session that ended stays ended", func(t *testing.T) {
		h := newHarness(t)
		ctx := within(t)
		s := h.session(t, 1).connect(t, 0)
		require.NoError(t, s.Fail(ctx, session.ReasonRefused))
		h.restart()
		require.ErrorIs(t, s.Err(), &session.AbortError{Reason: session.ReasonRefused})
	})
}

// writeBeforeRecreated has member-0 of a session of two write, with write,
// while the coordinator restarts and admits members before the host has
// recreated the session. The member is admitted to no session, the host then
// recreates it, and only then does the member's reconnect end. It returns the
// harness, the session, and what write returned.
func writeBeforeRecreated(t *testing.T,
	write func(context.Context, coordinator.Session) error) (*harness, *testSession, error) {
	t.Helper()
	// The member's reconnect stays held for hold once the session has been
	// recreated. It outlasts the longest wait between two tries, so the
	// member's next try is pending when the reconnect ends. It stays well
	// under ClientConnectTimeout, which nats.go applies to the whole
	// handshake. Past it, the member would reconnect to the recreated
	// session, and admit would fail that session.
	waits := backoff.New()
	longest := time.Duration(float64(waits.Cap) * (1 + waits.Jitter))
	hold := longest * 3 / 2
	require.Less(t, 2*hold, coordinator.ClientConnectTimeout,
		"a reconnect held for %s must end well within the client's %s handshake", hold,
		coordinator.ClientConnectTimeout)

	// Once stall holds a proxy, the next member authorized for an attempt
	// the coordinator holds no session for stops receiving what the
	// coordinator sends through that proxy. stalled then receives how many
	// bytes the coordinator had sent through it until then.
	var stall atomic.Pointer[proxy]
	stalled := make(chan int64, 1)
	h := newHarness(t, func(cfg *server.Config) {
		next := cfg.Authorizer
		cfg.Authorizer = authorizerFunc(func(ctx context.Context, uid types.UID, member, token string,
			held bool) error {
			if !held {
				if p := stall.Swap(nil); p != nil {
					p.hold()
					stalled <- p.sent.Load()
				}
			}
			return next.Authorize(ctx, uid, member, token, held)
		})
	})
	ctx := within(t)
	ses := h.session(t, 2)
	s := ses.connect(t, 0)
	// The member writes while it reconnects, so the session tries to send
	// the write again until the member has reconnected.
	h.replace()
	written := make(chan error, 1)
	go func() { written <- write(ctx, s) }()
	requireWaiting(t, written)
	stall.Store(ses.proxies[0])
	h.srv.MarkReady()
	var sent int64
	select {
	case sent = <-stalled:
	case <-ctx.Done():
		t.Fatal("the member did not reconnect")
	}
	// The coordinator answers the connection once it has admitted it, to no
	// session. The member's reconnect ends with that answer.
	require.Eventually(t, func() bool { return ses.proxies[0].sent.Load() > sent }, 10*time.Second,
		5*time.Millisecond, "the coordinator did not answer the member's connection")
	require.NoError(t, h.srv.Ensure(ctx, ses.spec))
	// A try that does not wait for the verification of the reconnect blocks
	// on nats.go's lock of the connection through the handshake. It sends
	// the write the moment the handshake ends, while the verification starts
	// only once nats.go has reported the reconnect, and takes two round
	// trips.
	requireWaitingFor(t, written, hold)
	ses.proxies[0].release()
	select {
	case err := <-written:
		return h, ses, err
	case <-ctx.Done():
		t.Fatal("the write did not return")
		return nil, nil, nil
	}
}

// TestRemoved removes a session under its connected members. Each member learns
// that its session is gone, from the ended key the coordinator records, or,
// when it has not received the key by the time the buckets go, from finding its
// session gone: every wait returns, and the session ends, with Cancelled or
// CoordinatorLost, never hanging and never reporting a closed connection.
func TestRemoved(t *testing.T) {
	t.Run("while members wait", func(t *testing.T) {
		h := newHarness(t)
		ctx := within(t)
		ses := h.session(t, 3)
		sessions := ses.connectAll(t)
		arrived := barrier(ctx, sessions[0], "admitted")
		awaitKey(t, ses.raw(t, 2), session.BarrierKey("admitted", ses.spec.Members[0].ID))
		got := make(chan error, 1)
		go func() {
			_, err := sessions[1].Library().Get(ctx, "comm", time.Minute)
			got <- err
		}()
		ses.awaitWait(t, session.NamespaceLibrary)
		require.NoError(t, h.srv.Remove(ctx, ses.spec.UID))

		for _, wait := range []<-chan error{arrived, got} {
			select {
			case err := <-wait:
				requireRemoved(t, err)
			case <-ctx.Done():
				t.Fatal("a wait did not return")
			}
		}
		for _, s := range sessions {
			awaitDone(t, s)
			requireRemoved(t, s.Err())
		}
	})

	t.Run("a session that ended keeps its outcome", func(t *testing.T) {
		h := newHarness(t)
		ses := h.session(t, 1)
		member := ses.connect(t, 0)
		refused := &session.AbortError{Reason: session.ReasonRefused}
		require.NoError(t, member.Fail(within(t), session.ReasonRefused))
		awaitDone(t, member)
		require.ErrorIs(t, member.Err(), refused)
		require.NoError(t, h.srv.Remove(within(t), ses.spec.UID))
		require.ErrorIs(t, member.Err(), refused)
		assert.Equal(t, []string{"opened", "failed Refused"}, h.events(ses.spec))
	})

	t.Run("with no room left in its control bucket to record its end", func(t *testing.T) {
		h := newHarness(t)
		ctx := within(t)
		ses := h.session(t, 2)
		sessions := ses.connectAll(t)
		arrived := barrier(ctx, sessions[0], "admitted")
		awaitKey(t, ses.raw(t, 1), session.BarrierKey("admitted", ses.spec.Members[0].ID))
		waiting := make(chan error, 1)
		go func() {
			_, err := sessions[1].Library().Get(ctx, "pending", time.Minute)
			waiting <- err
		}()
		ses.awaitWait(t, session.NamespaceLibrary)
		// Arrivals, which only a member writes, until the bucket refuses one:
		// the ended key is no smaller.
		control := ses.raw(t, 0)
		for i := 0; ; i++ {
			_, err := control.Put(ctx, session.BarrierKey(fmt.Sprintf("fill-%d", i), ses.spec.Members[0].ID), nil)
			if err == nil {
				continue
			}
			apiErr, ok := errors.AsType[*jetstream.APIError](err)
			require.True(t, ok, "the bucket must refuse with an API error: %v", err)
			require.EqualValues(t, 10077, apiErr.ErrorCode, "the bucket must refuse because it is full")
			break
		}
		// The members of the full session get an answer, not a hang.
		require.ErrorIs(t, sessions[1].Fail(ctx, session.ReasonRefused), session.ErrTooMany)

		start := time.Now()
		require.NoError(t, h.srv.Remove(ctx, ses.spec.UID))
		assert.Equal(t, []string{"opened"}, h.events(ses.spec), "the end must not have been recorded")
		for _, wait := range []<-chan error{arrived, waiting} {
			select {
			case err := <-wait:
				require.ErrorIs(t, err, session.ErrCoordinatorLost)
			case <-ctx.Done():
				t.Fatal("the operation still waits after the coordinator removed its session")
			}
		}
		for _, s := range sessions {
			select {
			case <-s.Done():
				require.ErrorIs(t, s.Err(), session.ErrCoordinatorLost)
			case <-ctx.Done():
				t.Fatal("the member still waits after the coordinator removed its session")
			}
		}
		t.Logf("every member found its session gone %s after Remove", time.Since(start).Round(time.Millisecond))
	})
}

// requireRemoved checks that err says a removed session ended: Cancelled, if
// the member received the end, or CoordinatorLost, if it found the session gone.
func requireRemoved(t *testing.T, err error) {
	t.Helper()
	var abort *session.AbortError
	require.ErrorAs(t, err, &abort)
	assert.Contains(t, []string{session.ReasonCancelled, session.ReasonCoordinatorLost}, abort.Reason)
}
