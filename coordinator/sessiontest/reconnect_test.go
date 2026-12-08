// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package sessiontest

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/ai-dynamo/snapshot/coordinator"
	"github.com/ai-dynamo/snapshot/coordinator/internal/testclock"
	"github.com/ai-dynamo/snapshot/coordinator/session"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestReconnect breaks a member's connection while it waits: the client
// reconnects on its own, and the wait completes.
func TestReconnect(t *testing.T) {
	h := newHarness(t, withTestMaxValue)

	t.Run("a waiting Get completes after reconnecting", func(t *testing.T) {
		ctx := testclock.Within(t)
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
		ctx := testclock.Within(t)
		ses := h.session(t, 2)
		sessions := ses.connectAll(t)
		wait := barrier(ctx, sessions[0], "admitted")
		requireWaiting(t, wait)
		ses.cut(0)
		require.NoError(t, sessions[1].Barrier(ctx, "admitted"))
		require.NoError(t, <-wait)
	})

	t.Run("a write sent while reconnecting is delivered", func(t *testing.T) {
		ctx := testclock.Within(t)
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
			ctx := testclock.Within(t)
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
		ctx := testclock.Within(t)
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
			ctx := testclock.Within(t)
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

// TestInsertAfterLostAcknowledgement reconnects a writer whose reply was lost.
// The original record can confirm its write until the reader consumes it.
func TestInsertAfterLostAcknowledgement(t *testing.T) {
	for _, tt := range []struct {
		name    string
		consume bool
		want    error
	}{
		{name: "the original record confirms the write"},
		{name: "a consumed reply stays deleted", consume: true, want: session.ErrInsertOutcomeUnknown},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t)
			ctx := testclock.Within(t)
			ses := h.session(t, 2)
			follower := ses.connect(t, 0).CuInterpose()
			leader := ses.connect(t, 1).CuInterpose()
			const key = "reply"
			value := []byte("round complete")

			// Wait for the writer's first control replay before holding replies.
			_, err := follower.Get(ctx, key, 0)
			require.ErrorIs(t, err, session.ErrNotFound)
			proxy := ses.proxies[0]
			proxy.hold()
			defer proxy.release()
			result := make(chan error, 1)
			go func() { result <- follower.Insert(ctx, key, value) }()

			got, err := leader.Get(ctx, key, time.Minute)
			require.NoError(t, err)
			require.Equal(t, value, got, "the write landed while its reply was held")
			if tt.consume {
				require.NoError(t, leader.Delete(ctx, key))
				_, err = leader.Get(ctx, key, 0)
				require.ErrorIs(t, err, session.ErrNotFound)
			}
			select {
			case err := <-result:
				t.Fatalf("Insert returned before reconnecting: %v", err)
			default:
			}

			proxy.cut()
			proxy.release()
			select {
			case err := <-result:
				require.ErrorIs(t, err, tt.want)
			case <-ctx.Done():
				t.Fatal("Insert did not complete after reconnecting")
			}
			if tt.consume {
				_, err = leader.Get(ctx, key, 0)
				require.ErrorIs(t, err, session.ErrNotFound, "replay must not resurrect the consumed reply")
				require.NoError(t, follower.Insert(ctx, key, value), "a fresh Insert can reuse the key and value")
			}
			got, err = leader.Get(ctx, key, 0)
			require.NoError(t, err)
			assert.Equal(t, value, got)
		})
	}
}

// TestBarrierReleasedBeforeSessionEnd checks that a barrier release wins over
// a later end, including when the waiter has to replay both across reconnect.
func TestBarrierReleasedBeforeSessionEnd(t *testing.T) {
	for _, tt := range []struct {
		name         string
		disconnected bool
	}{
		{name: "connected member"},
		{name: "disconnected member", disconnected: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t)
			ctx := testclock.Within(t)
			ses := h.session(t, 2)
			members := ses.connectAll(t)
			wait := barrier(ctx, members[0], "admitted")
			awaitKey(t, ses.raw(t, 1), session.BarrierKey("admitted", ses.spec.Members[0].ID))
			proxy := ses.proxies[0]
			if tt.disconnected {
				proxy.retarget("127.0.0.1:0")
				proxy.cut()
			}
			require.NoError(t, members[1].Barrier(ctx, "admitted"))
			require.NoError(t, members[1].Fail(ctx, session.ReasonRefused))
			if tt.disconnected {
				proxy.retarget(h.srv.Addr().String())
			}
			select {
			case err := <-wait:
				require.NoError(t, err, "the barrier released before the session ended")
			case <-ctx.Done():
				t.Fatal("the barrier did not return")
			}
			awaitDone(t, members[0])
			require.ErrorIs(t, members[0].Err(), &session.AbortError{Reason: session.ReasonRefused})
		})
	}
}

// TestCoordinatorLost restarts the coordinator under a session: a member that
// reconnects to an ended session, or to none, reports
// ErrCoordinatorLost.
func TestCoordinatorLost(t *testing.T) {
	t.Run("a restarted coordinator gives every member the terminal outcome", func(t *testing.T) {
		h := newHarness(t)
		ctx := testclock.Within(t)
		ses := h.session(t, 3)
		sessions := []coordinator.Session{ses.connect(t, 0), ses.connect(t, 1)}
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
		late := ses.connect(t, 2)
		awaitDone(t, late)
		require.ErrorIs(t, late.Err(), session.ErrCoordinatorLost)
	})

	t.Run("the session is gone", func(t *testing.T) {
		h := newHarness(t)
		s := h.session(t, 1).connect(t, 0)
		h.restart()
		awaitDone(t, s)
		require.ErrorIs(t, s.Err(), session.ErrCoordinatorLost)
		var abort *session.AbortError
		require.ErrorAs(t, s.Err(), &abort)
		assert.Equal(t, session.ReasonCoordinatorLost, abort.Reason)
	})

	t.Run("a session that ended stays ended", func(t *testing.T) {
		h := newHarness(t)
		ctx := testclock.Within(t)
		s := h.session(t, 1).connect(t, 0)
		require.NoError(t, s.Fail(ctx, session.ReasonRefused))
		h.restart()
		require.ErrorIs(t, s.Err(), &session.AbortError{Reason: session.ReasonRefused})
	})
}

// TestRemoved removes a session under its connected members. Each member learns
// that its session is gone, from the ended key the coordinator records, or,
// when it has not received the key by the time the buckets go, from finding its
// session gone: every wait returns, and the session ends, with Cancelled or
// CoordinatorLost, never hanging and never reporting a closed connection.
func TestRemoved(t *testing.T) {
	t.Run("while members wait", func(t *testing.T) {
		h := newHarness(t)
		ctx := testclock.Within(t)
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
		require.NoError(t, member.Fail(testclock.Within(t), session.ReasonRefused))
		awaitDone(t, member)
		require.ErrorIs(t, member.Err(), refused)
		require.NoError(t, h.srv.Remove(testclock.Within(t), ses.spec.UID))
		require.ErrorIs(t, member.Err(), refused)
		assert.Equal(t, []string{"opened", "failed Refused"}, h.events(ses.spec))
	})

	t.Run("with no room left in its control bucket to record its end", func(t *testing.T) {
		h := newHarness(t)
		ctx := testclock.Within(t)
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
