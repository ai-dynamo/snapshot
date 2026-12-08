// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package sessiontest

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ai-dynamo/snapshot/coordinator"
	"github.com/ai-dynamo/snapshot/coordinator/internal/testcert"
	"github.com/ai-dynamo/snapshot/coordinator/internal/testclock"
	"github.com/ai-dynamo/snapshot/coordinator/server"
	"github.com/ai-dynamo/snapshot/coordinator/session"
	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests of what the coordinator does to a session, as its members see it:
// the deadline, the grace period, the host failing, removing, and shutting
// down, and TLS rotation. Each test that steps the clock has a coordinator of
// its own, because the members a test leaves connected start grace periods on
// its clock when they close.

// TestDeadline covers the deadline: the coordinator fails the session at it,
// and a member that cannot learn how its session ended ends the session itself
// DeadlineSlack past it, unless the session ended first.
func TestDeadline(t *testing.T) {
	t.Run("the coordinator fails the session at its deadline", func(t *testing.T) {
		h := newHarness(t)
		ses := h.session(t, 2)
		sessions := ses.connectAll(t)
		h.clock.Step(time.Hour)
		for _, s := range sessions {
			awaitDone(t, s)
			require.ErrorIs(t, s.Err(), &session.AbortError{Reason: session.ReasonDeadlineExceeded})
		}
		assert.Equal(t, "failed "+session.ReasonDeadlineExceeded, ses.awaitOutcome(t))
	})

	t.Run("a session past its deadline starts failed", func(t *testing.T) {
		h := newHarness(t)
		ses := h.sessionUntil(t, 1, h.clock.Now().Add(-time.Second))
		s := ses.connect(t, 0)
		awaitDone(t, s)
		require.ErrorIs(t, s.Err(), &session.AbortError{Reason: session.ReasonDeadlineExceeded})
		assert.Equal(t, []string{"opened", "failed " + session.ReasonDeadlineExceeded}, h.events(ses.spec))
	})

	t.Run("a member the coordinator refuses ends its session itself", func(t *testing.T) {
		h := newHarness(t)
		ses := h.session(t, 1)
		s := ses.connect(t, 0)
		h.auth.Unavailable.Store(true)
		ses.cut(0)
		// Nothing bounds the Barrier but the session.
		wait := barrier(context.Background(), s, "admitted")
		h.clock.Step(time.Hour)
		requireWaiting(t, wait)
		h.clock.Step(coordinator.DeadlineSlack)
		select {
		case err := <-wait:
			require.ErrorIs(t, err, &session.AbortError{Reason: session.ReasonDeadlineExceeded})
		case <-testclock.Within(t).Done():
			t.Fatal("the Barrier did not return")
		}
		awaitDone(t, s)
		require.ErrorIs(t, s.Err(), &session.AbortError{Reason: session.ReasonDeadlineExceeded})
	})

	t.Run("a member that joins past the deadline and its slack ends its session at once", func(t *testing.T) {
		h := newHarness(t)
		ses := h.sessionUntil(t, 1, h.clock.Now().Add(-2*coordinator.DeadlineSlack))
		// No logger: the harness's, which every client shares, has a lock,
		// which would order the deadline's goroutine after join.
		cfg := ses.config(0)
		cfg.Log = logr.Logger{}
		s, err := coordinator.Connect(testclock.Within(t), cfg)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, s.Close()) })
		awaitDone(t, s)
		require.ErrorIs(t, s.Err(), &session.AbortError{Reason: session.ReasonDeadlineExceeded})
	})

	t.Run("a session that ended first keeps its end", func(t *testing.T) {
		h := newHarness(t)
		s := h.session(t, 1).connect(t, 0)
		require.NoError(t, s.Fail(testclock.Within(t), session.ReasonRefused))
		h.clock.Step(time.Hour + coordinator.DeadlineSlack)
		require.ErrorIs(t, s.Err(), &session.AbortError{Reason: session.ReasonRefused})
	})
}

// TestConnectToARefusedSession checks that a control-only session still
// returns usable handles that report its outcome.
func TestConnectToARefusedSession(t *testing.T) {
	h := newHarness(t, func(cfg *server.Config) {
		cfg.MaxBytes, cfg.MaxValue, cfg.MaxLibraryKeys = 9<<20, 64<<10, 8
		cfg.MemberBytes = 2 << 20
	})
	s := h.session(t, 5).connect(t, 0)
	select {
	case <-s.Done():
	default:
		t.Fatal("the session must be ended when Connect returns")
	}
	refused := &session.AbortError{Reason: session.ReasonRefused}
	require.ErrorIs(t, s.Err(), refused)
	for _, store := range []coordinator.Store{s.Snapshot(), s.CuInterpose(), s.Library()} {
		require.ErrorIs(t, store.Insert(testclock.Within(t), "key", nil), refused)
		_, err := store.Get(testclock.Within(t), "key", 0)
		require.ErrorIs(t, err, refused)
		require.ErrorIs(t, store.Delete(testclock.Within(t), "key"), refused)
	}
	require.NoError(t, s.Close())
}

// TestGrace covers the grace period: a member that reconnects within it keeps
// the session, one that does not fails it, even after Leave, and a session
// that ended, or a member with another connection open, starts none.
func TestGrace(t *testing.T) {
	t.Run("a member that reconnects within its grace period keeps the session", func(t *testing.T) {
		h := newHarness(t)
		ses := h.session(t, 2)
		sessions := ses.connectAll(t)
		ses.cut(0)
		h.clock.Await(t, server.DefaultGrace)
		h.clock.AwaitStop(t, server.DefaultGrace)
		h.clock.Step(server.DefaultGrace)
		require.NoError(t, sessions[0].Snapshot().Insert(testclock.Within(t), "k", nil))
		for _, s := range sessions {
			require.NoError(t, s.Err())
		}
		assert.Equal(t, []string{"opened"}, h.events(ses.spec))
	})

	t.Run("a member that does not reconnect fails the session when its grace period runs out", func(t *testing.T) {
		h := newHarness(t)
		ses := h.session(t, 2)
		sessions := ses.connectAll(t)
		h.auth.Unavailable.Store(true)
		ses.cut(0)
		h.clock.Await(t, server.DefaultGrace)
		h.clock.Step(server.DefaultGrace - time.Millisecond)
		requireOpen(t, sessions[1], "the grace period has not run out yet")
		h.clock.Step(time.Millisecond)
		awaitDone(t, sessions[1])
		require.ErrorIs(t, sessions[1].Err(), &session.AbortError{Reason: session.ReasonMemberFailed})
		assert.Equal(t, "failed "+session.ReasonMemberFailed, ses.awaitOutcome(t))
	})

	t.Run("a member that left still gets a grace period", func(t *testing.T) {
		h := newHarness(t)
		ses := h.session(t, 2)
		sessions := ses.connectAll(t)
		require.NoError(t, sessions[0].Leave(testclock.Within(t)))
		require.NoError(t, sessions[0].Close())
		h.clock.Await(t, server.DefaultGrace)
		h.clock.Step(server.DefaultGrace)
		awaitDone(t, sessions[1])
		require.ErrorIs(t, sessions[1].Err(), &session.AbortError{Reason: session.ReasonMemberFailed})
	})

	t.Run("a session that ended starts none", func(t *testing.T) {
		h := newHarness(t)
		sessions := h.session(t, 2).connectAll(t)
		require.NoError(t, sessions[0].Fail(testclock.Within(t), session.ReasonRefused))
		for _, s := range sessions {
			awaitDone(t, s)
		}
		requireNoGrace(t, h)
	})

	t.Run("a member keeps its session while one of its connections is open", func(t *testing.T) {
		h := newHarness(t)
		ses := h.session(t, 1)
		s := ses.connect(t, 0)
		extra := ses.connect(t, 0)
		require.NoError(t, extra.Close())
		requireNoGrace(t, h)
		require.NoError(t, s.Err())
	})
}

// requireOpen fails the test if the session ends within pending.
func requireOpen(t *testing.T, s coordinator.Session, msg string) {
	t.Helper()
	select {
	case <-s.Done():
		t.Fatalf("%s, but the session ended: %v", msg, s.Err())
	case <-time.After(pending):
	}
}

// requireNoGrace fails the test if the coordinator starts a grace period
// within pending.
func requireNoGrace(t *testing.T, h *harness) {
	t.Helper()
	require.Never(t, func() bool { return h.clock.Armed(server.DefaultGrace) > 0 }, pending, 5*time.Millisecond,
		"no grace period may start")
}

// TestCoordinatorFailUncommitted covers the host failing a session before the
// commit, once its group resource's deletion starts or a member fails:
// members that have not all passed the admitted barrier learn the reason, and
// members past it carry on.
func TestCoordinatorFailUncommitted(t *testing.T) {
	h := newHarness(t)
	ctx := testclock.Within(t)

	t.Run("before the admitted barrier completes, every member learns the reason", func(t *testing.T) {
		ses := h.session(t, 2)
		sessions := ses.connectAll(t)
		wait := barrier(ctx, sessions[0], session.BarrierAdmitted)
		awaitKey(t, ses.raw(t, 1), session.BarrierKey(session.BarrierAdmitted, ses.spec.Members[0].ID))
		require.NoError(t, h.srv.FailUncommitted(ctx, ses.spec.UID, session.ReasonCancelled))
		require.ErrorIs(t, <-wait, &session.AbortError{Reason: session.ReasonCancelled})
		for _, s := range sessions {
			awaitDone(t, s)
			require.ErrorIs(t, s.Err(), &session.AbortError{Reason: session.ReasonCancelled})
		}
		assert.Equal(t, "failed "+session.ReasonCancelled, ses.awaitOutcome(t))
	})

	t.Run("once it has completed, the session stays open", func(t *testing.T) {
		ses := h.session(t, 2)
		sessions := ses.connectAll(t)
		waits := []<-chan error{
			barrier(ctx, sessions[0], session.BarrierAdmitted), barrier(ctx, sessions[1], session.BarrierAdmitted),
		}
		for _, wait := range waits {
			require.NoError(t, <-wait)
		}
		require.NoError(t, h.srv.FailUncommitted(ctx, ses.spec.UID, "PodIPChanged"))
		requireOpen(t, sessions[0], "a committed session must stay open")
		for _, s := range sessions {
			require.NoError(t, s.Leave(ctx))
		}
		assert.Equal(t, "closed", ses.awaitOutcome(t))
	})
}

func TestFailUncommittedRacesTheCommit(t *testing.T) {
	for round := range 300 {
		if !t.Run(fmt.Sprint(round), func(t *testing.T) {
			// Each trial owns its coordinator, so file-store teardown cannot
			// overlap a later trial's creation.
			h := newHarness(t)
			ctx := testclock.Within(t)
			ses := h.session(t, 2)
			t.Cleanup(func() { require.NoError(t, h.srv.Remove(ctx, ses.spec.UID)) })
			members := ses.connectAll(t)
			first := barrier(ctx, members[0], session.BarrierAdmitted)
			awaitKey(t, ses.raw(t, 1), session.BarrierKey(session.BarrierAdmitted, ses.spec.Members[0].ID))
			start := make(chan struct{})
			failed, last := make(chan error, 1), make(chan error, 1)
			go func() {
				<-start
				failed <- h.srv.FailUncommitted(ctx, ses.spec.UID, session.ReasonRefused)
			}()
			go func() {
				<-start
				last <- members[1].Barrier(ctx, session.BarrierAdmitted)
			}()
			close(start)
			require.NoError(t, <-failed)
			outcomes := []error{<-first, <-last}
			ended := h.srv.State(ses.spec.UID) == server.SessionEnded
			for _, err := range outcomes {
				if ended {
					require.ErrorIs(t, err, &session.AbortError{Reason: session.ReasonRefused},
						"a member must not pass the barrier of a session that ended Refused")
				} else {
					require.NoError(t, err, "the commit keeps the session open")
				}
			}
		}) {
			return
		}
	}
}

// TestShutdown covers shutting down: every open session fails with
// CoordinatorLost, one that ended keeps its end, and the coordinator refuses
// everything afterwards.
func TestShutdown(t *testing.T) {
	h := newHarness(t)
	ctx := testclock.Within(t)
	open, finished := h.session(t, 2), h.session(t, 1)
	sessions := open.connectAll(t)
	require.NoError(t, finished.connect(t, 0).Fail(ctx, session.ReasonRefused))
	assert.Equal(t, "failed Refused", finished.awaitOutcome(t))

	addr := h.srv.Addr().String()
	require.NoError(t, h.srv.Shutdown(ctx))
	for _, s := range sessions {
		awaitDone(t, s)
		require.ErrorIs(t, s.Err(), session.ErrCoordinatorLost)
	}
	assert.Equal(t, "failed "+session.ReasonCoordinatorLost, open.awaitOutcome(t))
	assert.Len(t, h.events(finished.spec), 2, "a session that ended is not failed again")
	require.Error(t, h.srv.Ensure(ctx, server.Spec{UID: "after", Members: open.spec.Members,
		Deadline: open.spec.Deadline}))
	require.Error(t, h.srv.Remove(ctx, open.spec.UID))
	require.NoError(t, h.srv.Shutdown(ctx), "shutting down twice")
	_, err := net.DialTimeout("tcp", addr, time.Second)
	require.Error(t, err, "the listener must be closed")
}

// TestTLSRotation replaces the coordinator's CA without restarting anything:
// the coordinator serves the certificate the new CA signed to new connections,
// and a member, which reads its CAs on every handshake, connects again once it
// trusts the new CA, and keeps its session.
func TestTLSRotation(t *testing.T) {
	oldCA, oldCert := testcert.New(t)
	newCA, newCert := testcert.New(t)
	var current atomic.Pointer[tls.Certificate]
	current.Store(&oldCert)
	h := newHarness(t, func(cfg *server.Config) {
		cfg.TLS = &tls.Config{
			MinVersion: tls.VersionTLS12,
			GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
				return current.Load(), nil
			},
		}
	})
	ses := h.session(t, 2)
	rotated := newTrust(oldCA)
	before := ses.connectTrusting(t, 0, rotated)
	current.Store(&newCert)
	after := ses.connectTrusting(t, 1, newTrust(newCA))
	require.NoError(t, before.Snapshot().Insert(testclock.Within(t), "k", []byte("v")))
	got, err := after.Snapshot().Get(testclock.Within(t), "k", 0)
	require.NoError(t, err)
	assert.Equal(t, "v", string(got))

	// The member that trusts only the old CA is refused once its connection
	// breaks, until it reads the new CA.
	ses.cutUntilRefused(t, 0, rotated)
	rotated.pool.Store(newCA)
	require.NoError(t, before.Snapshot().Insert(testclock.Within(t), "k2", []byte("v2")))
	got, err = after.Snapshot().Get(testclock.Within(t), "k2", 0)
	require.NoError(t, err)
	assert.Equal(t, "v2", string(got))
	require.NoError(t, before.Err())
}
