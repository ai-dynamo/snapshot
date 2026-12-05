// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package coordinator

import (
	"context"
	"errors"
	"net"
	"time"

	"github.com/ai-dynamo/snapshot/coordinator/internal/backoff"
	"github.com/ai-dynamo/snapshot/coordinator/session"
	"github.com/nats-io/nats.go/jetstream"
)

// target returns how many verifications the session must have passed: one
// for each request, and one for each reconnect, which nats.go counts before
// the new connection delivers anything. The caller holds s.mu.
func (s *client) target() uint64 { return s.requested + s.nc.Stats().Reconnects }

// request asks for the session to be verified, as whatever may have found the
// session gone does: a watch that stopped on its own, or an operation that
// found its bucket missing. It returns the target a verification answers it
// by reaching.
func (s *client) request() uint64 {
	s.mu.Lock()
	s.requested++
	target := s.target()
	s.mu.Unlock()
	s.wakeVerifier()
	return target
}

// wakeVerifier has the verifier run, unless it is already due to.
func (s *client) wakeVerifier() {
	select {
	case s.verify <- struct{}{}:
	default:
	}
}

// verifier checks the control bucket on request and reconnect.
func (s *client) verifier() {
	defer s.wg.Done()
	for {
		select {
		case <-s.verify:
			s.check()
		case <-s.closing:
			return
		case <-s.done:
			return
		}
	}
}

// controlBucketStatus reads the control stream once, bounded by attemptTimeout
// and by the life of the connection. The caller, check, retries transient errors.
func (s *client) controlBucketStatus() error {
	return s.try(s.life, func(ctx context.Context) error {
		_, err := s.control.kv.Status(ctx)
		return err
	})
}

// bucketGone reports that the server no longer has the bucket's stream.
func bucketGone(err error) bool {
	return errors.Is(err, jetstream.ErrStreamNotFound) || errors.Is(err, jetstream.ErrBucketNotFound)
}

// check verifies that the coordinator still holds the control bucket and its
// metadata. The control watch reports its outcome if the session has ended.
func (s *client) check() {
	waits := backoff.New()
	for {
		s.mu.Lock()
		target := s.target()
		s.mu.Unlock()
		err := s.controlBucketStatus()
		var meta session.Meta
		if err == nil {
			// Once, as any read, and outside retry, which would wait for
			// this very verification when it finds the bucket missing.
			err = s.readOnce(context.Background(), controlRead(len(s.meta.Members)), s.readMeta(&meta))
		}
		switch {
		case err == nil:
			s.settled(target)
			return
		case errors.Is(err, session.ErrNotFound), bucketGone(err):
			s.lose()
			return
		}
		select {
		case <-time.After(waits.Step()):
		case <-s.closing:
			return
		case <-s.done:
			return
		}
	}
}

// lose ends a session the coordinator lost.
func (s *client) lose() {
	s.log.Info("The coordinator lost the session")
	s.finish(session.ErrCoordinatorLost)
}

// settled records that a verification that reached target found the session
// still there, and wakes every caller waiting for it.
func (s *client) settled(target uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if target > s.verified {
		s.verified = target
		close(s.wake)
		s.wake = make(chan struct{})
	}
}

// confirm has the session verified, and returns nil once a verification
// answering its request has found it still there, or how it ended.
func (s *client) confirm(ctx context.Context) error { return s.verifiedTo(ctx, s.request()) }

// settle waits for verification of the reconnects and requests due when the
// call began, or returns the session's outcome.
func (s *client) settle(ctx context.Context) error {
	s.mu.Lock()
	target := s.target()
	s.mu.Unlock()
	return s.verifiedTo(ctx, target)
}

// settleToWrite returns once a write may be sent: the client is not
// reconnecting, and the session has been verified up to its latest reconnect
// and request. A write sent while the client reconnects fails at once, unless
// the next attempt to reconnect begins first. That send then waits on the
// connection through the handshake, and goes out over the new connection
// before its verification. Waiting for the reconnect, and for its
// verification, closes that gap.
func (s *client) settleToWrite(ctx context.Context) error {
	return s.waitFor(ctx, func() bool { return s.verified >= s.target() && !s.nc.IsReconnecting() })
}

// verifiedTo returns nil once a verification that reached target has found
// the session still there, and how the session ended if it ends first.
func (s *client) verifiedTo(ctx context.Context, target uint64) error {
	return s.waitFor(ctx, func() bool { return s.verified >= target })
}

// waitFor returns nil once ready, which it calls holding s.mu, reports true,
// and how the session ended if it ends first. It asks ready again each time a
// verification finds the session still there.
func (s *client) waitFor(ctx context.Context, ready func() bool) error {
	for {
		s.mu.Lock()
		ok, wake := ready(), s.wake
		s.mu.Unlock()
		if ok {
			return nil
		}
		select {
		case <-wake:
		case <-s.done:
			return s.Err()
		case <-s.closing:
			return net.ErrClosed
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}
