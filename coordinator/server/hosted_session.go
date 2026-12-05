// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package server

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/ai-dynamo/snapshot/coordinator/internal/backoff"
	"github.com/ai-dynamo/snapshot/coordinator/internal/natswatch"
	"github.com/ai-dynamo/snapshot/coordinator/session"
	"github.com/nats-io/nats.go/jetstream"
	"k8s.io/utils/clock"
)

// hostedSession owns the life of a single attempt. The host's mu protects
// its mutable state and the registry that publishes it to members.
type hostedSession struct {
	host    *Server
	spec    Spec
	members []session.Member
	epoch   uint64
	control jetstream.KeyValue
	buckets []string
	life    context.Context
	cancel  context.CancelFunc

	deadline clock.Timer
	conns    map[string]map[uint64]struct{}
	// admitted holds member connections until their CONNECT event arrives.
	admitted map[uint64]struct{}
	grace    map[string]clock.Timer
	// outcome is nil until the ended record has been written or observed.
	outcome error
	// ending starts at most one background retry of the ended record.
	ending bool
}

func newHostedSession(host *Server, spec Spec, epoch uint64) *hostedSession {
	life, cancel := context.WithCancel(context.Background())
	return &hostedSession{
		host: host, spec: spec, members: spec.byRank(), epoch: epoch, life: life, cancel: cancel,
		conns: make(map[string]map[uint64]struct{}), grace: make(map[string]clock.Timer),
		admitted: make(map[uint64]struct{}),
	}
}

// has reports whether member is a member of the session.
func (a *hostedSession) has(member string) bool {
	return slices.ContainsFunc(a.members, func(m session.Member) bool { return m.ID == member })
}

// hasOutcomeLocked reports whether the session has recorded its end.
func (a *hostedSession) hasOutcomeLocked() bool { return a.outcome != nil }

// stopped reports whether the session's work has been cancelled.
func (a *hostedSession) stopped() bool { return a.life.Err() != nil }

// admitLocked records a connection until its CONNECT or DISCONNECT arrives.
func (a *hostedSession) admitLocked(id uint64) { a.admitted[id] = struct{}{} }

// follow watches an attempt's departures, barriers and end for as long as the
// session's life lasts, while ctx bounds only starting the first watch. Once
// every member has left, it closes the session; once the session has ended,
// however it ended, it records the outcome and ends the session's life. A
// watch can stop on its own: nats.go stops one whose consumer it cannot
// recreate, such as at the bucket's consumer limit. follow then watches again,
// so the session's life never depends on one watch.
func (a *hostedSession) follow(ctx context.Context) error {
	s := a.host
	w, stop, err := a.watch(ctx)
	if err != nil {
		return err
	}
	// Ensure holds Server.control, so Shutdown is not waiting for wg yet.
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		left := make(map[string]bool, len(a.members))
		for w != nil {
			a.track(w.Updates(), left)
			stop()
			w, stop = a.rewatch()
		}
	}()
	return nil
}

// track follows departures, barrier arrivals, and the end until the watch
// stops or the session ends. Departures stay recorded across watches. Barrier
// arrivals are rebuilt on each watch before any waiting barriers are logged.
func (a *hostedSession) track(updates <-chan jetstream.KeyValueEntry, left map[string]bool) bool {
	s := a.host
	arrivals := make(session.BarrierArrivals)
	var caughtUp bool
	var timer clock.Timer
	var tick <-chan time.Time
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	for {
		select {
		case <-a.life.Done():
			s.mu.Lock()
			ended := a.hasOutcomeLocked()
			s.mu.Unlock()
			return ended
		case <-tick:
			timer, tick = nil, nil
			// Account for arrivals and the end that are already queued.
			for range len(updates) {
				if e := <-updates; e != nil && a.trackControlKey(e, left, arrivals) {
					return true
				}
			}
			s.mu.Lock()
			ended := a.hasOutcomeLocked()
			s.mu.Unlock()
			if ended {
				return true
			}
			if a.stopped() {
				return false
			}
			s.logWaitingBarriers(a, arrivals)
		case e, ok := <-updates:
			switch {
			case !ok:
				return false
			case e == nil:
				caughtUp = true
			default:
				if a.trackControlKey(e, left, arrivals) {
					return true
				}
			}
		}
		if !caughtUp {
			continue
		}
		waiting := arrivals.Waiting(len(a.members))
		switch {
		case waiting && timer == nil:
			timer = s.cfg.Clock.NewTimer(barrierLogInterval)
			tick = timer.C()
		case !waiting && timer != nil:
			timer.Stop()
			timer, tick = nil, nil
		}
	}
}

// trackControlKey records one watch entry and reports whether the session ended.
func (a *hostedSession) trackControlKey(
	entry jetstream.KeyValueEntry, left map[string]bool, arrivals session.BarrierArrivals,
) bool {
	s := a.host
	key := entry.Key()
	present := entry.Operation() == jetstream.KeyValuePut
	member, departure := session.ParseLeftKey(key)
	switch {
	case key == session.KeyEnded && present:
		a.recordOutcome(entry.Value())
		return true
	case departure && present && a.has(member) && !left[member]:
		left[member] = true
		if len(left) == len(a.members) {
			s.mu.Lock()
			a.endEventuallyLocked(nil)
			s.mu.Unlock()
		}
	case !departure && key != session.KeyEnded:
		if name, member, ok := session.ParseBarrierKey(key); ok && a.has(member) {
			arrivals.Record(name, member, present)
		}
	}
	return false
}

// watch starts watching a session's departures, barriers and end. The watch lasts
// until stop, or until the session's life ends, while ctx bounds only its
// creation. stop ends the watch and drains it.
func (a *hostedSession) watch(ctx context.Context) (jetstream.KeyWatcher, func(), error) {
	s := a.host
	w, cancel, err := natswatch.Start(ctx, a.life, a.control, []string{
		session.LeftKey("*"), session.BarrierKey("*", "*"), session.KeyEnded,
	})
	if err != nil {
		if w != nil {
			// The watch was cancelled as it was created, so nats.go may never
			// close its channel (nats-io/nats.go#2223). Only the connection's
			// close, in Shutdown, then ends drain, and Shutdown waits for
			// control, which Ensure holds, so the watch drains on its own
			// instead of holding up its caller. Either Ensure, holding
			// control, or follow, counted in wg, calls watch, so Shutdown is
			// not waiting for wg yet.
			s.wg.Add(1)
			go func() {
				defer s.wg.Done()
				natswatch.Drain(w, s.connClosed)
			}()
		}
		return nil, nil, fmt.Errorf("watch the session: %w", err)
	}
	return w, func() {
		cancel()
		natswatch.Drain(w, s.connClosed)
	}, nil
}

// rewatch watches a session again once its watch has stopped, waiting longer
// before each try, as backoff.New spaces them, until a watch starts. It
// returns a nil watch once the session's life has ended, or the coordinator's
// connection has closed, which a coordinator that stops without shutting down
// does, and which leaves nothing to watch with.
func (a *hostedSession) rewatch() (jetstream.KeyWatcher, func()) {
	s := a.host
	select {
	case <-a.life.Done():
		return nil, nil
	case <-s.connClosed:
		return nil, nil
	default:
	}
	s.cfg.Log.Info("The session's watch stopped; watching again", "attempt", a.spec.UID)
	waits := backoff.New()
	for try := 1; ; try++ {
		select {
		case <-time.After(waits.Step()):
		case <-a.life.Done():
			return nil, nil
		case <-s.connClosed:
			return nil, nil
		}
		ctx, cancel := context.WithTimeout(a.life, tryTimeout)
		w, stop, err := a.watch(ctx)
		cancel()
		switch {
		case err == nil:
			return w, stop
		case a.stopped():
			return nil, nil
		case try == 1:
			s.cfg.Log.Error(err, "Watching the session again failed; retrying", "attempt", a.spec.UID)
		}
	}
}

// tryTimeout bounds an attempt to end or watch a session.
const tryTimeout = 5 * time.Second

// armDeadlineLocked starts the session deadline. The caller holds the host's mu.
func (a *hostedSession) armDeadlineLocked() {
	s := a.host
	a.deadline = s.cfg.Clock.AfterFunc(a.spec.Deadline.Sub(s.cfg.Clock.Now()), func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		a.endEventuallyLocked([]byte(session.ReasonDeadlineExceeded))
	})
}

// endEventuallyLocked retries writing the first requested end until the session
// ends. The caller holds the host's mu.
func (a *hostedSession) endEventuallyLocked(value []byte) {
	s := a.host
	if a.stopped() || s.shutdown || a.ending {
		return
	}
	a.ending = true
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		waits := backoff.New()
		for try := 1; !a.stopped(); try++ {
			ctx, cancel := context.WithTimeout(a.life, tryTimeout)
			err := a.end(ctx, value)
			cancel()
			if err == nil || ended(err) || a.stopped() {
				return
			}
			if try == 1 {
				s.cfg.Log.Error(err, "Ending a session failed; retrying until its end is recorded", "attempt", a.spec.UID)
			}
			select {
			case <-time.After(waits.Step()):
			case <-a.life.Done():
				return
			}
		}
	}()
}

// end writes the first outcome. If another writer won, it returns that outcome.
func (a *hostedSession) end(ctx context.Context, value []byte) error {
	s := a.host
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	outcome := a.outcome
	s.mu.Unlock()
	if outcome != nil {
		return outcome
	}
	err := a.publishEnd(ctx, value)
	if err == nil {
		a.recordOutcome(value)
		return nil
	}
	if !sequenceConflict(err) {
		return err
	}
	return a.readOutcome(ctx)
}

// publishEnd writes ended once in this session's control bucket.
func (a *hostedSession) publishEnd(ctx context.Context, value []byte, opts ...jetstream.PublishOpt) error {
	_, err := a.host.js.Publish(ctx, session.Subject(a.control.Bucket(), session.KeyEnded), value,
		append(opts, jetstream.WithExpectLastSequencePerSubject(0))...)
	return err
}

func sequenceConflict(err error) bool {
	api, ok := errors.AsType[*jetstream.APIError](err)
	return ok && (api.ErrorCode == jetstream.JSErrCodeStreamWrongLastSequence ||
		api.ErrorCode == jetstream.JSErrCodeStreamWrongLastSequenceConstant)
}

// readOutcome observes the durable outcome before deciding permissions or
// returning the outcome of a concurrent writer.
func (a *hostedSession) readOutcome(ctx context.Context) error {
	entry, err := a.control.Get(ctx, session.KeyEnded)
	if err != nil {
		return err
	}
	a.recordOutcome(entry.Value())
	return session.EndedError(entry.Value())
}

// ended reports whether err says how a session ended.
func ended(err error) bool {
	_, aborted := errors.AsType[*session.AbortError](err)
	return aborted || errors.Is(err, session.ErrClosed)
}

// recordOutcome stops the session as soon as its end is written or observed.
func (a *hostedSession) recordOutcome(value []byte) {
	s := a.host
	outcome := session.EndedError(value)
	s.mu.Lock()
	if a.hasOutcomeLocked() {
		s.mu.Unlock()
		return
	}
	a.outcome = outcome
	a.stopLocked()
	s.mu.Unlock()
	abort, ok := errors.AsType[*session.AbortError](outcome)
	if !ok {
		s.cfg.Log.Info("Session closed", "attempt", a.spec.UID)
		return
	}
	log := s.cfg.Log.WithValues("attempt", a.spec.UID, "reason", abort.Reason)
	if abort.Reason == session.ReasonInvalid {
		log = log.WithValues("bytes", len(value))
	}
	log.Info("Session failed")
}

// stopLocked stops the session's watches and timers. The caller holds the host's mu.
func (a *hostedSession) stopLocked() {
	a.cancel()
	if a.deadline != nil {
		a.deadline.Stop()
		a.deadline = nil
	}
	for _, timer := range a.grace {
		timer.Stop()
	}
	clear(a.grace)
	clear(a.conns)
	clear(a.admitted)
}
