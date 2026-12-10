// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package coordinator

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ai-dynamo/snapshot/coordinator/internal/backoff"
	"github.com/ai-dynamo/snapshot/coordinator/internal/natswatch"
	"github.com/ai-dynamo/snapshot/coordinator/session"
	"github.com/go-logr/logr"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"golang.org/x/sync/semaphore"
	"k8s.io/utils/clock"
)

// Session is one member's part in one attempt. Its operations are safe for
// concurrent use. After a broken connection, the client retries operations
// whose replies it missed until they succeed, fail for good, the session
// ends, or the caller's context is done.
//
// Once the session has ended, every operation reports how, through Err.
type Session interface {
	// Meta returns what the member read when it connected: the membership,
	// the deadline and the value limits.
	Meta() session.Meta

	// Rank returns this member's rank, its position in Meta's membership.
	Rank() int

	// Snapshot returns the Store of the agents' keys.
	Snapshot() Store

	// CuInterpose returns the Store of the cuInterpose relays' keys, which the
	// agent hands its relay.
	CuInterpose() Store

	// Library returns the Store of workload libraries' keys, which the agent's
	// library endpoint serves.
	Library() Store

	// Barrier records that this member has arrived at the barrier name, then
	// returns nil once every member in Meta has arrived. A barrier needs no
	// count and no creation; arriving again changes nothing; and once it has
	// released, a later arrival returns at once. An arrival that was recorded
	// stays recorded: cancelling ctx stops the wait and never undoes the
	// arrival. A call whose ctx is already done returns its error and records
	// nothing. If cancellation races release, Barrier can return nil. Check
	// ctx.Err() before starting work that must respect cancellation. The wait
	// returns early, with how the session ended, if it ends first. Sending an
	// arrival waits for the control replay on its connection. Only agents use
	// barriers.
	Barrier(ctx context.Context, name string) error

	// Leave records that this member's agent is done. The session closes once
	// every member has left. Leaving twice changes nothing. A member that has
	// left keeps its connection until the session ends, because its relay and
	// its libraries may still use it, and the coordinator fails the session if
	// the connection is lost first. Leave returns nil if the session closed,
	// since it closes only once every member has left, this one included: the
	// last member's departure closes it, and the member may learn that before
	// the reply to its write. It reports any other ending.
	Leave(ctx context.Context) error

	// Fail ends the session with reason, a valid condition reason, if it has
	// not ended yet; every pending wait of every member then returns with it.
	// It returns nil if the session failed with this reason, whoever failed it
	// first, and how the session ended otherwise.
	Fail(ctx context.Context, reason string) error

	// Done is closed once the session has ended, or the coordinator was lost.
	// It is closed at the latest DeadlineSlack past Meta's deadline: a member
	// that has not learned how its session ended by then, because it cannot
	// reach the coordinator, ends the session itself, with
	// session.ReasonDeadlineExceeded. The session's connection closes then,
	// since it has nothing left to carry.
	Done() <-chan struct{}

	// Err returns nil until Done is closed, and then how the session ended:
	// session.ErrClosed, a *session.AbortError with the reason, or
	// session.ErrCoordinatorLost.
	Err() error

	// Close closes the connection, and does nothing else: it neither leaves
	// nor fails the session. Operations then report net.ErrClosed, unless the
	// session had ended.
	Close() error
}

// client implements Session over one NATS connection.
type client struct {
	attempt, member string
	log             logr.Logger
	nc              *nats.Conn
	clock           clock.Clock

	// Set by join, and read-only afterwards.
	control bucket
	stores  map[session.Namespace]*store
	meta    session.Meta
	ranks   map[string]int
	joined  bool
	events  *controlWatcher

	// epoch is pinned by the first valid Meta read and sent on reconnect.
	epoch atomic.Uint64

	inflight inflight

	connected chan struct{}
	connect   sync.Once
	refused   atomic.Bool
	// budget limits the bytes requested by reads in flight. Each read reserves
	// its bucket's largest value and reply overhead. slots holds
	// session.MaxConcurrentGets slots, which each read of the Snapshot bucket
	// takes first: see readCost. Set by join.
	budget *semaphore.Weighted
	slots  *semaphore.Weighted
	// life ends once the session has ended or is closed.
	life    context.Context
	endLife context.CancelFunc
	// connClosed is closed once the connection is, by Close or as the session
	// ends; nats.go then delivers nothing more to any watch.
	connClosed chan struct{}
	done       chan struct{}
	end        sync.Once
	err        error

	mu sync.Mutex
	// The gate records which connection replayed its control records.
	replayed     bool
	replayedOn   uint64
	wake         chan struct{}
	watchChanged chan struct{}
	// closed is set by Close before it waits for the goroutines in wg.
	closed bool
	wg     sync.WaitGroup
}

// finish ends the session with err, once, and closes its connection, which has
// nothing left to carry.
func (s *client) finish(err error) {
	s.end.Do(func() {
		if s.events != nil {
			s.events.end(err)
		}
		s.err = err
		close(s.done)
		s.endLife()
		s.nc.Close()
	})
}

// expire ends the session with session.ReasonDeadlineExceeded once Meta's
// deadline has passed by DeadlineSlack, unless the session ends or is closed
// first. It owns its timer, so nothing else touches it.
func (s *client) expire() {
	defer s.wg.Done()
	timer := s.clock.NewTimer(s.meta.Deadline.Sub(s.clock.Now()) + DeadlineSlack)
	defer timer.Stop()
	select {
	case <-timer.C():
		s.log.Info("The session's deadline passed before this member learned its end; ending it")
		s.finish(&session.AbortError{Reason: session.ReasonDeadlineExceeded})
	case <-s.life.Done():
	}
}

// Done implements Session.
func (s *client) Done() <-chan struct{} { return s.done }

// Err implements Session.
func (s *client) Err() error {
	select {
	case <-s.done:
		return s.err
	default:
		return nil
	}
}

// Close implements Session.
func (s *client) Close() error {
	// Cancel a stalled dial before asking NATS to close the connection.
	s.endLife()
	s.mu.Lock()
	first := !s.closed
	s.closed = true
	s.mu.Unlock()
	if first {
		s.nc.Close()
	}
	s.wg.Wait()
	return nil
}

// alive reports how the session ended, or net.ErrClosed once it is closed, and
// nil while it can still carry operations.
func (s *client) alive() error {
	select {
	case <-s.done:
		return s.Err()
	default:
	}
	select {
	case <-s.life.Done():
		if err := s.Err(); err != nil {
			return err
		}
		return net.ErrClosed
	default:
		return nil
	}
}

// Barrier implements Session.
func (s *client) Barrier(ctx context.Context, name string) error {
	if err := session.ValidateName(name); err != nil {
		return fmt.Errorf("barrier: %w", err)
	}
	if err := s.alive(); err != nil {
		return err
	}
	arrival := session.BarrierKey(name, s.member)
	err := s.do(ctx, func(ctx context.Context) error {
		_, err := s.control.kv.Create(ctx, arrival, nil)
		if errors.Is(err, jetstream.ErrKeyExists) {
			return nil
		}
		return err
	})
	if err != nil && (s.Err() == nil || ctx.Err() != nil) {
		return err
	}
	// An end may close the connection before the arrival's reply arrives.
	// The shared watch has already recorded whether the barrier released.
	return s.events.wait(ctx, name)
}

// Leave implements Session.
func (s *client) Leave(ctx context.Context) error {
	left := session.LeftKey(s.member)
	err := s.do(ctx, func(ctx context.Context) error {
		_, err := s.control.kv.Put(ctx, left, nil)
		return err
	})
	if errors.Is(err, session.ErrClosed) {
		return nil
	}
	return err
}

// Fail implements Session.
func (s *client) Fail(ctx context.Context, reason string) error {
	if err := session.ValidateReason(reason); err != nil {
		return err
	}
	_, _, err := s.create(ctx, s.control, session.KeyEnded, controlRead(len(s.meta.Members)),
		func(ctx context.Context, revision uint64) error {
			_, err := s.control.kv.Update(ctx, session.KeyEnded, []byte(reason), revision)
			return err
		})
	if err != nil && s.Err() == nil {
		return err
	}
	// The ordered watch records the end before Fail reports it, so earlier
	// barrier arrivals remain visible and Err already reports the outcome.
	select {
	case <-s.life.Done():
		err = s.alive()
	case <-ctx.Done():
		err = ctx.Err()
	}
	if outcome := s.Err(); outcome != nil {
		if errors.Is(outcome, &session.AbortError{Reason: reason}) {
			return nil
		}
		return outcome
	}
	return err
}

// do runs op, sending it again while it fails transiently, until it succeeds,
// fails for good, the session ends or is closed, or ctx is done, waiting longer
// before each try, as backoff.New spaces them. It never sends op once ctx is
// done. Each try is bounded by attemptTimeout and by a disconnect.
func (s *client) do(ctx context.Context, op func(context.Context) error) error {
	return s.retry(ctx, func(ctx context.Context) (uint64, error) {
		connection, err := s.readyConnection(ctx)
		if err != nil {
			return 0, err
		}
		return connection, s.try(ctx, connection, op)
	})
}

// retry sends an operation through send, which tries it once, as do describes.
func (s *client) retry(ctx context.Context, send func(context.Context) (uint64, error)) error {
	waits := backoff.New()
	for {
		if err := s.alive(); err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		connection, err := send(ctx)
		// Waiting for the gate or the read budget can end before any send.
		// In that case, report cancellation without querying the connection.
		if (err == nil || ctx.Err() == nil && s.life.Err() == nil) && !s.onConnection(connection) {
			err = errRetry
		}
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if ended := s.alive(); ended != nil {
			return ended
		}
		switch {
		case missing(err) && !s.joined:
			// Nothing verifies the session yet: it was removed as the member
			// joined.
			return fmt.Errorf("attempt %s has no session: %w", s.attempt, session.ErrNotFound)
		case missing(err):
			// Replay the control bucket if an operation finds a stream gone.
			s.resetControlGate()
		case !transient(err):
			return mapError(err)
		}
		select {
		case <-time.After(waits.Step()):
		case <-ctx.Done():
			return ctx.Err()
		case <-s.life.Done():
			return s.alive()
		}
	}
}

// try runs op once, bounded by attemptTimeout and by a disconnect.
func (s *client) try(ctx context.Context, connection uint64, op func(context.Context) error) error {
	attempt, cancel := context.WithTimeout(ctx, attemptTimeout)
	defer cancel()
	return s.runInFlight(attempt, connection, op)
}

// runInFlight tracks op until it returns. Register before checking the
// connection so a disconnect before or during registration cannot be missed.
func (s *client) runInFlight(ctx context.Context, connection uint64, op func(context.Context) error) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	defer s.inflight.add(connection, cancel)()
	if !s.onConnection(connection) {
		return errRetry
	}
	err := op(ctx)
	if errors.Is(context.Cause(ctx), errRetry) {
		return errRetry
	}
	return err
}

// readCost is what one read takes while it is in flight.
type readCost struct {
	// bytes is what it takes of the connection's budget: the most its reply
	// holds.
	bytes int64

	// slot is set for a read of the Snapshot bucket, whose values are the
	// largest: it takes one of the connection's slots before its bytes. The
	// budget serves its waiters in turn, so a read of the largest values that
	// waited there would hold up every smaller read behind it while the budget
	// had room for them; past MaxConcurrentGets, one waits for a slot instead.
	slot bool

	// A GetTo read shares its caller's delivery slot until its reply arrives.
	delivery *delivery
}

// read runs op, which reads one value, the way do runs an operation, with two
// differences. Each try first takes what cost says of the connection's budget,
// and keeps it until the reply has arrived or the connection has broken, even
// once ctx is done: until then, the reply may sit in what the coordinator
// buffers for the connection. And a try is bounded by ctx and by a disconnect
// only, never by attemptTimeout: a large value can take longer than a round
// trip to arrive, and a read sent again while its first reply is still
// buffered could take the connection past what the coordinator holds for it.
// So a read is sent again only once its connection has broken, as
// disconnected tells.
func (s *client) read(ctx context.Context, cost readCost, op func(context.Context) error) error {
	return s.retry(ctx, func(ctx context.Context) (uint64, error) {
		return s.readOnce(ctx, cost, func(ctx context.Context, _ uint64) error { return op(ctx) })
	})
}

// readOnce tries a read once, as read describes. op runs on its own, bounded by
// a disconnect only, and holds what it takes of the budget until it returns,
// while readOnce returns op's error, or ctx's error or how the session ended if
// either comes first.
func (s *client) readOnce(ctx context.Context, cost readCost, op func(context.Context, uint64) error) (uint64, error) {
	if err := s.reserve(ctx, cost); err != nil {
		return 0, err
	}
	connection, err := s.readyConnection(ctx)
	if err != nil {
		s.unreserve(cost)
		return 0, err
	}
	result := make(chan error, 1)
	if !s.spawn(func() {
		err := s.runInFlight(context.Background(), connection, func(ctx context.Context) error {
			return op(ctx, connection)
		})
		s.unreserve(cost)
		result <- err
	}) {
		s.unreserve(cost)
		return connection, net.ErrClosed
	}
	select {
	case err := <-result:
		return connection, err
	case <-ctx.Done():
		return connection, ctx.Err()
	case <-s.life.Done():
		return connection, s.alive()
	}
}

// reserve takes what cost says of the connection's budget, its slot first,
// once the reads in flight leave room for it. It returns how the session
// ended, or ctx's error, if either comes first, and then takes nothing.
func (s *client) reserve(ctx context.Context, cost readCost) error {
	if cost.slot {
		if err := s.acquire(ctx, s.slots, 1); err != nil {
			return err
		}
	}
	if err := s.acquire(ctx, s.budget, cost.bytes); err != nil {
		if cost.slot {
			s.slots.Release(1)
		}
		return err
	}
	if cost.delivery != nil {
		cost.delivery.holds.Add(1)
	}
	return nil
}

// unreserve gives back what reserve took for cost.
func (s *client) unreserve(cost readCost) {
	cost.delivery.release()
	s.budget.Release(cost.bytes)
	if cost.slot {
		s.slots.Release(1)
	}
}

// acquire takes n of sem, as reserve describes.
func (s *client) acquire(ctx context.Context, sem *semaphore.Weighted, n int64) error {
	bounded, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(s.life, cancel)()
	err := sem.Acquire(bounded, n)
	if err == nil && bounded.Err() != nil {
		// Acquire may succeed although its context is done.
		sem.Release(n)
		err = bounded.Err()
	}
	if err != nil {
		if ended := s.alive(); ended != nil {
			return ended
		}
		return ctx.Err()
	}
	return nil
}

// watch starts watching keys of kv, with opts. Its creation is bounded like any
// operation, while the watch itself lives until it is stopped.
func (s *client) watch(ctx context.Context, kv jetstream.KeyValue, keys []string,
	opts ...jetstream.WatchOpt) (*natswatch.Watch, error) {
	var w *natswatch.Watch
	err := s.do(ctx, func(attempt context.Context) error {
		if w != nil {
			s.stopWatch(w)
		}
		var err error
		w, err = natswatch.Start(attempt, s.life, kv, keys, opts...)
		return err
	})
	if err != nil && w != nil {
		s.stopWatch(w)
		return nil, err
	}
	return w, err
}

// await watches keys of kv and passes visit each entry, its current value
// first and then every change, until visit reports true. present is false for
// a deleted key. The shared control watch ends waits through Done. opts are
// the watch's, such as jetstream.MetaOnly, which delivers no values.
func (s *client) await(ctx context.Context, kv jetstream.KeyValue, keys []string,
	visit func(key string, value []byte, present bool) bool, opts ...jetstream.WatchOpt) error {
	w, err := s.watch(ctx, kv, keys, opts...)
	if err != nil {
		return err
	}
	defer func() { s.stopWatch(w) }()
	for {
		select {
		case e, ok := <-w.Updates():
			switch {
			case !ok:
				// A watch that stops on its own may have lost its bucket with
				// the session. While the session is still there, a new watch
				// delivers the current entries again.
				again, err := s.watch(ctx, kv, keys, opts...)
				if err != nil {
					return err
				}
				s.stopWatch(w)
				w = again
			case e == nil:
				// The end of the current entries.
			case visit(e.Key(), e.Value(), e.Operation() == jetstream.KeyValuePut):
				return nil
			}
		case <-ctx.Done():
			return ctx.Err()
		case <-s.life.Done():
			return s.alive()
		}
	}
}

// stopWatch cancels a watch without holding up its caller, and drains it so nats.go
// never blocks delivering to it. Close waits for the drains, which end by the
// time the connection has closed.
func (s *client) stopWatch(w *natswatch.Watch) {
	w.Stop()
	if !s.spawn(func() { w.Drain(s.connClosed) }) {
		w.Drain(s.connClosed)
	}
}

// spawn runs f in a goroutine that Close waits for, and reports false, running
// nothing, once Close has begun.
func (s *client) spawn(f func()) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false
	}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		f()
	}()
	return true
}
