// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package server

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/ai-dynamo/snapshot/coordinator/internal/backoff"
	"github.com/ai-dynamo/snapshot/coordinator/internal/natswatch"
	"github.com/ai-dynamo/snapshot/coordinator/session"
	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go/jetstream"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/clock"
)

// errShutdown reports a call after Shutdown.
var errShutdown = errors.New("the coordinator has shut down")

// Spec is the fixed membership of one attempt, read from its group resource. A
// session never changes it.
type Spec struct {
	// UID is the group resource's UID, a PodGroupSnapshot's or a
	// PodGroupRestore's, which identifies the attempt.
	UID types.UID

	// Members is the whole membership. It must name at least one member and at
	// most session.MaxMembers, with distinct IDs that session.ValidateName
	// accepts and ranks covering 0 to len(Members)-1, in any order.
	Members []session.Member

	// Deadline is the absolute time the caller sets for the attempt to end.
	Deadline time.Time
}

// validate reports whether the spec describes an attempt a session can run.
func (s Spec) validate() error {
	if err := session.ValidateAttempt(string(s.UID)); err != nil {
		return fmt.Errorf("UID: %w", err)
	}
	if len(s.Members) == 0 {
		return fmt.Errorf("no members: %w", session.ErrInvalid)
	}
	if len(s.Members) > session.MaxMembers {
		return fmt.Errorf("%d members, over the %d a session is sized for: %w", len(s.Members), session.MaxMembers,
			session.ErrInvalid)
	}
	if s.Deadline.IsZero() {
		return fmt.Errorf("no deadline: %w", session.ErrInvalid)
	}
	byID := make(map[string]struct{}, len(s.Members))
	byRank := make(map[int]struct{}, len(s.Members))
	for _, m := range s.Members {
		if err := session.ValidateName(m.ID); err != nil {
			return fmt.Errorf("member: %w", err)
		}
		if _, dup := byID[m.ID]; dup {
			return fmt.Errorf("member %q named twice: %w", m.ID, session.ErrInvalid)
		}
		if m.Rank < 0 || m.Rank >= len(s.Members) {
			return fmt.Errorf("member %q has rank %d outside 0..%d: %w", m.ID, m.Rank, len(s.Members)-1, session.ErrInvalid)
		}
		if _, dup := byRank[m.Rank]; dup {
			return fmt.Errorf("rank %d taken twice: %w", m.Rank, session.ErrInvalid)
		}
		byID[m.ID] = struct{}{}
		byRank[m.Rank] = struct{}{}
	}
	return nil
}

// byRank returns the membership of a validated spec ordered by rank, which is
// the one order two specs of the same attempt are compared in.
func (s Spec) byRank() []session.Member {
	members := make([]session.Member, len(s.Members))
	for _, m := range s.Members {
		members[m.Rank] = m
	}
	return members
}

// attempt is the session of one attempt.
type attempt struct {
	spec    Spec
	members []session.Member
	epoch   uint64
	// control is the bucket of the session's own keys.
	control jetstream.KeyValue
	// life lasts until the session is removed or the coordinator shuts down,
	// which call cancel, or until follow has seen the session end. It bounds
	// following the session's keys and retrying its end, and no watch ends it.
	life   context.Context
	cancel context.CancelFunc

	// Guarded by Server.mu.
	deadline clock.Timer
	// conns holds the connections of each member, by client ID.
	conns map[string]map[uint64]struct{}
	// grace holds the grace timer of each member with no connection, and of a
	// member whose grace period ran out until the session's end is recorded.
	grace map[string]clock.Timer
	// ending is set once recordEnd has started recording the session's end.
	ending bool
	ended  bool
	// committed is set once FailUncommitted has seen every member arrive at
	// session.BarrierAdmitted, and never cleared.
	committed bool
}

// has reports whether member is a member of the attempt.
func (a *attempt) has(member string) bool {
	return slices.ContainsFunc(a.members, func(m session.Member) bool { return m.ID == member })
}

// Ensure creates the session of the attempt spec describes, unless it exists:
// its buckets, each with its own reservation, and meta, with a new random
// epoch. It returns session.ErrTooMany when a reservation would exceed
// available capacity. It arms the deadline and watches the control keys.
// Ensuring an attempt again with the same spec, whatever order it lists
// the members in, does nothing; a spec that differs reports session.ErrInvalid,
// since an attempt's membership and deadline never change. A session whose
// deadline has already passed is created already failed with
// session.ReasonDeadlineExceeded, so a member that connects learns why at once.
// A session whose reservations can never fit opens already failed with
// session.ReasonRefused. Both use only the control bucket.
//
// The host ensures an attempt only while its group resource is unfinished.
// It never ensures one whose resource is final, which would open a session for
// an attempt that is over, and so never one it has removed either, since a UID
// names one attempt. Nothing here enforces that; it is the host's half of
// the rule Remove states.
func (s *Server) Ensure(ctx context.Context, spec Spec) error {
	if err := spec.validate(); err != nil {
		return fmt.Errorf("attempt %s: %w", spec.UID, err)
	}
	s.control.Lock()
	defer s.control.Unlock()
	if s.isShutdown() {
		return errShutdown
	}
	if a := s.lookup(spec.UID); a != nil {
		if !slices.Equal(a.members, spec.byRank()) || !a.spec.Deadline.Equal(spec.Deadline) {
			return fmt.Errorf("attempt %s was ensured with another membership or deadline: %w", spec.UID, session.ErrInvalid)
		}
		return nil
	}
	buckets, fits := s.bucketSpecs(spec)
	var reason string
	switch {
	case !spec.Deadline.After(s.cfg.Clock.Now()):
		reason = session.ReasonDeadlineExceeded
	case !fits:
		reason = session.ReasonRefused
	}
	a, err := s.create(ctx, spec, buckets, reason)
	if err != nil {
		if apiErr, ok := errors.AsType[*jetstream.APIError](err); ok {
			switch natsserver.ErrorIdentifier(apiErr.ErrorCode) {
			case natsserver.JSMemoryResourcesExceededErr, natsserver.JSStorageResourcesExceededErr:
				err = fmt.Errorf("%w: %w", session.ErrTooMany, err)
			}
		}
		return fmt.Errorf("create the session of attempt %s: %w", spec.UID, err)
	}
	s.mu.Lock()
	s.attempts[spec.UID] = a
	s.mu.Unlock()
	s.cfg.Log.Info("Session opened", "attempt", spec.UID, "members", len(a.members))
	if reason != "" {
		s.end(a, []byte(reason))
		a.cancel()
		return nil
	}

	remaining := spec.Deadline.Sub(s.cfg.Clock.Now())
	if remaining <= 0 {
		err := s.endWith(ctx, a, []byte(session.ReasonDeadlineExceeded))
		if err == nil || ended(err) {
			return nil
		}
		// The deadline timer, due at once, tries again.
		s.cfg.Log.Error(err, "Failing a session past its deadline failed", "attempt", spec.UID)
		remaining = 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !a.ended {
		var timer clock.Timer
		timer = s.cfg.Clock.AfterFunc(remaining, func() {
			s.recordEnd(a, []byte(session.ReasonDeadlineExceeded), func() bool { return a.deadline == timer })
		})
		a.deadline = timer
	}
	return nil
}

// create opens the control bucket first. It records a terminal session's end
// there, or opens the data buckets and starts the watch for a live session.
// On failure it deletes the buckets even if ctx has ended.
func (s *Server) create(ctx context.Context, spec Spec, buckets []bucketSpec, reason string) (a *attempt, err error) {
	epoch, err := newEpoch()
	if err != nil {
		return nil, err
	}
	a = &attempt{
		spec:    spec,
		members: spec.byRank(),
		epoch:   epoch,
		conns:   make(map[string]map[uint64]struct{}),
		grace:   make(map[string]clock.Timer),
	}
	life, cancel := context.WithCancel(context.Background())
	a.life, a.cancel = life, cancel
	meta, err := json.Marshal(session.Meta{
		Members:         a.members,
		Deadline:        spec.Deadline,
		Epoch:           epoch,
		MaxValue:        s.cfg.MaxValue,
		MaxLibraryValue: s.cfg.MaxLibraryValue,
	})
	if err != nil {
		return nil, fmt.Errorf("encode meta: %w", err)
	}
	defer func() {
		if err == nil {
			return
		}
		cancel()
		if err := s.deleteBuckets(context.WithoutCancel(ctx), session.Buckets(string(spec.UID))...); err != nil {
			s.cfg.Log.Error(err, "Deleting the buckets of a session that failed to open failed", "attempt", spec.UID)
		}
	}()
	a.control, err = s.createBucket(ctx, buckets[0])
	if err != nil {
		return nil, err
	}
	if _, err = a.control.Put(ctx, session.KeyMeta, meta); err != nil {
		return nil, fmt.Errorf("write meta: %w", err)
	}
	if reason != "" {
		if _, err = a.control.Create(ctx, session.KeyEnded, []byte(reason)); err != nil {
			return nil, fmt.Errorf("write ended: %w", err)
		}
		return a, nil
	}
	for _, b := range buckets[1:] {
		if _, err = s.createBucket(ctx, b); err != nil {
			return nil, err
		}
	}
	if err = s.follow(ctx, a); err != nil {
		return nil, err
	}
	return a, nil
}

// coordinatorConsumers is how many consumers the coordinator holds on each
// control bucket: one watch for departures, barrier arrivals, and the end.
// Its connection is in-process and never reconnects.
const coordinatorConsumers = 1

// consumerInactiveThreshold is how long a consumer of a session's buckets
// lasts once nothing uses it: once no subscription takes a watch's
// deliveries, or nothing pulls from a durable consumer. It is each bucket's
// default and the most any consumer may ask for, so a durable consumer that a
// member creates and abandons frees its slot. It is the embedded server's own
// default for a consumer that is not durable, so the client's watches, which
// ask for none and take the bucket's, keep the threshold they would have.
const consumerInactiveThreshold = natsserver.JsDeleteWaitTimeDefault

// bucketSpec describes one bucket of a session.
type bucketSpec struct {
	name    string
	storage jetstream.StorageType
	// maxBytes bounds the bucket's size and reserves it in its storage.
	maxBytes int64
	// maxKeys bounds the number of keys, deleted ones included, unless zero.
	maxKeys      int
	maxValue     int
	maxConsumers int
}

// bucketSpecs describes the control, Snapshot and library buckets, in that
// order. fits reports whether the data reservations fit on an idle coordinator.
func (s *Server) bucketSpecs(spec Spec) (buckets []bucketSpec, fits bool) {
	uid, members := string(spec.UID), len(spec.Members)
	consumers := members * session.MaxConsumersPerMember
	snapshot, library, fits := s.cfg.dataBytes(members)
	return []bucketSpec{{
		name:         session.ControlBucket(uid),
		storage:      jetstream.FileStorage,
		maxBytes:     session.ControlBytes(members),
		maxValue:     session.ControlValueBytes(members),
		maxConsumers: consumers + coordinatorConsumers,
	}, {
		name:         session.SnapshotBucket(uid),
		storage:      jetstream.MemoryStorage,
		maxBytes:     snapshot,
		maxValue:     s.cfg.MaxValue,
		maxConsumers: consumers,
	}, {
		name:         session.LibraryBucket(uid),
		storage:      jetstream.MemoryStorage,
		maxBytes:     library,
		maxKeys:      s.cfg.MaxLibraryKeys,
		maxValue:     s.cfg.MaxLibraryValue,
		maxConsumers: consumers,
	}}, fits
}

// createBucket creates one bucket, bounded by its largest value, by how many
// consumers it may have and how long an unused one lasts, and, as b says, by
// its size and its number of keys, and refusing rollups and purges. JetStream's
// key-value configuration has none of these but the largest value and the
// size, so the rest are set on the bucket's stream, before any member can reach
// the bucket.
func (s *Server) createBucket(ctx context.Context, b bucketSpec) (jetstream.KeyValue, error) {
	kv, err := s.js.CreateKeyValue(ctx, jetstream.KeyValueConfig{
		Bucket:       b.name,
		Storage:      b.storage,
		MaxBytes:     b.maxBytes,
		MaxValueSize: int32(b.maxValue + valueHeadroom),
	})
	if err != nil {
		return nil, fmt.Errorf("create bucket %s: %w", b.name, err)
	}
	stream, err := s.js.Stream(ctx, "KV_"+b.name)
	if err != nil {
		return nil, fmt.Errorf("bound bucket %s: %w", b.name, err)
	}
	cfg := stream.CachedInfo().Config
	cfg.MaxConsumers = b.maxConsumers
	cfg.ConsumerLimits.InactiveThreshold = consumerInactiveThreshold
	// A publish that rolls a bucket up purges it, meta and ended included.
	// The session never purges, so a bucket refuses both.
	cfg.AllowRollup, cfg.DenyPurge = false, true
	if b.maxKeys != 0 {
		cfg.MaxMsgs = int64(b.maxKeys)
	}
	if _, err := s.js.UpdateStream(ctx, cfg); err != nil {
		return nil, fmt.Errorf("bound bucket %s: %w", b.name, err)
	}
	return kv, nil
}

// deleteBuckets deletes the named buckets. A missing bucket is already gone.
func (s *Server) deleteBuckets(ctx context.Context, names ...string) error {
	var errs []error
	for _, name := range names {
		if err := s.js.DeleteKeyValue(ctx, name); err != nil && !errors.Is(err, jetstream.ErrBucketNotFound) &&
			!errors.Is(err, jetstream.ErrStreamNotFound) {
			errs = append(errs, fmt.Errorf("delete bucket %s: %w", name, err))
		}
	}
	return errors.Join(errs...)
}

// follow watches an attempt's departures, barriers and end for as long as the
// session's life lasts, while ctx bounds only starting the first watch. Once
// every member has left, it closes the session; once the session has ended,
// however it ended, it records the outcome and ends the session's life. A
// watch can stop on its own: nats.go stops one whose consumer it cannot
// recreate, such as at the bucket's consumer limit. follow then watches again,
// so the session's life never depends on one watch.
func (s *Server) follow(ctx context.Context, a *attempt) error {
	w, stop, err := s.watch(ctx, a)
	if err != nil {
		return err
	}
	// Ensure holds Server.control, so Shutdown is not waiting for wg yet.
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		left := make(map[string]bool, len(a.members))
		for w != nil {
			if s.track(a, w.Updates(), left) {
				a.cancel()
			}
			stop()
			w, stop = s.rewatch(a)
		}
	}()
	return nil
}

// track follows departures, barrier arrivals, and the end until the watch
// stops or the session ends. Departures stay recorded across watches. Barrier
// arrivals are rebuilt on each watch before any waiting barriers are logged.
func (s *Server) track(a *attempt, updates <-chan jetstream.KeyValueEntry, left map[string]bool) bool {
	arrivals := make(barrierArrivals)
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
			return false
		case <-tick:
			timer, tick = nil, nil
			// Account for arrivals and the end that are already queued.
			for range len(updates) {
				if e := <-updates; e != nil && s.trackControlKey(a, e, left, arrivals) {
					return true
				}
			}
			s.mu.Lock()
			ended := a.ended
			s.mu.Unlock()
			if ended {
				return true
			}
			if a.life.Err() != nil {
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
				if s.trackControlKey(a, e, left, arrivals) {
					return true
				}
			}
		}
		if !caughtUp {
			continue
		}
		waiting := arrivals.waiting(len(a.members))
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
func (s *Server) trackControlKey(
	a *attempt, entry jetstream.KeyValueEntry, left map[string]bool, arrivals barrierArrivals,
) bool {
	key := entry.Key()
	present := entry.Operation() == jetstream.KeyValuePut
	member, departure := session.ParseLeftKey(key)
	switch {
	case key == session.KeyEnded && present:
		s.end(a, entry.Value())
		return true
	case departure && present && a.has(member) && !left[member]:
		left[member] = true
		if len(left) == len(a.members) {
			s.recordEnd(a, nil, func() bool { return true })
		}
	case !departure && key != session.KeyEnded:
		arrivals.record(a, key, present)
	}
	return false
}

// watch starts watching a session's departures, barriers and end. The watch lasts
// until stop, or until the session's life ends, while ctx bounds only its
// creation. stop ends the watch and drains it.
func (s *Server) watch(ctx context.Context, a *attempt) (jetstream.KeyWatcher, func(), error) {
	life, cancel := context.WithCancel(a.life)
	bounded := context.AfterFunc(ctx, cancel)
	w, err := a.control.WatchFiltered(life, []string{
		session.LeftKey("*"), session.BarrierKey("*", "*"), session.KeyEnded,
	})
	if !bounded() {
		err = ctx.Err()
	}
	if err != nil {
		cancel()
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
func (s *Server) rewatch(a *attempt) (jetstream.KeyWatcher, func()) {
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
		w, stop, err := s.watch(ctx, a)
		cancel()
		switch {
		case err == nil:
			return w, stop
		case a.life.Err() != nil:
			return nil, nil
		case try == 1:
			s.cfg.Log.Error(err, "Watching the session again failed; retrying", "attempt", a.spec.UID)
		}
	}
}

// Remove discards the session of an attempt the host is done with: it fails
// the session first if it is still open, with DeadlineExceeded at or past its
// deadline and Cancelled before it. It deletes the control bucket, forgets
// the session, closes its members' connections, and deletes the data buckets.
// The host removes a session once its group
// resource is deleted, or once the resource is final and the session has
// ended or its deadline has passed.
//
// A final state alone is not enough. A PodGroupRestore is final once every
// member is released, yet its session stays open until the members leave,
// because NCCL may still be rebuilding its communicators through it, and
// removing it then would abort that. The rule never leaves a session behind,
// even one whose end cannot be recorded: a session whose members fill its
// control bucket leaves no room for its ended key, and is removed once its
// deadline has passed.
//
// If the end cannot be recorded, the members learn that the session is gone
// when they reconnect after the control bucket is deleted. Once that bucket
// is gone, any remaining buckets are cleaned up by UID, including on a retry.
func (s *Server) Remove(ctx context.Context, uid types.UID) error {
	s.control.Lock()
	defer s.control.Unlock()
	if s.isShutdown() {
		return errShutdown
	}
	buckets := session.Buckets(string(uid))
	if a := s.lookup(uid); a != nil {
		s.endBeforeRemoval(ctx, a)
		if err := s.deleteBuckets(ctx, buckets[0]); err != nil {
			return fmt.Errorf("remove attempt %s: %w", uid, err)
		}
		ids, err := s.attemptConnections(uid)
		if err != nil {
			return fmt.Errorf("list connections of attempt %s: %w", uid, err)
		}
		s.forgetAttempt(a)
		for _, id := range ids {
			// A member can close its connection after the inventory was read.
			_ = s.ns.DisconnectClientByID(id)
		}
		buckets = buckets[1:]
	}
	if err := s.deleteBuckets(ctx, buckets...); err != nil {
		return fmt.Errorf("remove attempt %s: %w", uid, err)
	}
	return nil
}

// endBeforeRemoval records a terminal outcome before deleting the buckets.
func (s *Server) endBeforeRemoval(ctx context.Context, a *attempt) {
	reason := session.ReasonCancelled
	if !s.cfg.Clock.Now().Before(a.spec.Deadline) {
		reason = session.ReasonDeadlineExceeded
	}
	if err := s.endWith(ctx, a, []byte(reason)); err != nil && !ended(err) {
		s.cfg.Log.Error(err, "Ending a session before removing it failed", "attempt", a.spec.UID, "reason", reason)
	}
	a.cancel()
}

// attemptConnections lists the authenticated members of uid. A connection
// can already be in use when its CONNECT event is still pending.
func (s *Server) attemptConnections(uid types.UID) ([]uint64, error) {
	conns, err := s.ns.Connz(&natsserver.ConnzOptions{
		Account: appAccount, Username: true, Limit: natsserver.DEFAULT_MAX_CONNECTIONS,
	})
	if err != nil {
		return nil, err
	}
	var ids []uint64
	for _, conn := range conns.Conns {
		if attempt, _, ok := session.ParseUserName(conn.AuthorizedUser); ok && attempt == string(uid) {
			ids = append(ids, conn.Cid)
		}
	}
	return ids, nil
}

// forgetAttempt removes the session before closing its connections, so a
// reconnect skips placement and a disconnect cannot start a grace period.
func (s *Server) forgetAttempt(a *attempt) {
	s.mu.Lock()
	delete(s.attempts, a.spec.UID)
	s.mu.Unlock()
	s.discard(a)
	s.cfg.Log.Info("Session removed", "attempt", a.spec.UID)
}

// FailUncommitted fails the session of an attempt with reason, which must be a
// valid condition reason, unless every member has arrived at
// session.BarrierAdmitted, which commits the attempt. The host fails a session
// this way before the commit when its group resource's deletion has started
// or one of its members has failed. It reads the control stream's sequence
// before the arrivals. An intervening write makes it read again before
// recording the end. A commit recorded first keeps the session open. Once
// FailUncommitted has seen the commit, it leaves the session open, even if an
// arrival is deleted. It returns nil once the session has ended, however it
// ended, and when it leaves a committed session open. It reports
// session.ErrNotFound for an attempt with no session.
func (s *Server) FailUncommitted(ctx context.Context, uid types.UID, reason string) error {
	if err := session.ValidateReason(reason); err != nil {
		return err
	}
	a := s.lookup(uid)
	if a == nil {
		return fmt.Errorf("attempt %s: %w", uid, session.ErrNotFound)
	}
	bucket := a.control.Bucket()
	for {
		s.mu.Lock()
		finished := a.ended || a.committed
		s.mu.Unlock()
		if finished {
			return nil
		}
		// Stream fetches fresh info. Capture its sequence before reading any
		// arrivals, so the conditional publish also fences a missing arrival.
		stream, err := s.js.Stream(ctx, "KV_"+bucket)
		if err != nil {
			return err
		}
		sequence := stream.CachedInfo().State.LastSeq
		if committed, err := s.committed(ctx, a); err != nil || committed {
			return err
		}
		_, err = s.js.Publish(ctx, session.Subject(bucket, session.KeyEnded), []byte(reason),
			jetstream.WithExpectLastSequence(sequence), jetstream.WithExpectLastSequencePerSubject(0))
		if err == nil {
			s.end(a, []byte(reason))
			return nil
		}
		conflict, ok := errors.AsType[*jetstream.APIError](err)
		if !ok || (conflict.ErrorCode != jetstream.JSErrCodeStreamWrongLastSequence &&
			conflict.ErrorCode != jetstream.JSErrCodeStreamWrongLastSequenceConstant) {
			return err
		}
		entry, err := a.control.Get(ctx, session.KeyEnded)
		if err == nil {
			s.end(a, entry.Value())
			return nil
		}
		if !errors.Is(err, jetstream.ErrKeyNotFound) {
			return err
		}
	}
}

// committed reports whether every member of a session has arrived at
// session.BarrierAdmitted. It reads the arrivals one by one, as direct reads,
// so it takes none of the consumers the bucket's members share. It records the
// commit the first time it sees it, and reads no arrivals from then on.
func (s *Server) committed(ctx context.Context, a *attempt) (bool, error) {
	s.mu.Lock()
	seen := a.committed
	s.mu.Unlock()
	if seen {
		return true, nil
	}
	for _, m := range a.members {
		_, err := a.control.Get(ctx, session.BarrierKey(session.BarrierAdmitted, m.ID))
		switch {
		case errors.Is(err, jetstream.ErrKeyNotFound):
			return false, nil
		case err != nil:
			return false, fmt.Errorf("read the arrivals of attempt %s: %w", a.spec.UID, err)
		}
	}
	s.mu.Lock()
	a.committed = true
	s.mu.Unlock()
	return true, nil
}

// Ended reports whether the session of an attempt has ended, and held whether
// the coordinator holds it at all: it holds a session from Ensure until
// Remove. A session has ended once the coordinator has recorded its end, or
// seen a member's, which it does shortly after the member writes it.
func (s *Server) Ended(uid types.UID) (ended, held bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	a, held := s.attempts[uid]
	return held && a.ended, held
}

// tryTimeout bounds each try to record a session's end, and each try to watch
// a session again.
const tryTimeout = 5 * time.Second

// recordEnd ends a session with value, which becomes its ended key: a reason,
// such as when the deadline or a member's grace period runs out, or nothing,
// to close the session once every member has left. A timer that was stopped
// or replaced may fire all the same, so armed, which recordEnd calls under
// Server.mu, reports whether the timer that fired is still the one armed. A
// session that has ended is left alone, and so is every session once Shutdown
// has begun, which records its own end and waits for an end being recorded.
//
// Recording the end can fail, such as when the write times out, or when the
// session's members have filled its control bucket. A session that has to end
// must not stay open once the write can succeed, so recordEnd keeps trying in
// the background, waiting longer before each try, as backoff.New spaces them,
// until the end is recorded, by recordEnd or anything else, or the session's
// life ends because it is removed or the coordinator shuts down. It never holds
// Server.control. The timer that fired stays armed meanwhile, so a member that
// reconnects after its grace period ran out does not keep the session, and one
// that disconnects again starts no second grace period. One end at a time is
// recorded, the first one asked for: the first one recorded wins anyway.
func (s *Server) recordEnd(a *attempt, value []byte, armed func() bool) {
	s.mu.Lock()
	run := !a.ended && !a.ending && !s.shutdown && armed()
	if run {
		a.ending = true
		s.wg.Add(1)
	}
	s.mu.Unlock()
	if !run {
		return
	}
	outcome := "closed"
	if len(value) > 0 {
		outcome = string(value)
	}
	go func() {
		defer s.wg.Done()
		waits := backoff.New()
		for try := 1; ; try++ {
			ctx, cancel := context.WithTimeout(a.life, tryTimeout)
			err := s.endWith(ctx, a, value)
			cancel()
			if err == nil || ended(err) || a.life.Err() != nil {
				return
			}
			if try == 1 {
				s.cfg.Log.Error(err, "Ending a session failed; retrying until its end is recorded", "attempt", a.spec.UID,
					"outcome", outcome)
			}
			select {
			case <-time.After(waits.Step()):
			case <-a.life.Done():
				return
			}
		}
	}()
}

// endWith ends a session with the value of its ended key: a reason, or nothing
// to close it. It returns nil if it ended the session, and how the session
// ended if something else ended it first.
func (s *Server) endWith(ctx context.Context, a *attempt, value []byte) error {
	_, err := a.control.Create(ctx, session.KeyEnded, value)
	if err == nil {
		s.end(a, value)
		return nil
	}
	if !errors.Is(err, jetstream.ErrKeyExists) {
		return err
	}
	entry, err := a.control.Get(ctx, session.KeyEnded)
	if err != nil {
		return err
	}
	s.end(a, entry.Value())
	return session.EndedError(entry.Value())
}

// ended reports whether err says how a session ended.
func ended(err error) bool {
	_, aborted := errors.AsType[*session.AbortError](err)
	return aborted || errors.Is(err, session.ErrClosed)
}

// end records once how a session ended, from the value of its ended key: it
// stops the session's deadline and grace timers, and logs the outcome. A
// value that is no condition reason is reported as session.ReasonInvalid, and
// logged only by its size.
func (s *Server) end(a *attempt, value []byte) {
	s.mu.Lock()
	if a.ended {
		s.mu.Unlock()
		return
	}
	a.ended = true
	a.stopTimers()
	s.mu.Unlock()
	abort, ok := errors.AsType[*session.AbortError](session.EndedError(value))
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

// discard stops everything a session runs.
func (s *Server) discard(a *attempt) {
	a.cancel()
	s.mu.Lock()
	defer s.mu.Unlock()
	a.stopTimers()
	a.deadline = nil
	clear(a.grace)
}

// stopTimers stops the session's deadline and grace timers. The caller holds
// Server.mu.
func (a *attempt) stopTimers() {
	if a.deadline != nil {
		a.deadline.Stop()
	}
	for _, timer := range a.grace {
		timer.Stop()
	}
}

// lookup returns the session of an attempt, or nil.
func (s *Server) lookup(uid types.UID) *attempt {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.attempts[uid]
}

// isShutdown reports whether Shutdown has begun.
func (s *Server) isShutdown() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.shutdown
}

// newEpoch draws a session's epoch: random, and never zero, which a member
// presents before it has read one.
func newEpoch() (uint64, error) {
	var buf [8]byte
	for {
		if _, err := rand.Read(buf[:]); err != nil {
			return 0, fmt.Errorf("draw an epoch: %w", err)
		}
		if epoch := binary.BigEndian.Uint64(buf[:]); epoch != 0 {
			return epoch, nil
		}
	}
}
