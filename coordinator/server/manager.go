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

	"github.com/ai-dynamo/snapshot/coordinator/session"
	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go/jetstream"
	"k8s.io/apimachinery/pkg/types"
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

	// Deadline bounds the whole attempt, counted from the resource's creation.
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

// Ensure opens a session unless the coordinator already holds it. An expired
// or oversized attempt opens already ended, with only a control bucket.
// The host must never ensure a UID again after removing it from this Server.
func (s *Server) Ensure(ctx context.Context, spec Spec) error {
	return s.ensure(ctx, spec, "")
}

// EnsureEnded opens a session with only its control bucket and an outcome
// already recorded, unless the coordinator already holds that session.
// An expired session opens with DeadlineExceeded. The same lifecycle rule
// applies as for [Server.Ensure].
func (s *Server) EnsureEnded(ctx context.Context, spec Spec, reason string) error {
	if err := session.ValidateReason(reason); err != nil {
		return err
	}
	return s.ensure(ctx, spec, reason)
}

func (s *Server) ensure(ctx context.Context, spec Spec, reason string) error {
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
	if err := s.cleanBuckets(ctx, spec.UID, s.removing[spec.UID]); err != nil {
		return fmt.Errorf("clean up attempt %s before opening its session: %w", spec.UID, err)
	}
	buckets, fits := s.bucketSpecs(spec)
	switch {
	case !spec.Deadline.After(s.cfg.Clock.Now()):
		reason = session.ReasonDeadlineExceeded
	case reason != "":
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

	s.cfg.Log.Info("Session opened", "attempt", spec.UID, "members", len(a.members))
	if reason != "" {
		a.recordOutcome([]byte(reason))
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.attempts[spec.UID] = a
	if !a.hasOutcomeLocked() {
		a.armDeadlineLocked()
	}
	return nil
}

// create opens the control bucket first. It records a terminal session's end
// there, or opens the data buckets and starts the watch for a live session.
// On failure it deletes the buckets even if ctx has ended.
func (s *Server) create(
	ctx context.Context, spec Spec, buckets []bucketSpec, reason string,
) (_ *hostedSession, err error) {
	epoch, err := newEpoch()
	if err != nil {
		return nil, err
	}
	a := newHostedSession(s, spec, epoch)
	meta, err := json.Marshal(session.Meta{
		Members:         a.members,
		Epoch:           epoch,
		Deadline:        spec.Deadline,
		MaxValue:        s.cfg.MaxValue,
		MaxLibraryValue: s.cfg.MaxLibraryValue,
	})
	if err != nil {
		return nil, fmt.Errorf("encode meta: %w", err)
	}
	a.buckets = []string{buckets[0].name}
	defer func() {
		if err == nil {
			return
		}
		a.cancel()
		rollback, done := context.WithTimeout(context.WithoutCancel(ctx), tryTimeout)
		defer done()
		if err := s.cleanBuckets(rollback, spec.UID, a.buckets); err != nil {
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
		if err = a.publishEnd(ctx, []byte(reason)); err != nil {
			return nil, fmt.Errorf("write ended: %w", err)
		}
		return a, nil
	}
	for _, b := range buckets[1:] {
		a.buckets = append(a.buckets, b.name)
		if _, err = s.createBucket(ctx, b); err != nil {
			return nil, err
		}
	}
	if err = a.follow(ctx); err != nil {
		return nil, err
	}
	return a, nil
}

// newEpoch draws a nonzero epoch for a new session.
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
		maxBytes:     ControlBytes(members),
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

// deleteBucket treats a missing bucket as already deleted.
func (s *Server) deleteBucket(ctx context.Context, name string) error {
	err := s.js.DeleteKeyValue(ctx, name)
	if errors.Is(err, jetstream.ErrBucketNotFound) || errors.Is(err, jetstream.ErrStreamNotFound) {
		return nil
	}
	return err
}

// cleanBuckets keeps track of exactly the buckets still awaiting deletion.
// The caller holds control.
func (s *Server) cleanBuckets(ctx context.Context, uid types.UID, names []string) error {
	var failed []string
	var errs []error
	for _, name := range names {
		if err := s.deleteBucket(ctx, name); err != nil {
			failed = append(failed, name)
			errs = append(errs, fmt.Errorf("delete bucket %s: %w", name, err))
		}
	}
	if len(failed) == 0 {
		delete(s.removing, uid)
	} else {
		s.removing[uid] = failed
	}
	return errors.Join(errs...)
}

// Remove ends an open session with DeadlineExceeded at or after its deadline,
// or Cancelled before it. It deletes the control bucket before forgetting the
// session and disconnecting its members. The next call retries failed deletions.
func (s *Server) Remove(ctx context.Context, uid types.UID) error {
	s.control.Lock()
	defer s.control.Unlock()
	if s.isShutdown() {
		return errShutdown
	}
	if a := s.lookup(uid); a != nil {
		reason := session.ReasonCancelled
		if !s.cfg.Clock.Now().Before(a.spec.Deadline) {
			reason = session.ReasonDeadlineExceeded
		}
		if err := a.end(ctx, []byte(reason)); err != nil && !ended(err) {
			s.cfg.Log.Error(err, "Ending a session before removing it failed", "attempt", uid, "reason", reason)
		}
		if err := s.deleteBucket(ctx, session.ControlBucket(string(uid))); err != nil {
			return fmt.Errorf("remove attempt %s: %w", uid, err)
		}
		s.mu.Lock()
		delete(s.attempts, uid)
		a.stopLocked()
		s.mu.Unlock()
		s.cfg.Log.Info("Session removed", "attempt", uid)
		s.disconnectAttemptMembers(uid)
		s.removing[uid] = a.buckets[1:]
	}
	if err := s.cleanBuckets(ctx, uid, s.removing[uid]); err != nil {
		return fmt.Errorf("remove attempt %s: %w", uid, err)
	}
	return nil
}

// disconnectAttemptMembers closes the authenticated members' connections.
// A connection can already be in use when its CONNECT event is still pending.
func (s *Server) disconnectAttemptMembers(uid types.UID) {
	// List after forgetting the attempt so a reconnect cannot join it. With
	// these fixed options the pinned server returns no error, so log it only.
	conns, err := s.ns.Connz(&natsserver.ConnzOptions{
		Account: appAccount, Username: true, Limit: serverConnectionLimit,
	})
	if err != nil {
		s.cfg.Log.Error(err, "Failed to list the removed session's connections", "attempt", uid)
		return
	}
	for _, conn := range conns.Conns {
		if attempt, _, ok := session.ParseUserName(conn.AuthorizedUser); ok && attempt == string(uid) {
			// The member may have disconnected since the snapshot.
			_ = s.ns.DisconnectClientByID(conn.Cid)
		}
	}
}

// lookup returns the session of an attempt, or nil.
func (s *Server) lookup(uid types.UID) *hostedSession {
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

// FailUncommitted fails the session of an attempt with reason, which must be a
// valid condition reason, unless every member has arrived at
// session.BarrierAdmitted, which commits the attempt. The host fails a session
// this way before the commit when its group resource's deletion has started
// or one of its members has failed. It reads the control stream's sequence
// before the arrivals. An intervening write makes it read again before
// recording the end. A commit recorded first keeps the session open. Once
// FailUncommitted has seen the commit, it leaves the session open, even if an
// arrival is deleted. A cancellation at or after the deadline is recorded as
// DeadlineExceeded. It returns nil once the session has ended, however it
// ended, and when it leaves a committed session open. It reports
// session.ErrNotFound for an attempt with no session.
func (s *Server) FailUncommitted(ctx context.Context, uid types.UID, reason string) error {
	ctx, cancel := context.WithTimeout(ctx, tryTimeout)
	defer cancel()
	if err := session.ValidateReason(reason); err != nil {
		return err
	}
	if s.isShutdown() {
		return errShutdown
	}
	a := s.lookup(uid)
	if a == nil {
		return fmt.Errorf("attempt %s: %w", uid, session.ErrNotFound)
	}
	return a.failUncommitted(ctx, reason)
}

// SessionState is what the coordinator holds of an attempt.
type SessionState uint8

const (
	SessionAbsent SessionState = iota
	SessionLive
	SessionEnded
)

// State returns the session state. A session is ended once the coordinator
// records its outcome or observes a member's outcome in the control stream.
func (s *Server) State(uid types.UID) SessionState {
	s.mu.Lock()
	defer s.mu.Unlock()
	a := s.attempts[uid]
	switch {
	case a == nil:
		return SessionAbsent
	case a.hasOutcomeLocked():
		return SessionEnded
	default:
		return SessionLive
	}
}
