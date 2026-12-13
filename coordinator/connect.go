// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package coordinator

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"slices"
	"strconv"
	"time"

	"github.com/ai-dynamo/snapshot/coordinator/session"
	"github.com/go-logr/logr"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"golang.org/x/sync/semaphore"
	"k8s.io/utils/clock"
)

// Locator finds the current coordinator address on each connection attempt.
// It must honor the context and return promptly, because NATS holds its
// connection lock during the lookup.
type Locator interface {
	Locate(context.Context) (string, error)
}

// Config is what a member needs to connect to its session.
type Config struct {
	// Locator returns the coordinator's host and port.
	Locator Locator

	// RootCAs returns the CAs that verify the coordinator's serving
	// certificate; the connection always uses TLS 1.3. It is called on every
	// connect and reconnect, so a replaced CA is trusted once the file it is
	// read from is refreshed. An error, or a nil pool, fails that handshake,
	// and the client retries it as any other failed connect.
	RootCAs func() (*x509.CertPool, error)

	// ServerName is the name the coordinator's certificate must carry.
	ServerName string

	// Attempt is the UID of the group resource, a PodGroupSnapshot or a
	// PodGroupRestore, which identifies the attempt.
	Attempt string

	// Member is the member the connection acts for.
	Member string

	// Token returns the agent's audience-scoped, projected ServiceAccount
	// token. It is called each time the client connects, so a rotated token
	// is picked up when the client reconnects.
	Token func() (string, error)

	// Log receives connection events and failures. It never includes a key,
	// a value, a barrier name or a token.
	Log logr.Logger

	// Clock times the session's deadline. It defaults to the real clock.
	Clock clock.Clock
}

// validate reports session.ErrInvalid for a Config that cannot connect.
func (c Config) validate() error {
	switch {
	case c.Locator == nil:
		return fmt.Errorf("no coordinator locator: %w", session.ErrInvalid)
	case c.ServerName == "":
		return fmt.Errorf("no coordinator TLS server name: %w", session.ErrInvalid)
	case c.RootCAs == nil:
		return fmt.Errorf("no CA source for the coordinator's certificate: %w", session.ErrInvalid)
	case c.Token == nil:
		return fmt.Errorf("no token source: %w", session.ErrInvalid)
	}
	if err := session.ValidateAttempt(c.Attempt); err != nil {
		return fmt.Errorf("attempt: %w", err)
	}
	if err := session.ValidateName(c.Member); err != nil {
		return fmt.Errorf("member: %w", err)
	}
	return nil
}

// The timing of a connection.
const (
	// reconnectWait and reconnectJitter space a client's reconnect attempts:
	// short, so a broken connection is restored well within the grace period.
	reconnectWait   = 250 * time.Millisecond
	reconnectJitter = 100 * time.Millisecond

	// attemptTimeout bounds one round trip of an operation before the session
	// sends it again: of every operation but a read, which only its caller's
	// context and a disconnect bound.
	attemptTimeout = 3 * time.Second

	// noTimeout is how long nats.go lets a JetStream request run when the
	// request carries no deadline, as only a read does: without end, where
	// nats.go would stop it after 5 s.
	noTimeout = time.Duration(math.MaxInt64)
)

// Connect connects to the coordinator as cfg.Member of the attempt cfg.Attempt,
// and reads the session's Meta. An agent connects once for each member it
// hosts. It waits while the coordinator refuses the connection, which it does
// until it holds the session and has checked the token, and reports
// session.ErrForbidden, together with ctx's error, if ctx is done before it is
// admitted. If the session is removed during the join, Connect can return
// session.ErrNotFound. If the coordinator is no longer admitting members
// when the connection breaks before reading Meta, the join is bounded by ctx.
// If the session has ended, Connect returns it with Done already closed
// and Err giving its outcome.
//
// Connect reads cfg.RootCAs once before it first connects, and returns at once
// if that fails: a CA that cannot be read when the agent starts is not waited
// for. Once Connect has read it, a failed read fails only the handshake that
// needed it, which the client retries.
func Connect(ctx context.Context, cfg Config) (Session, error) {
	s, err := connect(ctx, cfg)
	if err != nil {
		return nil, err
	}
	s.start()
	return s, nil
}

func connect(ctx context.Context, cfg Config) (*client, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if cfg.Clock == nil {
		cfg.Clock = clock.RealClock{}
	}
	s := &client{
		attempt:      cfg.Attempt,
		member:       cfg.Member,
		log:          cfg.Log.WithValues("attempt", cfg.Attempt, "member", cfg.Member),
		clock:        cfg.Clock,
		connected:    make(chan struct{}),
		watchChanged: make(chan struct{}),
		connClosed:   make(chan struct{}),
		done:         make(chan struct{}),
		wake:         make(chan struct{}),
	}
	s.life, s.endLife = context.WithCancel(context.Background())
	stop := context.AfterFunc(ctx, s.endLife)
	defer stop()
	// Only the dialer uses the address. NATS retains the stable TLS name.
	nc, err := nats.Connect("tls://"+net.JoinHostPort(cfg.ServerName, "4222"), s.options(cfg)...)
	if err != nil {
		s.endLife()
		return nil, fmt.Errorf("connect to the coordinator: %w", mapError(err))
	}
	s.nc = nc
	if err := s.join(ctx); err != nil {
		_ = s.Close()
		return nil, err
	}
	if !stop() {
		_ = s.Close()
		return nil, ctx.Err()
	}
	s.log.Info("Joined the session")
	return s, nil
}

type coordinatorDialer struct {
	life    context.Context
	locator Locator
	dialer  net.Dialer
}

func (d *coordinatorDialer) Dial(network, _ string) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(d.life, ClientConnectTimeout)
	defer cancel()
	address, err := d.locator.Locate(ctx)
	if err != nil {
		return nil, err
	}
	return d.dialer.DialContext(ctx, network, address)
}

// options returns the connection's options, which carry the session's identity
// and its connect, reconnection, and keepalive settings.
func (s *client) options(cfg Config) []nats.Option {
	return []nats.Option{
		// Both ends are ours, so neither needs anything older than TLS 1.3.
		nats.Secure(&tls.Config{ServerName: cfg.ServerName, MinVersion: tls.VersionTLS13}),
		// The coordinator expects the handshake before it sends anything.
		nats.TLSHandshakeFirst(),
		nats.SkipHostLookup(),
		nats.SetCustomDialer(&coordinatorDialer{life: s.life, locator: cfg.Locator}),
		// nats.go retries a handshake that fails here without reporting why, so
		// the client logs it. A nil pool would trust the host's CAs instead.
		nats.ClientTLSConfig(nil, func() (*x509.CertPool, error) {
			pool, err := cfg.RootCAs()
			if err == nil && pool == nil {
				err = fmt.Errorf("no CA pool for the coordinator's certificate: %w", session.ErrInvalid)
			}
			if err != nil {
				s.log.Error(err, "Reading the coordinator's CA failed; this connection attempt fails")
			}
			return pool, err
		}),
		nats.UserInfoHandler(func() (string, string) {
			if epoch := s.epoch.Load(); epoch != 0 {
				return session.UserName(s.attempt, s.member), strconv.FormatUint(epoch, 10)
			}
			return session.UserName(s.attempt, s.member), ""
		}),
		nats.TokenHandler(func() string {
			token, err := cfg.Token()
			if err != nil {
				s.log.Info("Reading the ServiceAccount token failed; the coordinator will refuse this attempt")
			}
			return token
		}),
		nats.CustomInboxPrefix(session.InboxPrefix(s.attempt, s.member)),
		// The coordinator refuses a client until it holds the session, so a
		// refusal is worth retrying, and so is a first connection that fails.
		nats.RetryOnFailedConnect(true),
		nats.IgnoreAuthErrorAbort(),
		nats.MaxReconnects(-1),
		// Nothing is buffered while reconnecting: a publish then fails at
		// once, and the session sends it again once the connection is back,
		// so a write never reports a failure and lands later.
		nats.ReconnectBufSize(-1),
		nats.ReconnectWait(reconnectWait),
		nats.ReconnectJitter(reconnectJitter, reconnectJitter),
		nats.Timeout(ClientConnectTimeout),
		nats.PingInterval(ClientPingInterval),
		nats.MaxPingsOutstanding(ClientMaxPingsOut),
		nats.ConnectHandler(func(*nats.Conn) {
			s.refused.Store(false)
			s.connect.Do(func() { close(s.connected) })
		}),
		nats.ReconnectHandler(func(*nats.Conn) {
			s.refused.Store(false)
			s.log.Info("Reconnected to the coordinator")
			s.resetControlGate()
		}),
		nats.DisconnectErrHandler(func(nc *nats.Conn, err error) {
			s.disconnected(nc)
			s.resetControlGate()
			if err != nil {
				s.log.Info("Lost the connection to the coordinator; reconnecting", "error", err.Error())
			}
		}),
		nats.ClosedHandler(func(*nats.Conn) { close(s.connClosed) }),
		nats.ReconnectErrHandler(func(_ *nats.Conn, err error) { s.noteRefusal(err) }),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			if s.noteRefusal(err) {
				return
			}
			// A refused publish names its subject, which can hold a key, so its
			// text is never logged.
			if errors.Is(err, nats.ErrPermissionViolation) {
				s.log.Info("The coordinator refused a publish or a subscription this connection is not permitted")
				return
			}
			s.log.Info("The coordinator reported an error", "error", err.Error())
		}),
	}
}

// noteRefusal remembers the refusal across later transport failures.
func (s *client) noteRefusal(err error) bool {
	if !errors.Is(err, nats.ErrAuthorization) {
		return false
	}
	if !s.refused.Swap(true) {
		s.log.Info("The coordinator refused this member; retrying")
	}
	return true
}

// connection numbers the connection the client sends over now. nats.go
// increments Reconnects after opening the TCP connection, with its lock
// held through the handshake.
func (s *client) connection() uint64 { return s.nc.Stats().Reconnects }

// disconnected interrupts requests registered on connections that broke.
// While disconnected, the first sample bounds the generations that can be
// cancelled, even if a new connection starts sending before interrupt runs.
// If connected, only generations older than the current one are interrupted.
//
// A read registered on connection N can wait on nats.go's connection lock
// and publish only after nats.go reconnects. N's disconnect can still
// cancel that read. retry sends it again on the new connection, so the
// coordinator can hold two replies. If this exceeds the pending bound, the
// coordinator can drop the slow connection and the member has its grace
// period to reconnect. No incorrect reply is returned.
func (s *client) disconnected(nc *nats.Conn) {
	before := nc.Stats().Reconnects + 1
	if nc.IsConnected() {
		before = nc.Stats().Reconnects
	}
	s.inflight.interrupt(before)
}

// join waits until the coordinator admits the connection, binds the buckets,
// reads Meta, and starts the control watch and the deadline timer.
func (s *client) join(ctx context.Context) error {
	select {
	case <-s.connected:
	case <-ctx.Done():
		// nats.go reports the first failure to ReconnectErrHandler, but can
		// leave a later handshake refusal only in LastError before first connect.
		if s.refused.Load() || errors.Is(s.nc.LastError(), nats.ErrAuthorization) {
			return fmt.Errorf("the coordinator refused the connection (%w) until: %w", session.ErrForbidden, ctx.Err())
		}
		return fmt.Errorf("connect to the coordinator: %w", ctx.Err())
	}
	js, err := jetstream.New(s.nc, jetstream.WithDefaultTimeout(noTimeout))
	if err != nil {
		return mapError(err)
	}
	// Budget the largest reply before reading Meta.
	maxPayload := min(s.nc.MaxPayload(), int64(session.MaxPayload(session.MaxValue)))
	s.budget = semaphore.NewWeighted(session.ReadBudget(maxPayload))
	s.slots = semaphore.NewWeighted(session.MaxConcurrentGets)
	err = s.joinBuckets(ctx, js)
	if errors.Is(err, net.ErrClosed) && ctx.Err() != nil {
		// The caller's cancellation also closes the connection's lifetime.
		return ctx.Err()
	}
	return err
}

var errReadmission = errors.New("the connection was admitted before its epoch was pinned")

// joinBuckets reads the control record again if the coordinator changes
// before all buckets are bound. An ended session has no data buckets.
func (s *client) joinBuckets(ctx context.Context, js jetstream.JetStream) error {
	for {
		conn := s.connection()
		ended, err := s.loadBuckets(ctx, js)
		if ctx.Err() == nil && !s.onConnection(conn) {
			continue
		}
		if errors.Is(err, errReadmission) {
			if err := ctx.Err(); err != nil {
				return err
			}
			// The replacement admitted this connection before the old epoch
			// was pinned. Reapply admission with the pinned epoch.
			if err := s.nc.ForceReconnect(); err != nil {
				return fmt.Errorf("reconnect with the session's epoch: %w", mapError(err))
			}
			continue
		}
		if err != nil {
			return err
		}
		if ended.revision != 0 && !ended.deleted {
			s.finish(session.EndedError(ended.value))
		}
		return nil
	}
}

func (s *client) loadBuckets(ctx context.Context, js jetstream.JetStream) (record, error) {
	var err error
	s.control, err = s.bind(ctx, js, session.ControlBucket(s.attempt))
	if err != nil {
		return record{}, err
	}
	var meta session.Meta
	if err := s.readJoinMeta(ctx, &meta); err != nil {
		return record{}, err
	}

	var ended record
	readEnded := latest(s.control, session.KeyEnded, &ended)
	err = s.read(ctx, controlRead(session.MaxMembers), func(ctx context.Context) error {
		ended = record{}
		return readEnded(ctx)
	})
	if err != nil && !errors.Is(err, session.ErrNotFound) {
		return record{}, err
	}
	if s.epoch.Load() != meta.Epoch && (ended.revision == 0 || ended.deleted) {
		return record{}, errReadmission
	}
	s.meta = meta
	s.ranks = make(map[string]int, len(s.meta.Members))
	for _, m := range s.meta.Members {
		s.ranks[m.ID] = m.Rank
	}
	if _, ok := s.ranks[s.member]; !ok {
		return record{}, fmt.Errorf("the session has no member %q: %w", s.member, session.ErrForbidden)
	}
	terminal := ended.revision != 0 && !ended.deleted
	buckets := make(map[string]bucket)
	s.stores = make(map[session.Namespace]*store)
	for _, ns := range session.Namespaces() {
		name, err := ns.Bucket(s.attempt)
		if err != nil {
			return record{}, err
		}
		if _, bound := buckets[name]; !terminal && !bound {
			if buckets[name], err = s.bind(ctx, js, name); err != nil {
				return record{}, err
			}
		}
		s.stores[ns] = s.newStore(ns, name, buckets[name])
	}
	return ended, nil
}

// start follows the control records and deadline once the client has bound
// all its buckets.
func (s *client) start() {
	if s.Err() != nil {
		return
	}
	s.events = newControlWatcher(s)
	s.joined = true
	s.wg.Add(2)
	go s.events.run()
	go s.expire()
}

// bind binds one of the attempt's buckets, as a key-value bucket and as the
// stream that holds it.
func (s *client) bind(ctx context.Context, js jetstream.JetStream, name string) (bucket, error) {
	var b bucket
	err := s.do(ctx, func(ctx context.Context) error {
		kv, err := js.KeyValue(ctx, name)
		if err != nil {
			return err
		}
		stream, err := js.Stream(ctx, "KV_"+name)
		if err != nil {
			return err
		}
		b = bucket{kv: kv, stream: stream, js: js}
		return nil
	})
	return b, err
}

// readJoinMeta pins the first Meta read on its own connection, before a
// disconnect can cause the reader to retry and a new join to pick another epoch.
func (s *client) readJoinMeta(ctx context.Context, meta *session.Meta) error {
	var r record
	read := latest(s.control, session.KeyMeta, &r)
	return s.retry(ctx, func(ctx context.Context) (uint64, error) {
		return s.readOnce(ctx, controlRead(session.MaxMembers), func(ctx context.Context, connection uint64) error {
			err := read(ctx)
			if errors.Is(err, session.ErrNotFound) || err == nil && r.deleted {
				return fmt.Errorf("the session has no meta: %w", session.ErrNotFound)
			}
			if err != nil {
				return err
			}
			if err := decodeMeta(r.value, meta); err != nil {
				return err
			}
			if !s.onConnection(connection) {
				return errRetry
			}
			s.epoch.CompareAndSwap(0, meta.Epoch)
			return nil
		})
	})
}

func decodeMeta(value []byte, meta *session.Meta) error {
	if err := json.Unmarshal(value, meta); err != nil {
		return fmt.Errorf("decode the session's meta: %w", err)
	}
	if meta.Epoch == 0 {
		return fmt.Errorf("the session's meta is missing an epoch: %w", session.ErrInvalid)
	}
	return nil
}

// controlRead is what a read of the control bucket of a session of members
// members takes of the connection's budget: the most its reply holds.
func controlRead(members int) readCost {
	return readCost{bytes: int64(session.ControlValueBytes(members)) + session.ReplyHeadroom}
}

// Rank implements Session.
func (s *client) Rank() int { return s.ranks[s.member] }

// Meta implements Session.
func (s *client) Meta() session.Meta {
	meta := s.meta
	meta.Members = slices.Clone(s.meta.Members)
	return meta
}
