// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package server

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"net"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ai-dynamo/snapshot/coordinator/session"
	"github.com/go-logr/logr"
	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/clock"
)

// DefaultMaxBytes is the default memory cap, which every session shares, and
// the default bound on the control buckets of every session together.
const DefaultMaxBytes = 1 << 30

// DefaultGrace is how long a member whose connection closed has to connect
// again before the coordinator fails its session with
// session.ReasonMemberFailed. A grace period starts only once the coordinator
// sees the connection close, and a client that has connected again by then
// never left its member without a connection. So what must fit within it is
// the session client noticing a dead connection and connecting again, which
// restores a connection that breaks while the agent and the coordinator keep
// running. How long the coordinator takes to notice a dead connection changes
// only how late a member that never comes back fails the attempt. It does not
// guarantee recovery from an agent restart. A restarted capture agent can
// rejoin before it records Started, if it returns within the grace period.
const DefaultGrace = 20 * time.Second

// The coordinator's side of a member's keepalive. The coordinator gives up on
// a connection whose client stops answering after serverPingInterval ×
// (serverMaxPingsOut + 1), and the member's grace period starts once it sees
// the connection close.
const (
	// serverPingInterval is how often the coordinator pings a client.
	serverPingInterval = 5 * time.Second

	// serverMaxPingsOut is how many pings the coordinator leaves unanswered
	// before it closes a client's connection.
	serverMaxPingsOut = 2
)

// The accounts of the embedded server. Members and the coordinator's own
// connection share the application account, the only one with JetStream; the
// system account carries the server's events.
const (
	appAccount    = "SNAPSHOT"
	systemAccount = "SYS"
)

// The users of the coordinator's two in-process connections. No member's user
// name, which session.UserName makes, can take either form.
const (
	coordinatorUser = "_coordinator"
	eventsUser      = "_events"
)

// The embedded server's limits beyond those Config sets.
const (
	// serverConnectionLimit bounds connections and covers the full inventory
	// when closing the members of a removed session.
	serverConnectionLimit = natsserver.DEFAULT_MAX_CONNECTIONS

	// valueHeadroom is what a bucket's maximum message size adds to its
	// maximum value, for the headers a write carries. Meta carries the exact
	// value limits, which clients enforce themselves.
	valueHeadroom = 1 << 10

	// writeDeadline is how long the server waits for a client to take what it
	// sends before dropping the client as a slow consumer, which then gets the
	// grace period to reconnect.
	writeDeadline = 10 * time.Second

	// startTimeout bounds how long the embedded server may take to start.
	startTimeout = 10 * time.Second

	// drainTimeout bounds how long Shutdown waits for members to close their
	// connections once their sessions have failed, and drainPoll is how often
	// it checks.
	drainTimeout = 2 * time.Second
	drainPoll    = 20 * time.Millisecond
)

// Config carries a Server's settings and dependencies. TLS and Authorizer are
// required.
type Config struct {
	// Host and Port are where the client listener listens. Port defaults to
	// 4222, and natsserver.RANDOM_PORT picks a free one. Only the agents need
	// to reach it, so the host must restrict who reaches the port where it
	// can, for example with a NetworkPolicy, or with a host firewall when it
	// uses the host's network.
	Host string
	Port int

	// TLS is the client listener's TLS configuration, which must serve a
	// certificate. Every new connection is served the certificate this
	// configuration returns at that moment, so a GetCertificate that follows a
	// rotated certificate, such as controller-runtime's certwatcher, rotates
	// it without restarting anything.
	// A client must begin with the TLS handshake, as the session client does:
	// the server sends nothing, its INFO line included, before it.
	TLS *tls.Config

	// Authorizer decides who may act for which member. There is no allow-all
	// default, so a server never runs unauthenticated by omission.
	Authorizer Authorizer

	// MaxBytes caps all sessions' data buckets in memory and separately caps
	// their control buckets in file storage. Each session reserves its space
	// when it opens, so one session reaching its own limit leaves the others
	// unaffected. For sessions of the same size, capacity is the smaller of
	// MaxBytes divided by their data reservation or by their control reservation.
	// MaxBytes defaults to DefaultMaxBytes. It must hold the data reservation
	// of a one-member session and the control bucket of session.MaxMembers.
	//
	// MaxBytes is not the coordinator's whole memory. The process also holds,
	// for each connection, up to session.MaxPending(MaxValue) bytes. This
	// covers both a socket write in progress and newly queued replies.
	// The process also holds,
	// for each bucket, an ingest queue of up to 128 MiB, which nats-server
	// fills with the writes it has not stored yet. Size the container's memory
	// limit for MaxBytes plus those.
	MaxBytes int64

	// MaxValue and MaxLibraryValue are the largest values of the Snapshot and
	// library buckets. They default to session.MaxValue and
	// session.MaxLibraryValue.
	MaxValue, MaxLibraryValue int

	// MaxLibraryKeys is how many keys each session's library bucket holds.
	// It defaults to session.MaxLibraryKeys.
	MaxLibraryKeys int

	// MemberBytes is the memory each member reserves in its session's Snapshot
	// bucket. The bucket always holds at least its largest record.
	// MemberBytes defaults to session.DefaultMemberBytes.
	MemberBytes int64

	// Grace is how long a member whose connection closed has to connect
	// again. It defaults to DefaultGrace.
	Grace time.Duration

	// StoreDir is the directory of the file store that holds the sessions'
	// control keys. The server owns it: New empties it, creating it if it
	// does not exist, and Shutdown removes it, so it must not be a mount
	// point. It defaults to a new directory under the temporary directory,
	// which a process that crashes leaves behind, so a host that restarts
	// names a fixed one.
	StoreDir string

	// Clock times deadlines, grace periods and logs for waiting barriers. It defaults to the real clock.
	Clock clock.WithDelayedExecution

	// Log receives the server's life, sessions opening and ending, members
	// refused, disconnected, and failed, and the embedded server's own log.
	// A waiting-barrier log names the barrier. No log includes a key, value,
	// or token. The zero Logger discards everything.
	Log logr.Logger
}

// withDefaults validates cfg and fills in its defaults.
func (cfg Config) withDefaults() (Config, error) {
	switch {
	case cfg.TLS == nil:
		return cfg, fmt.Errorf("a coordinator needs a TLS configuration: %w", session.ErrInvalid)
	case cfg.Authorizer == nil:
		return cfg, fmt.Errorf("a coordinator needs an authorizer: %w", session.ErrInvalid)
	}
	setDefault(&cfg.MaxBytes, DefaultMaxBytes)
	setDefault(&cfg.MaxValue, session.MaxValue)
	setDefault(&cfg.MaxLibraryValue, session.MaxLibraryValue)
	setDefault(&cfg.MaxLibraryKeys, session.MaxLibraryKeys)
	setDefault(&cfg.MemberBytes, session.DefaultMemberBytes)
	setDefault(&cfg.Grace, DefaultGrace)
	switch {
	case cfg.MaxBytes < 0, cfg.MaxValue < 0, cfg.MaxLibraryValue < 0, cfg.MaxLibraryKeys < 0,
		cfg.MemberBytes < 0, cfg.Grace < 0:
		return cfg, fmt.Errorf("a coordinator's limits cannot be negative: %w", session.ErrInvalid)
	case cfg.MaxValue > session.MaxValue:
		return cfg, fmt.Errorf("MaxValue must not exceed %d bytes, so concurrent reads fit the client's buffer: %w",
			session.MaxValue, session.ErrInvalid)
	case cfg.MaxLibraryValue > cfg.MaxValue:
		return cfg, fmt.Errorf("the library's largest value must not exceed the Snapshot's: %w", session.ErrInvalid)
	case cfg.MaxBytes < session.ControlBytes(session.MaxMembers):
		return cfg, fmt.Errorf("MaxBytes must be at least %d bytes, the control bucket of a session of %d members: %w",
			session.ControlBytes(session.MaxMembers), session.MaxMembers, session.ErrInvalid)
	}
	if _, _, fits := cfg.dataBytes(1); !fits {
		return cfg, fmt.Errorf("MaxBytes must hold a one-member session's data reservation: %w", session.ErrInvalid)
	}
	if cfg.Clock == nil {
		cfg.Clock = clock.RealClock{}
	}
	return cfg, nil
}

// dataBytes gives the two data reservations and whether they fit on an idle coordinator.
func (cfg Config) dataBytes(members int) (snapshot, library int64, fits bool) {
	snapshot, library, ok := session.DataBytes(members, cfg.MemberBytes,
		cfg.MaxValue+valueHeadroom, cfg.MaxLibraryValue+valueHeadroom, cfg.MaxLibraryKeys)
	return snapshot, library, ok && snapshot+library <= cfg.MaxBytes
}

// setDefault sets *v to def when it is zero.
func setDefault[T comparable](v *T, def T) {
	var zero T
	if *v == zero {
		*v = def
	}
}

// Server is the Snapshot coordinator: a NATS server with JetStream embedded in
// the process, which holds each attempt's session in three key-value buckets,
// authenticates every client, and enforces what a store lacks: the
// membership, the deadline, the grace period, and closing once every member
// has left. Package session defines the layout, limits, and permissions
// a member's connection gets.
//
// The server starts refusing every client, and admits them only once the host
// calls MarkReady. The host does so once it has tried to ensure the session of
// every unfinished attempt. A coordinator restart loses every session. A member
// that reconnects with the epoch it read from the session it joined may find
// the recreated session, with another epoch. The server then fails that
// session with session.ReasonCoordinatorLost at once, so the members that had
// not connected yet learn it too. A member that reconnects to an attempt whose
// session is not ensured yet finds no session, so its admission fails nothing.
// The server admits it read-only. The member learns session.ErrCoordinatorLost
// itself, and cannot write to the session the host ensures later. That session
// cannot commit without it.
//
// A Server is safe for concurrent use.
type Server struct {
	cfg Config
	ns  *natsserver.Server
	// storeDir is the directory of the embedded server's file store.
	storeDir string
	// token authenticates the coordinator's in-process connections. It is
	// drawn at random at startup and never leaves the process's memory.
	token   string
	account *natsserver.Account
	conn    *nats.Conn
	// connClosed is closed once conn is, by Shutdown; nats.go then delivers
	// nothing more to any watch.
	connClosed chan struct{}
	js         jetstream.JetStream
	events     *nats.Conn
	ready      atomic.Bool

	// control serializes Ensure, Remove, and Shutdown, which create and
	// delete buckets.
	control sync.Mutex

	// mu guards the fields below and every attempt's mutable state.
	mu       sync.Mutex
	attempts map[types.UID]*attempt
	shutdown bool
	wg       sync.WaitGroup
}

// New starts the embedded server, listening for clients and refusing
// them until MarkReady.
func New(cfg Config) (*Server, error) {
	cfg, err := cfg.withDefaults()
	if err != nil {
		return nil, err
	}
	token := make([]byte, 32)
	if _, err := rand.Read(token); err != nil {
		return nil, fmt.Errorf("draw the coordinator's token: %w", err)
	}
	// The control buckets live here, and nothing outlives the process.
	storeDir, err := newStoreDir(cfg.StoreDir)
	if err != nil {
		return nil, err
	}
	s := &Server{
		cfg:        cfg,
		storeDir:   storeDir,
		token:      hex.EncodeToString(token),
		connClosed: make(chan struct{}),
		attempts:   make(map[types.UID]*attempt),
	}
	if err := s.start(); err != nil {
		s.stop()
		return nil, err
	}
	s.cfg.Log.Info("Coordinator started; refusing clients until ready", "address", s.ns.Addr().String())
	return s, nil
}

// start starts the embedded server and the coordinator's own connections.
func (s *Server) start() error {
	opts := &natsserver.Options{
		ServerName: "snapshot-coordinator",
		Host:       s.cfg.Host,
		Port:       s.cfg.Port,
		// The process owns its signals.
		NoSigs: true,
		// Logs go through SetLoggerV2 below, never to standard error.
		NoLog:     true,
		TLSConfig: s.cfg.TLS,
		// The client speaks first, with its TLS handshake, so the server's INFO
		// line, which names it, never goes out in plaintext.
		TLSHandshakeFirst: true,
		MaxConn:           serverConnectionLimit,
		MaxPayload:        int32(session.MaxPayload(s.cfg.MaxValue)),
		MaxPending:        session.MaxPending(s.cfg.MaxValue),
		WriteDeadline:     writeDeadline,
		PingInterval:      serverPingInterval,
		MaxPingsOut:       serverMaxPingsOut,
		JetStream:         true,
		// Memory holds the data buckets and file storage the control buckets,
		// and each has its own limit: a full memory cap leaves file storage
		// writable.
		JetStreamMaxMemory:     s.cfg.MaxBytes,
		JetStreamMaxStore:      s.cfg.MaxBytes,
		StoreDir:               s.storeDir,
		DisableJetStreamBanner: true,
		Accounts: []*natsserver.Account{
			natsserver.NewAccount(appAccount), natsserver.NewAccount(systemAccount),
		},
		SystemAccount:              systemAccount,
		CustomClientAuthentication: authenticator{s},
	}
	ns, err := natsserver.NewServer(opts)
	if err != nil {
		return fmt.Errorf("configure the embedded server: %w", err)
	}
	ns.SetLoggerV2(natsLogger{s.cfg.Log.WithName("nats")}, false, false, false)
	s.ns = ns
	ns.Start()
	if !ns.ReadyForConnections(startTimeout) {
		return errors.New("the embedded server did not start")
	}
	if s.account, err = ns.LookupAccount(appAccount); err != nil {
		return fmt.Errorf("look up the application account: %w", err)
	}
	if err := s.account.EnableJetStream(nil, nil); err != nil {
		return fmt.Errorf("enable JetStream: %w", err)
	}
	if s.conn, err = s.connect(coordinatorUser,
		nats.ClosedHandler(func(*nats.Conn) { close(s.connClosed) })); err != nil {
		return err
	}
	if s.js, err = jetstream.New(s.conn); err != nil {
		return fmt.Errorf("open JetStream: %w", err)
	}
	if s.events, err = s.connect(eventsUser); err != nil {
		return err
	}
	return s.followConnections()
}

// connect opens one of the coordinator's in-process connections.
func (s *Server) connect(user string, opts ...nats.Option) (*nats.Conn, error) {
	nc, err := nats.Connect("", append([]nats.Option{nats.InProcessServer(s.ns), nats.UserInfo(user, ""),
		nats.Token(s.token), nats.Name(user), nats.ErrorHandler(s.natsError)}, opts...)...)
	if err != nil {
		return nil, fmt.Errorf("open the coordinator's %s connection: %w", user, err)
	}
	return nc, nil
}

// natsError logs an error that nats.go reports on one of the coordinator's
// own connections, such as a watch whose consumer it could not recreate,
// which it would otherwise print to standard error. A refused publish or
// subscription names its subject, which can hold a key, so its text is never
// logged.
func (s *Server) natsError(_ *nats.Conn, _ *nats.Subscription, err error) {
	if errors.Is(err, nats.ErrPermissionViolation) {
		s.cfg.Log.Info("The embedded server refused a publish or a subscription of the coordinator's")
		return
	}
	s.cfg.Log.Error(err, "A connection of the coordinator's reported an error")
}

// MarkReady starts admitting clients. The host calls it once it has tried to
// ensure the session of every unfinished attempt; see Server.
func (s *Server) MarkReady() {
	s.mu.Lock()
	becameReady := !s.shutdown && !s.ready.Swap(true)
	s.mu.Unlock()
	if becameReady {
		s.cfg.Log.Info("Coordinator ready; admitting clients")
	}
}

// Ready reports whether the coordinator admits clients: from MarkReady until
// Shutdown begins. The host reports its readiness from it, through its own
// health endpoint, not by probing the client listener, which accepts
// connections from New on and refuses every client until MarkReady. A probe
// that connects and closes before the TLS handshake also makes the embedded
// server log an error.
func (s *Server) Ready() bool { return s.ready.Load() }

// Addr returns the address the client listener listens on.
func (s *Server) Addr() net.Addr { return s.ns.Addr() }

// Shutdown ends the coordinator, when its host stops serving: it fails every
// open session with session.ReasonCoordinatorLost, waits briefly, within ctx,
// for the members to learn it and close their connections, then shuts the
// embedded server down, which closes every connection left. A member that
// missed the failure learns the same from the next coordinator, through the
// epoch. Ensure and Remove fail afterwards, and shutting down again does
// nothing.
func (s *Server) Shutdown(ctx context.Context) error {
	s.control.Lock()
	defer s.control.Unlock()
	s.mu.Lock()
	if s.shutdown {
		s.mu.Unlock()
		return nil
	}
	s.shutdown = true
	attempts := slices.Collect(maps.Values(s.attempts))
	s.mu.Unlock()
	s.ready.Store(false)

	var errs []error
	for _, a := range attempts {
		if err := s.endWith(ctx, a, []byte(session.ReasonCoordinatorLost)); err != nil && !ended(err) {
			errs = append(errs, fmt.Errorf("fail attempt %s: %w", a.spec.UID, err))
		}
	}
	s.awaitMembers(ctx)
	for _, a := range attempts {
		s.discard(a)
	}
	s.stop()
	s.cfg.Log.Info("Coordinator shut down")
	return errors.Join(errs...)
}

// awaitMembers waits until no member is connected, for at most drainTimeout.
// A client closes its connection once its session has ended.
func (s *Server) awaitMembers(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, drainTimeout)
	defer cancel()
	ticker := time.NewTicker(drainPoll)
	defer ticker.Stop()
	// The coordinator's own connection is the account's last.
	for s.account.NumLocalConnections() > 1 {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// stop closes the coordinator's connections, shuts the embedded server down,
// waits for everything the server started, and removes the store directory.
func (s *Server) stop() {
	if s.events != nil {
		s.events.Close()
	}
	if s.conn != nil {
		s.conn.Close()
	}
	if s.ns != nil {
		s.ns.Shutdown()
		s.ns.WaitForShutdown()
	}
	s.wg.Wait()
	if err := os.RemoveAll(s.storeDir); err != nil {
		s.cfg.Log.Error(err, "Removing the store directory failed", "directory", s.storeDir)
	}
}
