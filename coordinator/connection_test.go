// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package coordinator

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ai-dynamo/snapshot/coordinator/internal/testcert"
	"github.com/ai-dynamo/snapshot/coordinator/server"
	"github.com/ai-dynamo/snapshot/coordinator/session"
	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/types"
)

type transportAuthorizer struct{}

func (transportAuthorizer) AuthorizeMember(context.Context, types.UID, string, string) error {
	return nil
}

func (transportAuthorizer) AuthorizeLostSessionReconnect(context.Context, string) error {
	return nil
}

type transportLocator struct {
	address atomic.Pointer[string]
	stalled chan struct{}
	stopped chan error
}

func (l *transportLocator) Locate(ctx context.Context) (string, error) {
	if addr := l.address.Load(); addr != nil {
		return *addr, nil
	}
	select {
	case l.stalled <- struct{}{}:
	default:
	}
	<-ctx.Done()
	select {
	case l.stopped <- ctx.Err():
	default:
	}
	return "", ctx.Err()
}

func (l *transportLocator) pointTo(srv *server.Server) {
	address := srv.Addr().String()
	l.address.Store(&address)
}

func transportServer(t *testing.T, cert tls.Certificate) *server.Server {
	t.Helper()
	srv, err := server.New(server.Config{
		Host: "127.0.0.1", Port: natsserver.RANDOM_PORT, Authorizer: transportAuthorizer{},
		TLS: &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13},
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		require.NoError(t, srv.Shutdown(ctx))
	})
	srv.MarkReady()
	return srv
}

type transportFixture struct {
	spec    server.Spec
	cert    tls.Certificate
	client  *client
	locator *transportLocator
}

func transportClient(t *testing.T, ctx context.Context) transportFixture {
	t.Helper()
	roots, cert := testcert.New(t)
	srv := transportServer(t, cert)
	spec := server.Spec{
		UID: "test-attempt", Deadline: time.Now().Add(time.Hour),
		Members: []session.Member{{ID: "member", Rank: 0}},
	}
	require.NoError(t, srv.Ensure(ctx, spec))
	locator := &transportLocator{stalled: make(chan struct{}, 1), stopped: make(chan error, 1)}
	locator.pointTo(srv)
	s, err := connect(ctx, Config{Locator: locator, ServerName: "localhost",
		RootCAs: func() (*x509.CertPool, error) { return roots, nil },
		Attempt: string(spec.UID), Member: spec.Members[0].ID,
		Token: func() (string, error) { return "test-token", nil },
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	return transportFixture{spec: spec, cert: cert, client: s, locator: locator}
}

// receive waits for a synchronization event, using the test context only as a
// watchdog.
func receive[T any](t *testing.T, ctx context.Context, ch <-chan T) T {
	t.Helper()
	select {
	case result := <-ch:
		return result
	case <-ctx.Done():
		t.Fatal(ctx.Err())
		var zero T
		return zero
	}
}

type heldControl struct {
	jetstream.KeyValue
	ctx             context.Context
	write, send     chan struct{}
	replay, deliver chan struct{}
	puts, watches   atomic.Int32
}

func (b *heldControl) Put(ctx context.Context, key string, value []byte) (uint64, error) {
	if b.puts.Add(1) != 1 {
		return b.KeyValue.Put(ctx, key, value)
	}
	close(b.write)
	select {
	case <-b.send:
	case <-b.ctx.Done():
		return 0, b.ctx.Err()
	}
	// The production race occurs inside nats.go, after it checked ctx and
	// before publishing. The fresh context simulates that accepted send.
	return b.KeyValue.Put(b.ctx, key, value)
}

func (b *heldControl) WatchFiltered(ctx context.Context, keys []string, opts ...jetstream.WatchOpt) (
	jetstream.KeyWatcher, error,
) {
	if b.watches.Add(1) == 2 {
		close(b.replay)
		select {
		case <-b.deliver:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return b.KeyValue.WatchFiltered(ctx, keys, opts...)
}

// TestLeaveCrossingReconnectToEndedSession proves an older write can reach
// the replacement connection during replay, and the server rejects it.
func TestLeaveCrossingReconnectToEndedSession(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	f := transportClient(t, ctx)
	s := f.client
	control := &heldControl{
		KeyValue: s.control.kv, ctx: ctx,
		write: make(chan struct{}), send: make(chan struct{}),
		replay: make(chan struct{}), deliver: make(chan struct{}),
	}
	s.control.kv = control
	s.start()
	rejected := make(chan error, 1)
	s.nc.SetErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
		if errors.Is(err, nats.ErrPermissionViolation) {
			select {
			case rejected <- err:
			default:
			}
		}
	})
	done := make(chan error, 1)
	go func() { done <- s.Leave(ctx) }()
	receive(t, ctx, control.write)

	replacement := transportServer(t, f.cert)
	require.NoError(t, replacement.EnsureEnded(ctx, f.spec, session.ReasonCoordinatorLost))
	f.locator.pointTo(replacement)
	require.NoError(t, s.nc.ForceReconnect())
	receive(t, ctx, control.replay)
	close(control.send)
	require.ErrorContains(t, receive(t, ctx, rejected), "left.member")
	close(control.deliver)
	require.ErrorIs(t, receive(t, ctx, done), session.ErrCoordinatorLost)
	require.ErrorIs(t, s.Err(), session.ErrCoordinatorLost)
	require.EqualValues(t, 1, control.puts.Load())
}

type heldGet struct {
	jetstream.Stream
	reply   chan struct{}
	deliver chan struct{}
	reads   atomic.Int32
}

func (b *heldGet) GetLastMsgForSubject(ctx context.Context, subject string) (*jetstream.RawStreamMsg, error) {
	msg, err := b.Stream.GetLastMsgForSubject(ctx, subject)
	if b.reads.Add(1) == 1 {
		close(b.reply)
		<-b.deliver
	}
	return msg, err
}

// TestGetDiscardsReplyAcrossReconnect holds a successful reply from the old
// connection until the new connection has replayed, then checks Get retries.
func TestGetDiscardsReplyAcrossReconnect(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	f := transportClient(t, ctx)
	s := f.client
	st := s.Snapshot().(*store)
	reply := &heldGet{Stream: st.b.stream, reply: make(chan struct{}), deliver: make(chan struct{})}
	st.b.stream = reply
	s.start()
	t.Cleanup(func() {
		select {
		case <-reply.deliver:
		default:
			close(reply.deliver)
		}
	})
	require.NoError(t, st.Insert(ctx, "key", []byte("old")))
	done := make(chan error, 1)
	go func() {
		got, err := st.Get(ctx, "key", 0)
		if err == nil && string(got) != "new" {
			err = errors.New("Get returned the reply from the old connection")
		}
		done <- err
	}()
	receive(t, ctx, reply.reply)
	// Model a delayed disconnect callback. The connection number must
	// invalidate a successful reply even without a cancellation signal.
	s.nc.SetDisconnectErrHandler(nil)
	require.NoError(t, s.nc.ForceReconnect())
	_, err := s.readyConnection(ctx)
	require.NoError(t, err)
	key, err := st.key("key")
	require.NoError(t, err)
	_, err = st.b.kv.Put(ctx, key, []byte("new"))
	require.NoError(t, err)
	close(reply.deliver)
	require.NoError(t, receive(t, ctx, done))
	require.EqualValues(t, 2, reply.reads.Load())
}

// TestCloseCancelsLocator checks Close while NATS holds its connection lock
// waiting on a reconnect address.
func TestCloseCancelsLocator(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	f := transportClient(t, ctx)
	s := f.client
	s.start()
	_, err := s.readyConnection(ctx)
	require.NoError(t, err)
	f.locator.address.Store(nil)
	require.NoError(t, s.nc.ForceReconnect())
	receive(t, ctx, f.locator.stalled)
	done := make(chan error, 1)
	go func() { done <- s.Close() }()
	require.NoError(t, receive(t, ctx, done))
	require.ErrorIs(t, receive(t, ctx, f.locator.stopped), context.Canceled)
	require.NoError(t, s.Err())
}

type delayedDataBind struct {
	jetstream.JetStream
	bucket  string
	started chan struct{}
	resume  chan struct{}
	held    bool
}

func (b *delayedDataBind) KeyValue(ctx context.Context, name string) (jetstream.KeyValue, error) {
	if name == b.bucket && !b.held {
		b.held = true
		close(b.started)
		select {
		case <-b.resume:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return b.JetStream.KeyValue(ctx, name)
}

// TestJoinAcrossCoordinatorRestart checks that a join reads the replacement
// outcome even when the old coordinator's Meta looked live.
func TestJoinAcrossCoordinatorRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	f := transportClient(t, ctx)
	s := f.client
	s.rejoining.Store(false)
	js, err := jetstream.New(s.nc, jetstream.WithDefaultTimeout(noTimeout))
	require.NoError(t, err)
	bind := &delayedDataBind{
		JetStream: js, bucket: session.SnapshotBucket(s.attempt),
		started: make(chan struct{}), resume: make(chan struct{}),
	}
	result := make(chan error, 1)
	go func() { result <- s.joinBuckets(ctx, bind) }()
	receive(t, ctx, bind.started)

	replacement := transportServer(t, f.cert)
	require.NoError(t, replacement.EnsureEnded(ctx, f.spec, session.ReasonCoordinatorLost))
	reconnected := s.nc.StatusChanged(nats.CONNECTED)
	f.locator.pointTo(replacement)
	require.NoError(t, s.nc.ForceReconnect())
	receive(t, ctx, reconnected)
	close(bind.resume)
	require.NoError(t, receive(t, ctx, result))
	require.ErrorIs(t, s.Err(), session.ErrCoordinatorLost)
}

type endBeforeLeaveReply struct {
	jetstream.KeyValue
	ended <-chan struct{}
}

func (kv endBeforeLeaveReply) Put(ctx context.Context, key string, value []byte) (uint64, error) {
	// Deliver the write but hold its reply until the watch records the end.
	_, _ = kv.KeyValue.Put(ctx, key, value)
	select {
	case <-kv.ended:
		return 0, nats.ErrConnectionClosed
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

// TestLeaveThatClosesTheSession checks that the last Leave succeeds even if
// the session's outcome reaches the member before its write's reply.
func TestLeaveThatClosesTheSession(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	s := transportClient(t, ctx).client
	s.control.kv = endBeforeLeaveReply{KeyValue: s.control.kv, ended: s.Done()}
	s.start()
	require.NoError(t, s.Leave(ctx))
	require.ErrorIs(t, s.Err(), session.ErrClosed)
}
