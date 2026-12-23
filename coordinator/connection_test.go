// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package coordinator

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ai-dynamo/snapshot/coordinator/internal/testcert"
	"github.com/ai-dynamo/snapshot/coordinator/internal/testclock"
	"github.com/ai-dynamo/snapshot/coordinator/internal/testlog"
	"github.com/ai-dynamo/snapshot/coordinator/server"
	"github.com/ai-dynamo/snapshot/coordinator/session"
	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/semaphore"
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
	roots   *x509.CertPool
	client  *client
	locator *transportLocator
}

func transportClient(t *testing.T, ctx context.Context, peers ...session.Member) transportFixture {
	t.Helper()
	roots, cert := testcert.New(t)
	srv := transportServer(t, cert)
	spec := server.Spec{
		UID: "test-attempt", Deadline: time.Now().Add(time.Hour),
		Members: append([]session.Member{{ID: "member", Rank: 0}}, peers...),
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
	return transportFixture{spec: spec, cert: cert, roots: roots, client: s, locator: locator}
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

// TestLeaveCrossingReconnectToReplacement proves an older write can reach
// the replacement connection during replay, and the server rejects it.
func TestLeaveCrossingReconnectToReplacement(t *testing.T) {
	for _, tt := range []struct {
		name, reason string
		ended        bool
	}{
		{name: "live", reason: session.ReasonCoordinatorLost},
		{name: "ended", reason: session.ReasonDeadlineExceeded, ended: true},
	} {
		t.Run(tt.name, func(t *testing.T) { leaveCrossingReconnect(t, tt.ended, tt.reason) })
	}
}

func leaveCrossingReconnect(t *testing.T, ended bool, reason string) {
	t.Helper()
	ctx := testclock.Within(t)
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
	if ended {
		require.NoError(t, replacement.EnsureEnded(ctx, f.spec, reason))
	} else {
		require.NoError(t, replacement.Ensure(ctx, f.spec))
	}
	f.locator.pointTo(replacement)
	require.NoError(t, s.nc.ForceReconnect())
	receive(t, ctx, control.replay)
	close(control.send)
	require.ErrorContains(t, receive(t, ctx, rejected), "left.member")
	fresh := make(chan error, 1)
	waiting := &observedWait{Context: ctx, waiting: make(chan struct{})}
	go func() { fresh <- s.Leave(waiting) }()
	receive(t, ctx, waiting.waiting)

	close(control.deliver)
	want := &session.AbortError{Reason: reason}
	require.ErrorIs(t, receive(t, ctx, done), want)
	require.ErrorIs(t, receive(t, ctx, fresh), want)
	require.ErrorIs(t, s.Err(), want)
	require.EqualValues(t, 1, control.puts.Load())
	kv := f.rawControl(t, ctx, replacement, f.spec.Members[0].ID)
	_, err := kv.Get(ctx, session.LeftKey(f.spec.Members[0].ID))
	require.ErrorIs(t, err, jetstream.ErrKeyNotFound)
}

// observedWait marks when a new operation selects on its caller's context
// while waiting for replay.
type observedWait struct {
	context.Context
	waiting chan struct{}
	once    sync.Once
}

func (c *observedWait) Done() <-chan struct{} {
	c.once.Do(func() { close(c.waiting) })
	return c.Context.Done()
}

// rawControl accesses another coordinator's control bucket through a new
// member connection, so assertions inspect the stored records.
func (f transportFixture) rawControl(
	t *testing.T, ctx context.Context, srv *server.Server, member string,
) jetstream.KeyValue {
	t.Helper()
	nc, err := nats.Connect("tls://"+srv.Addr().String(),
		nats.Secure(&tls.Config{RootCAs: f.roots, ServerName: "localhost", MinVersion: tls.VersionTLS13}),
		nats.TLSHandshakeFirst(), nats.NoReconnect(), nats.Token("test-token"),
		nats.UserInfo(session.UserName(string(f.spec.UID), member), ""),
		nats.CustomInboxPrefix(session.InboxPrefix(string(f.spec.UID), member)))
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	require.NoError(t, err)
	kv, err := js.KeyValue(ctx, session.ControlBucket(string(f.spec.UID)))
	require.NoError(t, err)
	return kv
}

// TestReplayAfterReadOnlyAdmission checks the absent-to-live race. The old
// connection has read-only permissions before the replacement exists.
func TestReplayAfterReadOnlyAdmission(t *testing.T) {
	ctx := testclock.Within(t)
	f := transportClient(t, ctx, session.Member{ID: "peer", Rank: 1})
	s := f.client
	control := &heldControl{
		KeyValue: s.control.kv, ctx: ctx,
		write: make(chan struct{}), send: make(chan struct{}),
		replay: make(chan struct{}), deliver: make(chan struct{}),
	}
	s.control.kv = control
	s.start()
	barrier := make(chan error, 1)
	go func() { barrier <- s.Barrier(ctx, "ready") }()
	require.Eventually(t, func() bool {
		_, err := control.KeyValue.Get(ctx, session.BarrierKey("ready", s.member))
		return err == nil
	}, 5*time.Second, 5*time.Millisecond)
	leave := make(chan error, 1)
	go func() { leave <- s.Leave(ctx) }()
	receive(t, ctx, control.write)

	replacement := transportServer(t, f.cert)
	f.locator.pointTo(replacement)
	require.NoError(t, s.nc.ForceReconnect())
	receive(t, ctx, control.replay)
	require.NoError(t, replacement.Ensure(ctx, f.spec))
	var kv jetstream.KeyValue
	for _, m := range f.spec.Members {
		kv = f.rawControl(t, ctx, replacement, m.ID)
		_, err := kv.Create(ctx, session.BarrierKey("ready", m.ID), nil)
		require.NoError(t, err)
	}
	rejected := make(chan error, 1)
	s.nc.SetErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
		select {
		case rejected <- err:
		default:
		}
	})
	close(control.send)
	require.ErrorIs(t, receive(t, ctx, rejected), nats.ErrPermissionViolation)
	close(control.deliver)
	require.ErrorIs(t, receive(t, ctx, barrier), session.ErrCoordinatorLost)
	require.ErrorIs(t, receive(t, ctx, leave), session.ErrCoordinatorLost)
	require.ErrorIs(t, s.Err(), session.ErrCoordinatorLost)
	_, err := kv.Get(ctx, session.LeftKey(s.member))
	require.ErrorIs(t, err, jetstream.ErrKeyNotFound)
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

// A canceled GetTo can leave its lookup running. That lookup and a consumer
// together occupy both delivery slots until one of them finishes.
func TestCanceledGetToKeepsItsSlotUntilTheReplyArrives(t *testing.T) {
	ctx := testclock.Within(t)
	s := transportClient(t, ctx).client
	st := s.CuInterpose().(*store)
	reply := &heldGet{Stream: st.b.stream, reply: make(chan struct{}), deliver: make(chan struct{})}
	st.b.stream = reply
	s.start()
	require.NoError(t, st.Insert(ctx, "key", []byte("value")))

	deliver := sync.OnceFunc(func() { close(reply.deliver) })
	defer deliver()
	abandoned, cancel := context.WithCancel(ctx)
	defer cancel()
	first := make(chan error, 1)
	go func() {
		first <- st.GetTo(abandoned, "key", 0, func([]byte) { t.Error("delivered the abandoned reply") })
	}()
	receive(t, ctx, reply.reply)
	cancel()
	require.ErrorIs(t, receive(t, ctx, first), context.Canceled)

	holding := make(chan struct{})
	hold, release := context.WithCancel(ctx)
	defer release()
	second := make(chan error, 1)
	go func() {
		second <- st.GetTo(ctx, "key", 0, func([]byte) {
			close(holding)
			<-hold.Done()
		})
	}()
	receive(t, ctx, holding)

	probe, stop := context.WithTimeout(ctx, pending)
	defer stop()
	err := st.GetTo(probe, "key", 0, func([]byte) { t.Error("delivered a third value") })
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.EqualValues(t, 2, reply.reads.Load(), "the third lookup must wait before fetching")

	// Releasing just the abandoned reply must make room for the next lookup.
	deliver()
	var got []byte
	require.NoError(t, st.GetTo(ctx, "key", 0, func(value []byte) { got = value }))
	require.Equal(t, []byte("value"), got)
	release()
	require.NoError(t, receive(t, ctx, second))
}

// TestGetDiscardsReplyAcrossReconnect holds a successful reply from the old
// connection until the new connection has replayed, then checks Get retries.
func TestGetDiscardsReplyAcrossReconnect(t *testing.T) {
	ctx := testclock.Within(t)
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

// TestLateDisconnectLeavesNewReadInFlight runs the old disconnect callback
// after a new connection has replayed and sent a read.
func TestLateDisconnectLeavesNewReadInFlight(t *testing.T) {
	ctx := testclock.Within(t)
	f := transportClient(t, ctx)
	s := f.client
	s.budget = semaphore.NewWeighted(1)
	s.start()
	s.nc.SetDisconnectErrHandler(nil)
	require.NoError(t, s.nc.ForceReconnect())
	require.Eventually(t, func() bool { return s.connection() > 0 }, time.Second, time.Millisecond)

	started := make(chan context.Context, 1)
	deliver := make(chan struct{})
	defer close(deliver)
	done := make(chan error, 1)
	go func() {
		done <- s.read(ctx, readCost{bytes: 1}, func(readCtx context.Context) error {
			started <- readCtx
			select {
			case <-deliver:
				return nil
			case <-readCtx.Done():
				return readCtx.Err()
			}
		})
	}()

	readCtx := receive(t, ctx, started)
	s.disconnected(s.nc)
	require.NoError(t, readCtx.Err())
	require.False(t, s.budget.TryAcquire(1), "the read still reserves its reply bytes")
	// Deliver by sending, leaving the deferred close to unblock the read on
	// an assertion failure.
	select {
	case deliver <- struct{}{}:
	case <-ctx.Done():
		t.Fatal("the read did not wait for its reply")
	}
	require.NoError(t, receive(t, ctx, done))
	require.True(t, s.budget.TryAcquire(1))
	s.budget.Release(1)
}

// TestTokenProviderErrorIsNotLogged checks that the token callback reports
// the failure without printing the provider's error.
func TestTokenProviderErrorIsNotLogged(t *testing.T) {
	logs := &testlog.Recorder{}
	s := &client{attempt: "attempt", member: "member", log: logs.Logger(0)}
	opts := nats.GetDefaultOptions()
	for _, option := range s.options(Config{
		RootCAs: func() (*x509.CertPool, error) { return x509.NewCertPool(), nil },
		Token:   func() (string, error) { return "", errors.New("a provider error containing a fake token") },
	}) {
		require.NoError(t, option(&opts))
	}
	require.Empty(t, opts.TokenHandler())
	require.Len(t, logs.All(), 1)
	require.Contains(t, logs.All()[0], "Reading the ServiceAccount token failed")
	require.NotContains(t, logs.All()[0], "fake token")
}

// TestCloseCancelsLocator checks Close while NATS holds its connection lock
// waiting on a reconnect address.
func TestCloseCancelsLocator(t *testing.T) {
	ctx := testclock.Within(t)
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

// TestConnectJoinCancellation cancels a join that has obtained admission but
// is still reading from the connection.
func TestConnectJoinCancellation(t *testing.T) {
	watchdog := testclock.Within(t)
	f := transportClient(t, watchdog)
	s := f.client
	ctx, cancel := context.WithCancel(watchdog)
	defer cancel()
	stop := context.AfterFunc(ctx, s.endLife)
	defer stop()

	f.locator.address.Store(nil)
	require.NoError(t, s.nc.ForceReconnect())
	receive(t, watchdog, f.locator.stalled)
	result := make(chan error, 1)
	go func() { result <- s.join(ctx) }()
	awaitNATSLock(t, "(*client).join", "(*Conn).MaxPayload")

	cancel()
	require.ErrorIs(t, receive(t, watchdog, result), context.Canceled)
}

// awaitNATSLock identifies a client operation already inside a NATS call.
// The library does not expose its connection mutex.
func awaitNATSLock(t *testing.T, clientCall, natsCall string) {
	t.Helper()
	stack := make([]byte, 128<<10)
	require.Eventually(t, func() bool {
		n := runtime.Stack(stack, true)
		for _, goroutine := range strings.Split(string(stack[:n]), "\n\n") {
			if strings.Contains(goroutine, clientCall) && strings.Contains(goroutine, natsCall) {
				return true
			}
		}
		return false
	}, time.Second, time.Millisecond, "the operation must be waiting on NATS")
}

// TestGateResetDoesNotWaitForDial holds the NATS lock in the dialer while an
// operation checks the old gate. Reset can proceed before the dial ends.
func TestGateResetDoesNotWaitForDial(t *testing.T) {
	ctx := testclock.Within(t)
	f := transportClient(t, ctx)
	s := f.client
	s.start()
	_, err := s.readyConnection(ctx)
	require.NoError(t, err)

	// Leave the old replay visible until the blocked operation reaches NATS.
	s.nc.SetDisconnectErrHandler(nil)
	f.locator.address.Store(nil)
	require.NoError(t, s.nc.ForceReconnect())
	receive(t, ctx, f.locator.stalled)
	waiting := make(chan struct{})
	go func() {
		defer close(waiting)
		_, _ = s.readyConnection(ctx)
	}()
	defer func() {
		s.endLife()
		receive(t, ctx, waiting)
	}()

	awaitNATSLock(t, "(*client).readyConnection", "(*Conn).IsReconnecting")

	reset := make(chan struct{})
	go func() {
		s.resetControlGate()
		close(reset)
	}()
	receive(t, ctx, reset)
	select {
	case <-f.locator.stopped:
		t.Fatal("reset waited for the dial to end")
	default:
	}
}

type delayedJoinRead struct {
	jetstream.JetStream
	ctx     context.Context
	bucket  string
	subject string
	started chan struct{}
	held    atomic.Bool
}

func (b *delayedJoinRead) KeyValue(ctx context.Context, name string) (jetstream.KeyValue, error) {
	if name == b.bucket {
		if err := b.pause(ctx); err != nil {
			return nil, err
		}
	}
	return b.JetStream.KeyValue(ctx, name)
}

func (b *delayedJoinRead) Stream(ctx context.Context, name string) (jetstream.Stream, error) {
	stream, err := b.JetStream.Stream(ctx, name)
	if err != nil {
		return nil, err
	}
	return &delayedJoinStream{Stream: stream, gate: b}, nil
}

func (b *delayedJoinRead) pause(ctx context.Context) error {
	if !b.held.CompareAndSwap(false, true) {
		return nil
	}
	close(b.started)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-b.ctx.Done():
		return b.ctx.Err()
	}
}

type delayedJoinStream struct {
	jetstream.Stream
	gate *delayedJoinRead
}

func (s *delayedJoinStream) GetLastMsgForSubject(
	ctx context.Context, subject string,
) (*jetstream.RawStreamMsg, error) {
	if subject == s.gate.subject {
		if err := s.gate.pause(ctx); err != nil {
			return nil, err
		}
	}
	return s.Stream.GetLastMsgForSubject(ctx, subject)
}

// TestJoinAcrossCoordinatorRestart verifies the pinned epoch across an
// interrupted first join, including a connection admitted before the pin.
func TestJoinAcrossCoordinatorRestart(t *testing.T) {
	for _, tt := range []struct {
		name, reason   string
		ended, latePin bool
	}{
		{name: "outcome read with a live replacement", reason: session.ReasonCoordinatorLost},
		{name: "data bind with an ended replacement", reason: session.ReasonDeadlineExceeded, ended: true},
		{name: "admitted before the pin", reason: session.ReasonCoordinatorLost, latePin: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testclock.Within(t)
			f := transportClient(t, ctx)
			s := f.client
			oldEpoch := s.epoch.Swap(0)
			js, err := jetstream.New(s.nc, jetstream.WithDefaultTimeout(noTimeout))
			require.NoError(t, err)
			replacement := transportServer(t, f.cert)
			if tt.ended {
				require.NoError(t, replacement.EnsureEnded(ctx, f.spec, tt.reason))
			} else {
				require.NoError(t, replacement.Ensure(ctx, f.spec))
			}

			if tt.latePin {
				f.reconnectTo(t, ctx, replacement)
				kv := f.rawControl(t, ctx, replacement, s.member)
				_, err := kv.Get(ctx, session.KeyEnded)
				require.ErrorIs(t, err, jetstream.ErrKeyNotFound)
				s.epoch.Store(oldEpoch)
				require.NoError(t, s.joinBuckets(ctx, js))
			} else {
				read := &delayedJoinRead{JetStream: js, ctx: ctx, started: make(chan struct{})}
				if tt.ended {
					read.bucket = session.SnapshotBucket(s.attempt)
				} else {
					read.subject = session.Subject(session.ControlBucket(s.attempt), session.KeyEnded)
				}
				result := make(chan error, 1)
				go func() { result <- s.joinBuckets(ctx, read) }()
				receive(t, ctx, read.started)
				require.Equal(t, oldEpoch, s.epoch.Load())
				f.reconnectTo(t, ctx, replacement)
				require.NoError(t, receive(t, ctx, result))
			}
			require.ErrorIs(t, s.Err(), &session.AbortError{Reason: tt.reason})
			require.Equal(t, oldEpoch, s.epoch.Load())
			f.requireEnd(t, ctx, replacement, tt.reason)
		})
	}
}

func (f transportFixture) reconnectTo(t *testing.T, ctx context.Context, replacement *server.Server) {
	t.Helper()
	reconnected := f.client.nc.StatusChanged(nats.CONNECTED)
	f.locator.pointTo(replacement)
	require.NoError(t, f.client.nc.ForceReconnect())
	receive(t, ctx, reconnected)
}

func (f transportFixture) requireEnd(t *testing.T, ctx context.Context, srv *server.Server, reason string) {
	t.Helper()
	kv := f.rawControl(t, ctx, srv, f.client.member)
	ended, err := kv.Get(ctx, session.KeyEnded)
	require.NoError(t, err)
	require.Equal(t, reason, string(ended.Value()))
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
	ctx := testclock.Within(t)
	s := transportClient(t, ctx).client
	s.control.kv = endBeforeLeaveReply{KeyValue: s.control.kv, ended: s.Done()}
	s.start()
	require.NoError(t, s.Leave(ctx))
	require.ErrorIs(t, s.Err(), session.ErrClosed)
}
