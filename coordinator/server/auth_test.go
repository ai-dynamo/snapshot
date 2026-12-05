// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package server

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/ai-dynamo/snapshot/coordinator/internal/testclock"
	"github.com/ai-dynamo/snapshot/coordinator/session"
	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
	"k8s.io/apimachinery/pkg/types"
)

// pending is how long a test watches a call to check that it has not returned.
const pending = 300 * time.Millisecond

// redialWait spaces connectLater's attempts.
const redialWait = 50 * time.Millisecond

// connectLater keeps dialing as a member in the background, as the client does
// while the coordinator refuses it, until the coordinator admits it. It
// reports the last refusal if the test's wait ends first.
func connectLater(h *harness, spec Spec, member int) <-chan error {
	ctx := testclock.Within(h.t)
	out := make(chan error, 1)
	go func() {
		for {
			nc, err := h.dial(spec, spec.Members[member].ID, agentToken, false)
			if err == nil {
				nc.Close()
				out <- nil
				return
			}
			select {
			case <-ctx.Done():
				out <- err
				return
			case <-time.After(redialWait):
			}
		}
	}()
	return out
}

// requireNoGrace checks that no member of spec has a grace period running.
func (h *harness) requireNoGrace(spec Spec) {
	h.t.Helper()
	time.Sleep(pending)
	h.srv.mu.Lock()
	defer h.srv.mu.Unlock()
	assert.Empty(h.t, h.srv.attempts[spec.UID].grace)
}

// requirePending fails the test if the call has returned.
func requirePending(t *testing.T, call <-chan error) {
	t.Helper()
	select {
	case err := <-call:
		t.Fatalf("the call returned early: %v", err)
	case <-time.After(pending):
	}
}

// TestAuthentication covers who the coordinator admits.
func TestAuthentication(t *testing.T) {
	h := newHarness(t)

	for _, refusal := range []error{ErrUnauthenticated, ErrPermissionDenied} {
		t.Run("refuses a member the Authorizer refuses with "+refusal.Error(), func(t *testing.T) {
			h := h.sub(t)
			spec := h.ensure(1)
			h.auth.fail(refusal)
			defer h.auth.fail(nil)
			_, err := h.dial(spec, spec.Members[0].ID, agentToken, false)
			require.ErrorIs(t, err, nats.ErrAuthorization)
		})
	}

	for _, transient := range []error{ErrUnavailable, session.ErrNotFound, errors.New("outside the contract")} {
		t.Run("admits a member once the Authorizer recovers from "+transient.Error(), func(t *testing.T) {
			h := h.sub(t)
			spec := h.ensure(1)
			h.auth.fail(transient)
			defer h.auth.fail(nil)
			connected := connectLater(h, spec, 0)
			requirePending(t, connected)
			h.auth.fail(nil)
			require.NoError(t, <-connected)
		})
	}

	t.Run("refuses a token the Authorizer does not know", func(t *testing.T) {
		h := h.sub(t)
		spec := h.ensure(1)
		_, err := h.dial(spec, spec.Members[0].ID, "stolen", false)
		require.ErrorIs(t, err, nats.ErrAuthorization)
	})

	t.Run("logs the Authorizer's refusals at Info only for a member of a session", func(t *testing.T) {
		h := h.sub(t)
		held, unheld := h.ensure(1), h.spec(1)
		for _, spec := range []Spec{held, unheld} {
			_, err := h.dial(spec, spec.Members[0].ID, "stolen", true)
			require.ErrorIs(t, err, nats.ErrAuthorization)
		}
		const refused = `"msg"="Refused a member the Authorizer refused"`
		h.awaitLog(held, `"level"=0 `+refused, time.Second)
		h.awaitLog(unheld, `"level"=1 `+refused, time.Second)
	})

	t.Run("refuses a client no session could admit without asking the Authorizer", func(t *testing.T) {
		h := h.sub(t)
		spec := h.ensure(1)
		asked := h.auth.calls.Load()
		_, err := h.dial(spec, "stranger", agentToken, true)
		require.ErrorIs(t, err, nats.ErrAuthorization, "a client that is not a member")
		_, err = h.dial(h.spec(1), "member-0", agentToken, false)
		require.ErrorIs(t, err, nats.ErrAuthorization, "a client joining an attempt with no session")
		assert.Equal(t, asked, h.auth.calls.Load(), "the Authorizer must not be asked")
	})

	t.Run("admits a member reconnecting to no session, which finds no bucket", func(t *testing.T) {
		h := h.sub(t)
		spec := h.spec(1)
		refused := make(chan error, 1)
		nc, err := h.dial(spec, spec.Members[0].ID, agentToken, true,
			nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
				if errors.Is(err, nats.ErrPermissionViolation) {
					select {
					case refused <- err:
					default:
					}
				}
			}))
		require.NoError(t, err)
		defer nc.Close()
		js, err := jetstream.New(nc)
		require.NoError(t, err)
		bucket := session.ControlBucket(string(spec.UID))
		_, err = js.KeyValue(testclock.Within(t), bucket)
		require.ErrorIs(t, err, jetstream.ErrBucketNotFound)
		subject := session.Subject(bucket, session.LeftKey(spec.Members[0].ID))
		require.NoError(t, nc.Publish(subject, nil))
		requireViolation(t, refused, `Publish to "`+subject+`"`)
	})

	t.Run("tells the Authorizer whether the coordinator holds the session", func(t *testing.T) {
		h := h.sub(t)
		spec := h.ensure(1)
		h.raw(spec, 0)
		assert.True(t, h.auth.held.Load(), "a member of a session the coordinator holds")
		unheld := h.spec(1)
		nc, err := h.dial(unheld, unheld.Members[0].ID, agentToken, true)
		require.NoError(t, err)
		nc.Close()
		assert.False(t, h.auth.held.Load(), "a member reconnecting to a session the coordinator lost")
	})

	t.Run("admits a member of a removed session, whatever its placement, so it learns the session is gone",
		func(t *testing.T) {
			h := h.sub(t)
			spec := h.ensure(1)
			h.raw(spec, 0)
			require.NoError(t, h.srv.Remove(testclock.Within(t), spec.UID))
			// The group resource is gone, so the Authorizer does not place the
			// member. A held session still needs its placement, which a lagging
			// cache may not show yet.
			h.auth.unplace(true)
			defer h.auth.unplace(false)
			nc, err := h.dial(spec, spec.Members[0].ID, agentToken, true)
			require.NoError(t, err)
			defer nc.Close()
			js, err := jetstream.New(nc)
			require.NoError(t, err)
			_, err = js.KeyValue(testclock.Within(t), session.ControlBucket(string(spec.UID)))
			require.ErrorIs(t, err, jetstream.ErrBucketNotFound, "the member must reach the coordinator to learn that")
		})

	t.Run("refuses a member of a held session while its placement is unknown", func(t *testing.T) {
		h := h.sub(t)
		spec := h.ensure(1)
		h.auth.unplace(true)
		defer h.auth.unplace(false)
		connected := connectLater(h, spec, 0)
		requirePending(t, connected)
		h.auth.unplace(false)
		require.NoError(t, <-connected)
	})

	t.Run("a refused client starts no grace period for the member it names", func(t *testing.T) {
		h := h.sub(t)
		spec := h.ensure(1)
		h.raw(spec, 0)
		_, err := h.dial(spec, spec.Members[0].ID, "stolen", false)
		require.ErrorIs(t, err, nats.ErrAuthorization)
		h.requireNoGrace(spec)
	})

	t.Run("admits a member once its attempt has a session", func(t *testing.T) {
		h := h.sub(t)
		spec := h.spec(1)
		connected := connectLater(h, spec, 0)
		requirePending(t, connected)
		require.NoError(t, h.srv.Ensure(testclock.Within(t), spec))
		require.NoError(t, <-connected)
	})
}

func TestSessionAppearsDuringAuthorization(t *testing.T) {
	auth := &appearingSessionAuthorizer{lookups: make(chan bool, 2)}
	h := newHarness(t, func(cfg *Config) { cfg.Authorizer = auth })
	spec := h.spec(1)
	auth.srv, auth.spec = h.srv, spec
	nc, err := h.dial(spec, spec.Members[0].ID, agentToken, true)
	if nc != nil {
		defer nc.Close()
	}
	require.ErrorIs(t, err, nats.ErrAuthorization, "placement was not checked for the session that appeared")
	assert.False(t, <-auth.lookups)
	nc, err = h.dial(spec, spec.Members[0].ID, agentToken, true)
	if nc != nil {
		defer nc.Close()
	}
	require.ErrorIs(t, err, nats.ErrAuthorization, "a retry must check placement")
	assert.True(t, <-auth.lookups)
}

type appearingSessionAuthorizer struct {
	srv     *Server
	spec    Spec
	lookups chan bool
}

func (a *appearingSessionAuthorizer) AuthorizeMember(context.Context, types.UID, string, string) error {
	a.lookups <- true
	return ErrPermissionDenied
}

func (a *appearingSessionAuthorizer) AuthorizeLostSessionReconnect(ctx context.Context, _ string) error {
	a.lookups <- false
	return a.srv.Ensure(ctx, a.spec)
}

// TestSessionEndsDuringAuthorization checks the live-to-ended permission
// transition without changing the UID or registry entry.
func TestSessionEndsDuringAuthorization(t *testing.T) {
	auth := &endingSessionAuthorizer{}
	h := newHarness(t, func(cfg *Config) { cfg.Authorizer = auth })
	auth.session = h.srv.lookup(h.ensure(1).UID)
	requireReadOnlyEnd(t, h, auth.session.spec, 0)
}

type endingSessionAuthorizer struct {
	testAuthorizer
	session *hostedSession
}

func (a *endingSessionAuthorizer) AuthorizeMember(ctx context.Context, _ types.UID, _, _ string) error {
	err := a.session.end(ctx, []byte(session.ReasonRefused))
	if ended(err) {
		return nil
	}
	return err
}

// TestAdmissionObservesEndBeforeWatch checks the durable outcome before a
// new member can get write permissions.
func TestAdmissionObservesEndBeforeWatch(t *testing.T) {
	h := newHarness(t)
	ctx := testclock.Within(t)
	spec := h.spec(2)
	updates := make(chan jetstream.KeyValueEntry)
	h.srv.js = &controlledWatchStartup{
		JetStream: h.srv.js, bucket: session.ControlBucket(string(spec.UID)), updates: updates,
	}
	require.NoError(t, h.srv.Ensure(ctx, spec))
	member := h.wireMember(spec, 0)
	_, err := member.control.Create(ctx, session.KeyEnded, []byte(session.ReasonRefused))
	require.NoError(t, err)

	a := h.srv.lookup(spec.UID)
	h.srv.mu.Lock()
	observed := a.outcome
	h.srv.mu.Unlock()
	require.NoError(t, observed, "the watch has not observed the terminal record")
	requireReadOnlyEnd(t, h, spec, 1)
}

// requireReadOnlyEnd checks that this handshake can read the recorded end but
// cannot write a departure.
func requireReadOnlyEnd(t *testing.T, h *harness, spec Spec, member int) {
	t.Helper()
	ctx := testclock.Within(t)
	nc, denied := h.raw(spec, member)
	js, err := jetstream.New(nc)
	require.NoError(t, err)
	bucket := session.ControlBucket(string(spec.UID))
	control, err := js.KeyValue(ctx, bucket)
	require.NoError(t, err)
	entry, err := control.Get(ctx, session.KeyEnded)
	require.NoError(t, err)
	assert.Equal(t, session.ReasonRefused, string(entry.Value()))

	subject := session.Subject(bucket, session.LeftKey(spec.Members[member].ID))
	require.NoError(t, nc.Publish(subject, nil))
	select {
	case err := <-denied:
		require.ErrorIs(t, err, nats.ErrPermissionViolation)
	case <-ctx.Done():
		t.Fatal("read-only admission permitted a write")
	}
}

// TestReadiness covers the gate: until MarkReady, every client is refused, and
// the Authorizer is not even asked, and Ready reports it, until Shutdown.
func TestReadiness(t *testing.T) {
	ignore := goleak.IgnoreCurrent()
	t.Cleanup(func() { goleak.VerifyNone(t, ignore) })
	h := startHarness(t)
	spec := h.ensure(1)
	connected := connectLater(h, spec, 0)
	requirePending(t, connected)
	assert.Zero(t, h.auth.calls.Load(), "the Authorizer must not be asked before the coordinator is ready")
	assert.False(t, h.srv.Ready())
	h.srv.MarkReady()
	require.NoError(t, <-connected)
	assert.True(t, h.srv.Ready())
	require.NoError(t, h.srv.Shutdown(testclock.Within(t)))
	assert.False(t, h.srv.Ready(), "a coordinator that shut down is not ready")
}

// TestInternalToken checks that the coordinator's own token admits nothing
// over the network: only an in-process pipe may present it.
func TestInternalToken(t *testing.T) {
	h := newHarness(t)
	for _, tt := range []struct {
		name   string
		user   string
		token  string
		remote net.Addr
		want   bool
	}{
		{"the coordinator's connection", coordinatorUser, h.srv.token, pipeAddr{}, true},
		{"the events connection", eventsUser, h.srv.token, pipeAddr{}, true},
		{"the token over TCP", coordinatorUser, h.srv.token, &net.TCPAddr{IP: net.IPv4(10, 0, 0, 1)}, false},
		{"another token", coordinatorUser, "guess", pipeAddr{}, false},
		{"another user", "admin", h.srv.token, pipeAddr{}, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := &fakeClient{opts: natsserver.ClientOpts{Username: tt.user, Token: tt.token}, remote: tt.remote}
			_, ok := h.srv.internal(c, &c.opts)
			assert.Equal(t, tt.want, ok)
		})
	}
}

// pipeAddr is the address of an in-process connection.
type pipeAddr struct{}

func (pipeAddr) Network() string { return "pipe" }
func (pipeAddr) String() string  { return "pipe" }

// fakeClient is a client as the authentication hook sees it.
type fakeClient struct {
	opts   natsserver.ClientOpts
	remote net.Addr
}

func (c *fakeClient) GetOpts() *natsserver.ClientOpts             { return &c.opts }
func (c *fakeClient) GetTLSConnectionState() *tls.ConnectionState { return nil }
func (c *fakeClient) RegisterUser(*natsserver.User)               {}
func (c *fakeClient) RemoteAddress() net.Addr                     { return c.remote }
func (c *fakeClient) GetNonce() []byte                            { return nil }
func (c *fakeClient) Kind() int                                   { return natsserver.CLIENT }
func (c *fakeClient) GetID() uint64                               { return 1 }
