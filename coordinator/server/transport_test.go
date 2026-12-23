// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package server

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"net"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/ai-dynamo/snapshot/coordinator"
	"github.com/ai-dynamo/snapshot/coordinator/internal/testclock"
	"github.com/ai-dynamo/snapshot/coordinator/session"
	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"
)

// TestDisconnectAfterAuthentication checks the event used to release a
// connection's admission even when CONNECT processing rejects its protocol.
func TestDisconnectAfterAuthentication(t *testing.T) {
	h := newHarness(t)
	events, err := h.srv.events.SubscribeSync("$SYS.ACCOUNT." + appAccount + ".DISCONNECT")
	require.NoError(t, err)
	require.NoError(t, h.srv.events.FlushWithContext(testclock.Within(t)))

	t.Run("connected member closes", func(t *testing.T) {
		spec := h.sub(t).ensure(1)
		member := spec.Members[0].ID
		nc, err := h.dial(spec, member, agentToken, false)
		require.NoError(t, err)
		t.Cleanup(nc.Close)
		id, err := nc.GetClientID()
		require.NoError(t, err)
		nc.Close()

		requireDisconnect(t, events, id, session.UserName(string(spec.UID), member))
	})

	t.Run("protocol rejected after authentication", func(t *testing.T) {
		ctx := testclock.Within(t)
		deadline, _ := ctx.Deadline()
		spec := h.sub(t).ensure(1)
		user := session.UserName(string(spec.UID), spec.Members[0].ID)
		dialer := tls.Dialer{Config: &tls.Config{
			RootCAs: h.ca, ServerName: "localhost", MinVersion: tls.VersionTLS13,
		}}
		conn, err := dialer.DialContext(ctx, "tcp", h.srv.Addr().String())
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })
		require.NoError(t, conn.SetDeadline(deadline))

		reader := bufio.NewReader(conn)
		info, err := reader.ReadString('\n')
		require.NoError(t, err)
		body, ok := strings.CutPrefix(info, "INFO ")
		require.True(t, ok)
		var client struct {
			ID uint64 `json:"client_id"`
		}
		require.NoError(t, json.Unmarshal([]byte(body), &client))
		require.NotZero(t, client.ID)

		opts, err := json.Marshal(natsserver.ClientOpts{
			Username: user, Token: agentToken, Protocol: natsserver.ClientProtoInfo + 1,
		})
		require.NoError(t, err)
		_, err = fmt.Fprintf(conn, "CONNECT %s\r\n", opts)
		require.NoError(t, err)
		reply, err := reader.ReadString('\n')
		require.NoError(t, err)
		require.Contains(t, reply, natsserver.ErrBadClientProtocol.Error())

		requireDisconnect(t, events, client.ID, user)
	})
}

func requireDisconnect(t *testing.T, events *nats.Subscription, id uint64, user string) {
	t.Helper()
	msg, err := events.NextMsgWithContext(testclock.Within(t))
	require.NoError(t, err, "client %d must emit DISCONNECT after authentication", id)
	var event natsserver.DisconnectEventMsg
	require.NoError(t, json.Unmarshal(msg.Data, &event))
	require.Equal(t, id, event.Client.ID)
	require.Equal(t, user, event.Client.User)
}

// switchingDialer follows the replacement address while NATS retains its URL.
type switchingDialer struct {
	address atomic.Value
	dialer  net.Dialer
}

func (d *switchingDialer) Dial(network, _ string) (net.Conn, error) {
	return d.dialer.Dial(network, d.address.Load().(string))
}

// Locate supplies the same address to the production client's dialer.
func (d *switchingDialer) Locate(context.Context) (string, error) {
	return d.address.Load().(string), nil
}

// TestReplayWithoutMeta reconnects into a control bucket that exists before
// its Meta write, while the replacement has no registered session.
func TestReplayWithoutMeta(t *testing.T) {
	h := newHarness(t)
	ctx := testclock.Within(t)
	spec := h.ensure(1)
	locator := &switchingDialer{}
	locator.address.Store(h.srv.Addr().String())
	client, err := coordinator.Connect(ctx, coordinator.Config{
		Locator: locator, ServerName: "localhost", Clock: h.clock,
		RootCAs: func() (*x509.CertPool, error) { return h.ca, nil },
		Token:   func() (string, error) { return agentToken, nil },
		Attempt: string(spec.UID), Member: spec.Members[0].ID,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Close()) })

	replacement, err := New(h.cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, replacement.Shutdown(testclock.Within(t))) })
	buckets, _ := replacement.bucketSpecs(spec)
	_, err = replacement.createBucket(ctx, buckets[0])
	require.NoError(t, err)
	replacement.MarkReady()
	locator.address.Store(replacement.Addr().String())
	h.srv.disconnectAttemptMembers(spec.UID)
	select {
	case <-client.Done():
		require.ErrorIs(t, client.Err(), session.ErrCoordinatorLost)
	case <-ctx.Done():
		t.Fatal("replay without Meta did not end the session")
	}
}

// TestTLSFirstReconnectUsesCustomDialer checks that an admitted member
// reconnects through the dialer and invokes the callback on the new server.
func TestTLSFirstReconnectUsesCustomDialer(t *testing.T) {
	h := newHarness(t)
	spec := h.ensure(1)
	replacement, err := New(h.cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, replacement.Shutdown(testclock.Within(t))) })
	require.NotEqual(t, h.srv.Addr().String(), replacement.Addr().String())
	require.NoError(t, replacement.Ensure(testclock.Within(t), spec))
	replacement.MarkReady()

	dialer := &switchingDialer{dialer: net.Dialer{Timeout: AuthorizeTimeout}}
	dialer.address.Store(h.srv.Addr().String())
	reconnected := make(chan string, 1)
	nc, err := h.dial(spec, spec.Members[0].ID, agentToken, false,
		func(opts *nats.Options) error {
			opts.AllowReconnect = true
			return nil
		},
		nats.SetCustomDialer(dialer),
		nats.ReconnectHandler(func(nc *nats.Conn) { reconnected <- nc.ConnectedServerId() }),
	)
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	require.Equal(t, h.srv.ns.ID(), nc.ConnectedServerId())
	clientID, err := nc.GetClientID()
	require.NoError(t, err)
	dialer.address.Store(replacement.Addr().String())
	require.NoError(t, h.srv.ns.DisconnectClientByID(clientID))

	select {
	case serverID := <-reconnected:
		require.Equal(t, replacement.ns.ID(), serverID)
	case <-testclock.Within(t).Done():
		t.Fatal("member did not reconnect to the replacement coordinator")
	}
	require.NoError(t, nc.FlushWithContext(testclock.Within(t)))
}
