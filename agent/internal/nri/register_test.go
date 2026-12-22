// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nri

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/containerd/nri/pkg/api"
	"github.com/containerd/nri/pkg/net/multiplex"
	"github.com/containerd/ttrpc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeRuntime is the runtime's side of one plugin connection.
type fakeRuntime struct {
	nriVersion string
	registered chan struct{}
}

func (r *fakeRuntime) RegisterPlugin(context.Context, *api.RegisterPluginRequest) (*api.Empty, error) {
	close(r.registered)
	return &api.Empty{}, nil
}

func (r *fakeRuntime) UpdateContainers(context.Context, *api.UpdateContainersRequest) (*api.UpdateContainersResponse, error) {
	return &api.UpdateContainersResponse{}, nil
}

// serve answers the registration on conn and then configures the plugin.
func (r *fakeRuntime) serve(ctx context.Context, conn net.Conn) error {
	mux := multiplex.Multiplex(conn)
	listener, err := mux.Listen(multiplex.RuntimeServiceConn)
	if err != nil {
		return err
	}
	server, err := ttrpc.NewServer()
	if err != nil {
		return err
	}
	api.RegisterRuntimeService(server, r)
	go func() { _ = server.Serve(ctx, listener) }()

	pluginConn, err := mux.Open(multiplex.PluginServiceConn)
	if err != nil {
		return err
	}
	select {
	case <-r.registered:
	case <-ctx.Done():
		return ctx.Err()
	}
	_, err = api.NewPluginClient(ttrpc.NewClient(pluginConn)).Configure(ctx, &api.ConfigureRequest{
		RuntimeName: "containerd", RuntimeVersion: "v2.2.1", NRIVersion: r.nriVersion,
		RegistrationTimeout: 5000, RequestTimeout: 2000,
	})
	return err
}

// listenNRI makes p register on a socket that the test answers.
func listenNRI(t *testing.T, p *Plugin) net.Listener {
	t.Helper()
	// A socket path has a limit of about 100 bytes, and t.TempDir can exceed it.
	dir, err := os.MkdirTemp("", "nri")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	p.socketPath = filepath.Join(dir, "nri.sock")
	listener, err := net.Listen("unix", p.socketPath)
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	return listener
}

// The NRI library gives up on a registration after 5 s, so this test takes as
// long. The runtime accepts the first connection and never answers it.
func TestStartRetriesARegistrationThatTimedOut(t *testing.T) {
	t.Parallel()
	p, _ := testPlugin(t, &fakeRestorer{})
	listener := listenNRI(t, p)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)

	var connections atomic.Int32
	configured := make(chan error, 1)
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			t.Cleanup(func() { _ = conn.Close() })
			if connections.Add(1) == 2 {
				configured <- (&fakeRuntime{nriVersion: "v0.11.0", registered: make(chan struct{})}).serve(ctx, conn)
			}
		}
	}()

	require.NoError(t, p.Start(ctx))

	assert.Equal(t, int32(2), connections.Load())
	require.NoError(t, <-configured)
	select {
	case <-p.closed:
		t.Fatal("closing the first connection must not end the registered plugin")
	default:
	}
	p.stub.Stop()
}

// The listener's backlog accepts the connection, and nothing answers it. The
// agent exits on ErrNoAnswer.
func TestStartFailsWhenTheRuntimeNeverAnswers(t *testing.T) {
	t.Parallel()
	p, _ := testPlugin(t, &fakeRestorer{})
	p.registerTimeout = 100 * time.Millisecond
	listenNRI(t, p)

	require.ErrorIs(t, p.Start(context.Background()), ErrNoAnswer)
}

// A shutdown during the registration is not a runtime that never answers.
func TestStartStopsOnShutdown(t *testing.T) {
	t.Parallel()
	p, _ := testPlugin(t, &fakeRestorer{})
	listenNRI(t, p)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	t.Cleanup(cancel)

	err := p.Start(ctx)

	require.Error(t, err)
	assert.NotErrorIs(t, err, ErrNoAnswer)
}

// A runtime too old for the restore proxy answers, so the agent keeps running
// without the proxy.
func TestStartFailsAtOnceOnAnOldRuntime(t *testing.T) {
	t.Parallel()
	p, _ := testPlugin(t, &fakeRestorer{})
	listener := listenNRI(t, p)
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	t.Cleanup(cancel)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		t.Cleanup(func() { _ = conn.Close() })
		_ = (&fakeRuntime{nriVersion: "v0.8.0", registered: make(chan struct{})}).serve(ctx, conn)
	}()

	err := p.Start(ctx)

	require.ErrorContains(t, err, "ignores the restore proxy command")
	assert.NotErrorIs(t, err, ErrNoAnswer)
	assert.NoError(t, ctx.Err(), "fails at once, without waiting")
}
