// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//go:build snapshot_e2e

package coordinator

import (
	"context"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"flag"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ai-dynamo/snapshot/coordinator/session"
)

var (
	e2eCoordinator = flag.String("coordinator", "", "coordinator address in the cluster")
	e2eServerName  = flag.String("server-name", "", "coordinator TLS server name")
	e2eAttempt     = flag.String("attempt", "", "UID of a two-member PodGroupSnapshot")
)

type e2eAddress string

func (a e2eAddress) Locate(context.Context) (string, error) { return string(a), nil }

// TestKubernetesCoordinatorTokens runs inside the unprivileged probe Pod.
func TestKubernetesCoordinatorTokens(t *testing.T) {
	require.NotEmpty(t, *e2eAttempt, "run this test through the Python pod group suite")
	const tokenPath = "/var/run/coordinator-tokens/token"
	readToken := func(path string) (string, error) {
		data, err := os.ReadFile(path)
		return strings.TrimSpace(string(data)), err
	}
	original, err := readToken(tokenPath)
	require.NoError(t, err)
	expires := projectedTokenExpiry(t, original)

	var readRotatedToken atomic.Bool
	cfg := Config{
		Locator:    e2eAddress(*e2eCoordinator),
		ServerName: *e2eServerName,
		RootCAs: func() (*x509.CertPool, error) {
			data, err := os.ReadFile("/var/run/coordinator-ca/ca.crt")
			if err != nil {
				return nil, err
			}
			pool := x509.NewCertPool()
			pool.AppendCertsFromPEM(data)
			return pool, nil
		},
		Attempt: *e2eAttempt,
		Member:  "0",
		Token: func() (string, error) {
			token, err := readToken(tokenPath)
			if err == nil && token != original {
				readRotatedToken.Store(true)
			}
			return token, err
		},
	}
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	t.Cleanup(cancel)
	s, err := connect(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })
	s.start()
	require.Equal(t, 0, s.Rank())
	require.Len(t, s.Meta().Members, 2)
	require.NoError(t, s.Snapshot().Insert(ctx, "token-rotation", []byte("before reconnect")))

	t.Run("wrong node", func(t *testing.T) {
		wrong := cfg
		wrong.Member = "1"
		requireCoordinatorRefusal(t, wrong)
	})
	t.Run("wrong audience", func(t *testing.T) {
		wrong := cfg
		wrong.Token = func() (string, error) {
			return readToken("/var/run/coordinator-tokens/wrong-audience")
		}
		requireCoordinatorRefusal(t, wrong)
	})
	t.Run("rotation", func(t *testing.T) {
		t.Log("Waiting for the kubelet to rotate the projected token")
		require.Eventually(t, func() bool {
			current, err := readToken(tokenPath)
			return err == nil && current != original
		}, time.Until(expires), time.Second, "kubelet did not rotate the token before expiry")

		require.NoError(t, s.nc.ForceReconnect())
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		value, err := s.Snapshot().Get(ctx, "token-rotation", 0)
		require.NoError(t, err)
		require.Equal(t, "before reconnect", string(value))
		require.True(t, readRotatedToken.Load(), "reconnect did not read the rotated token")
	})
	t.Run("expired token", func(t *testing.T) {
		// Wait for the signed expiry rather than making a second token or changing
		// the cluster clock. Keep the good connection open for this check.
		timer := time.NewTimer(time.Until(expires.Add(time.Second)))
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-s.Done():
			t.Fatalf("session ended before the original token expired: %v", s.Err())
		}
		expired := cfg
		expired.Token = func() (string, error) { return original, nil }
		requireCoordinatorRefusal(t, expired)
	})
}

func requireCoordinatorRefusal(t *testing.T, cfg Config) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	s, err := Connect(ctx, cfg)
	if s != nil {
		_ = s.Close()
	}
	require.ErrorIs(t, err, session.ErrForbidden)
}

// Read the original token's expiry only to time the test. The coordinator
// checks the token itself. Use fixed failures so credentials never reach logs.
func projectedTokenExpiry(t *testing.T, token string) time.Time {
	t.Helper()
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		t.Fatal("expected a projected JWT")
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Fatal("projected token payload is malformed")
	}
	var claims struct {
		Expires int64 `json:"exp"`
	}
	if json.Unmarshal(payload, &claims) != nil || claims.Expires == 0 {
		t.Fatal("projected token has no expiry")
	}
	return time.Unix(claims.Expires, 0)
}
