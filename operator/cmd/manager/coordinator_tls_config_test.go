// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"flag"
	"testing"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	"github.com/ai-dynamo/snapshot/operator/internal/coordinatortls"
)

func TestCoordinatorTLSFlags(t *testing.T) {
	all := []string{
		"--coordinator-tls-namespace=snapshot-system",
		"--coordinator-ca-secret=snapshot-coordinator-ca",
		"--coordinator-tls-secret=snapshot-coordinator-tls",
		"--coordinator-ca-bundle=snapshot-coordinator-ca-bundle",
		"--coordinator-server-name=snapshot-coordinator.snapshot-system",
	}
	for _, tc := range []struct {
		name      string
		args      []string
		wantAdded bool
	}{
		{name: "none"},
		{name: "all", args: all, wantAdded: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			flags := flag.NewFlagSet("test", flag.ContinueOnError)
			cfg := bindCoordinatorTLSFlags(flags)
			require.NoError(t, flags.Parse(tc.args))

			mgr := &recordingManager{}
			err := addCoordinatorTLSIssuer(mgr, cfg)
			require.NoError(t, err)
			if !tc.wantAdded {
				assert.Empty(t, mgr.added, "without the flags, the operator issues nothing")
				return
			}
			require.Len(t, mgr.added, 1)
			issuer, ok := mgr.added[0].(*coordinatortls.Issuer)
			require.True(t, ok, "the runnable is the issuer")
			assert.True(t, issuer.NeedLeaderElection())
			got := *cfg
			got.Log = logr.Logger{}
			assert.Equal(t, coordinatortls.Config{
				Namespace:  "snapshot-system",
				CASecret:   "snapshot-coordinator-ca",
				TLSSecret:  "snapshot-coordinator-tls",
				CABundle:   "snapshot-coordinator-ca-bundle",
				ServerName: "snapshot-coordinator.snapshot-system",
			}, got)
		})
	}
}

func TestValidateCoordinatorCABundle(t *testing.T) {
	cfg := &coordinatortls.Config{Namespace: "snapshot-system", CABundle: "snapshot-coordinator-ca-bundle"}
	require.ErrorContains(t, validateCoordinatorCABundle(cfg, cfg.Namespace, cfg.CABundle),
		"--coordinator-ca-bundle and --pagebroker-s3-config-name both name ConfigMap snapshot-system/snapshot-coordinator-ca-bundle")
	require.NoError(t, validateCoordinatorCABundle(cfg, cfg.Namespace, "snapshot-pagebroker-storage-config"))
	require.NoError(t, validateCoordinatorCABundle(cfg, "other-namespace", cfg.CABundle))
	require.NoError(t, validateCoordinatorCABundle(&coordinatortls.Config{}, cfg.Namespace, cfg.CABundle))
}

// recordingManager records the runnables added to it; the issuer's
// construction reads its clients, and nothing else.
type recordingManager struct {
	manager.Manager
	added []manager.Runnable
}

func (m *recordingManager) Add(r manager.Runnable) error {
	m.added = append(m.added, r)
	return nil
}

func (m *recordingManager) GetAPIReader() client.Reader { return nil }

func (m *recordingManager) GetClient() client.Client { return nil }
