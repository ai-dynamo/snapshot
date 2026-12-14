//go:build integration

// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package coordinatortls

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

// TestIssuerStartsOnLeader checks that the manager starts the issuer and
// the initial reconcile writes all three resources.
func TestIssuerStartsOnLeader(t *testing.T) {
	env := &envtest.Environment{}
	restConfig, err := env.Start()
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, env.Stop()) })
	c, err := client.New(restConfig, client.Options{})
	require.NoError(t, err)
	cfg := issuerConfig("snapshot")
	require.NoError(t, c.Create(t.Context(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: cfg.Namespace}}))

	mgr, err := manager.New(restConfig, manager.Options{
		LeaderElection:                true,
		LeaderElectionID:              "coordinator-tls-test",
		LeaderElectionNamespace:       cfg.Namespace,
		LeaderElectionReleaseOnCancel: true,
		Metrics:                       metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress:        "0",
	})
	require.NoError(t, err)
	require.NoError(t, mgr.Add(NewIssuer(cfg, mgr.GetAPIReader(), mgr.GetClient())))
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- mgr.Start(ctx) }()
	defer func() {
		cancel()
		assert.NoError(t, <-done)
	}()

	require.EventuallyWithT(t, func(a *assert.CollectT) {
		for _, item := range []struct {
			name string
			obj  client.Object
		}{{cfg.CASecret, &corev1.Secret{}}, {cfg.CABundle, &corev1.ConfigMap{}}, {cfg.TLSSecret, &corev1.Secret{}}} {
			assert.NoError(a, c.Get(ctx, client.ObjectKey{Namespace: cfg.Namespace, Name: item.name}, item.obj))
		}
	}, 30*time.Second, 50*time.Millisecond)
}
