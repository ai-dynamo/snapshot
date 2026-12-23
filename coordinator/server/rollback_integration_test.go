//go:build integration

// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package server_test

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/ai-dynamo/snapshot/coordinator/coordinatortest"
	"github.com/ai-dynamo/snapshot/coordinator/groups"
	"github.com/ai-dynamo/snapshot/coordinator/server"
	"github.com/ai-dynamo/snapshot/coordinator/session"
	"github.com/go-logr/logr"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

// TestGroupDeletionFreesFailedRollback checks that reconciliation frees
// JetStream reservations left by a failed rollback once the group is gone.
func TestGroupDeletionFreesFailedRollback(t *testing.T) {
	env := &envtest.Environment{
		CRDDirectoryPaths:     []string{filepath.Join("..", "..", "api", "v1alpha1", "crds")},
		ErrorIfCRDPathMissing: true,
	}
	restConfig, err := env.Start()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, env.Stop()) })
	scheme := runtime.NewScheme()
	require.NoError(t, v1alpha1.AddToScheme(scheme))
	k8s, err := client.New(restConfig, client.Options{Scheme: scheme})
	require.NoError(t, err)
	g := &v1alpha1.PodGroupSnapshot{
		ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: "failed-rollback"},
		Spec:       v1alpha1.PodGroupSnapshotSpec{DeadlineSeconds: 600},
	}
	members := []session.Member{{ID: "a"}, {ID: "b", Rank: 1}}
	for _, m := range members {
		g.Spec.Members = append(g.Spec.Members, v1alpha1.PodGroupSnapshotMember{
			ID: m.ID, Source: v1alpha1.PodSnapshotSource{PodRef: &v1alpha1.PodReference{
				Name: "pod-" + m.ID, UID: types.UID("uid-" + m.ID), Containers: []string{"main"},
			}},
		})
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	require.NoError(t, k8s.Create(ctx, g))

	coord := coordinatortest.Start(t, func(cfg *server.Config) {
		// Two one-member sessions fit. A two-member session fits on its own
		// but with a one-member session already open, only its Snapshot bucket fits.
		cfg.MaxBytes, cfg.MaxValue, cfg.MaxLibraryKeys = 13<<20, 64<<10, 640
		cfg.MemberBytes = 2 << 20
	})
	deleted := coord.FailFirstBucketDeletion(session.SnapshotBucket(string(g.UID)))
	blocker := server.Spec{UID: "existing", Deadline: time.Now().Add(time.Hour), Members: []session.Member{{ID: "a"}}}
	require.NoError(t, coord.Ensure(ctx, blocker))
	orphan := blocker
	orphan.UID = g.UID
	orphan.Members = members
	err = coord.Ensure(ctx, orphan)
	require.ErrorIs(t, err, session.ErrTooMany)
	require.ErrorContains(t, err, session.LibraryBucket(string(g.UID)))
	held := coord.State(g.UID) != server.SessionAbsent
	require.False(t, held)
	waiting := blocker
	waiting.UID = "waiting"
	require.ErrorIs(t, coord.Ensure(ctx, waiting), session.ErrTooMany,
		"the leftover reservation prevents a new session from fitting")

	mgr, err := manager.New(restConfig, manager.Options{
		Scheme: scheme, Logger: logr.Discard(), Metrics: metricsserver.Options{BindAddress: "0"},
		Controller: config.Controller{SkipNameValidation: ptr.To(true)},
	})
	require.NoError(t, err)
	attempts, err := groups.NewAttempts(ctx, mgr)
	require.NoError(t, err)
	require.NoError(t, groups.Setup(mgr, attempts, groups.Config{Server: coord.Server, Node: "node-0"}))
	runCtx, stop := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- mgr.Start(runCtx) }()
	t.Cleanup(func() {
		stop()
		require.NoError(t, <-done)
	})
	require.True(t, mgr.GetCache().WaitForCacheSync(ctx))
	require.NoError(t, mgr.GetCache().Get(ctx, client.ObjectKeyFromObject(g), &v1alpha1.PodGroupSnapshot{}))
	require.NoError(t, k8s.Delete(ctx, g))
	select {
	case <-deleted:
	case <-ctx.Done():
		t.Fatal("reconciliation did not free the leftover reservation after deletion")
	}
	waiting.UID = "after-cleanup"
	require.NoError(t, coord.Ensure(ctx, waiting))
}
