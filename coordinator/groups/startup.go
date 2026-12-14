// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package groups

import (
	"context"
	"fmt"

	"github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/go-logr/logr"
	"sigs.k8s.io/controller-runtime/pkg/cache"
)

// startup makes one reconcile pass over the group resources before marking
// the server ready.
type startup struct {
	cache      cache.Cache
	reconciler *reconciler
	log        logr.Logger
}

// Start implements manager.Runnable. It returns nil once the coordinator is
// ready, or once ctx is done. A List of the cache's group resources fails only
// on a programming error, so Start returns that error, which stops the
// manager, and leaves the coordinator unready.
func (s *startup) Start(ctx context.Context) error {
	if !s.cache.WaitForCacheSync(ctx) {
		return nil
	}
	reqs, err := s.requests(ctx)
	if err != nil {
		return err
	}
	s.reconcileAll(ctx, reqs)
	if ctx.Err() != nil {
		return nil
	}
	s.reconciler.server.MarkReady()
	return nil
}

// NeedLeaderElection implements manager.LeaderElectionRunnable: every node's
// coordinator serves its own sessions.
func (s *startup) NeedLeaderElection() bool { return false }

// reconcileAll reconciles each of reqs once, until ctx is done, and logs each
// failure, which the controller retries.
func (s *startup) reconcileAll(ctx context.Context, reqs []request) {
	for _, req := range reqs {
		if ctx.Err() != nil {
			return
		}
		log := req.logger(s.log)
		if _, err := s.reconciler.Reconcile(logr.NewContext(ctx, log), req); err != nil {
			log.Error(err, "Reconciling a group resource failed; the controller retries it")
		}
	}
}

// requests lists the group resources the startup pass reconciles.
func (s *startup) requests(ctx context.Context) ([]request, error) {
	var snapshots v1alpha1.PodGroupSnapshotList
	if err := s.cache.List(ctx, &snapshots); err != nil {
		return nil, fmt.Errorf("list the PodGroupSnapshots: %w", err)
	}
	var restores v1alpha1.PodGroupRestoreList
	if err := s.cache.List(ctx, &restores); err != nil {
		return nil, fmt.Errorf("list the PodGroupRestores: %w", err)
	}
	reqs := make([]request, 0, len(snapshots.Items)+len(restores.Items))
	for i := range snapshots.Items {
		reqs = append(reqs, requestFor(snapshotKind, &snapshots.Items[i]))
	}
	for i := range restores.Items {
		reqs = append(reqs, requestFor(restoreKind, &restores.Items[i]))
	}
	return reqs, nil
}
