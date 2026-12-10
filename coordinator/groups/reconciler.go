// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package groups

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/ai-dynamo/snapshot/coordinator/server"
	"github.com/ai-dynamo/snapshot/coordinator/session"
	"github.com/go-logr/logr"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// reconciler keeps the coordinator's sessions in step with the group
// resources: it reads a resource's attempt by UID, decides, and acts on the
// server.
type reconciler struct {
	attempts *Attempts
	server   *server.Server
	node     string
	clock    clock.PassiveClock

	// Serialize startup and worker reconciles so an older cache read cannot
	// reopen a session after another reconcile removes it.
	mu sync.Mutex
}

// Reconcile applies the session plan for one group resource.
func (r *reconciler) Reconcile(ctx context.Context, req request) (reconcile.Result, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	a, err := r.attempts.get(ctx, req.uid)
	if errors.Is(err, session.ErrNotFound) {
		a, err = nil, nil
	}
	if err != nil {
		return reconcile.Result{}, err
	}
	p := decide(a, r.node, r.server.State(req.uid), r.clock.Now())
	switch p.action {
	case ensure, ensureEnded:
		if a.groupContentRef != nil {
			if err = r.attempts.resolveRestoreRanks(ctx, a); err != nil {
				return reconcile.Result{}, err
			}
		}
		if a.sessionNode != r.node {
			return reconcile.Result{}, nil
		}
		if p.action == ensureEnded {
			err = r.server.EnsureEnded(ctx, a.spec, p.reason)
		} else {
			err = r.server.Ensure(ctx, a.spec)
		}
		if errors.Is(err, session.ErrTooMany) {
			logr.FromContextOrDiscard(ctx).Info("Waiting for room to open the session", "members", len(a.spec.Members))
			return reconcile.Result{RequeueAfter: recheck}, nil
		}
	case fail:
		err = r.server.FailUncommitted(ctx, req.uid, p.reason)
	case remove:
		// A gone UID cannot return, and a final attempt cannot resume.
		// Retiring the UID here meets the precondition of Server.Ensure.
		err = r.server.Remove(ctx, req.uid)
	}
	if err != nil {
		return reconcile.Result{}, fmt.Errorf("%s the session: %w", p.action, err)
	}
	return reconcile.Result{RequeueAfter: p.after}, nil
}

// enqueue maps every event of a group resource of kind to its request.
func enqueue[T client.Object](kind string) handler.TypedEventHandler[T, request] {
	return handler.TypedEnqueueRequestsFromMapFunc(func(_ context.Context, obj T) []request {
		return []request{requestFor(kind, obj)}
	})
}

// groupContentRequests wakes restores whose recorded content becomes visible
// in the cache. The content can be shared by restores in several namespaces.
func groupContentRequests(
	reader client.Reader, log logr.Logger,
) handler.TypedMapFunc[*v1alpha1.PodGroupSnapshotContent, request] {
	return func(ctx context.Context, content *v1alpha1.PodGroupSnapshotContent) []request {
		var restores v1alpha1.PodGroupRestoreList
		if err := reader.List(ctx, &restores, client.MatchingFields{groupContentRefField: string(content.UID)}); err != nil {
			log.Error(err, "Listing the PodGroupRestores of a group content failed",
				"groupContent", content.Name, "uid", content.UID)
			return nil
		}
		reqs := make([]request, 0, len(restores.Items))
		for i := range restores.Items {
			reqs = append(reqs, requestFor(restoreKind, &restores.Items[i]))
		}
		return reqs
	}
}
