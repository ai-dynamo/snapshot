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

	// mu serializes reconciles, the controller's and the startup's, so the
	// startup never ensures a session after a reconcile that saw its resource
	// gone has removed it.
	mu sync.Mutex
}

// Reconcile implements reconcile.TypedReconciler. Once it has ensured a
// session, it decides again with the session held, and acts on that, so a
// group being deleted or with a Failed member ends it in the same pass.
func (r *reconciler) Reconcile(ctx context.Context, req request) (reconcile.Result, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	a, err := r.attempts.get(ctx, req.uid)
	if errors.Is(err, session.ErrNotFound) {
		// The resource is gone or another UID has taken its name.
		a, err = nil, nil
	}
	if err != nil {
		return reconcile.Result{}, err
	}
	var h held
	h.ended, h.session = r.server.Ended(req.uid)
	if !h.session && a != nil && !a.final && a.groupContentRef != nil {
		if err := r.attempts.resolveRestoreRanks(ctx, a); err != nil {
			return reconcile.Result{}, err
		}
	}
	now := r.clock.Now()
	act, again := decide(a, r.node, h, now)
	if act == ensure {
		err = r.server.Ensure(ctx, a.spec)
		if errors.Is(err, session.ErrTooMany) {
			logr.FromContextOrDiscard(ctx).Info("Waiting for room to open the session", "members", len(a.spec.Members))
			return reconcile.Result{RequeueAfter: recheck}, nil
		}
		if err != nil {
			return reconcile.Result{}, fmt.Errorf("%s the session: %w", act, err)
		}
		act, again = decide(a, r.node, held{session: true}, now)
	}
	switch act {
	case cancel:
		err = r.server.FailUncommitted(ctx, req.uid, session.ReasonCancelled)
	case fail:
		err = r.server.FailUncommitted(ctx, req.uid, a.failureReason)
	case remove:
		err = r.server.Remove(ctx, req.uid)
	}
	if err != nil {
		return reconcile.Result{}, fmt.Errorf("%s the session: %w", act, err)
	}
	return reconcile.Result{RequeueAfter: again}, nil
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
