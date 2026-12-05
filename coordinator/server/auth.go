// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package server

import (
	"context"
	"crypto/subtle"
	"errors"
	"strconv"
	"time"

	"github.com/ai-dynamo/snapshot/coordinator/session"
	"github.com/go-logr/logr"
	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go/jetstream"
	"k8s.io/apimachinery/pkg/types"
)

// The errors of the Authorizer contract. The first two refuse a client; the
// last two mean it may succeed later.
var (
	// ErrUnauthenticated reports a token that does not authenticate an agent.
	ErrUnauthenticated = errors.New("unauthenticated")

	// ErrPermissionDenied reports an agent that may not act for the member,
	// such as one on another node than the member's Pod.
	ErrPermissionDenied = errors.New("permission denied")

	// ErrUnavailable reports that authorization could not be decided now, such
	// as when a TokenReview failed.
	ErrUnavailable = errors.New("authorization unavailable")
)

// Authorizer decides whether the presenter of a token may act for a member of
// an attempt, typically by checking the agent's ServiceAccount token with a
// TokenReview and that the member's Pod runs on the agent's node. It is
// consulted once per connection, before the connection reaches anything, and
// it admits the connection only by returning nil. An error is one of:
//
//   - ErrUnauthenticated or ErrPermissionDenied: a refusal;
//   - ErrUnavailable: a transient failure;
//   - session.ErrNotFound: the attempt is not known yet, including when the
//     Authorizer's own cache lags.
//
// Any other error counts as ErrUnavailable, and is logged as a failure of the
// Authorizer. NATS reports every refusal to a client the same way, so a client
// retries all of them until its own deadline; the distinction decides what the
// coordinator logs.
//
// AuthorizeMember checks the token and placement for a member of a held
// session. AuthorizeLostSessionReconnect checks the token without placement,
// so a member can learn that it lost a session the coordinator no longer has.
// Both must answer within AuthorizeTimeout, including while a member's grace
// period is running.
type Authorizer interface {
	AuthorizeMember(ctx context.Context, uid types.UID, member, token string) error
	AuthorizeLostSessionReconnect(ctx context.Context, token string) error
}

// AuthorizeTimeout bounds authenticating a member's connection: the call to the
// Authorizer. It is shorter than the time a client gives the coordinator to
// answer a connection, the session client's ClientConnectTimeout, so a slow
// TokenReview is answered before the client gives up and connects again, which
// would ask the Authorizer again.
const AuthorizeTimeout = 3 * time.Second

// authenticator is the embedded server's client authentication.
type authenticator struct{ s *Server }

// Check authenticates the coordinator's own connections and its members.
func (au authenticator) Check(c natsserver.ClientAuthentication) bool {
	s := au.s
	opts := c.GetOpts()
	if user, ok := s.internal(c, opts); ok {
		c.RegisterUser(user)
		return true
	}
	if !s.ready.Load() {
		return false
	}
	attempt, member, ok := session.ParseUserName(opts.Username)
	if !ok {
		s.cfg.Log.V(1).Info("Refused a client that does not name a member")
		return false
	}
	uid := types.UID(attempt)
	log := s.cfg.Log.WithValues("attempt", attempt, "member", member)
	var epoch uint64
	if opts.Password != "" {
		var err error
		epoch, err = strconv.ParseUint(opts.Password, 10, 64)
		if err != nil || epoch == 0 {
			log.V(1).Info("Refused a member that presented a malformed epoch")
			return false
		}
	}

	s.mu.Lock()
	a := s.attempts[uid]
	readOnly := a == nil || a.outcome != nil
	s.mu.Unlock()
	switch {
	case a == nil && epoch == 0:
		log.V(1).Info("Refused a member of an attempt with no session yet")
		return false
	case a != nil && !a.has(member):
		log.V(1).Info("Refused a client that is not a member of the attempt")
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), AuthorizeTimeout)
	defer cancel()
	if !s.authorize(ctx, log, uid, member, opts.Token, a == nil) {
		return false
	}

	switch {
	case readOnly:
	case epoch != 0 && epoch != a.epoch:
		if err := a.end(ctx, []byte(session.ReasonCoordinatorLost)); err != nil && !ended(err) {
			log.V(1).Info("Refused a member until its replacement session ends")
			return false
		}
		readOnly = true
	default:
		// A member can write ended before the server's watch observes it.
		// Read it before granting live permissions.

		err := a.readOutcome(ctx)
		if !ended(err) && !errors.Is(err, jetstream.ErrKeyNotFound) {
			log.V(1).Info("Refused a member until its session outcome can be read")
			return false
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	current := s.attempts[uid]
	if s.shutdown || current != a || readOnly != (current == nil || current.outcome != nil) {
		log.V(1).Info("Refused a member whose session changed during authorization")
		return false
	}
	var p connectionPermissions
	if readOnly {
		p = readOnlyPermissions(attempt, member)
	} else {
		p = memberPermissions(attempt, member)
		if a.admitted == nil {
			a.admitted = make(map[uint64]struct{})
		}
		a.admitted[c.GetID()] = struct{}{}
	}
	c.RegisterUser(&natsserver.User{
		Username: opts.Username,
		Account:  s.account,
		Permissions: &natsserver.Permissions{
			Publish:   &natsserver.SubjectPermission{Allow: p.Publish},
			Subscribe: &natsserver.SubjectPermission{Allow: p.Subscribe},
		},
	})
	return true
}

// internal returns the user of one of the coordinator's in-process connections,
// which present the coordinator's token over an in-process pipe.
func (s *Server) internal(c natsserver.ClientAuthentication, opts *natsserver.ClientOpts) (*natsserver.User, bool) {
	if subtle.ConstantTimeCompare([]byte(opts.Token), []byte(s.token)) != 1 {
		return nil, false
	}
	if addr := c.RemoteAddress(); addr == nil || addr.Network() != "pipe" {
		return nil, false
	}
	switch opts.Username {
	case coordinatorUser:
		return &natsserver.User{Username: coordinatorUser, Account: s.account}, true
	case eventsUser:
		return &natsserver.User{Username: eventsUser, Account: s.ns.SystemAccount()}, true
	}
	return nil, false
}

// authorize runs the policy for the session the client reached.
func (s *Server) authorize(ctx context.Context, log logr.Logger, uid types.UID, member, token string, lost bool) bool {
	var err error
	if lost {
		err = s.cfg.Authorizer.AuthorizeLostSessionReconnect(ctx, token)
	} else {
		err = s.cfg.Authorizer.AuthorizeMember(ctx, uid, member, token)
	}
	switch {
	case err == nil:
		return true
	case errors.Is(err, ErrUnauthenticated), errors.Is(err, ErrPermissionDenied):
		if lost {
			log = log.V(1)
		}
		log.Info("Refused a member the Authorizer refused", "reason", err.Error())
	case errors.Is(err, ErrUnavailable), errors.Is(err, session.ErrNotFound):
		log.V(1).Info("Could not authorize a member yet", "reason", err.Error())
	default:
		log.Error(err, "The Authorizer failed outside its contract; the member will retry")
	}
	return false
}
