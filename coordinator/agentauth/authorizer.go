// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package agentauth

import (
	"context"
	"errors"
	"fmt"

	"github.com/ai-dynamo/snapshot/coordinator/server"
	"github.com/ai-dynamo/snapshot/coordinator/session"
	"github.com/coreos/go-oidc/v3/oidc"
	"github.com/go-logr/logr"
	"golang.org/x/sync/singleflight"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/cache"
	authenticationv1client "k8s.io/client-go/kubernetes/typed/authentication/v1"
	"k8s.io/client-go/rest"
	"k8s.io/utils/clock"
)

// Placement reports where the members of an attempt run.
type Placement interface {
	// MemberNode returns a member's node and whether the member exists. An
	// existing member's node may be empty until scheduled. An unknown attempt
	// returns an error wrapping session.ErrNotFound.
	MemberNode(ctx context.Context, uid types.UID, member string) (node string, found bool, err error)
}

// Config configures an Authorizer. Every field but Clock and Log is required.
type Config struct {
	// Placement reports the node each member of an attempt runs on.
	Placement Placement

	// TokenReviews reviews the tokens that pass every other check.
	TokenReviews authenticationv1client.TokenReviewInterface

	// RESTConfig reaches the API server, which publishes its ServiceAccount
	// token issuer and the issuer's keys.
	RESTConfig *rest.Config

	// Audience is the audience the agents' tokens are issued for.
	Audience string

	// ServiceAccount is the agents' ServiceAccount.
	ServiceAccount types.NamespacedName

	// Clock tells the time tokens and cached reviews expire by, and times the
	// cooldown on fetching the issuer's keys. It defaults to the real clock.
	Clock clock.PassiveClock

	// Log receives failed fetches of the issuer's keys, failed TokenReviews,
	// and, at V(1), why a token does not verify. It never receives a token.
	// The zero Logger discards everything.
	Log logr.Logger
}

// validate reports a missing field of cfg.
func (cfg Config) validate() error {
	switch {
	case cfg.Placement == nil:
		return fmt.Errorf("an agent Authorizer needs a Placement: %w", session.ErrInvalid)
	case cfg.TokenReviews == nil:
		return fmt.Errorf("an agent Authorizer needs a TokenReview client: %w", session.ErrInvalid)
	case cfg.RESTConfig == nil:
		return fmt.Errorf("an agent Authorizer needs the API server's REST config: %w", session.ErrInvalid)
	case cfg.Audience == "":
		return fmt.Errorf("an agent Authorizer needs an audience: %w", session.ErrInvalid)
	case cfg.ServiceAccount.Namespace == "" || cfg.ServiceAccount.Name == "":
		return fmt.Errorf("an agent Authorizer needs the agents' ServiceAccount: %w", session.ErrInvalid)
	}
	return nil
}

// Authorizer admits an agent for a member of an attempt when the agent's token
// is a token of the agents' ServiceAccount for the audience, bound to a Pod and
// its node, and the API server still accepts it. For an attempt the
// coordinator holds, the Pod must also run on the node the member runs on.
type Authorizer struct {
	cfg Config

	// user is the name the agents' tokens authenticate as.
	user string

	// verifier checks a token's signature, issuer, audience, and lifetime.
	verifier *oidc.IDTokenVerifier

	// reviews holds TokenReviews' answers by the token's SHA-256, and flights
	// runs one TokenReview at a time for each token.
	reviews *cache.LRUExpireCache
	flights singleflight.Group
}

var _ server.Authorizer = (*Authorizer)(nil)

// New validates cfg and returns an Authorizer. Within ctx, it reads the API
// server's ServiceAccount token issuer and the issuer's keys, and fails if it
// cannot read either.
func New(ctx context.Context, cfg Config) (*Authorizer, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if cfg.Clock == nil {
		cfg.Clock = clock.RealClock{}
	}
	verifier, err := newVerifier(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &Authorizer{
		cfg:      cfg,
		user:     serviceAccountUser(cfg.ServiceAccount),
		verifier: verifier,
		reviews:  cache.NewLRUExpireCacheWithClock(maxReviews, cfg.Clock),
	}, nil
}

// AuthorizeMember checks the token, ServiceAccount, and the member's node
// before asking the API server for a TokenReview.
func (a *Authorizer) AuthorizeMember(ctx context.Context, uid types.UID, member, token string) error {
	return a.authorize(ctx, token, &memberRef{attempt: uid, member: member})
}

// AuthorizeLostSessionReconnect verifies the token without a placement read.
// The member reconnects to learn its session is gone, and the group may have
// been deleted.
func (a *Authorizer) AuthorizeLostSessionReconnect(ctx context.Context, token string) error {
	return a.authorize(ctx, token, nil)
}

type memberRef struct {
	attempt types.UID
	member  string
}

func (a *Authorizer) authorize(ctx context.Context, token string, target *memberRef) error {
	id, err := a.verify(ctx, token)
	if err != nil {
		return err
	}
	if id.serviceAccount != a.cfg.ServiceAccount {
		return fmt.Errorf("%w: the token is ServiceAccount %s's, not the agents' %s", server.ErrPermissionDenied,
			id.serviceAccount, a.cfg.ServiceAccount)
	}
	if target != nil {
		if err := a.checkPlacement(ctx, target.attempt, target.member, id); err != nil {
			return err
		}
	}
	return a.review(ctx, token, id)
}

// checkPlacement checks that member belongs to the attempt uid and runs on the
// node the token is bound to.
func (a *Authorizer) checkPlacement(ctx context.Context, uid types.UID, member string, id identity) error {
	node, ok, err := a.cfg.Placement.MemberNode(ctx, uid, member)
	switch {
	case errors.Is(err, session.ErrNotFound):
		return err
	case err != nil:
		return fmt.Errorf("%w: reading where the member runs: %v", server.ErrUnavailable, err)
	}
	switch {
	case !ok:
		return fmt.Errorf("%w: %q is not a member of the attempt", server.ErrPermissionDenied, member)
	case node == "":
		// The group's status records a member's node once it is scheduled.
		return fmt.Errorf("%w: the node of member %q is not known yet", server.ErrUnavailable, member)
	case node != id.node:
		return fmt.Errorf("%w: member %q runs on node %q, not on the token's node %q", server.ErrPermissionDenied,
			member, node, id.node)
	}
	return nil
}
