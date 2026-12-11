// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"time"

	"github.com/go-logr/logr"

	"github.com/ai-dynamo/snapshot/agent/internal/group"
	"github.com/ai-dynamo/snapshot/coordinator/session"
)

// The agent's own reasons for a pod group member, besides the session's.
const (
	// reasonInvalidPodGroupMember fails a content with invalid membership or
	// one that requires group support while it is disabled.
	reasonInvalidPodGroupMember = "InvalidPodGroupMember"

	// reasonCoordinatorUnreachable fails a member that could not join its
	// attempt although the attempt's deadline had not passed. A member that
	// never joined has changed nothing.
	reasonCoordinatorUnreachable = "CoordinatorUnreachable"
)

// podGroups is the agent's part in pod groups, set by EnablePodGroups.
type podGroups struct {
	joiner    groupJoiner
	discovery *group.Discovery
}

type groupJoiner interface {
	Join(context.Context, string, string, group.SessionNode) (*group.Member, error)
}

// EnablePodGroups enables the agent's group workers. Call it before Run.
func (w *NodeController) EnablePodGroups(config group.DiscoveryConfig) {
	discovery := group.NewDiscovery(w.clientset, config)
	w.podGroups = &podGroups{discovery: discovery, joiner: discovery}
}

// leaveAttempt leaves the member's attempt off the queue worker. Leave keeps the
// connection until the session ends, which the slowest member, or the
// session's deadline, decides; ctx is the agent's, so a shutdown closes it.
func leaveAttempt(ctx context.Context, log logr.Logger, memberSession *group.Member) {
	go func() {
		logGroupEnd(ctx, log, memberSession, memberSession.Leave(ctx))
	}()
}

func waitForAttemptEnd(ctx context.Context, log logr.Logger, memberSession *group.Member) {
	go func() {
		logGroupEnd(ctx, log, memberSession, memberSession.WaitForEnd(ctx))
	}()
}

func logGroupEnd(ctx context.Context, log logr.Logger, memberSession *group.Member, err error) {
	if err != nil && ctx.Err() == nil {
		log.Info("The pod group's attempt ended without every member done", "attempt", memberSession.Attempt(), "error", err.Error())
	}
}

// failMemberOnPanic settles a joined member before the queue recovers the
// panic. A member that already left has no failure to report.
func failMemberOnPanic(ctx context.Context, memberSession *group.Member, left *bool) {
	if value := recover(); value != nil {
		if !*left && memberSession.Err() == nil {
			memberSession.FailAttempt(ctx, logr.FromContextOrDiscard(ctx))
		}
		panic(value)
	}
}

// sessionEndReason returns the reason of the session's end when err comes
// from it: the member failed because the attempt ended, so it reports the
// attempt's reason. It returns "" for a member that failed on its own.
func sessionEndReason(err error) string {
	var abort *session.AbortError
	if errors.As(err, &abort) {
		return abort.Reason
	}
	return ""
}

// attemptEndReason returns the group's reason for a member that failed with
// err: the session's when err comes from its end, or DeadlineExceeded once the
// attempt's deadline has passed, which ends the session too. It returns ""
// for a member that failed on its own.
func attemptEndReason(err error, deadline, now time.Time) string {
	if reason := sessionEndReason(err); reason != "" {
		return reason
	}
	if !now.Before(deadline) {
		return session.ReasonDeadlineExceeded
	}
	return ""
}

// joinFailureReason returns the reason of a member that could not join its
// attempt, and whether it is the group's (see attemptEndReason).
func joinFailureReason(err error, deadline, now time.Time) (string, bool) {
	if reason := attemptEndReason(err, deadline, now); reason != "" {
		return reason, true
	}
	return reasonCoordinatorUnreachable, false
}
