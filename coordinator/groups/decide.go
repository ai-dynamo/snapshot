// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package groups

import (
	"time"

	"github.com/ai-dynamo/snapshot/coordinator/server"
	"github.com/ai-dynamo/snapshot/coordinator/session"
)

type action int

const (
	none action = iota
	ensure
	ensureEnded
	fail
	remove
)

func (a action) String() string {
	switch a {
	case ensure, ensureEnded:
		return "ensure"
	case fail:
		return "fail"
	case remove:
		return "remove"
	}
	return "keep"
}

type plan struct {
	action action
	reason string
	after  time.Duration
}

// recheck gives a session time to end or room to free without a resource event.
const recheck = 5 * time.Second

// decide uses the recorded attempt and current session state. A restore can
// need a group content read to find its host, but only if the plan opens it.
func decide(a *attempt, node string, state server.SessionState, now time.Time) plan {
	if a == nil {
		return plan{action: remove}
	}
	expired := !a.spec.Deadline.IsZero() && !now.Before(a.spec.Deadline)
	if a.final && (state != server.SessionLive || expired) {
		return plan{action: remove}
	}

	reason := a.failureReason
	if a.deleting {
		reason = session.ReasonCancelled
	}
	switch state {
	case server.SessionLive:
		var p plan
		if a.final {
			p.after = min(recheck, a.spec.Deadline.Sub(now))
		}
		if reason != "" {
			p.action, p.reason = fail, reason
		}
		return p
	case server.SessionAbsent:
		if !a.memberWork || (a.sessionNode != node && a.groupContentRef == nil) {
			return plan{}
		}
		if reason != "" {
			return plan{action: ensureEnded, reason: reason}
		}
		return plan{action: ensure}
	default:
		return plan{}
	}
}
