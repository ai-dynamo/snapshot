// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package groups

import (
	"testing"
	"time"

	"github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/ai-dynamo/snapshot/coordinator/server"
	"github.com/ai-dynamo/snapshot/coordinator/session"
	"github.com/stretchr/testify/assert"
)

func TestDecide(t *testing.T) {
	const node = "node-0"
	deadline := created.Add(10 * time.Minute)
	now := created.Add(time.Minute)
	// served returns an unfinished attempt this node serves, whose member work
	// exists, changed by change.
	served := func(change func(*attempt)) *attempt {
		a := &attempt{spec: server.Spec{UID: "uid", Deadline: deadline}, sessionNode: node,
			memberWork: true}
		if change != nil {
			change(a)
		}
		return a
	}
	final := func(a *attempt) { a.final = true }
	deleting := func(a *attempt) { a.deleting = true }
	failed := func(a *attempt) { a.failureReason = session.ReasonRefused }
	// unranked is a restore whose group content is unavailable.
	unranked := func(a *attempt) { a.sessionNode = "" }
	both := func(changes ...func(*attempt)) func(*attempt) {
		return func(a *attempt) {
			for _, change := range changes {
				change(a)
			}
		}
	}
	const (
		absent = server.SessionAbsent
		live   = server.SessionLive
		ended  = server.SessionEnded
	)
	tests := []struct {
		name    string
		attempt *attempt
		state   server.SessionState
		now     time.Time
		want    plan
	}{
		{"gone", nil, live, now, plan{action: remove}},
		{"new work here", served(nil), absent, now, plan{action: ensure}},
		{"new work at deadline still goes through ensure", served(nil), absent, deadline, plan{action: ensure}},
		{"ensure handles an expired attempt with a failed member", served(failed), absent, deadline,
			plan{action: ensureEnded, reason: session.ReasonRefused}},
		{"deleted before open", served(deleting), absent, now,
			plan{action: ensureEnded, reason: session.ReasonCancelled}},
		{"member failed before open", served(failed), absent, now,
			plan{action: ensureEnded, reason: session.ReasonRefused}},
		{"held session deleting", served(deleting), live, now,
			plan{action: fail, reason: session.ReasonCancelled}},
		{"held session has a failed member", served(failed), live, now,
			plan{action: fail, reason: session.ReasonRefused}},
		{"deleting takes precedence over member failure", served(both(deleting, failed)), live, now,
			plan{action: fail, reason: session.ReasonCancelled}},
		{"ended stays ended", served(failed), ended, now, plan{}},
		{"no member work", served(func(a *attempt) { a.memberWork = false }), absent, now, plan{}},
		{"work hosted elsewhere", served(func(a *attempt) { a.sessionNode = "remote" }), absent, now, plan{}},
		{"no recorded capture node", served(unranked), absent, now, plan{}},
		{"restore needs ranks only to open", served(func(a *attempt) {
			unranked(a)
			a.groupContentRef = &v1alpha1.ObjectIdentity{Name: "content", UID: "content-uid"}
		}), absent, now, plan{action: ensure}},
		{"final with no session", served(final), absent, now, plan{action: remove}},
		{"final with an ended session", served(final), ended, now, plan{action: remove}},
		{"final live session waits", served(final), live, now, plan{after: recheck}},
		{"final live session waits at most to deadline", served(final), live, deadline.Add(-time.Second),
			plan{after: time.Second}},
		{"final live session at deadline", served(final), live, deadline, plan{action: remove}},
		{"final live session deleting", served(both(final, deleting)), live, now,
			plan{action: fail, reason: session.ReasonCancelled, after: recheck}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, decide(tt.attempt, node, tt.state, tt.now))
		})
	}
}
