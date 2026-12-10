// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package server

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/ai-dynamo/snapshot/coordinator/internal/testlog"

	"github.com/ai-dynamo/snapshot/coordinator/internal/testclock"
	"github.com/ai-dynamo/snapshot/coordinator/session"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// barrierEntry supplies the fields the control watch reads.
type barrierEntry struct {
	jetstream.KeyValueEntry
	key string
	op  jetstream.KeyValueOp
}

func (e barrierEntry) Key() string                     { return e.key }
func (e barrierEntry) Operation() jetstream.KeyValueOp { return e.op }

// TestWaitingBarrierLogs drives the control watcher with known replay
// boundaries and a fake clock. The live-watch filter is covered by
// TestLogsHoldNoSecrets.
func TestWaitingBarrierLogs(t *testing.T) {
	clock := testclock.New(time.Now())
	logs := &testlog.Recorder{}
	srv := &Server{cfg: Config{Clock: clock, Log: logs.Logger(2)}}
	a := &hostedSession{host: srv, spec: Spec{UID: "attempt-1"}}
	for i := range 12 {
		a.members = append(a.members, session.Member{ID: fmt.Sprintf("member-%d", i), Rank: i})
	}
	a.life, a.cancel = context.WithCancel(context.Background())
	t.Cleanup(a.cancel)
	ctx := testclock.Within(t)
	startWatch := func() (chan jetstream.KeyValueEntry, <-chan bool) {
		updates := make(chan jetstream.KeyValueEntry)
		done := make(chan bool, 1)
		go func() { done <- a.track(updates, make(map[string]bool)) }()
		return updates, done
	}
	updates, done := startWatch()
	send := func(entry jetstream.KeyValueEntry) {
		t.Helper()
		select {
		case updates <- entry:
		case <-ctx.Done():
			t.Fatal("the watcher did not read its update")
		}
	}
	arrive := func(member int, op jetstream.KeyValueOp) {
		send(barrierEntry{key: session.BarrierKey("admitted", a.members[member].ID), op: op})
	}
	waitForLog := func(count int) string {
		t.Helper()
		require.Eventually(t, func() bool { return len(logs.All()) == count }, time.Second, time.Millisecond)
		return logs.All()[count-1]
	}
	awaitWatch := func(ended bool) {
		t.Helper()
		select {
		case got := <-done:
			require.Equal(t, ended, got)
		case <-ctx.Done():
			t.Fatal("the watcher did not stop")
		}
	}

	arrive(0, jetstream.KeyValuePut)
	arrive(0, jetstream.KeyValuePut)
	assert.Zero(t, clock.Armed(barrierLogInterval), "the replay has not caught up")
	clock.Step(barrierLogInterval)
	assert.Empty(t, logs.All())
	send(nil)
	clock.Await(t, barrierLogInterval)
	clock.Step(barrierLogInterval - time.Second)
	assert.Empty(t, logs.All())
	clock.Step(time.Second)
	line := waitForLog(1)
	for _, part := range []string{
		`"attempt"="attempt-1"`, `"barrier"="admitted"`, `"arrived"=1`, `"members"=12`,
		`"member-1"`, `"member-8"`, `"additionalMissingMembers"=3`,
	} {
		assert.Contains(t, line, part)
	}
	assert.NotContains(t, line, `"member-9"`)

	clock.Await(t, barrierLogInterval)
	clock.Step(barrierLogInterval)
	waitForLog(2)
	clock.Await(t, barrierLogInterval)
	for i := 1; i < len(a.members); i++ {
		arrive(i, jetstream.KeyValuePut)
	}
	clock.AwaitStop(t, barrierLogInterval)
	clock.Step(barrierLogInterval)
	assert.Len(t, logs.All(), 2)

	arrive(1, jetstream.KeyValueDelete)
	clock.Await(t, barrierLogInterval)
	clock.Step(barrierLogInterval)
	line = waitForLog(3)
	assert.Contains(t, line, `"arrived"=11`)
	assert.Contains(t, line, `"missingMembers"=["member-1"]`)
	clock.Await(t, barrierLogInterval)

	close(updates)
	awaitWatch(false)
	clock.AwaitStop(t, barrierLogInterval)
	updates, done = startWatch()
	arrive(11, jetstream.KeyValuePut)
	arrive(11, jetstream.KeyValuePut)
	clock.Step(barrierLogInterval)
	assert.Len(t, logs.All(), 3, "the restarted watch is still replaying")
	send(nil)
	clock.Await(t, barrierLogInterval)
	clock.Step(barrierLogInterval)
	line = waitForLog(4)
	assert.Contains(t, line, `"arrived"=1`)
	assert.Contains(t, line, `"member-0"`, "replay starts with no previous arrivals")
	clock.Await(t, barrierLogInterval)

	// A deadline can record the end before the watch delivers its entry.
	a.recordOutcome([]byte(session.ReasonDeadlineExceeded))
	clock.Step(barrierLogInterval)
	awaitWatch(true)
	assert.Len(t, logs.All(), 5, "only the session's outcome was added")
}
