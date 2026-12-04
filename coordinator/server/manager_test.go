// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package server

import (
	"context"
	"crypto/x509"
	"encoding/base64"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ai-dynamo/snapshot/coordinator"
	"github.com/ai-dynamo/snapshot/coordinator/internal/backoff"
	"github.com/ai-dynamo/snapshot/coordinator/session"
	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"k8s.io/apimachinery/pkg/types"
)

// TestSpecValidation covers the specs Ensure refuses.
func TestSpecValidation(t *testing.T) {
	deadline := time.Now().Add(time.Hour)
	members := func(ids ...string) []session.Member {
		var m []session.Member
		for rank, id := range ids {
			m = append(m, session.Member{ID: id, Rank: rank})
		}
		return m
	}
	tests := []struct {
		name string
		spec Spec
	}{
		{"a UID too long for its buckets", Spec{UID: types.UID(strings.Repeat("u", session.MaxAttemptLength+1)),
			Members: members("a"), Deadline: deadline}},
		{"no members", Spec{UID: "u", Deadline: deadline}},
		{"more members than a session is sized for", Spec{UID: "u", Members: members(memberIDs(session.MaxMembers + 1)...),
			Deadline: deadline}},
		{"no deadline", Spec{UID: "u", Members: members("a")}},
		{"a member ID with a dot", Spec{UID: "u", Members: members("pod.a"), Deadline: deadline}},
		{"a member named twice", Spec{UID: "u", Members: members("a", "a"), Deadline: deadline}},
		{"a rank outside the set", Spec{UID: "u", Members: []session.Member{{ID: "a", Rank: 1}},
			Deadline: deadline}},
		{"a rank taken twice", Spec{UID: "u", Members: []session.Member{{ID: "a"}, {ID: "b"}},
			Deadline: deadline}},
		{"a negative rank", Spec{UID: "u", Members: []session.Member{{ID: "a", Rank: -1}},
			Deadline: deadline}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.ErrorIs(t, tt.spec.validate(), session.ErrInvalid)
		})
	}
	require.NoError(t, Spec{UID: "u", Members: []session.Member{{ID: "b", Rank: 1}, {ID: "a", Rank: 0}},
		Deadline: deadline}.validate(), "members may come in any order")
	require.NoError(t, Spec{UID: "u", Members: members(memberIDs(session.MaxMembers)...), Deadline: deadline}.validate(),
		"the most members a session is sized for")
}

// memberIDs returns n distinct member IDs.
func memberIDs(n int) []string {
	ids := make([]string, n)
	for i := range ids {
		ids[i] = fmt.Sprintf("member-%d", i)
	}
	return ids
}

// TestEnsure covers creating a session, and ensuring it again.
func TestEnsure(t *testing.T) {
	h := newHarness(t)

	t.Run("reports the session", func(t *testing.T) {
		h := h.sub(t)
		spec := h.ensure(1)
		assert.Equal(t, []string{"opened"}, h.events(spec))
	})

	t.Run("ensuring the same spec again does nothing", func(t *testing.T) {
		h := h.sub(t)
		spec := h.ensure(2)
		epoch := h.srv.lookup(spec.UID).epoch
		reordered := spec
		reordered.Members = []session.Member{spec.Members[1], spec.Members[0]}
		require.NoError(t, h.srv.Ensure(within(t), reordered))
		assert.Equal(t, epoch, h.srv.lookup(spec.UID).epoch)
		assert.Len(t, h.events(spec), 1)
	})

	t.Run("a different spec is refused", func(t *testing.T) {
		h := h.sub(t)
		spec := h.ensure(2)
		later := spec
		later.Deadline = spec.Deadline.Add(time.Minute)
		require.ErrorIs(t, h.srv.Ensure(within(t), later), session.ErrInvalid)
		renamed := spec
		renamed.Members = []session.Member{{ID: "member-0", Rank: 0}, {ID: "other", Rank: 1}}
		require.ErrorIs(t, h.srv.Ensure(within(t), renamed), session.ErrInvalid)
	})

	t.Run("the longest attempt UID", func(t *testing.T) {
		h := h.sub(t)
		spec := h.spec(1)
		spec.UID = types.UID(strings.Repeat("u", session.MaxAttemptLength))
		require.NoError(t, h.srv.Ensure(within(t), spec))
	})
}

// TestEnsureTheLargestMeta checks that a coordinator whose largest value is
// smaller than the largest Meta writes the Meta of a session of
// session.MaxMembers members with the longest IDs.
func TestEnsureTheLargestMeta(t *testing.T) {
	h := newHarness(t, func(cfg *Config) { cfg.MaxValue, cfg.MaxLibraryValue = 1<<10, 1<<10 })
	require.NoError(t, h.srv.Ensure(within(t), h.longestSpec(session.MaxMembers)))
}

// TestEndAtTheMemoryCap covers a session that every member left, or whose
// deadline or grace period runs out, or that the host removes, while the data
// reservations are full. The control keys are in file storage, so the end is
// recorded and every member learns it.
func TestEndAtTheMemoryCap(t *testing.T) {
	// atTheCap returns a session with n members, connected, while another
	// session reserves enough memory to prevent admitting a new session.
	atTheCap := func(t *testing.T, h *harness, n int) (Spec, []*member) {
		t.Helper()
		spec := h.ensure(n)
		members := h.connectAll(spec)
		filler := h.spec(4 - n)
		filler.Deadline = spec.Deadline.Add(time.Hour)
		require.NoError(t, h.srv.Ensure(within(t), filler))
		require.ErrorIs(t, h.srv.Ensure(within(t), h.spec(1)), session.ErrTooMany)
		return spec, members
	}

	t.Run("a deadline that passes fails the session", func(t *testing.T) {
		h := newHarness(t, smallDataReservations)
		spec, members := atTheCap(t, h, 1)
		h.clock.Step(time.Hour)
		endsSoon(t, members[0], &session.AbortError{Reason: session.ReasonDeadlineExceeded})
		reason, ok := h.ended(spec)
		require.True(t, ok)
		assert.Equal(t, session.ReasonDeadlineExceeded, reason)
	})

	t.Run("a grace period that runs out fails the session", func(t *testing.T) {
		h := newHarness(t, smallDataReservations)
		_, members := atTheCap(t, h, 2)
		members[0].nc.Close()
		h.clock.Await(t, DefaultGrace)
		h.clock.Step(DefaultGrace)
		endsSoon(t, members[1], &session.AbortError{Reason: session.ReasonMemberFailed})
	})

	t.Run("a session every member left closes", func(t *testing.T) {
		h := newHarness(t, smallDataReservations)
		spec, members := atTheCap(t, h, 2)
		for _, m := range members {
			require.NoError(t, m.leave(within(t)))
		}
		endsSoon(t, members[0], session.ErrClosed)
		require.Eventually(t, func() bool { return len(h.events(spec)) == 2 }, 5*time.Second, 5*time.Millisecond)
		assert.Equal(t, "closed", h.events(spec)[1])
	})

	t.Run("a member fails the session", func(t *testing.T) {
		h := newHarness(t, smallDataReservations)
		_, members := atTheCap(t, h, 2)
		require.NoError(t, members[0].fail(within(t), session.ReasonRefused))
		endsSoon(t, members[1], &session.AbortError{Reason: session.ReasonRefused})
	})

	t.Run("removing the session records Cancelled", func(t *testing.T) {
		h := newHarness(t, smallDataReservations)
		spec, members := atTheCap(t, h, 1)
		require.NoError(t, h.srv.Remove(within(t), spec.UID))
		endsSoon(t, members[0], &session.AbortError{Reason: session.ReasonCancelled})
	})

	t.Run("shutting down fails every session with CoordinatorLost", func(t *testing.T) {
		h := newHarness(t, smallDataReservations)
		_, members := atTheCap(t, h, 2)
		require.NoError(t, returns(t, "Shutdown", func() error { return h.srv.Shutdown(within(t)) }))
		for _, m := range members {
			endsSoon(t, m, &session.AbortError{Reason: session.ReasonCoordinatorLost})
		}
	})
}

// TestEndAtAFullControlBucket covers a session whose own members fill its
// control bucket, which only they can: no write fits, not even its end. The
// coordinator keeps trying to record the end, stops once the session is
// removed or the coordinator shuts down, and the host removes the session once
// its deadline has passed.
func TestEndAtAFullControlBucket(t *testing.T) {
	t.Run("a session is removed past its deadline, which stops the retries", func(t *testing.T) {
		h := newHarness(t)
		ctx := within(t)
		spec := h.ensure(1)
		h.fillControl(h.connect(spec, 0))
		h.clock.Step(time.Hour)
		h.awaitRetry(spec)
		_, ok := h.ended(spec)
		require.False(t, ok, "the bucket must refuse the end")
		require.NoError(t, h.srv.Remove(ctx, spec.UID))
		require.NoError(t, returns(t, "Shutdown", func() error { return h.srv.Shutdown(within(t)) }))
	})

	t.Run("a full bucket does not reach another session", func(t *testing.T) {
		h := newHarness(t)
		spec, other := h.ensure(1), h.ensure(1)
		h.fillControl(h.connect(spec, 0))
		o := h.connect(other, 0)
		require.NoError(t, o.arrive(within(t), "admitted"))
		require.NoError(t, o.fail(within(t), session.ReasonRefused))
		// Shutdown could not record the full session's end.
		require.NoError(t, h.srv.Remove(within(t), spec.UID))
	})

	t.Run("shutting down stops the retries", func(t *testing.T) {
		h := newHarness(t)
		spec := h.ensure(1)
		h.fillControl(h.connect(spec, 0))
		h.clock.Step(time.Hour)
		h.awaitRetry(spec)
		require.Error(t, returns(t, "Shutdown", func() error { return h.srv.Shutdown(within(t)) }),
			"the bucket refuses CoordinatorLost too")
	})
}

// fillControl writes arrivals through m until its session's control bucket
// refuses one, which leaves no room to record the session's end either.
func (h *harness) fillControl(m *member) {
	h.t.Helper()
	ctx := within(h.t)
	var err error
	for i := 0; err == nil; i++ {
		err = m.arrive(ctx, fmt.Sprintf("barrier-%d", i))
	}
	requireCode(h.t, err, codeStoreFailed)
}

// smallDataReservations leaves room for four members in one or two sessions,
// while keeping room in the separate file store for more control buckets.
func smallDataReservations(cfg *Config) {
	cfg.MaxBytes, cfg.MaxValue, cfg.MaxLibraryKeys = 9<<20, 64<<10, 8
	cfg.MemberBytes = 2 << 20
}

// awaitRetry waits until the coordinator has failed to record the end of
// spec's session, and is trying again.
func (h *harness) awaitRetry(spec Spec) {
	h.t.Helper()
	h.awaitLog(spec, "retrying until its end is recorded", 10*time.Second)
}

// awaitLog waits, for at most wait, until the coordinator has logged a line
// about spec's session that holds text.
func (h *harness) awaitLog(spec Spec, text string, wait time.Duration) {
	h.t.Helper()
	require.Eventually(h.t, func() bool {
		return slices.ContainsFunc(h.logs.all(), func(line string) bool {
			return strings.Contains(line, text) && strings.Contains(line, string(spec.UID))
		})
	}, wait, 5*time.Millisecond, "the coordinator did not log %q", text)
}

// TestWatchStopsOnItsOwn covers the coordinator's watch of a session stopping
// while the session is open. A member deletes the watch's consumer, which its
// permissions allow on its own buckets, and takes the freed slot, so the
// bucket is at its consumer limit when nats.go, missing the consumer's
// heartbeats, recreates it, and nats.go stops the watch. The deadline still
// fails the session, and once a slot frees, the coordinator watches again and
// sees the end, which ends the session's life. nats.go misses two heartbeats
// first, so the test waits about ten seconds.
func TestWatchStopsOnItsOwn(t *testing.T) {
	h := newHarness(t)
	ctx := within(t)
	spec := h.ensure(1)
	h.clock.Await(t, time.Hour)
	m := h.connect(spec, 0)
	stream := "KV_" + m.control.Bucket()
	str, err := h.srv.js.Stream(ctx, stream)
	require.NoError(t, err)
	var watched string
	list := str.ListConsumers(ctx)
	for c := range list.Info() {
		if !strings.HasPrefix(c.Config.DeliverSubject, session.InboxPrefix(string(spec.UID), m.id)+".") {
			watched = c.Name
		}
	}
	require.NoError(t, list.Err())
	require.NotEmpty(t, watched, "the coordinator must watch the session")

	// The member holds every consumer its share allows, its watch of the end
	// included, then deletes the coordinator's consumer and takes its slot.
	life, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	hold := func(ctx context.Context) {
		_, err := m.control.Watch(ctx, "barrier.x.*")
		require.NoError(t, err)
	}
	for range session.MaxConsumersPerMember - 1 {
		hold(life)
	}
	reply, err := m.nc.Request("$JS.API.CONSUMER.DELETE."+stream+"."+watched, nil, 2*time.Second)
	require.NoError(t, err)
	require.Contains(t, string(reply.Data), `"success":true`)
	last, free := context.WithCancel(life)
	hold(last)

	h.awaitLog(spec, "The session's watch stopped; watching again", 30*time.Second)
	require.Eventually(t, func() bool { return slicesContain(h.logs.all(), "recreating ordered consumer") },
		5*time.Second, 5*time.Millisecond, "nats.go's error must reach the coordinator's log")
	h.clock.Step(time.Hour)
	require.ErrorIs(t, awaitEnd(t, m), &session.AbortError{Reason: session.ReasonDeadlineExceeded})
	reason, ok := h.ended(spec)
	require.True(t, ok)
	assert.Equal(t, session.ReasonDeadlineExceeded, reason)

	a := h.srv.lookup(spec.UID)
	require.NoError(t, a.life.Err(), "the session's life must outlast its watch")
	free()
	select {
	case <-a.life.Done():
	case <-ctx.Done():
		t.Fatal("the coordinator did not watch the session again once a slot freed")
	}
}

// endsSoon checks that m sees its session end as want says within twice the
// longest wait between tries to record the end.
func endsSoon(t *testing.T, m *member, want error) {
	t.Helper()
	soon := 2 * backoff.New().Cap
	select {
	case <-m.done:
		require.ErrorIs(t, m.err, want)
	case <-time.After(soon):
		t.Fatalf("the session did not end with %v within %v", want, soon)
	}
}

// TestInvalidReason covers a member that writes the ended key with bytes that
// are no condition reason: the session fails with InvalidReason, and the bytes
// reach the log by their size only.
func TestInvalidReason(t *testing.T) {
	h := newHarness(t)
	ctx := within(t)
	spec := h.ensure(2)
	m := h.connect(spec, 1)
	nc, _ := h.raw(spec, 0)
	js, err := jetstream.New(nc)
	require.NoError(t, err)
	kv, err := js.KeyValue(ctx, session.ControlBucket(string(spec.UID)))
	require.NoError(t, err)
	_, err = kv.Create(ctx, session.KeyEnded, []byte("not a reason: secret\x00"))
	require.NoError(t, err)

	require.ErrorIs(t, awaitEnd(t, m), &session.AbortError{Reason: session.ReasonInvalid})
	require.Eventually(t, func() bool { return len(h.events(spec)) == 2 }, 5*time.Second, 5*time.Millisecond)
	assert.Equal(t, "failed "+session.ReasonInvalid, h.events(spec)[1])
	for _, line := range h.logs.all() {
		assert.NotContains(t, line, "secret")
	}
}

// TestOldConnectionDoesNotStartGrace covers a reconnect admitted before its
// session was recreated. The server never counted that connection.
func TestOldConnectionDoesNotStartGrace(t *testing.T) {
	h := newHarness(t)
	spec := h.spec(1)
	conn := natsserver.ClientInfo{ID: 1, User: session.UserName(string(spec.UID), spec.Members[0].ID)}
	h.srv.connected(conn)
	require.NoError(t, h.srv.Ensure(within(t), spec))
	h.srv.disconnected(conn)
	require.Zero(t, h.clock.Armed(DefaultGrace))
}

// TestRemove covers the outcome and the removal of the buckets. An open
// session fails with Cancelled before its deadline and DeadlineExceeded at or
// past it. An ended session keeps its outcome. Removal deletes the buckets,
// including buckets left without a session.
func TestRemove(t *testing.T) {
	h := newHarness(t)
	ctx := within(t)

	t.Run("an open session is cancelled, then deleted", func(t *testing.T) {
		h := h.sub(t)
		spec := h.ensure(2)
		require.NoError(t, h.srv.Remove(ctx, spec.UID))
		require.Eventually(t, func() bool { return len(h.events(spec)) == 2 }, 5*time.Second, 5*time.Millisecond)
		assert.Equal(t, "failed "+session.ReasonCancelled, h.events(spec)[1])
		for _, bucket := range session.Buckets(string(spec.UID)) {
			_, err := h.srv.js.KeyValue(ctx, bucket)
			require.ErrorIs(t, err, jetstream.ErrBucketNotFound)
		}
		require.Nil(t, h.srv.lookup(spec.UID))
		require.NoError(t, h.srv.Remove(ctx, spec.UID), "removing twice")
	})

	t.Run("removal reaches the deadline before the timer runs", func(t *testing.T) {
		h := h.sub(t)
		spec := h.ensure(2)
		a := h.srv.lookup(spec.UID)
		require.NotNil(t, a)
		require.True(t, a.deadline.Stop(), "keep the deadline callback from recording the outcome first")
		h.clock.SetTime(spec.Deadline)

		require.NoError(t, h.srv.Remove(ctx, spec.UID))

		require.Eventually(t, func() bool { return len(h.events(spec)) == 2 }, 5*time.Second, 5*time.Millisecond)
		assert.Equal(t, []string{"opened", "failed " + session.ReasonDeadlineExceeded}, h.events(spec))
	})

	t.Run("an ended session keeps its outcome", func(t *testing.T) {
		h := h.sub(t)
		spec := h.ensure(2)
		require.NoError(t, h.srv.FailUncommitted(ctx, spec.UID, session.ReasonRefused))
		h.clock.SetTime(spec.Deadline)

		require.NoError(t, h.srv.Remove(ctx, spec.UID))

		require.Eventually(t, func() bool { return len(h.events(spec)) == 2 }, 5*time.Second, 5*time.Millisecond)
		assert.Equal(t, []string{"opened", "failed " + session.ReasonRefused}, h.events(spec))
	})

	t.Run("buckets left without a session", func(t *testing.T) {
		h := h.sub(t)
		spec := h.spec(1)
		buckets, _ := h.srv.bucketSpecs(spec)
		for _, b := range buckets[:2] {
			_, err := h.srv.createBucket(ctx, b)
			require.NoError(t, err)
		}
		require.Nil(t, h.srv.lookup(spec.UID))
		require.NoError(t, h.srv.Remove(ctx, spec.UID))
		for _, b := range buckets {
			_, err := h.srv.js.KeyValue(ctx, b.name)
			require.ErrorIs(t, err, jetstream.ErrBucketNotFound)
		}
	})

	t.Run("an unknown attempt", func(t *testing.T) {
		require.NoError(t, h.srv.Remove(ctx, "unknown"))
	})
}

// TestFailUncommitted covers failing a session before the commit, as the host
// does once its group resource's deletion starts, or once a member fails: the
// session fails with the reason unless every member has arrived at the
// admitted barrier, or did when FailUncommitted last looked, and a session
// that ended keeps its end. What a member makes of it is sessiontest's to
// test.
func TestFailUncommitted(t *testing.T) {
	h := newHarness(t)
	ctx := within(t)

	for _, tc := range []struct {
		name          string
		barrier       string
		deleteArrival bool
	}{
		{name: "an arrival at another barrier does not count", barrier: "other"},
		{name: "a deleted arrival does not count", barrier: session.BarrierAdmitted, deleteArrival: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := h.sub(t)
			spec := h.ensure(3)
			members := h.connectAll(spec)
			require.NoError(t, members[0].arrive(ctx, session.BarrierAdmitted))
			require.NoError(t, members[1].arrive(ctx, session.BarrierAdmitted))
			require.NoError(t, members[2].arrive(ctx, tc.barrier))
			if tc.deleteArrival {
				require.NoError(t, members[2].control.Delete(ctx, session.BarrierKey(session.BarrierAdmitted, members[2].id)))
			}
			require.NoError(t, h.srv.FailUncommitted(ctx, spec.UID, "PodIPChanged"))
			for _, m := range members {
				require.ErrorIs(t, awaitEnd(t, m), &session.AbortError{Reason: "PodIPChanged"})
			}
			value, ok := h.ended(spec)
			require.True(t, ok)
			assert.Equal(t, "PodIPChanged", value)
		})
	}

	t.Run("a session every member has arrived in stays open", func(t *testing.T) {
		h := h.sub(t)
		spec := h.ensure(2)
		members := h.connectAll(spec)
		for _, m := range members {
			require.NoError(t, m.arrive(ctx, session.BarrierAdmitted))
		}
		require.NoError(t, h.srv.FailUncommitted(ctx, spec.UID, session.ReasonCancelled))
		_, ok := h.ended(spec)
		assert.False(t, ok)
		assert.Equal(t, []string{"opened"}, h.events(spec))
	})

	t.Run("a commit once seen keeps the session open", func(t *testing.T) {
		h := h.sub(t)
		spec := h.ensure(2)
		members := h.connectAll(spec)
		for _, m := range members {
			require.NoError(t, m.arrive(ctx, session.BarrierAdmitted))
		}
		require.NoError(t, h.srv.FailUncommitted(ctx, spec.UID, session.ReasonCancelled))
		require.NoError(t, members[1].control.Delete(ctx, session.BarrierKey(session.BarrierAdmitted, members[1].id)),
			"an arrival deleted after the commit")
		require.NoError(t, h.srv.FailUncommitted(ctx, spec.UID, session.ReasonCancelled))
		_, ok := h.ended(spec)
		assert.False(t, ok)
		assert.Equal(t, []string{"opened"}, h.events(spec))
	})

	t.Run("a session that ended keeps its end", func(t *testing.T) {
		h := h.sub(t)
		spec := h.ensure(1)
		m := h.connect(spec, 0)
		require.NoError(t, m.fail(ctx, "Refused"))
		require.NoError(t, h.srv.FailUncommitted(ctx, spec.UID, session.ReasonCancelled))
		value, _ := h.ended(spec)
		assert.Equal(t, "Refused", value)
	})

	t.Run("a reason that is no condition reason", func(t *testing.T) {
		h := h.sub(t)
		spec := h.ensure(1)
		for _, reason := range []string{"", "not a reason", strings.Repeat("A", 1025)} {
			require.ErrorIs(t, h.srv.FailUncommitted(ctx, spec.UID, reason), session.ErrInvalid, "%q", reason)
		}
		_, ok := h.ended(spec)
		assert.False(t, ok, "the session must stay open")
	})

	t.Run("an unknown attempt", func(t *testing.T) {
		require.ErrorIs(t, h.srv.FailUncommitted(ctx, "unknown", session.ReasonCancelled), session.ErrNotFound)
	})
}

// TestEnded covers what the host reads of a session: whether the coordinator
// holds it, from Ensure until Remove, and whether it has ended, however it
// ended.
func TestEnded(t *testing.T) {
	h := newHarness(t)
	ctx := within(t)
	requireEnded := func(t *testing.T, uid types.UID, wantEnded, wantHeld bool) {
		t.Helper()
		ended, held := h.srv.Ended(uid)
		assert.Equal(t, wantEnded, ended, "ended")
		assert.Equal(t, wantHeld, held, "held")
	}

	t.Run("from Ensure until Remove", func(t *testing.T) {
		spec := h.spec(1)
		requireEnded(t, spec.UID, false, false)
		require.NoError(t, h.srv.Ensure(ctx, spec))
		requireEnded(t, spec.UID, false, true)
		require.NoError(t, h.srv.FailUncommitted(ctx, spec.UID, "Refused"))
		requireEnded(t, spec.UID, true, true)
		require.NoError(t, h.srv.Remove(ctx, spec.UID))
		requireEnded(t, spec.UID, false, false)
	})

	t.Run("a member's end, once the coordinator has seen it", func(t *testing.T) {
		spec := h.ensure(2)
		m := h.connect(spec, 0)
		require.NoError(t, m.fail(ctx, "Refused"))
		require.Eventually(t, func() bool {
			ended, _ := h.srv.Ended(spec.UID)
			return ended
		}, 5*time.Second, 5*time.Millisecond)
	})
}

// TestMemberConnectionsBeyondConnzLimitAreClosed checks that removal sees
// authenticated members before their CONNECT advisories are processed.
func TestMemberConnectionsBeyondConnzLimitAreClosed(t *testing.T) {
	h := newHarness(t)
	other := h.ensure(1)
	spec := h.ensure(2)
	filler := make([]*nats.Conn, natsserver.DefaultConnListSize)
	t.Cleanup(func() {
		for _, nc := range filler {
			if nc != nil {
				nc.Close()
			}
		}
	})
	var opening errgroup.Group
	opening.SetLimit(16)
	for i := range filler {
		opening.Go(func() error {
			nc, err := nats.Connect("", nats.InProcessServer(h.srv.ns), nats.NoReconnect(), nats.Token(agentToken),
				nats.UserInfo(session.UserName(string(other.UID), other.Members[0].ID), ""))
			filler[i] = nc
			return err
		})
	}
	require.NoError(t, opening.Wait())
	ctx := within(t)
	// Pause the advisory subscriber before the attempt's members connect.
	paused, resume := make(chan struct{}), make(chan struct{})
	require.NoError(t, h.srv.events.Barrier(func() {
		close(paused)
		<-resume
	}))
	unpaused := false
	defer func() {
		if !unpaused {
			close(resume)
		}
	}()
	select {
	case <-paused:
	case <-ctx.Done():
		t.Fatal("the advisory handler did not pause")
	}

	for i := range spec.Members {
		nc, _ := h.raw(spec, i)
		require.NoError(t, nc.FlushWithContext(ctx))
	}
	a := h.srv.lookup(spec.UID)
	h.srv.mu.Lock()
	counted := len(a.conns)
	h.srv.mu.Unlock()
	require.Zero(t, counted, "the CONNECT events have not run")

	require.NoError(t, h.srv.Remove(ctx, spec.UID))
	conns, err := h.srv.ns.Connz(&natsserver.ConnzOptions{
		Account: appAccount, Username: true, Limit: natsserver.DEFAULT_MAX_CONNECTIONS,
	})
	require.NoError(t, err)
	var otherConnections int
	for _, conn := range conns.Conns {
		uid, _, ok := session.ParseUserName(conn.AuthorizedUser)
		if ok && uid == string(other.UID) {
			otherConnections++
		}
		require.False(t, ok && uid == string(spec.UID), "attempt member is still connected")
	}
	require.Equal(t, natsserver.DefaultConnListSize, otherConnections)

	close(resume)
	unpaused = true
	require.Nil(t, h.srv.lookup(spec.UID))
}

type bucketDeletionFailure struct {
	jetstream.JetStream
	name string
	err  error
}

func (f *bucketDeletionFailure) DeleteKeyValue(ctx context.Context, name string) error {
	if name == f.name {
		return f.err
	}
	return f.JetStream.DeleteKeyValue(ctx, name)
}

// TestRemoveRetriesBucketDeletion keeps a session while the control bucket
// may exist. Once it is gone, the members learn of removal even if a data
// bucket must be deleted on a later pass.
func TestRemoveRetriesBucketDeletion(t *testing.T) {
	t.Run("control bucket", func(t *testing.T) {
		h := newHarness(t)
		spec := h.ensure(1)
		a := h.srv.lookup(spec.UID)
		nc, _ := h.raw(spec, 0)
		ctx := within(t)
		injected := errors.New("control delete failed")
		h.srv.js = &bucketDeletionFailure{
			JetStream: h.srv.js, name: session.ControlBucket(string(spec.UID)), err: injected,
		}
		require.ErrorIs(t, h.srv.Remove(ctx, spec.UID), injected)
		require.Same(t, a, h.srv.lookup(spec.UID))
		require.NoError(t, nc.FlushWithContext(ctx))
		for _, name := range session.Buckets(string(spec.UID)) {
			_, err := h.srv.js.KeyValue(ctx, name)
			require.NoError(t, err, "the bucket %s must stay until the control bucket is gone", name)
		}
	})

	t.Run("data bucket", func(t *testing.T) {
		h := newHarness(t)
		spec := h.ensure(2)
		ctx := within(t)
		uid := string(spec.UID)
		member, err := coordinator.Connect(ctx, coordinator.Config{
			URLs: []string{"tls://" + h.srv.Addr().String()}, ServerName: "localhost",
			RootCAs: func() (*x509.CertPool, error) { return h.ca, nil },
			Attempt: uid, Member: spec.Members[0].ID, Clock: h.clock,
			Token: func() (string, error) { return agentToken, nil },
		})
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, member.Close()) })

		dataBucket := session.LibraryBucket(uid)
		created, err := h.srv.conn.SubscribeSync(natsserver.JSAdvisoryConsumerCreatedPre + ".KV_" + dataBucket + ".*")
		require.NoError(t, err)
		require.NoError(t, h.srv.conn.FlushWithContext(ctx))
		t.Cleanup(func() { require.NoError(t, created.Unsubscribe()) })
		waiting := make(chan error, 1)
		go func() {
			_, err := member.Library().Get(ctx, "pending", time.Hour)
			waiting <- err
		}()
		_, err = created.NextMsgWithContext(ctx)
		require.NoError(t, err)

		// Count this connection before removal, independent of when its
		// asynchronous CONNECT advisory runs.
		inventory, err := h.srv.ns.Connz(&natsserver.ConnzOptions{Account: appAccount, Username: true})
		require.NoError(t, err)
		user := session.UserName(uid, spec.Members[0].ID)
		var counted natsserver.ClientInfo
		for _, conn := range inventory.Conns {
			if conn.AuthorizedUser == user {
				counted = natsserver.ClientInfo{ID: conn.Cid, User: user}
			}
		}
		require.NotZero(t, counted.ID)
		h.srv.connected(counted)
		disconnected, err := h.srv.events.SubscribeSync("$SYS.ACCOUNT." + appAccount + ".DISCONNECT")
		require.NoError(t, err)
		require.NoError(t, h.srv.events.FlushWithContext(ctx))
		t.Cleanup(func() { require.NoError(t, disconnected.Unsubscribe()) })

		// Fill the bucket with records shorter than the ended record so
		// the member has to learn the outcome through its reconnect.
		control := h.srv.lookup(spec.UID).control
		for i := 0; ; i++ {
			_, err := control.Put(ctx, fmt.Sprintf("f%d", i), nil)
			if err != nil {
				apiErr, ok := errors.AsType[*jetstream.APIError](err)
				require.True(t, ok, "fill the control bucket: %v", err)
				require.EqualValues(t, 10077, apiErr.ErrorCode)
				break
			}
		}
		h.auth.unplace(true)
		base := h.srv.js
		injected := errors.New("data delete failed")
		h.srv.js = &bucketDeletionFailure{JetStream: base, name: dataBucket, err: injected}
		require.ErrorIs(t, h.srv.Remove(ctx, spec.UID), injected)
		require.Nil(t, h.srv.lookup(spec.UID))
		msg, err := disconnected.NextMsgWithContext(ctx)
		require.NoError(t, err)
		// Handle the real advisory here as well, so the timer assertion
		// can run after the handler without depending on its scheduling.
		h.srv.event(msg)
		require.Zero(t, h.clock.Armed(DefaultGrace))
		select {
		case err := <-waiting:
			require.ErrorIs(t, err, session.ErrCoordinatorLost)
		case <-ctx.Done():
			t.Fatal("the member did not learn its session was removed")
		}
		require.False(t, h.auth.held.Load(), "reconnect uses authorization without placement")
		h.srv.js = base
		require.NoError(t, h.srv.Remove(ctx, spec.UID))
		_, err = base.KeyValue(ctx, dataBucket)
		require.ErrorIs(t, err, jetstream.ErrBucketNotFound)
	})
}

// TestEnsureCancelledWhileWatching is a stress test. It ends Ensure's context
// while follow may still be creating the session's watch: as soon as the
// session's control bucket reports the watch's consumer. nats.go may never
// close the channel of a watch cancelled as it is created
// (nats-io/nats.go#2223), so an Ensure that waited for that channel would
// never return, and, since Ensure holds control, neither would Remove or
// Shutdown. Nothing makes the cancellation land in that window, which only a
// hook in production code could hold open, so each Ensure gives the race one
// chance and the test ensures many attempts. The window is narrow: before the
// fix, the test hung in 1 of 8 concurrent runs of 100 under -race.
func TestEnsureCancelledWhileWatching(t *testing.T) {
	h := newHarness(t)
	var cancellations atomic.Int64
	for i := range 100 {
		spec := h.spec(1)
		ctx, cancel := context.WithCancel(context.Background())
		watched, err := h.srv.conn.Subscribe(fmt.Sprintf("%s.KV_%s.*", natsserver.JSAdvisoryConsumerCreatedPre,
			session.ControlBucket(string(spec.UID))), func(*nats.Msg) {
			cancellations.Add(1)
			cancel()
		})
		require.NoError(t, err)
		err = returns(t, fmt.Sprintf("Ensure %d", i), func() error { return h.srv.Ensure(ctx, spec) })
		cancel()
		require.NoError(t, watched.Unsubscribe())
		if err != nil {
			require.ErrorIs(t, err, context.Canceled, "Ensure %d", i)
		}
		require.NoError(t, returns(t, fmt.Sprintf("Remove %d", i), func() error {
			return h.srv.Remove(within(t), spec.UID)
		}))
	}
	t.Logf("consumer-created hook cancellations: %d", cancellations.Load())
	require.Positive(t, cancellations.Load(), "the consumer-created hook never cancelled Ensure")
	require.NoError(t, returns(t, "Shutdown", func() error { return h.srv.Shutdown(within(t)) }))
}

// returns calls call, and fails the test unless it returns within 20 seconds.
func returns(t *testing.T, what string, call func() error) error {
	t.Helper()
	returned := make(chan error, 1)
	go func() { returned <- call() }()
	select {
	case err := <-returned:
		return err
	case <-within(t).Done():
		t.Fatalf("%s did not return", what)
		return nil
	}
}

// TestBucketStorage checks the storage and reservations of every bucket.
func TestBucketStorage(t *testing.T) {
	h := newHarness(t)
	for _, members := range []int{1, 16, session.MaxMembers} {
		spec := h.ensure(members)
		snapshot, library, ok := h.srv.cfg.dataBytes(members)
		require.True(t, ok)
		if members > 1 {
			assert.Equal(t, int64(members)*session.DefaultMemberBytes, snapshot)
		}
		want := []struct {
			storage jetstream.StorageType
			bytes   int64
		}{
			{jetstream.FileStorage, session.ControlBytes(members)},
			{jetstream.MemoryStorage, snapshot},
			{jetstream.MemoryStorage, library},
		}
		for i, bucket := range session.Buckets(string(spec.UID)) {
			stream, err := h.srv.js.Stream(within(t), "KV_"+bucket)
			require.NoError(t, err)
			cfg := stream.CachedInfo().Config
			assert.Equal(t, want[i].storage, cfg.Storage, bucket)
			assert.Equal(t, want[i].bytes, cfg.MaxBytes, bucket)
		}
		require.NoError(t, h.srv.Remove(within(t), spec.UID))
	}
}

// TestDataReservationsFitTheLargestRecords fills the budgets with the longest
// permitted subjects and maximum-size messages, including headers.
func TestDataReservationsFitTheLargestRecords(t *testing.T) {
	h := newHarness(t, func(cfg *Config) {
		smallDataReservations(cfg)
		cfg.MemberBytes = 1
	})
	ctx := within(t)
	spec := h.longestSpec(1)
	require.NoError(t, h.srv.Ensure(ctx, spec))
	uid := string(spec.UID)

	const headerFraming = "NATS/1.0\r\nX: \r\n\r\n"
	header := nats.Header{"X": {strings.Repeat("h", valueHeadroom-len(headerFraming))}}
	for _, tt := range []struct {
		bucket, namespace string
		value, keys       int
	}{
		{session.SnapshotBucket(uid), string(session.NamespaceCuInterpose), h.srv.cfg.MaxValue, 1},
		{session.LibraryBucket(uid), string(session.NamespaceLibrary), h.srv.cfg.MaxLibraryValue, h.srv.cfg.MaxLibraryKeys},
	} {
		for i := range tt.keys {
			key := longest(fmt.Sprintf("k%d-", i), session.MaxKeyLength)
			if tt.namespace == string(session.NamespaceLibrary) {
				key = base64.RawURLEncoding.EncodeToString([]byte(key))
			}
			_, err := h.srv.js.PublishMsg(ctx, &nats.Msg{
				Subject: session.Subject(tt.bucket, tt.namespace+"."+key),
				Header:  header,
				Data:    make([]byte, tt.value),
			})
			require.NoError(t, err, "%s key %d", tt.namespace, i)
		}
		stream, err := h.srv.js.Stream(ctx, "KV_"+tt.bucket)
		require.NoError(t, err)
		info, err := stream.Info(ctx)
		require.NoError(t, err)
		assert.Equal(t, info.Config.MaxBytes, int64(info.State.Bytes), tt.namespace)
	}
}

// TestReservationRollback checks that a refusal at the last bucket frees
// the previous reservations. The same attempt succeeds once room frees.
func TestReservationRollback(t *testing.T) {
	h := newHarness(t, func(cfg *Config) {
		smallDataReservations(cfg)
		cfg.MaxLibraryKeys = 640
	})
	ctx := within(t)
	first, retry := h.ensure(1), h.spec(1)
	err := h.srv.Ensure(ctx, retry)
	require.ErrorIs(t, err, session.ErrTooMany)
	require.ErrorContains(t, err, session.LibraryBucket(string(retry.UID)))
	require.Nil(t, h.srv.lookup(retry.UID))
	for _, bucket := range session.Buckets(string(retry.UID)) {
		_, err := h.srv.js.KeyValue(ctx, bucket)
		require.ErrorIs(t, err, jetstream.ErrBucketNotFound, bucket)
	}
	require.NoError(t, h.srv.Remove(ctx, first.UID))
	require.NoError(t, h.srv.Ensure(ctx, retry))
}

// TestTerminalSessionsReserveOnlyControl covers an attempt expiring while
// waiting for memory, as well as attempts that could never reserve their data.
func TestTerminalSessionsReserveOnlyControl(t *testing.T) {
	h := newHarness(t, smallDataReservations)
	ctx := within(t)
	h.ensure(4)
	waiting := h.spec(1)
	waiting.Deadline = h.clock.Now().Add(time.Minute)
	require.ErrorIs(t, h.srv.Ensure(ctx, waiting), session.ErrTooMany)
	h.clock.Step(time.Minute)

	tooLarge := h.spec(5)
	lateAndTooLarge := h.spec(5)
	lateAndTooLarge.Deadline = h.clock.Now()
	for _, tt := range []struct {
		spec   Spec
		reason string
	}{
		{waiting, session.ReasonDeadlineExceeded},
		{tooLarge, session.ReasonRefused},
		{lateAndTooLarge, session.ReasonDeadlineExceeded},
	} {
		require.NoError(t, h.srv.Ensure(ctx, tt.spec))
		reason, ok := h.ended(tt.spec)
		require.True(t, ok)
		assert.Equal(t, tt.reason, reason)
		uid := string(tt.spec.UID)
		for _, bucket := range []string{session.SnapshotBucket(uid), session.LibraryBucket(uid)} {
			_, err := h.srv.js.KeyValue(ctx, bucket)
			require.ErrorIs(t, err, jetstream.ErrBucketNotFound)
		}
		require.NoError(t, h.srv.Remove(ctx, tt.spec.UID))
	}
}

// TestDataReservationOverflow checks a valid one-member budget whose
// multiplication for a larger session would overflow.
func TestDataReservationOverflow(t *testing.T) {
	h := newHarness(t, func(cfg *Config) {
		cfg.MaxBytes = math.MaxInt64
		cfg.MemberBytes = math.MaxInt64 / 2
	})
	spec := h.ensure(3)
	reason, ok := h.ended(spec)
	require.True(t, ok)
	assert.Equal(t, session.ReasonRefused, reason)
}

// TestControlBucketFitsAnHonestSession writes what the largest honest session
// puts in its control bucket, with the longest names, which its size must
// hold: session.MaxMembers members, each arriving at
// session.ArrivalsPerMember barriers and leaving, and a member's failure with
// the longest reason. Meta is written by Ensure.
func TestControlBucketFitsAnHonestSession(t *testing.T) {
	h := newHarness(t)
	ctx := within(t)
	spec := h.longestSpec(session.MaxMembers)
	require.NoError(t, h.srv.Ensure(ctx, spec))
	kv := h.srv.lookup(spec.UID).control
	for _, m := range spec.Members {
		for b := range session.ArrivalsPerMember {
			_, err := kv.Put(ctx, session.BarrierKey(longest(fmt.Sprintf("barrier-%d-", b), session.MaxNameLength), m.ID),
				nil)
			require.NoError(t, err, "member %s barrier %d", m.ID, b)
		}
	}
	_, err := kv.Create(ctx, session.KeyEnded, []byte(strings.Repeat("A", session.MaxControlValue)))
	require.NoError(t, err)
	for _, m := range spec.Members {
		_, err := kv.Put(ctx, session.LeftKey(m.ID), nil)
		require.NoError(t, err, "member %s", m.ID)
	}
	stream, err := h.srv.js.Stream(ctx, "KV_"+session.ControlBucket(string(spec.UID)))
	require.NoError(t, err)
	info, err := stream.Info(ctx)
	require.NoError(t, err)
	assert.LessOrEqual(t, int64(info.State.Bytes), session.ControlBytes(len(spec.Members)))
	t.Logf("%d of %d bytes", info.State.Bytes, session.ControlBytes(len(spec.Members)))
}

// TestControlBucketHoldsItsWorstCase fills a control bucket with the records
// its size is derived from, each with the longest names and the largest
// value: every one of them fits beside Meta, and not one more.
func TestControlBucketHoldsItsWorstCase(t *testing.T) {
	const members = 2
	h := newHarness(t)
	ctx := within(t)
	spec := h.longestSpec(members)
	require.NoError(t, h.srv.Ensure(ctx, spec))
	kv := h.srv.lookup(spec.UID).control
	value := make([]byte, session.MaxControlValue)
	arrive := func(i int) error {
		_, err := kv.Put(ctx, session.BarrierKey(longest(fmt.Sprintf("barrier-%d-", i), session.MaxNameLength),
			spec.Members[0].ID), value)
		return err
	}
	// Each member's arrivals and departure, and the session's end.
	records := members*(session.ArrivalsPerMember+1) + 1
	for i := range records {
		require.NoError(t, arrive(i), "record %d of %d", i+1, records)
	}
	requireCode(t, arrive(records), codeStoreFailed, "a record past the worst case must not fit")
	// Shutdown could not record the full session's end.
	require.NoError(t, h.srv.Remove(ctx, spec.UID))
}

// longestSpec returns the spec of a new attempt with n members, whose UID and
// member IDs are as long as package session allows, and whose deadline is an
// hour away.
func (h *harness) longestSpec(n int) Spec {
	spec := Spec{
		UID:      types.UID(longest(fmt.Sprintf("uid-%d-", time.Now().UnixNano()), session.MaxAttemptLength)),
		Deadline: h.clock.Now().Add(time.Hour),
	}
	for i := range n {
		spec.Members = append(spec.Members,
			session.Member{ID: longest(fmt.Sprintf("member-%d-", i), session.MaxNameLength), Rank: i})
	}
	return spec
}

// longest pads prefix to n bytes.
func longest(prefix string, n int) string { return prefix + strings.Repeat("x", n-len(prefix)) }
