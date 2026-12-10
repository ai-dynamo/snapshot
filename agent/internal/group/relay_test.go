// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package group

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/netip"
	"os"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/agent/internal/group/relaytest"
	"github.com/ai-dynamo/snapshot/coordinator"
	"github.com/ai-dynamo/snapshot/coordinator/session"
)

// These tests stand in for a cuInterpose relay: they write the frames it
// writes, as raw MessagePack maps, on its end of a socket the agent serves.

func TestRelaysRunARoundThroughTheSession(t *testing.T) {
	members := joinAll(t, 3)
	// Rank 1 has no CUDA processes, so it runs no relay.
	each(t, members, func(ctx context.Context, m *Member) error {
		return m.Admit(ctx, Admission{PodIP: netip.MustParseAddr("10.1.0.1"), RunsRelay: m.Rank() != 1})
	})
	relay, err := members[1].OpenRelay(within(t))
	require.NoError(t, err)
	require.Nil(t, relay)
	leader, follower := openRelay(t, members[0]), openRelay(t, members[2])
	assert.Equal(t, []string{"--rank", "2", "--relay-ranks", "0,2"}, follower.args[:4])

	write(t, follower.conn, map[string]any{"op": "get", "id": 1, "key": "inspect.1.cmd", "wait_ms": 60_000})
	assert.Equal(t, answer{"id": uint64(1), "ok": true}, call(t, leader.conn,
		map[string]any{"op": "insert", "id": 1, "key": "inspect.1.cmd", "value": []byte("INSPECT")}))
	assert.Equal(t, answer{"id": uint64(1), "ok": true, "value": []byte("INSPECT")}, read(t, follower.conn))
	assert.Equal(t, answer{"id": uint64(2), "ok": true}, call(t, follower.conn,
		map[string]any{"op": "insert", "id": 2, "key": "inspect.1.reply.2", "value": []byte("records")}))
	assert.Equal(t, answer{"id": uint64(7), "ok": true, "value": []byte("records")}, call(t, leader.conn,
		map[string]any{"op": "get", "id": 7, "key": "inspect.1.reply.2", "wait_ms": 60_000}))

	// The relays' keys stay in the cuinterpose namespace.
	_, err = members[1].agent.Get(within(t), "inspect.1.cmd", 0)
	require.ErrorIs(t, err, session.ErrNotFound)
	got, err := members[1].session.CuInterpose().Get(within(t), "inspect.1.cmd", 0)
	require.NoError(t, err)
	assert.Equal(t, []byte("INSPECT"), got)
	assert.Equal(t, answer{"id": uint64(8), "ok": true}, call(t, leader.conn,
		map[string]any{"op": "delete", "id": 8, "key": "inspect.1.cmd"}))
	_, err = members[1].session.CuInterpose().Get(within(t), "inspect.1.cmd", 0)
	require.ErrorIs(t, err, session.ErrNotFound)
}

func TestRelayDeadlineIsTheSessionsRoundedUpToTheSecond(t *testing.T) {
	for _, tc := range []struct {
		name     string
		deadline time.Time
		want     string
	}{
		{"a deadline on a second", time.Unix(1_000_000, 0), "1000000"},
		{"a deadline just past a second", time.Unix(1_000_000, 1), "1000001"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			meta := session.Meta{
				Deadline: tc.deadline,
				Members:  []session.Member{{ID: "member-0"}, {ID: "member-1", Rank: 1}},
			}
			m := &Member{session: metaSession{meta: meta}, admissions: []Admission{{RunsRelay: true}, {RunsRelay: true}}}
			assert.Equal(t, []string{"--rank", "0", "--relay-ranks", "0,1", "--deadline", tc.want}, m.relayArgs())
		})
	}
}

func TestRelayAnswersInAnyOrderAndRefusesAnIDAlreadyPending(t *testing.T) {
	members := joinAll(t, 2)
	r := openRelay(t, members[0])
	peer := members[1].session.CuInterpose()

	write(t, r.conn, map[string]any{"op": "get", "id": 1, "key": "inspect.1.cmd", "wait_ms": 60_000})
	assert.Equal(t, answer{"id": uint64(2), "ok": true},
		call(t, r.conn, map[string]any{"op": "insert", "id": 2, "key": "x", "value": []byte("x")}),
		"a waiting get does not hold up a later request")
	assert.Equal(t, answer{"id": uint64(1), "ok": false, "code": "INVALID"},
		call(t, r.conn, map[string]any{"op": "get", "id": 1, "key": "x", "wait_ms": 0}))
	assert.Equal(t, answer{"id": uint64(3), "ok": false, "code": "INVALID"},
		call(t, r.conn, map[string]any{"op": "rename", "id": 3}))
	assert.Equal(t, answer{"id": uint64(4), "ok": false, "code": "EXISTS"},
		call(t, r.conn, map[string]any{"op": "insert", "id": 4, "key": "x", "value": []byte("y")}))
	assert.Equal(t, answer{"id": uint64(5), "ok": false, "code": "NOT_FOUND"},
		call(t, r.conn, map[string]any{"op": "get", "id": 5, "key": "y", "wait_ms": 0}), "a zero wait does not wait")

	require.NoError(t, peer.Insert(within(t), "inspect.1.cmd", []byte{}))
	assert.Equal(t, answer{"id": uint64(1), "ok": true, "value": []byte{}}, read(t, r.conn),
		"the first get with id 1 is still the one answered, with its empty value")
}

// Pause the kernel write after the socket has accepted part of the GET reply.
// The store must retain its delivery through the rest of the write.
func TestRelayHoldsGETDeliveryUntilItsWholeAnswerIsWritten(t *testing.T) {
	agent, peer := relaySocketPair(t)
	synctest.Test(t, func(t *testing.T) {
		value := make([]byte, 64<<10)
		store := &observedGetStore{Store: recordedStore{record: value}}
		blocked, release := make(chan struct{}), make(chan struct{})
		hold := sync.OnceFunc(func() {
			close(blocked)
			<-release
		})
		meta := session.Meta{Members: []session.Member{{ID: "rank-0"}}}
		member := &Member{session: holdingSession{metaSession{meta: meta}, store}}
		p := newRelayProxy(heldRelayWrite{agent, hold}, member)
		write(t, peer, map[string]any{"op": "get", "id": 9, "key": "data", "wait_ms": 0})
		require.NoError(t, peer.CloseWrite())
		require.ErrorIs(t, p.read(t.Context()), io.EOF)
		<-blocked
		synctest.Wait()
		assert.False(t, store.returned.Load(), "GetTo returned with its reply only partly written")

		close(release)
		require.Equal(t, answer{"id": uint64(9), "ok": true, "value": value}, read(t, peer))
		synctest.Wait()
		assert.True(t, store.returned.Load(), "GetTo still holds its delivery after writing the reply")
	})
}

type heldRelayWrite struct {
	*net.UnixConn
	hold func()
}

func (c heldRelayWrite) SyscallConn() (syscall.RawConn, error) {
	raw, err := c.UnixConn.SyscallConn()
	return heldRawWrite{raw, c.hold}, err
}

type heldRawWrite struct {
	syscall.RawConn
	hold func()
}

func (r heldRawWrite) Write(write func(uintptr) bool) error {
	return r.RawConn.Write(func(fd uintptr) bool {
		done := write(fd)
		if !done {
			r.hold()
		}
		return done
	})
}

type observedGetStore struct {
	coordinator.Store
	returned atomic.Bool
}

func (s *observedGetStore) GetTo(ctx context.Context, key string, wait time.Duration, consume func([]byte)) error {
	defer s.returned.Store(true)
	return s.Store.GetTo(ctx, key, wait, consume)
}

func TestRelayKeepsAnIDUntilItsWholeAnswerIsWritten(t *testing.T) {
	members := joinAll(t, 2)
	agent, peer := relaySocketPair(t)
	done := make(chan error, 1)
	go func() { done <- serveRelay(t.Context(), agent, members[0]) }()
	t.Cleanup(func() {
		_ = peer.Close()
		<-done
	})

	ctx := within(t)
	store := members[1].session.CuInterpose()
	value := make([]byte, 256<<10) // Larger than the agent's send buffer.
	require.NoError(t, store.Insert(ctx, "large", value))
	write(t, peer, map[string]any{"op": "get", "id": 1, "key": "large", "wait_ms": 0})
	var header [4]byte
	_, err := io.ReadFull(peer, header[:])
	require.NoError(t, err)

	// The first frame has started and cannot finish until we read its body.
	insert := func(id int, key string) {
		write(t, peer, map[string]any{"op": "insert", "id": id, "key": key, "value": []byte(key)})
	}
	insert(1, "duplicate-writing")
	insert(2, "queued")
	insert(2, "duplicate-queued")
	insert(3, "independent")
	_, err = store.Get(ctx, "independent", time.Minute)
	require.NoError(t, err, "unrelated requests still run while the writer is blocked")

	first, err := relaytest.ReadFrame(io.MultiReader(bytes.NewReader(header[:]), peer))
	require.NoError(t, err)
	require.Equal(t, answer{"id": uint64(1), "ok": true, "value": value}, first)
	insert(1, "immediate-reuse")
	var replies []answer
	for range 5 {
		replies = append(replies, read(t, peer))
	}
	require.ElementsMatch(t, []answer{
		{"id": uint64(1), "ok": false, "code": "INVALID"},
		{"id": uint64(2), "ok": true},
		{"id": uint64(2), "ok": false, "code": "INVALID"},
		{"id": uint64(3), "ok": true},
		{"id": uint64(1), "ok": true},
	}, replies)
	for _, key := range []string{"duplicate-writing", "duplicate-queued"} {
		_, err := store.Get(ctx, key, 0)
		require.ErrorIs(t, err, session.ErrNotFound, key)
	}
	reused, err := store.Get(ctx, "immediate-reuse", 0)
	require.NoError(t, err)
	require.Equal(t, []byte("immediate-reuse"), reused)
}

// The relays' leader reads every follower's reply at once, and the agent
// answers each read when its key arrives, which need not be the order the
// leader asked in. Each answer carries the id of its own read, so the leader
// can tell which rank a value is from.
func TestRelayAnswersTheLeadersReadsInTheOrderTheirRepliesArrive(t *testing.T) {
	members := joinAll(t, 3)
	each(t, members, func(ctx context.Context, m *Member) error {
		return m.Admit(ctx, Admission{PodIP: netip.MustParseAddr("10.1.0.1"), RunsRelay: true})
	})
	leader, rank1, rank2 := openRelay(t, members[0]), openRelay(t, members[1]), openRelay(t, members[2])

	write(t, leader.conn, map[string]any{"op": "get", "id": 1, "key": "inspect.1.reply.1", "wait_ms": 60_000})
	write(t, leader.conn, map[string]any{"op": "get", "id": 2, "key": "inspect.1.reply.2", "wait_ms": 60_000})

	assert.Equal(t, answer{"id": uint64(1), "ok": true}, call(t, rank2.conn,
		map[string]any{"op": "insert", "id": 1, "key": "inspect.1.reply.2", "value": []byte("the records of rank 2")}))
	assert.Equal(t, answer{"id": uint64(2), "ok": true, "value": []byte("the records of rank 2")}, read(t, leader.conn),
		"the leader's next frame, once rank 2 has replied")

	assert.Equal(t, answer{"id": uint64(1), "ok": true}, call(t, rank1.conn,
		map[string]any{"op": "insert", "id": 1, "key": "inspect.1.reply.1", "value": []byte("the records of rank 1")}))
	assert.Equal(t, answer{"id": uint64(1), "ok": true, "value": []byte("the records of rank 1")}, read(t, leader.conn),
		"the leader's next frame, once rank 1 has replied")
}

// A successful get carries its value even when the value is empty, as an
// empty bin, and no other answer has the field.
func TestRelayAnswerCarriesAValueOnlyForAGet(t *testing.T) {
	for _, tc := range []struct {
		name       string
		op         string
		storeValue []byte
		wantValue  []byte // nil means the field must be absent.
	}{
		{"a get of a nil value", opGet, nil, []byte{}},
		{"a get of an empty value", opGet, []byte{}, []byte{}},
		{"a get of a value", opGet, []byte("records"), []byte("records")},
		{"an insert", opInsert, nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &relayProxy{store: recordedStore{record: tc.storeValue}}
			req := relayRequest{Op: tc.op, ID: 1, Key: "records"}
			if tc.op == opInsert {
				req.Value = []byte("inserted")
			}
			got := forwarded(p, within(t), req)
			frame, err := encodeRelayFrame(&got)
			require.NoError(t, err)
			reply, err := relaytest.ReadFrame(bytes.NewReader(frame))
			require.NoError(t, err)
			require.EqualValues(t, 1, reply["id"])
			require.Equal(t, true, reply["ok"])
			if tc.wantValue == nil {
				require.Len(t, reply, 2)
				require.NotContains(t, reply, "value")
			} else {
				require.Len(t, reply, 3)
				require.Equal(t, tc.wantValue, reply["value"])
			}
		})
	}
}

// An insert the session could not confirm is answered with its own code, so
// the relay can tell it from a refusal.
func TestRelayAnswersAnInsertWhoseOutcomeIsUnknown(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{"uncertain insert", session.ErrInsertOutcomeUnknown, "OUTCOME_UNKNOWN"},
		{"session closed during readback", errors.Join(session.ErrInsertOutcomeUnknown, session.ErrClosed), "CLOSED"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &relayProxy{store: unconfirmedStore{err: tc.err}}
			got := forwarded(p, within(t), relayRequest{Op: opInsert, ID: 1, Key: "reply", Value: []byte("records")})
			assert.Equal(t, relayAnswer{ID: 1, Code: tc.want}, got)
		})
	}
}

func TestRelayStoreRepliesQueuedBeforeSessionEndReportItsEnd(t *testing.T) {
	m := joinAll(t, 1)[0]
	agent, peer := relaySocketPair(t)
	require.NoError(t, peer.SetReadDeadline(time.Now().Add(5*time.Second)))
	p := &relayProxy{member: m, conn: agent, store: m.session.CuInterpose()}
	ctx := within(t)
	requests := []relayRequest{
		{Op: opInsert, ID: 1, Key: "reply", Value: []byte("records")},
		{Op: opGet, ID: 2, Key: "reply"},
		{Op: opDelete, ID: 3, Key: "reply"},
	}
	var replies []relayAnswer
	for _, req := range requests {
		got := forwarded(p, ctx, req)
		require.True(t, got.OK)
		replies = append(replies, got)
	}
	require.NoError(t, m.Fail(ctx))

	for i, req := range requests {
		go p.answer(req.Op, replies[i], false)
		require.Equal(t, answer{"id": req.ID, "ok": false, "code": "ABORTED", "reason": session.ReasonRefused}, read(t, peer))
	}
}

func TestRelayCancelDuringFailLeavesTheSessionForOwnerCleanup(t *testing.T) {
	members := joinAll(t, 2)
	m := members[0]
	ownerSession := m.session
	started := make(chan struct{})
	m.session = waitingFailSession{Session: ownerSession, started: started}
	r := openRelay(t, m)
	write(t, r.conn, map[string]any{"op": "fail", "id": 1})
	select {
	case <-started:
	case <-within(t).Done():
		t.Fatal("the relay did not start its fail")
	}
	require.NoError(t, r.close())

	// The executor retries on the same connection once it can reach the coordinator.
	m.session = ownerSession
	require.NoError(t, m.Fail(within(t)))
	require.ErrorIs(t, members[1].Barrier(within(t), Release), &session.AbortError{Reason: session.ReasonRefused})
}

func TestRelayFailEndsTheAttemptAsTheMemberWould(t *testing.T) {
	for _, tc := range []struct {
		name      string
		committed bool
		want      string
	}{
		{"before the admitted barrier", false, session.ReasonRefused},
		{"after the admitted barrier", true, session.ReasonMemberFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			members := joinAll(t, 2)
			if tc.committed {
				each(t, members, func(ctx context.Context, m *Member) error { return m.Barrier(ctx, Admitted) })
			}
			r := openRelay(t, members[0])
			write(t, r.conn, map[string]any{"op": "get", "id": 7, "key": "inspect.1.cmd", "wait_ms": 60_000})

			write(t, r.conn, map[string]any{"op": "fail", "id": 8})

			got := []answer{read(t, r.conn), read(t, r.conn)}
			assert.ElementsMatch(t, []answer{
				{"id": uint64(7), "ok": false, "code": "ABORTED", "reason": tc.want},
				{"id": uint64(8), "ok": true},
			}, got)
			var header [4]byte
			_, err := io.ReadFull(r.conn, header[:])
			assert.ErrorIs(t, err, io.EOF, "the agent closes its end after the last answer")
			require.NoError(t, r.close())
			<-members[1].session.Done()
			assert.ErrorIs(t, members[1].session.Err(), &session.AbortError{Reason: tc.want})
		})
	}
}

// Two relays wait for each other until the deadline, then exit with an error,
// after which their agents fail the attempt. The attempt still ends as the
// coordinator ends it at the deadline, by a clock that may run behind theirs.
func TestRelaysPastTheDeadlineLeaveTheAttemptDeadlineExceeded(t *testing.T) {
	for _, tc := range []struct {
		name string
		mode string
		// lag is how far the coordinator's clock runs behind the members',
		// and ahead how far the relays' clocks run ahead of them.
		lag, ahead time.Duration
	}{
		{name: "the clocks agree", mode: "inspect"},
		{name: "the coordinator's clock runs behind", mode: "inspect", lag: time.Second},
		{name: "the relays' clocks run ahead", mode: "prepare", ahead: time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Half a second into a second, so the relay's deadline, rounded
			// up, comes half a second after the session's.
			deadline := time.Now().Truncate(time.Second).Add(2*time.Second + 500*time.Millisecond)
			members := joinUntil(t, 2, deadline, tc.lag)
			each(t, members, func(ctx context.Context, m *Member) error {
				return m.Admit(ctx, Admission{PodIP: netip.MustParseAddr("10.1.0.1"), RunsRelay: true})
			})
			// Inspect runs before the commit, and prepare after it.
			if tc.mode != "inspect" {
				each(t, members, func(ctx context.Context, m *Member) error { return m.Barrier(ctx, Admitted) })
			}
			// The leader waits for the follower's reply, and the follower for
			// the leader's command, and neither comes.
			keys := []string{tc.mode + ".1.reply.1", tc.mode + ".1.cmd"}
			ended := make([]chan answer, len(members))
			for rank, m := range members {
				r := openRelay(t, m)
				ended[rank] = make(chan answer, 1)
				go func() {
					got, err := relayPastDeadline(r.conn, r.args, tc.ahead, keys[rank], tc.mode)
					assert.NoError(t, err)
					// The relay exits with an error, and its agent fails the
					// attempt, as a capture or restore does.
					_ = r.conn.Close()
					assert.NoError(t, r.close())
					assert.NoError(t, m.Fail(within(t)))
					ended[rank] <- got
				}()
			}

			for rank, m := range members {
				// The session may end during the initial get or the get that
				// follows a timeout, depending on how long the lookup takes.
				got := <-ended[rank]
				assert.Contains(t, []uint64{1, 2}, got["id"])
				assert.Subset(t, got, answer{"ok": false, "code": "ABORTED", "reason": session.ReasonDeadlineExceeded})
				assert.ErrorIs(t, m.session.Err(), &session.AbortError{Reason: session.ReasonDeadlineExceeded})
			}
		})
	}
}

func TestRelayThatGoesAwayLeavesTheSession(t *testing.T) {
	m := joinAll(t, 2)[0]
	agent, peer := relaySocketPair(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- serveRelay(ctx, agent, m) }()

	write(t, peer, map[string]any{"op": "get", "id": 1, "key": "inspect.1.cmd", "wait_ms": 60_000})
	require.Equal(t, answer{"id": uint64(2), "ok": true}, call(t, peer,
		map[string]any{"op": "insert", "id": 2, "key": "ready", "value": []byte("ready")}))
	require.NoError(t, peer.Close())

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("relay did not stop after its peer disconnected")
	}
	require.NoError(t, m.session.Err(), "the session outlives its relay")
}

func TestRelayCloseWithUnreadAnswerIsCleanOnlyBetweenRequests(t *testing.T) {
	m := joinAll(t, 1)[0]
	reply, err := encodeRelayFrame(&relayAnswer{ID: 1, OK: true})
	require.NoError(t, err)
	for _, tc := range []struct {
		name    string
		partial []byte
	}{
		{"between requests", nil},
		{"during a header", []byte{2, 0}},
		{"during a body", []byte{2, 0, 0, 0, 0x81}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			agent, peer := relaySocketPair(t)
			_, err := agent.Write(reply)
			require.NoError(t, err)
			_, err = peer.Write(tc.partial)
			require.NoError(t, err)
			require.NoError(t, peer.Close())
			err = serveRelay(t.Context(), agent, m)
			if len(tc.partial) == 0 {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, unix.ECONNRESET)
			}
		})
	}
}

func TestRelayCloseWithNoRoomForAnotherRequest(t *testing.T) {
	meta := session.Meta{
		Deadline: time.Now().Add(time.Hour),
		Members:  []session.Member{{ID: "member-0"}, {ID: "member-1", Rank: 1}},
	}
	store := &holdingStore{release: make(chan struct{})}
	r := openRelay(t, &Member{session: holdingSession{metaSession{meta: meta}, store}, id: "member-0"})
	t.Cleanup(func() { close(store.release) })
	const capacity = 1 + relayRequestsBesideGets
	for id := range capacity + 1 {
		write(t, r.conn, map[string]any{"op": "insert", "id": id, "key": strconv.Itoa(id), "value": []byte("x")})
	}
	require.Eventually(t, func() bool { return store.started.Load() == capacity }, 5*time.Second, time.Millisecond)
	require.NoError(t, r.conn.Close())

	closed := make(chan error, 1)
	go func() { closed <- r.close() }()
	select {
	case err := <-closed:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("relay close waited for a request to free room")
	}
}

// bufferedRelayInput supplies the request frames from memory. The peer receives
// the answers on the Unix socket as usual.
type bufferedRelayInput struct {
	*net.UnixConn
	input *bytes.Reader
}

func (c bufferedRelayInput) Read(buf []byte) (int, error) { return c.input.Read(buf) }

func TestRelayWaitsForRoomInFlight(t *testing.T) {
	for _, tc := range []struct {
		name    string
		inserts int
		want    int
	}{
		// A get for the other member and four other requests.
		{"by requests", 10, 5},
		{"by bytes", 3, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			agent, peer := relaySocketPair(t)
			synctest.Test(t, func(t *testing.T) {
				var frames []byte
				var headerOffset int
				for id := range tc.inserts {
					if id == tc.want {
						headerOffset = len(frames)
					}
					frames = append(frames, frame(t, map[string]any{
						"op": "insert", "id": id, "key": strconv.Itoa(id), "value": []byte("x"),
					})...)
				}
				input := bytes.NewReader(frames)
				store := &holdingStore{release: make(chan struct{})}
				meta := session.Meta{Members: []session.Member{{ID: "member-0"}, {ID: "member-1", Rank: 1}}}
				member := &Member{session: holdingSession{metaSession{meta: meta}, store}, id: "member-0"}
				p := newRelayProxy(bufferedRelayInput{agent, input}, member)
				if tc.name == "by bytes" {
					// Leave room for exactly the first two bodies, excluding their headers.
					bodyBytes := headerOffset - 4*tc.want
					require.True(t, p.bytes.TryAcquire(2*maxRelayBody-int64(bodyBytes)))
				}
				done := make(chan error, 1)
				go func() { done <- p.read(t.Context()) }()
				synctest.Wait()

				assert.EqualValues(t, tc.want, store.started.Load())
				assert.Equal(t, headerOffset+4, len(frames)-input.Len(),
					"the next header was read, and its body is still in the input")
				close(store.release)
				for range tc.inserts {
					require.Equal(t, true, read(t, peer)["ok"])
				}
				require.ErrorIs(t, <-done, io.EOF)
				p.running.Wait()
			})
		})
	}
}

func TestRelayLeaderWaitingForEveryOtherRelayStillWrites(t *testing.T) {
	members := joinAll(t, 4)
	leader := openRelay(t, members[0])
	// A request that waits for room fails the test rather than hang it.
	require.NoError(t, leader.conn.SetDeadline(time.Now().Add(10*time.Second)))

	// The leader waits for every other relay's reply at once.
	for rank := 1; rank < 4; rank++ {
		write(t, leader.conn, map[string]any{
			"op": "get", "id": rank, "key": "round.reply." + strconv.Itoa(rank), "wait_ms": 60_000,
		})
	}
	// Its writes still have room, the largest value among them, and so has an
	// insert that ends one of its waits.
	largest := make([]byte, members[0].session.Meta().MaxValue)
	assert.Equal(t, answer{"id": uint64(4), "ok": true}, call(t, leader.conn,
		map[string]any{"op": "insert", "id": 4, "key": "round.cmd", "value": largest}))
	write(t, leader.conn, map[string]any{"op": "insert", "id": 5, "key": "round.reply.1", "value": []byte("1")})
	assert.ElementsMatch(t, []answer{
		{"id": uint64(1), "ok": true, "value": []byte("1")},
		{"id": uint64(5), "ok": true},
	}, []answer{read(t, leader.conn), read(t, leader.conn)})

	// The other relays' replies end the other waits.
	for rank := 2; rank < 4; rank++ {
		require.NoError(t, members[rank].session.CuInterpose().Insert(within(t), "round.reply."+strconv.Itoa(rank), []byte("r")))
	}
	assert.ElementsMatch(t, []answer{
		{"id": uint64(2), "ok": true, "value": []byte("r")},
		{"id": uint64(3), "ok": true, "value": []byte("r")},
	}, []answer{read(t, leader.conn), read(t, leader.conn)})
}

func TestRelayThatStopsReadingDoesNotHoldTheAgent(t *testing.T) {
	original := relayAnswerTimeout
	t.Cleanup(func() { relayAnswerTimeout = original })
	relayAnswerTimeout = 100 * time.Millisecond

	for _, tc := range []struct {
		name string
		end  func(t *testing.T, peer *Member, conn net.Conn)
	}{
		{"the session ends", func(t *testing.T, peer *Member, _ net.Conn) {
			require.NoError(t, peer.Fail(within(t)))
		}},
		{"the relay breaks the protocol", func(t *testing.T, _ *Member, conn net.Conn) {
			_, err := conn.Write(binary.LittleEndian.AppendUint32(nil, maxRelayBody+1))
			require.NoError(t, err)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			members := joinAll(t, 2)
			agent, conn := relaySocketPair(t)
			served := make(chan struct{})
			go func() {
				defer close(served)
				_ = serveRelay(t.Context(), agent, members[0])
			}()
			t.Cleanup(func() {
				_ = conn.Close()
				<-served
			})
			require.NoError(t, conn.SetDeadline(time.Now().Add(10*time.Second)))

			// The answer exceeds the socket buffer, so reading just the
			// header leaves the writer blocked.
			require.NoError(t, members[1].session.CuInterpose().Insert(within(t), "records", make([]byte, 256<<10)))
			write(t, conn, map[string]any{"op": "get", "id": 1, "key": "records", "wait_ms": 0})
			var header [4]byte
			_, err := io.ReadFull(conn, header[:])
			require.NoError(t, err)

			tc.end(t, members[1], conn)

			select {
			case <-served:
			case <-time.After(10 * time.Second):
				t.Fatal("the agent still writes to a relay that stopped reading")
			}
		})
	}
}

func TestRelayFrameWithAnUnknownFieldEndsTheService(t *testing.T) {
	members := joinAll(t, 2)
	r := openRelay(t, members[0])
	// The unknown name is rejected before its value, which is truncated.
	body := frame(t, map[string]any{"x": []byte("extra")})[4:]
	body = body[:len(body)-1]
	_, err := r.conn.Write(append(binary.LittleEndian.AppendUint32(nil, uint32(len(body))), body...))
	require.NoError(t, err)

	var header [4]byte
	_, err = io.ReadFull(r.conn, header[:])
	assert.ErrorIs(t, err, io.EOF, "the agent closes its end")
	require.ErrorContains(t, r.close(), `unknown field "x"`)
	assert.NoError(t, members[0].session.Err(), "the session outlives its relay")
}

func TestRelayKeepsAProtocolErrorWhenCanceledDuringRead(t *testing.T) {
	agent, peer := relaySocketPair(t)
	defer peer.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	m := joinAll(t, 1)[0]
	done := make(chan error, 1)
	c := readDuringShutdown{agent, make(chan struct{}), make(chan struct{})}
	go func() {
		done <- serveRelay(ctx, c, m)
	}()
	_, err := peer.Write(binary.LittleEndian.AppendUint32(nil, maxRelayBody+1))
	require.NoError(t, err)
	<-c.received
	cancel()
	require.ErrorContains(t, <-done, "over the limit")
}

func TestRelayValueFitsItsFrame(t *testing.T) {
	for _, value := range [][]byte{{}, []byte("records"), bytes.Repeat([]byte("r"), 1<<16)} {
		body := frame(t, map[string]any{"op": "insert", "id": 0, "key": "x", "value": value})[4:]
		var req relayRequest
		require.NoError(t, readRelayBody(bytes.NewReader(body), int64(len(body)), &req))
		require.Equal(t, value, req.Value)
	}
	body := frame(t, map[string]any{"value": []byte("hello")})[4:]
	body = body[:len(body)-1]
	var req relayRequest
	require.ErrorContains(t, readRelayBody(bytes.NewReader(body), int64(len(body)), &req),
		"declares 5 bytes with 4 left in the frame")
}

func TestRelayRequestRequiresItsOperationsFields(t *testing.T) {
	for _, tc := range []struct {
		request map[string]any
		want    string
	}{
		{map[string]any{"id": 0}, `missing "op"`},
		{map[string]any{"op": "fail"}, `missing "id"`},
		{map[string]any{"op": "delete", "id": 0}, `missing "key"`},
		{map[string]any{"op": "get", "id": 0, "key": "x"}, `missing "wait_ms"`},
		{map[string]any{"op": "insert", "id": 0, "key": "x"}, `missing "value"`},
		{map[string]any{"op": "insert", "id": 0, "key": "x", "value": nil}, "unexpected MessagePack type"},
		{map[string]any{"op": "delete", "id": 0, "key": "x", "wait_ms": 0}, "unexpected fields"},
	} {
		body := frame(t, tc.request)[4:]
		var req relayRequest
		require.ErrorContains(t, readRelayBody(bytes.NewReader(body), int64(len(body)), &req), tc.want)
	}
	// A map with two id entries cannot be represented by a Go map.
	body := []byte("\x83\xa2op\xa4fail\xa2id\x00\xa2id\x01")
	var req relayRequest
	require.ErrorContains(t, readRelayBody(bytes.NewReader(body), int64(len(body)), &req), `duplicate field "id"`)
}

func TestRelayIDsAndWaitsRequireNonnegativeIntegers(t *testing.T) {
	for _, tc := range []struct {
		value any
		want  uint64
	}{
		{0, 0}, {int16(7), 7}, {uint64(math.MaxUint64), math.MaxUint64},
	} {
		body := frame(t, map[string]any{"op": "get", "key": "x", "id": tc.value, "wait_ms": tc.value})[4:]
		var req relayRequest
		require.NoError(t, readRelayBody(bytes.NewReader(body), int64(len(body)), &req))
		require.Equal(t, tc.want, req.ID)
		require.Equal(t, tc.want, req.WaitMS)
	}
	for _, field := range []string{"id", "wait_ms"} {
		for _, value := range []any{nil, -1, int64(-33), 0.5} {
			request := map[string]any{"op": "get", "key": "x", "id": 0, "wait_ms": 0}
			request[field] = value
			body := frame(t, request)[4:]
			var req relayRequest
			require.Error(t, readRelayBody(bytes.NewReader(body), int64(len(body)), &req), "%s=%v", field, value)
		}
	}
}

func TestRelayTextFitsItsFrame(t *testing.T) {
	for _, field := range []string{"key", "op"} {
		body := frame(t, map[string]any{field: "hello"})[4:]
		body = body[:len(body)-1]
		var req relayRequest
		require.ErrorContains(t, readRelayBody(bytes.NewReader(body), int64(len(body)), &req),
			"declares 5 bytes with 4 left in the frame")
	}
	body := frame(t, map[string]any{"value": nil})[4:]
	body = body[:len(body)-2] // The last letter of the field name is missing.
	var req relayRequest
	require.ErrorContains(t, readRelayBody(bytes.NewReader(body), int64(len(body)), &req),
		"declares 5 bytes with 4 left in the frame")
}

func TestRelayFrameWithBytesAfterItsRequestEndsTheService(t *testing.T) {
	members := joinAll(t, 2)
	r := openRelay(t, members[0])
	// Two requests in one frame. The relay writes one per frame.
	request := frame(t, map[string]any{"op": "insert", "id": 1, "key": "inspect.1.cmd", "value": []byte("INSPECT")})[4:]
	body := slices.Concat(request, request)
	_, err := r.conn.Write(append(binary.LittleEndian.AppendUint32(nil, uint32(len(body))), body...))
	require.NoError(t, err)

	var header [4]byte
	_, err = io.ReadFull(r.conn, header[:])
	assert.ErrorIs(t, err, io.EOF, "the agent closes its end")
	require.EqualError(t, r.close(), fmt.Sprintf("a frame has %d bytes after its message", len(request)))
	_, err = members[0].session.CuInterpose().Get(within(t), "inspect.1.cmd", 0)
	require.ErrorIs(t, err, session.ErrNotFound, "the agent ran a request of the frame")
	assert.NoError(t, members[0].session.Err(), "the session outlives its relay")
}

func TestFabricPeersAreTheLeadersRecordForTheMember(t *testing.T) {
	members := joinAll(t, 3)
	each(t, members, func(ctx context.Context, m *Member) error {
		return m.Admit(ctx, Admission{PodIP: netip.MustParseAddr("10.1.0.1"), RunsRelay: true})
	})

	// The read does not wait for a record that is not there, as a leader
	// older than the agent leaves it out.
	_, err := members[0].FabricPeers(within(t))
	require.EqualError(t, err, "the leader of the cuInterpose relays recorded no inspect.fabric-peers, "+
		"which a cuInterpose older than this agent leaves out")

	// rmp_serde's encoding, as #825's leader writes it, of rank 0 sharing
	// memory with rank 1 and a multicast object with rank 2:
	// {0: {peers: [1, 2], multicast: [2]}, 1: {peers: [0], multicast: []},
	// 2: {peers: [0], multicast: [0]}}.
	record := []byte("\x83\x00\x82\xa5peers\x92\x01\x02\xa9multicast\x91\x02" +
		"\x01\x82\xa5peers\x91\x00\xa9multicast\x90" +
		"\x02\x82\xa5peers\x91\x00\xa9multicast\x91\x00")
	require.NoError(t, members[0].session.CuInterpose().Insert(within(t), "inspect.fabric-peers", record))
	for rank, want := range []FabricPeers{
		{Peers: []int{1, 2}, Multicast: []int{2}},
		{Peers: []int{0}, Multicast: []int{}},
		{Peers: []int{0}, Multicast: []int{0}},
	} {
		peers, err := members[rank].FabricPeers(within(t))
		require.NoError(t, err)
		assert.Equal(t, want, peers, "rank %d", rank)
	}
}

func TestFabricPeersDecodesARecordByItsFieldNames(t *testing.T) {
	for _, tc := range []struct {
		name   string
		record string
		want   FabricPeers
	}{
		{
			// rmp_serde's encoding of {0: {peers: [], multicast: []}}.
			name:   "a relay alone in its group",
			record: "\x81\x00\x82\xa5peers\x90\xa9multicast\x90",
			want:   FabricPeers{Peers: []int{}, Multicast: []int{}},
		},
		{
			// rmp_serde's encoding of {0: {peers: [1], multicast: [1]},
			// 1: {peers: [0], multicast: [0]}}.
			name: "two ranks that share memory and a multicast object",
			record: "\x82\x00\x82\xa5peers\x91\x01\xa9multicast\x91\x01" +
				"\x01\x82\xa5peers\x91\x00\xa9multicast\x91\x00",
			want: FabricPeers{Peers: []int{1}, Multicast: []int{1}},
		},
		{
			name:   "multicast before peers",
			record: "\x81\x00\x82\xa9multicast\x90\xa5peers\x91\x01",
			want:   FabricPeers{Peers: []int{1}, Multicast: []int{}},
		},
		{
			// Rank 0 as a uint 8, and rank 1 as a uint 16 and as a uint 32.
			name:   "ranks in wider unsigned integers",
			record: "\x81\xcc\x00\x82\xa5peers\x91\xcd\x00\x01\xa9multicast\x91\xce\x00\x00\x00\x01",
			want:   FabricPeers{Peers: []int{1}, Multicast: []int{1}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := &Member{
				session:    recordedSession{record: []byte(tc.record)},
				admissions: []Admission{{RunsRelay: true}, {RunsRelay: true}},
			}
			peers, err := m.FabricPeers(within(t))
			require.NoError(t, err)
			assert.Equal(t, tc.want, peers)
		})
	}
}

func TestFabricPeersRefusesARecordItCannotUse(t *testing.T) {
	for _, tc := range []struct {
		name    string
		record  string
		wantErr string
	}{
		{
			name:    "no entry for the member",
			record:  "\x81\x01\x82\xa5peers\x90\xa9multicast\x90",
			wantErr: "inspect.fabric-peers has no entry for rank 0",
		},
		{
			name:    "the member's own rank",
			record:  "\x81\x00\x82\xa5peers\x91\x00\xa9multicast\x90",
			wantErr: "inspect.fabric-peers lists rank 0 for rank 0, which is not another relay's rank",
		},
		{
			name:    "a member that runs no relay",
			record:  "\x81\x00\x82\xa5peers\x91\x02\xa9multicast\x90",
			wantErr: "inspect.fabric-peers lists rank 2 for rank 0, which is not another relay's rank",
		},
		{
			name:    "a rank past the group",
			record:  "\x81\x00\x82\xa5peers\x91\x03\xa9multicast\x90",
			wantErr: "inspect.fabric-peers lists rank 3 for rank 0, which is not another relay's rank",
		},
		{
			name:   "a multicast peer that is not a peer",
			record: "\x81\x00\x82\xa5peers\x90\xa9multicast\x91\x01",
			wantErr: "inspect.fabric-peers lists rank 1 as sharing a multicast object with rank 0, " +
				"but not among its peers",
		},
		{
			// {0: [1], 1: [0]}, which a leader before #825's multicast
			// record wrote.
			name:    "an array of peers for each rank",
			record:  "\x82\x00\x91\x01\x01\x91\x00",
			wantErr: "decode inspect.fabric-peers",
		},
		{
			// {0: {extra: [1]}}
			name:    "unknown inspection field",
			record:  "\x81\x00\x81\xa5extra\x91\x01",
			wantErr: `unknown field "extra"`,
		},
		{
			name:    "peer array longer than the group",
			record:  "\x81\x00\x81\xa5peers\x94\x00\x01\x01\x02",
			wantErr: "array declares 4 ranks for 3 members",
		},
		{
			name:    "multicast array with a missing rank",
			record:  "\x81\x00\x81\xa9multicast\x92\x01",
			wantErr: "array declares 2 ranks for 3 members (remaining bytes 1)",
		},
		{
			name:    "more records than members",
			record:  "\x84\x00\x80\x01\x80\x02\x80\x03\x80",
			wantErr: "map declares 4 ranks for 3 members",
		},
		{
			name:    "rank map missing an entry",
			record:  "\x82\x00\x80",
			wantErr: "map declares 2 entries with 2 bytes remaining",
		},
		{name: "nil inspection entry", record: "\x81\x00\xc0", wantErr: "expected a MessagePack map"},
		{name: "nil rank", record: "\x81\xc0\x80", wantErr: "expected an integer rank"},
		{
			name:    "nil multicast array",
			record:  "\x81\x00\x82\xa5peers\x90\xa9multicast\xc0",
			wantErr: "expected an array of ranks",
		},
		{
			name:    "missing multicast array",
			record:  "\x81\x00\x81\xa5peers\x90",
			wantErr: "rank 0 must report both peers and multicast arrays",
		},
		{
			name:    "trailing data after a valid record",
			record:  "\x81\x00\x82\xa5peers\x90\xa9multicast\x90\xc0",
			wantErr: "trailing bytes",
		},
		{
			name:    "second field would erase a peer",
			record:  "\x81\x00\x83\xa5peers\x91\x01\xa9multicast\x90\xa5peers\x90",
			wantErr: `duplicate field "peers"`,
		},
		{
			name:    "second entry would erase a rank's information",
			record:  "\x82\x00\x82\xa5peers\x91\x01\xa9multicast\x90\x00\x80",
			wantErr: "duplicate inspection entry for rank 0",
		},
		{name: "not a map", record: "\x91\x00", wantErr: "decode inspect.fabric-peers"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := &Member{
				session:    recordedSession{record: []byte(tc.record)},
				admissions: []Admission{{RunsRelay: true}, {RunsRelay: true}, {}},
			}
			_, err := m.FabricPeers(within(t))
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

// relayPastDeadline does on conn what a cuInterpose relay does when its wait
// for key reaches the deadline args give it, by a clock ahead of its member's
// by ahead. It waits for the session's end with a get of mode.end, which
// nobody inserts, until 60 seconds past the deadline, and fails the session
// only if that wait runs out. It returns the last answer it read.
func relayPastDeadline(conn net.Conn, args []string, ahead time.Duration, key, mode string) (answer, error) {
	seconds, err := strconv.ParseInt(args[5], 10, 64)
	if err != nil {
		return nil, err
	}
	deadline := time.Unix(seconds, 0)
	until := func(at time.Time) int64 { return max(time.Until(at)-ahead, 0).Milliseconds() }
	ask := func(request map[string]any) (answer, error) {
		if err := relaytest.WriteFrame(conn, request); err != nil {
			return nil, err
		}
		return relaytest.ReadFrame(conn)
	}

	got, err := ask(map[string]any{"op": "get", "id": 1, "key": key, "wait_ms": until(deadline)})
	if err != nil || (got["code"] != "NOT_YET" && got["code"] != "NOT_FOUND") {
		return got, err
	}
	got, err = ask(map[string]any{"op": "get", "id": 2, "key": mode + ".end", "wait_ms": until(deadline.Add(time.Minute))})
	if err != nil || got["code"] != "NOT_YET" {
		return got, err
	}
	return ask(map[string]any{"op": "fail", "id": 3})
}

// relaySocketPair gives the agent a small send buffer so tests can stop a
// frame partway through without depending on the host socket-buffer settings.
func relaySocketPair(t *testing.T) (agent, peer *net.UnixConn) {
	t.Helper()
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
	require.NoError(t, err)
	socket := func(fd int) *net.UnixConn {
		file := os.NewFile(uintptr(fd), "relay-test")
		conn, err := net.FileConn(file)
		_ = file.Close()
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })
		return conn.(*net.UnixConn)
	}
	agent, peer = socket(fds[0]), socket(fds[1])
	require.NoError(t, agent.SetWriteBuffer(4096))
	require.NoError(t, peer.SetDeadline(time.Now().Add(10*time.Second)))
	return agent, peer
}

// testRelay is the relay's end of a relay socket, as a connection.
type testRelay struct {
	conn  net.Conn
	args  []string
	close func() error
}

// openRelay admits m alone as a relay, unless it was admitted already, and
// opens its relay socket.
func openRelay(t *testing.T, m *Member) testRelay {
	t.Helper()
	if m.Admissions() == nil {
		m.admissions = make([]Admission, len(m.session.Meta().Members))
		m.admissions[m.Rank()].RunsRelay = true
	}
	r, err := m.OpenRelay(within(t))
	require.NoError(t, err)
	conn, err := net.FileConn(r.File)
	require.NoError(t, err)
	// Only the test's connection keeps the relay's end open.
	require.NoError(t, r.File.Close())
	closeRelay := sync.OnceValue(r.Close)
	t.Cleanup(func() {
		_ = conn.Close()
		_ = closeRelay()
	})
	return testRelay{conn: conn, args: r.Args, close: closeRelay}
}

// answer is an answer as the relay decodes it: only the fields the agent sent.
type answer = map[string]any

func write(t *testing.T, conn net.Conn, request map[string]any) {
	t.Helper()
	require.NoError(t, relaytest.WriteFrame(conn, request))
}

// frame encodes request as one frame.
func frame(t *testing.T, request map[string]any) []byte {
	t.Helper()
	var encoded bytes.Buffer
	require.NoError(t, relaytest.WriteFrame(&encoded, request))
	return encoded.Bytes()
}

func read(t *testing.T, conn net.Conn) answer {
	t.Helper()
	a, err := relaytest.ReadFrame(conn)
	require.NoError(t, err)
	return a
}

// call writes request and reads the next answer, for a request answered
// before any other pending one.
func call(t *testing.T, conn net.Conn, request map[string]any) answer {
	t.Helper()
	write(t, conn, request)
	return read(t, conn)
}

// forwarded collects the single answer to a request without a relay socket.
func forwarded(p *relayProxy, ctx context.Context, req relayRequest) relayAnswer {
	var got relayAnswer
	p.forward(ctx, req, func(a relayAnswer) { got = a })
	return got
}

// recordedSession is a member's session of rank 0 whose relays' leader
// recorded record, and nothing else.
type recordedSession struct {
	metaSession
	record []byte
}

func (s recordedSession) CuInterpose() coordinator.Store { return recordedStore{record: s.record} }

type recordedStore struct {
	coordinator.Store
	record []byte
}

func (s recordedStore) Get(context.Context, string, time.Duration) ([]byte, error) {
	return s.record, nil
}

func (s recordedStore) GetTo(_ context.Context, _ string, _ time.Duration, consume func([]byte)) error {
	consume(s.record)
	return nil
}

func (recordedStore) Insert(context.Context, string, []byte) error { return nil }

// unconfirmedStore reports every insert as one whose outcome is unknown.
type unconfirmedStore struct {
	coordinator.Store
	err error
}

func (s unconfirmedStore) Insert(context.Context, string, []byte) error {
	return fmt.Errorf("insert: %w", s.err)
}

// holdingSession is a member's session of rank 0, which never ends, whose
// relay store is store.
type holdingSession struct {
	metaSession
	store coordinator.Store
}

func (s holdingSession) CuInterpose() coordinator.Store { return s.store }

func (holdingSession) Done() <-chan struct{} { return nil }

func (holdingSession) Err() error { return nil }

// waitingFailSession holds the relay's failure until its context is canceled,
// as a session waiting to reconnect can do.
type waitingFailSession struct {
	coordinator.Session
	started chan struct{}
}

func (s waitingFailSession) Fail(ctx context.Context, _ string) error {
	close(s.started)
	<-ctx.Done()
	return ctx.Err()
}

// readDuringShutdown delivers a header already read from the socket once
// serveRelay sets the deadline to stop reading.
type readDuringShutdown struct {
	*net.UnixConn
	received chan struct{}
	stopping chan struct{}
}

func (c readDuringShutdown) Read(b []byte) (int, error) {
	n, err := io.ReadFull(c.UnixConn, b)
	close(c.received)
	<-c.stopping
	return n, err
}

func (c readDuringShutdown) SetReadDeadline(deadline time.Time) error {
	close(c.stopping)
	return c.UnixConn.SetReadDeadline(deadline)
}

// holdingStore holds every insert until release is closed, and counts the
// inserts it has started.
type holdingStore struct {
	coordinator.Store
	release chan struct{}
	started atomic.Int32
}

func (s *holdingStore) Insert(ctx context.Context, _ string, _ []byte) error {
	s.started.Add(1)
	select {
	case <-s.release:
	case <-ctx.Done():
	}
	return nil
}
