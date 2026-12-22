// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package group

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/netip"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/clock"

	"github.com/ai-dynamo/snapshot/agent/internal/types"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/ai-dynamo/snapshot/coordinator"
	"github.com/ai-dynamo/snapshot/coordinator/coordinatortest"
	"github.com/ai-dynamo/snapshot/coordinator/server"
	"github.com/ai-dynamo/snapshot/coordinator/session"
)

func TestAdmissionGathersEveryMember(t *testing.T) {
	members := joinAll(t, 3)
	captured := []types.PodGroupManifestMember{
		{ID: "member-0", PodIP: netip.MustParseAddr("10.0.0.1")},
		{ID: "member-1", PodIP: netip.MustParseAddr("10.0.0.2")},
		{ID: "member-2", PodIP: netip.MustParseAddr("10.0.0.3")},
	}
	admissions := make([]Admission, 3)
	for rank := range admissions {
		admissions[rank] = Admission{
			Protocol: snapshotv1alpha1.PodGroupProtocolVersion,
			PodIP:    netip.MustParseAddr(fmt.Sprintf("10.1.0.%d", rank+1)), PodUID: fmt.Sprintf("pod-%d", rank),
			Containers: []string{"main"}, CaptureID: "capture-1",
		}
	}
	each(t, members, func(ctx context.Context, m *Member) error { return m.Admit(ctx, admissions[m.Rank()]) })

	for _, m := range members {
		require.Equal(t, admissions, m.Admissions())
		require.Equal(t, []string{"member-0", "member-1", "member-2"}, m.MemberIDs())
	}
	peers, err := members[1].PeerIPs(captured)
	require.NoError(t, err)
	require.Equal(t, map[netip.Addr]netip.Addr{
		captured[0].PodIP: admissions[0].PodIP, captured[2].PodIP: admissions[2].PodIP,
	}, peers)
	_, err = members[1].PeerIPs(captured[:2])
	require.ErrorContains(t, err, "the capture had 2 members, the restore has 3")

	each(t, members, func(ctx context.Context, m *Member) error { return m.Leave(ctx) })
}

// Every member gets what every member published, by rank, also a member that
// publishes nothing, and one that publishes again.
func TestExchangeConnectionsGathersEveryMember(t *testing.T) {
	members := joinAll(t, 3)
	published := [][]byte{[]byte(`{"candidates":["10.0.0.1:40000>10.0.0.2:7000"]}`), []byte(`{}`), []byte(`{"listenPorts":[7000]}`)}
	got := make([][][]byte, len(members))
	each(t, members, func(ctx context.Context, m *Member) error {
		var err error
		got[m.Rank()], err = m.ExchangeConnections(ctx, published[m.Rank()])
		return err
	})
	for rank := range members {
		require.Equal(t, published, got[rank], "what rank %d read", rank)
	}
	again, err := members[0].ExchangeConnections(within(t), published[0])
	require.NoError(t, err)
	require.Equal(t, published, again)

	each(t, members, func(ctx context.Context, m *Member) error { return m.Leave(ctx) })
}

// A member whose peer never publishes learns how the attempt ended.
func TestExchangeConnectionsEndsWithTheAttempt(t *testing.T) {
	members := joinAll(t, 2)
	failed := make(chan error, 1)
	go func() {
		_, err := members[0].ExchangeConnections(within(t), []byte(`{}`))
		failed <- err
	}()
	require.NoError(t, members[1].Fail(within(t)))
	err := <-failed
	// The peer can fail before this member publishes or while it reads, so
	// the step that learns of it differs. How the attempt ended does not.
	require.ErrorIs(t, err, &session.AbortError{Reason: session.ReasonRefused})
}

func TestAdmissionRefusesIncompatibleAgents(t *testing.T) {
	for _, value := range []string{
		`{"podIP":"10.1.0.2"}`,
		`{"podIP":"10.1.0.2","protocol":"v1"}`,
		`{"podIP":"10.1.0.2","protocol":"v2"}`,
	} {
		members := joinAll(t, 2)
		require.NoError(t, members[1].agent.Insert(within(t), admitKey(1), []byte(value)))
		err := members[0].Admit(within(t), Admission{PodIP: netip.MustParseAddr("10.1.0.1")})
		require.ErrorContains(t, err, "member member-1 uses group protocol")
		require.Empty(t, members[0].Admissions())
	}
}

func TestAdmissionRefusesMembersRestoringDifferentCaptures(t *testing.T) {
	members := joinAll(t, 2)
	errs := make([]error, len(members))
	var g errgroup.Group
	for rank, m := range members {
		g.Go(func() error {
			errs[rank] = m.Admit(within(t), Admission{PodIP: netip.MustParseAddr("10.1.0.1"), CaptureID: m.ID()})
			return nil
		})
	}
	require.NoError(t, g.Wait())
	for _, err := range errs {
		require.ErrorContains(t, err, "restores capture")
	}
}

func TestAdmissionRefusesAPodIPThatIsNotIPv4(t *testing.T) {
	members := joinAll(t, 1)
	err := members[0].Admit(within(t), Admission{PodIP: netip.MustParseAddr("fd00::1")})
	require.ErrorContains(t, err, "the Pod's IP fd00::1 is not an IPv4 address")

	_, err = members[0].agent.Get(within(t), admitKey(0), 0)
	require.ErrorIs(t, err, session.ErrNotFound, "a refused admission is not published")
}

// A restore's admission carries a GPU's cliques by type only when nvidia-smi
// reported them, so a member that reads it can tell a GPU whose cliques are
// not known from one that is in no multicast clique.
func TestAdmissionCarriesAGPUsCliquesByTypeOnlyWhenTheyWereReported(t *testing.T) {
	gpu := func(uuid string, cliques ...types.FabricClique) types.GPUFabric {
		return types.GPUFabric{
			UUID: uuid, ClusterUUID: "cluster-a", CliqueID: "1", State: "Completed", Status: "Success", Cliques: cliques,
		}
	}
	unicast := types.FabricClique{Type: "Unicast Pointer", ID: 1}
	own := Admission{
		PodIP: netip.MustParseAddr("10.1.0.1"), CaptureID: "capture-1", RunsRelay: true,
		Fabric: &FabricAdmission{
			Peers: []int{1, 2}, Multicast: []int{2},
			GPUs: []types.GPUFabric{
				gpu("GPU-a", unicast, types.FabricClique{Type: types.FabricCliqueMulticastPointer, ID: 4}),
				gpu("GPU-b", unicast),
				gpu("GPU-c"),
			},
		},
	}
	value, err := json.Marshal(own)
	require.NoError(t, err)
	assert.JSONEq(t, `{
		"podIP": "10.1.0.1", "captureID": "capture-1", "runsRelay": true,
		"fabric": {
			"peers": [1, 2], "multicast": [2],
			"gpus": [
				{"uuid": "GPU-a", "clusterUUID": "cluster-a", "cliqueID": "1", "state": "Completed", "status": "Success",
				 "cliques": [{"type": "Unicast Pointer", "id": 1}, {"type": "Multicast Pointer", "id": 4}]},
				{"uuid": "GPU-b", "clusterUUID": "cluster-a", "cliqueID": "1", "state": "Completed", "status": "Success",
				 "cliques": [{"type": "Unicast Pointer", "id": 1}]},
				{"uuid": "GPU-c", "clusterUUID": "cluster-a", "cliqueID": "1", "state": "Completed", "status": "Success"}
			]
		}
	}`, string(value))

	// As Admit decodes another member's.
	var read Admission
	decoder := json.NewDecoder(bytes.NewReader(value))
	decoder.DisallowUnknownFields()
	require.NoError(t, decoder.Decode(&read))
	assert.Equal(t, own, read)
	for i, want := range []struct {
		multicast []uint32
		reported  bool
	}{{[]uint32{4}, true}, {nil, true}, {nil, false}} {
		multicast, reported := read.Fabric.GPUs[i].MulticastCliques()
		assert.Equal(t, want.multicast, multicast, "GPU %d", i)
		assert.Equal(t, want.reported, reported, "GPU %d", i)
	}
}

// A session of the coordinator cannot show how many reads a member has in
// flight, or the wait each asks for, so this test records them in a Store of
// its own. The session never ends here.
func TestAdmissionReadsTwoAtATimeAndAsksEachToWaitPastTheDeadline(t *testing.T) {
	deadline := time.Now().Add(time.Hour)
	meta := session.Meta{Deadline: deadline}
	for rank := range 8 {
		meta.Members = append(meta.Members, session.Member{ID: fmt.Sprintf("member-%d", rank), Rank: rank})
	}
	store := &countingStore{}
	m := &Member{session: metaSession{meta: meta}, agent: store, id: "member-0"}

	require.NoError(t, m.Admit(within(t), Admission{PodIP: netip.MustParseAddr("10.1.0.1")}))
	require.Len(t, store.waits, 8)
	require.LessOrEqual(t, store.most, 2)
	for _, wait := range store.waits {
		require.GreaterOrEqual(t, wait, time.Until(deadline)+coordinator.DeadlineSlack)
	}
}

func TestFailEndsTheAttemptForEveryMember(t *testing.T) {
	for _, tc := range []struct {
		name      string
		committed bool
		reason    string
	}{
		{name: "before the attempt commits", reason: session.ReasonRefused},
		{name: "after the attempt commits", committed: true, reason: session.ReasonMemberFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			members := joinAll(t, 2)
			if tc.committed {
				each(t, members, func(ctx context.Context, m *Member) error { return m.Barrier(ctx, Admitted) })
			}
			waiting := make(chan error, 1)
			go func() { waiting <- members[0].Barrier(within(t), Release) }()

			require.NoError(t, members[1].Fail(within(t)))
			require.ErrorIs(t, <-waiting, &session.AbortError{Reason: tc.reason})
		})
	}
}

func TestFailAfterAnAdmittedWaitThatEndedEarlyFailsAsMemberFailed(t *testing.T) {
	members := joinAll(t, 2)
	// Member 0 arrives, then stops waiting before member 1 arrives.
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	require.ErrorIs(t, members[0].Barrier(ctx, Admitted), context.DeadlineExceeded)

	// The arrival stays recorded, so member 1 passes the barrier and starts.
	require.NoError(t, members[1].Barrier(within(t), Admitted))
	waiting := make(chan error, 1)
	go func() { waiting <- members[1].Barrier(within(t), Release) }()

	require.NoError(t, members[0].Fail(within(t)))
	require.ErrorIs(t, <-waiting, &session.AbortError{Reason: session.ReasonMemberFailed})
}

func TestFailFromTheDeadlineOnLeavesTheAttemptToTheDeadline(t *testing.T) {
	for _, tc := range []struct {
		name        string
		committed   bool
		unavailable bool
	}{
		{name: "before the attempt commits"},
		{name: "after the attempt commits", committed: true},
		{name: "second failure after a report timed out", unavailable: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				deadline := time.Now()
				if tc.unavailable {
					deadline = deadline.Add(failureReportTimeout - 500*time.Millisecond)
				}
				s := &deadlineSession{
					metaSession: metaSession{meta: session.Meta{Deadline: deadline}},
					done:        make(chan struct{}),
				}
				m := &Member{session: s}
				m.enteredAdmitted.Store(tc.committed)
				if tc.unavailable {
					t.Log("Let the report time out and close before the coordinator publishes an outcome")
					s.unavailable = true
					m.FailAttempt(t.Context(), logr.Discard())
					require.True(t, s.closed)

					t.Log("Report failure again after the deadline without waiting")
					then := time.Now()
					m.FailAttempt(t.Context(), logr.Discard())
					assert.Zero(t, time.Since(then))
					return
				}
				// The coordinator reaches the deadline after the member does.
				time.AfterFunc(time.Second, func() { close(s.done) })

				require.NoError(t, m.Fail(t.Context()))
				assert.Equal(t, time.Second, time.Since(deadline), "the member waits for the coordinator")
				assert.Empty(t, s.failure, "the member must not publish its own reason")
				assert.True(t, s.closed)
			})
		})
	}
}

// joinAll starts a coordinator with the session of one attempt of n members,
// and joins each of them.
func joinAll(t *testing.T, n int) []*Member {
	t.Helper()
	return joinUntil(t, n, time.Now().Add(time.Hour), 0)
}

// joinUntil is joinAll for an attempt with deadline, whose coordinator's clock
// runs lag behind the members'.
func joinUntil(t *testing.T, n int, deadline time.Time, lag time.Duration) []*Member {
	t.Helper()
	srv := coordinatortest.Start(t, func(cfg *server.Config) { cfg.Clock = laggingClock{lag: lag} })
	spec := server.Spec{UID: k8stypes.UID("attempt-1"), Deadline: deadline}
	// Listed out of rank order: a member takes its rank from the session.
	for rank := n - 1; rank >= 0; rank-- {
		spec.Members = append(spec.Members, session.Member{ID: fmt.Sprintf("member-%d", rank), Rank: rank})
	}
	require.NoError(t, srv.Ensure(within(t), spec))

	members := make([]*Member, n)
	for rank := range members {
		m, err := Join(within(t), srv.Config(spec.UID, fmt.Sprintf("member-%d", rank)))
		require.NoError(t, err)
		require.Equal(t, rank, m.Rank())
		t.Cleanup(func() { _ = m.session.Close() })
		members[rank] = m
	}
	return members
}

// each runs op for every member at once, as their agents would, and requires
// that it succeeds for all of them.
func each(t *testing.T, members []*Member, op func(context.Context, *Member) error) {
	t.Helper()
	g, ctx := errgroup.WithContext(within(t))
	for _, m := range members {
		g.Go(func() error { return op(ctx, m) })
	}
	require.NoError(t, g.Wait())
}

// deadlineSession ends when the test's coordinator reaches its deadline.
type deadlineSession struct {
	metaSession
	done        chan struct{}
	failure     string
	closed      bool
	unavailable bool
}

func (s *deadlineSession) Done() <-chan struct{} { return s.done }

func (*deadlineSession) Err() error {
	return &session.AbortError{Reason: session.ReasonDeadlineExceeded}
}

func (s *deadlineSession) Fail(ctx context.Context, reason string) error {
	if s.unavailable {
		<-ctx.Done()
		return ctx.Err()
	}
	s.failure = reason
	return nil
}

func (s *deadlineSession) Close() error {
	s.closed = true
	return nil
}

// laggingClock runs lag behind the real clock, as a coordinator's clock may run
// behind a member's.
type laggingClock struct {
	clock.RealClock
	lag time.Duration
}

func (c laggingClock) Now() time.Time { return time.Now().Add(-c.lag) }

// metaSession is a member's session of rank 0 that has only its Meta.
type metaSession struct {
	coordinator.Session
	meta session.Meta
}

func (s metaSession) Meta() session.Meta { return s.meta }

func (metaSession) Rank() int { return 0 }

// countingStore answers every Get, after a moment, with an admission, and
// records the wait each Get asked for and the most Gets it answered at once.
type countingStore struct {
	coordinator.Store
	mu            sync.Mutex
	waiting, most int
	waits         []time.Duration
}

func (*countingStore) Insert(context.Context, string, []byte) error { return nil }

func (s *countingStore) Get(_ context.Context, _ string, wait time.Duration) ([]byte, error) {
	s.mu.Lock()
	s.waiting++
	s.most = max(s.most, s.waiting)
	s.waits = append(s.waits, wait)
	s.mu.Unlock()
	time.Sleep(10 * time.Millisecond)
	s.mu.Lock()
	s.waiting--
	s.mu.Unlock()
	return json.Marshal(Admission{Protocol: snapshotv1alpha1.PodGroupProtocolVersion, PodIP: netip.MustParseAddr("10.1.0.2")})
}

func within(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	return ctx
}
