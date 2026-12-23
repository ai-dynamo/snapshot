// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package group is the agent's part in a pod group's capture or restore, as
// SNEP-324 defines it. A member joins its attempt's coordination session,
// exchanges admissions with the other members, passes the group's barriers,
// and carries its Pod's cuInterpose relay to the session.
package group

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-logr/logr"
	"golang.org/x/sync/errgroup"

	"github.com/ai-dynamo/snapshot/agent/internal/types"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/ai-dynamo/snapshot/coordinator"
	"github.com/ai-dynamo/snapshot/coordinator/session"
)

// The barriers of an attempt, in the order its members pass them. A capture
// passes Admitted, NetFreeze and NetHeld, a restore Admitted, SocketsRestored
// and Release. SNEP-324's resume barrier, which comes before CUDA Checkpoint's
// resume phase, joins them once the agent runs that phase.
const (
	Admitted        = "admitted"
	NetFreeze       = "net-freeze"
	NetHeld         = "net-held"
	SocketsRestored = "sockets-restored"
	Release         = "release"
)

// Admission is what a member contributes to the admission exchange, under
// admit.<rank> in the snapshot namespace. Encoding one twice gives the same
// bytes, so publishing it again is harmless.
type Admission struct {
	// Protocol catches a node agent replaced after the operator checked its Pod.
	Protocol string `json:"protocol,omitempty"`
	// PodIP is the member's Pod IP now.
	PodIP netip.Addr `json:"podIP"`
	// PodUID and Containers are set at capture: the UID of the member's Pod
	// and its captured containers, one today, which every member's artifact
	// records for every member.
	PodUID     string   `json:"podUID,omitempty"`
	Containers []string `json:"containers,omitempty"`
	// CaptureID is set at restore: the UID of the PodGroupSnapshot the
	// member's artifact was captured in. Every member must restore the same
	// capture.
	CaptureID string `json:"captureID,omitempty"`
	// RunsRelay reports that the member's Pod runs a cuInterpose coordinator,
	// which takes part in the group as its relay.
	RunsRelay bool `json:"runsRelay,omitempty"`
	// Fabric is set at restore by a member whose Pod shared GPU memory over
	// NVLink with other members' at capture.
	Fabric *FabricAdmission `json:"fabric,omitempty"`
}

// FabricAdmission is what a member contributes to the restore's check that
// the members that shared GPU memory over NVLink at capture can share it
// again.
type FabricAdmission struct {
	// Peers are the ranks of the members whose Pods shared GPU memory with
	// this member's, from its artifact.
	Peers []int `json:"peers"`
	// Multicast are those of Peers whose Pods shared a multicast object with
	// this member's, from its artifact.
	Multicast []int `json:"multicast,omitempty"`
	// GPUs are where the restore container's GPUs are in their NVLink fabric.
	GPUs []types.GPUFabric `json:"gpus"`
}

// Member is one member's part in one attempt. The caller joins, hands the
// member to its capture or restore, and leaves once that has succeeded. A
// capture or restore that fails calls FailAttempt to report the failure.
type Member struct {
	session coordinator.Session
	agent   coordinator.Store
	attempt string
	id      string
	// admissions holds every member's admission, by rank, once Admit has
	// returned nil, and is nil until then.
	admissions []Admission
	// enteredAdmitted is set once the member calls the Admitted barrier, after
	// which the attempt may have committed: an arrival that was recorded stays
	// recorded even when the call fails, and the other members may then pass
	// the barrier.
	enteredAdmitted atomic.Bool
	failureReport   sync.Once
}

// Join connects to the session of the attempt cfg names, as cfg.Member.
func Join(ctx context.Context, cfg coordinator.Config) (*Member, error) {
	s, err := coordinator.Connect(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("join the session of attempt %s: %w", cfg.Attempt, err)
	}
	return NewMember(s, cfg.Attempt, cfg.Member), nil
}

// NewMember returns the part of member id in attempt, over a session that the
// caller connected, as Join does over the one it connects.
func NewMember(s coordinator.Session, attempt, id string) *Member {
	return &Member{session: s, agent: s.Snapshot(), attempt: attempt, id: id}
}

// Attempt returns the UID of the attempt's group resource.
func (m *Member) Attempt() string { return m.attempt }

// ID returns the member's ID.
func (m *Member) ID() string { return m.id }

// Rank returns the member's rank, its position in the group.
func (m *Member) Rank() int { return m.session.Rank() }

// MemberIDs returns the ID of every member of the group, by rank.
func (m *Member) MemberIDs() []string {
	members := m.session.Meta().Members
	ids := make([]string, len(members))
	for rank, member := range members {
		ids[rank] = member.ID
	}
	return ids
}

// Admit publishes own and returns once every member's admission is known. It
// refuses a Pod IP that is not IPv4, since a restore maps IPv4 addresses only,
// and an attempt whose members restore different captures.
func (m *Member) Admit(ctx context.Context, own Admission) error {
	if !own.PodIP.Is4() {
		return fmt.Errorf("the Pod's IP %s is not an IPv4 address, which a pod group needs", own.PodIP)
	}
	own.Protocol = snapshotv1alpha1.PodGroupProtocolVersion
	value, err := json.Marshal(own)
	if err != nil {
		return err
	}
	values, err := m.exchange(ctx, admitKey, "admission", value)
	if err != nil {
		return err
	}
	admissions := make([]Admission, len(values))
	for rank, value := range values {
		decoder := json.NewDecoder(bytes.NewReader(value))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&admissions[rank]); err != nil {
			return fmt.Errorf("decode the admission of rank %d: %w", rank, err)
		}
	}
	meta := m.session.Meta()
	for rank, a := range admissions {
		if a.Protocol != own.Protocol {
			return fmt.Errorf("member %s uses group protocol %q, expected %q", meta.Members[rank].ID, a.Protocol, own.Protocol)
		}
		if a.CaptureID != own.CaptureID {
			return fmt.Errorf("member %s restores capture %q, but member %s restores capture %q",
				m.id, own.CaptureID, meta.Members[rank].ID, a.CaptureID)
		}
	}
	m.admissions = admissions
	return nil
}

// exchange publishes own under key(rank), which what names, and returns the
// value that every member published under its own, by rank, once every member
// has. Publishing the same value again is harmless.
func (m *Member) exchange(ctx context.Context, key func(rank int) string, what string, own []byte) ([][]byte, error) {
	if err := m.agent.Insert(ctx, key(m.Rank()), own); err != nil {
		return nil, fmt.Errorf("publish the %s: %w", what, err)
	}
	meta := m.session.Meta()
	// The session ends at the latest DeadlineSlack past its deadline, so a wait
	// that long returns with how the session ended, rather than racing the
	// coordinator's DeadlineExceeded.
	wait := max(time.Until(meta.Deadline)+coordinator.DeadlineSlack, time.Second)
	values := make([][]byte, len(meta.Members))
	g, gctx := errgroup.WithContext(ctx)
	// With the watch of the session's end and a wait of the member's relay, two
	// waits at once stay within the four watches that a member's share of the
	// bucket's consumers allows, as session.MaxConsumersPerMember sizes it.
	g.SetLimit(2)
	for rank := range values {
		g.Go(func() error {
			value, err := m.agent.Get(gctx, key(rank), wait)
			if err != nil {
				return fmt.Errorf("read the %s of rank %d: %w", what, rank, err)
			}
			values[rank] = value
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}
	return values, nil
}

// ExchangeConnections publishes own, what this member's restore tells the
// other members of its TCP connections, under connections.<rank> in the
// snapshot namespace, and returns what every member published, by rank, once
// every member has. A restore calls it once its checkpoint is on the node,
// which is after the admitted barrier, so a failure fails the attempt for
// every member. Encoding own twice must give the same bytes.
func (m *Member) ExchangeConnections(ctx context.Context, own []byte) ([][]byte, error) {
	return m.exchange(ctx, connectionsKey, "connections", own)
}

// Admissions returns every member's admission, by rank, once Admit has
// returned nil. A member whose Admit failed has none, even one that published
// its own: the attempt may end, when another member refuses, before it has
// read the others'.
func (m *Member) Admissions() []Admission { return m.admissions }

// PeerIPs maps the IP each other member had at capture to its IP now, from
// captured, the member table a restore reads from its artifact, and the
// admissions.
func (m *Member) PeerIPs(captured []types.PodGroupManifestMember) (map[netip.Addr]netip.Addr, error) {
	if len(captured) != len(m.admissions) {
		return nil, fmt.Errorf("the capture had %d members, the restore has %d", len(captured), len(m.admissions))
	}
	peers := make(map[netip.Addr]netip.Addr, len(captured)-1)
	for rank, a := range m.admissions {
		if rank != m.Rank() {
			peers[captured[rank].PodIP] = a.PodIP
		}
	}
	return peers, nil
}

// Barrier returns once every member has arrived at the barrier name.
func (m *Member) Barrier(ctx context.Context, name string) error {
	if name == Admitted {
		m.enteredAdmitted.Store(true)
	}
	if err := m.session.Barrier(ctx, name); err != nil {
		return fmt.Errorf("barrier %s: %w", name, err)
	}
	return nil
}

// failureReportTimeout bounds reporting a member's failure to the coordinator.
const failureReportTimeout = 30 * time.Second

// FailAttempt fails the attempt and closes its connection, even when the
// member's own context was cancelled. It waits up to failureReportTimeout
// for the coordinator to accept the report or publish the attempt's end.
// Once the first report closes the connection, there is nothing left to wait for.
func (m *Member) FailAttempt(ctx context.Context, log logr.Logger) {
	m.failureReport.Do(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), failureReportTimeout)
		defer cancel()
		if err := m.Fail(ctx); err != nil {
			log.Error(err, "Failed to fail the pod group's attempt", "attempt", m.Attempt())
		}
	})
}

// Fail ends the attempt for every member, unless it has ended already, and
// closes the connection. The reason is session.ReasonRefused, which leaves
// every member as Snapshot found it, until the member calls the Admitted
// barrier, and session.ReasonMemberFailed after, since the attempt may then
// have committed.
//
// From the session's deadline on, Fail waits for the session to end instead.
// The coordinator ends it then with session.ReasonDeadlineExceeded, by its own
// clock, which may run behind this member's, so a reason of the member's own
// would replace the deadline's only because of how the clocks differ.
func (m *Member) Fail(ctx context.Context) error {
	return errors.Join(m.failAttempt(ctx), m.session.Close())
}

// failAttempt reports the failure without closing the owner's connection. If
// the relay stops waiting, its owner can still report the failure on cleanup.
func (m *Member) failAttempt(ctx context.Context) error {
	reason := session.ReasonRefused
	if m.enteredAdmitted.Load() {
		reason = session.ReasonMemberFailed
	}
	var err error
	if deadline := m.session.Meta().Deadline; time.Now().Before(deadline) {
		err = m.session.Fail(ctx, reason)
	} else {
		err = m.awaitEnd(ctx, deadline)
	}
	var abort *session.AbortError
	if errors.As(err, &abort) || errors.Is(err, session.ErrClosed) {
		// The attempt had ended already.
		return nil
	}
	return err
}

// awaitEnd returns how the session ended. The member learns that at the latest
// DeadlineSlack past deadline, unless its connection was closed first, so the
// wait gives up a second past that.
func (m *Member) awaitEnd(ctx context.Context, deadline time.Time) error {
	ctx, cancel := context.WithDeadline(ctx, deadline.Add(coordinator.DeadlineSlack+time.Second))
	defer cancel()
	select {
	case <-m.session.Done():
		return m.session.Err()
	case <-ctx.Done():
		return fmt.Errorf("wait for the session to end: %w", ctx.Err())
	}
}

// Leave records that this member is done, then keeps the connection until the
// session ends, since a relay or a library may still use it, and closing it
// early would fail the attempt once the grace period passed. It returns once
// the session has ended, or ctx has.
func (m *Member) Leave(ctx context.Context) error {
	if err := m.MarkDone(ctx); err != nil {
		return errors.Join(err, m.session.Close())
	}
	return m.WaitForEnd(ctx)
}

// MarkDone records that this member has completed its part of the attempt.
// The caller keeps the connection until WaitForEnd can close it.
func (m *Member) MarkDone(ctx context.Context) error {
	return m.session.Leave(ctx)
}

// Err returns this member's observed session failure, if any.
func (m *Member) Err() error { return m.session.Err() }

// WaitForEnd keeps the member connected until the coordinator ends the
// session or ctx is done, without reporting an outcome to the coordinator.
func (m *Member) WaitForEnd(ctx context.Context) error {
	var err error
	select {
	case <-m.session.Done():
		if !errors.Is(m.session.Err(), session.ErrClosed) {
			err = m.session.Err()
		}
	case <-ctx.Done():
		err = ctx.Err()
	}
	return errors.Join(err, m.session.Close())
}

func admitKey(rank int) string { return "admit." + strconv.Itoa(rank) }

func connectionsKey(rank int) string { return "connections." + strconv.Itoa(rank) }
