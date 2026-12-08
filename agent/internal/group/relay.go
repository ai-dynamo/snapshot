// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package group

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"

	"github.com/vmihailenco/msgpack/v5"
	"golang.org/x/sys/unix"

	"github.com/ai-dynamo/snapshot/coordinator/session"
)

// Relay is one run of this member's cuInterpose coordinator as its Pod's relay
// in the group. The agent serves one end of a socket pair from the member's
// session, and the coordinator inherits the other.
type Relay struct {
	// File is the coordinator's end, which it inherits as --session-fd.
	File *os.File
	// Args place the coordinator in the group: its rank, the ranks that run a
	// relay, and the attempt's deadline.
	Args   []string
	cancel context.CancelFunc
	served chan error
}

// OpenRelay serves a relay's session socket until Close. Call it once Admit
// has returned nil. It returns nil for a member whose admission said it runs
// no relay.
func (m *Member) OpenRelay(ctx context.Context) (*Relay, error) {
	if !m.admissions[m.Rank()].RunsRelay {
		return nil, nil
	}
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("create the relay's session socket: %w", err)
	}
	agentEnd := os.NewFile(uintptr(fds[0]), "relay-session-agent")
	conn, err := net.FileConn(agentEnd)
	_ = agentEnd.Close()
	if err != nil {
		_ = unix.Close(fds[1])
		return nil, fmt.Errorf("serve the relay's session socket: %w", err)
	}
	serveCtx, cancel := context.WithCancel(ctx)
	r := &Relay{
		File:   os.NewFile(uintptr(fds[1]), "relay-session"),
		Args:   m.relayArgs(),
		cancel: cancel,
		served: make(chan error, 1),
	}
	go func() {
		err := serveRelay(serveCtx, conn, m)
		if errors.Is(err, context.Canceled) {
			// Closing the relay is normal. A cancellation by its caller still
			// ends the operation with that caller's error.
			err = ctx.Err()
		}
		r.served <- err
	}()
	return r, nil
}

// Close stops the service after the coordinator exits. The reader may be
// waiting for room for another request and unable to see EOF on the socket.
func (r *Relay) Close() error {
	_ = r.File.Close()
	r.cancel()
	return <-r.served
}

// fabricPeersKey is where the relays' leader records, in the cuinterpose
// namespace, which relays share GPU memory over NVLink, once a capture's
// inspect has validated the group: a MessagePack map from each relay's rank to
// its FabricPeers.
const fabricPeersKey = "inspect.fabric-peers"

// FabricPeers are the members whose Pods share GPU memory over NVLink with one
// member's, in either direction, by rank and in rank order.
type FabricPeers struct {
	// Peers share FABRIC memory or a multicast object with the member.
	Peers []int `msgpack:"peers"`
	// Multicast are those of Peers that share a multicast object with the
	// member. Their GPUs need a multicast clique in common, which the others'
	// do not.
	Multicast []int `msgpack:"multicast"`
}

// FabricPeers returns the members whose Pods share GPU memory over NVLink with
// this member's, as the relays' leader recorded them. Call it once this
// member's relay has inspected.
func (m *Member) FabricPeers(ctx context.Context) (FabricPeers, error) {
	value, err := m.session.CuInterpose().Get(ctx, fabricPeersKey, 0)
	if errors.Is(err, session.ErrNotFound) {
		return FabricPeers{}, fmt.Errorf("the leader of the cuInterpose relays recorded no %s, "+
			"which a cuInterpose older than this agent leaves out", fabricPeersKey)
	}
	if err != nil {
		return FabricPeers{}, fmt.Errorf("read %s: %w", fabricPeersKey, err)
	}
	var shared map[int]FabricPeers
	decoder := msgpack.NewDecoder(bytes.NewReader(value))
	decoder.DisallowUnknownFields(true)
	if err := decoder.Decode(&shared); err != nil {
		return FabricPeers{}, fmt.Errorf("decode %s: %w", fabricPeersKey, err)
	}
	own, ok := shared[m.Rank()]
	if !ok {
		return FabricPeers{}, fmt.Errorf("%s has no entry for rank %d", fabricPeersKey, m.Rank())
	}
	for _, peer := range own.Peers {
		// A restore reads the peers' admissions by these ranks.
		if peer < 0 || peer >= len(m.admissions) || peer == m.Rank() || !m.admissions[peer].RunsRelay {
			return FabricPeers{}, fmt.Errorf("%s lists rank %d for rank %d, which is not another relay's rank",
				fabricPeersKey, peer, m.Rank())
		}
	}
	for _, peer := range own.Multicast {
		if !slices.Contains(own.Peers, peer) {
			return FabricPeers{}, fmt.Errorf("%s lists rank %d as sharing a multicast object with rank %d, "+
				"but not among its peers", fabricPeersKey, peer, m.Rank())
		}
	}
	return own, nil
}

func (m *Member) relayArgs() []string {
	var ranks []string
	for rank, a := range m.admissions {
		if a.RunsRelay {
			ranks = append(ranks, strconv.Itoa(rank))
		}
	}
	// The relay takes the deadline in whole seconds. Rounded up, it never
	// reaches the deadline before this member does, and past the deadline it
	// waits for the session's end itself.
	deadline := m.session.Meta().Deadline
	seconds := deadline.Unix()
	if deadline.Nanosecond() > 0 {
		seconds++
	}
	return []string{
		"--rank", strconv.Itoa(m.Rank()),
		"--relay-ranks", strings.Join(ranks, ","),
		"--deadline", strconv.FormatInt(seconds, 10),
	}
}
