// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/ai-dynamo/snapshot/agent/internal/cgrouphold"
	"github.com/ai-dynamo/snapshot/agent/internal/criu"
	"github.com/ai-dynamo/snapshot/agent/internal/group"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/agent/internal/tcphold"
)

const sourceEndPollInterval = 50 * time.Millisecond
const sourceFreezeTimeout = 10 * time.Second

var (
	checkSourceFreezeFunc         = snapshotruntime.CheckCgroupFreeze
	freezeSourceFunc              = snapshotruntime.FreezeCgroup
	checkSourceHoldFunc           = cgrouphold.Check
	inventorySourceFunc           = tcphold.Inventory
	suspendSelectedFunc           = tcphold.SuspendSelectedKeepalive
	validateDumpedConnectionsFunc = criu.ValidateDumpedConnections
	sourceEndedFunc               = awaitSourceEnd
)

// A source hold has one owner, so closing its descriptors releases the hold.
var installSourceHoldFunc = func(cgroup string, selected []tcphold.OwnedSocket) (func(), error) {
	tuples := make([]cgrouphold.Connection, 0, len(selected))
	for _, s := range selected {
		tuples = append(tuples, cgrouphold.Connection{Local: s.Local, Remote: s.Remote})
	}
	hold, err := cgrouphold.Install(cgroup, tuples)
	if err != nil {
		return nil, err
	}
	return hold.Close, nil
}

type sourceConnections struct {
	sockets []tcphold.OwnedSocket
	image   criu.FrozenConnections
}

// Every rank participates in the exchange, including one whose dump closes TCP.
// Each preserving member freezes before publishing, so when the exchange returns
// every candidate came from an inventory of frozen tasks.
func selectSourceConnections(ctx context.Context, g *group.Member, keep bool, cgroup string, rootPID int) (sourceConnections, error) {
	var inventory []tcphold.OwnedSocket
	if keep {
		if err := freezeSourceFunc(ctx, cgroup, sourceFreezeTimeout); err != nil {
			return sourceConnections{}, failStep(StepFreezeSource, err)
		}
		var err error
		inventory, err = inventorySourceFunc(ctx, cgroup, rootPID)
		if err != nil {
			return sourceConnections{}, failStep(StepHoldSourceTraffic, fmt.Errorf("inventory the frozen container's TCP sockets: %w", err))
		}
	}
	ownIP := g.Admissions()[g.Rank()].PodIP
	peers := make(map[netip.Addr]bool)
	for rank, admission := range g.Admissions() {
		if rank != g.Rank() {
			peers[admission.PodIP] = true
		}
	}
	ends := make(map[criu.TCPTuple]tcphold.OwnedSocket, len(inventory))
	var own criu.MemberSockets
	for _, socket := range inventory {
		tuple := criu.TCPTuple{Local: socket.Local, Remote: socket.Remote}
		if _, exists := ends[tuple]; exists {
			return sourceConnections{}, failStep(StepHoldSourceTraffic, fmt.Errorf("ambiguous source TCP tuple %s", tuple))
		}
		ends[tuple] = socket
	}
	selected := sourceConnections{image: criu.FrozenConnections{
		PodIP:      ownIP,
		Peers:      peers,
		Candidates: make(map[uint32]criu.TCPTuple),
		Selected:   make(map[uint32]criu.TCPConnection),
	}}
	for _, socket := range inventory {
		tuple := criu.TCPTuple{Local: socket.Local, Remote: socket.Remote}
		// Other Pods may have identical loopback tuples. Only this member's
		// inventory can prove ownership of a same-container connection.
		if reverse, ok := ends[tuple.Reverse()]; ok && reverse.Inode != socket.Inode {
			selected.sockets = append(selected.sockets, socket)
		} else if socket.Local.Addr() == ownIP && peers[socket.Remote.Addr()] {
			own.Candidates = append(own.Candidates, tuple)
			selected.image.Candidates[socket.Inode] = tuple
		}
	}
	plan, err := exchangeKeptConnections(ctx, g, own)
	if err != nil {
		return sourceConnections{}, failStep(StepHoldSourceTraffic, err)
	}
	for _, tuple := range plan.Connections {
		selected.sockets = append(selected.sockets, ends[tuple])
	}
	for _, socket := range selected.sockets {
		selected.image.Selected[socket.Inode] = socket.TCPConnection
	}
	return selected, nil
}

// CRIU kills a source on success. The agent terminates a started group member
// on failure. Keep its streams held until either cleanup has finished.
func releaseAfterSourceEnd(cgroup string, release func()) {
	ended := sourceEndedFunc
	go func() {
		ended(cgroup)
		release()
	}()
}

func awaitSourceEnd(cgroup string) {
	for {
		events, err := os.ReadFile(filepath.Join(cgroup, "cgroup.events"))
		if err == nil && slices.Contains(strings.Split(string(events), "\n"), "populated 0") {
			return
		}
		if errors.Is(err, os.ErrNotExist) {
			if _, err := os.Stat(cgroup); errors.Is(err, os.ErrNotExist) {
				return
			}
		}
		time.Sleep(sourceEndPollInterval)
	}
}
