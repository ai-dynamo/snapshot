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

	"github.com/go-logr/logr"

	"github.com/ai-dynamo/snapshot/agent/internal/cgrouphold"
	"github.com/ai-dynamo/snapshot/agent/internal/criu"
	"github.com/ai-dynamo/snapshot/agent/internal/group"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/agent/internal/tcphold"
)

const sourceEndPollInterval = 50 * time.Millisecond

// sourceEndLogInterval spaces the reports of a source cgroup that cannot be
// read, so a lasting error does not flood the log.
const sourceEndLogInterval = time.Minute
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

// sourceHold holds a source's selected connections. It has one owner, so
// closing it releases the hold.
type sourceHold interface {
	Dropped() (ingress, egress uint64, err error)
	Close()
}

var installSourceHoldFunc = func(cgroup string, selected []tcphold.OwnedSocket) (sourceHold, error) {
	tuples := make([]cgrouphold.Connection, 0, len(selected))
	for _, s := range selected {
		tuples = append(tuples, cgrouphold.Connection{Local: s.Local, Remote: s.Remote})
	}
	hold, err := cgrouphold.Install(cgroup, tuples)
	if err != nil {
		return nil, err
	}
	return hold, nil
}

type sourceConnections struct {
	sockets []tcphold.OwnedSocket
	// crossMember counts the selected connections to other members.
	crossMember int
	image       criu.FrozenConnections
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
	selected.crossMember = len(plan.Connections)
	for _, socket := range selected.sockets {
		selected.image.Selected[socket.Inode] = socket.TCPConnection
	}
	return selected, nil
}

// CRIU kills a source on success. The agent terminates a started group member
// on failure. Keep its streams held until either cleanup has finished, then
// report what the hold dropped and how long it held since it was installed.
func releaseAfterSourceEnd(log logr.Logger, cgroup string, hold sourceHold, installed time.Time) {
	ended := sourceEndedFunc
	go func() {
		ended(log, cgroup)
		// The source has ended, so these are the final counts.
		ingress, egress, err := hold.Dropped()
		hold.Close()
		if err != nil {
			log.Error(err, "Lifted the hold on the source container's connections without its drop counts", "cgroup", cgroup)
			return
		}
		log.Info("Lifted the hold on the source container's connections", "cgroup", cgroup,
			"held", time.Since(installed).String(), "dropped_ingress", ingress, "dropped_egress", egress)
	}()
}

// awaitSourceEnd returns once the cgroup has no process or no longer exists.
// While it cannot tell, the hold stays, and it logs why.
func awaitSourceEnd(log logr.Logger, cgroup string) {
	var reported time.Time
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
		if err != nil && time.Since(reported) >= sourceEndLogInterval {
			log.Error(err, "Cannot tell whether the source has ended; keeping the hold on its traffic", "cgroup", cgroup)
			reported = time.Now()
		}
		time.Sleep(sourceEndPollInterval)
	}
}
