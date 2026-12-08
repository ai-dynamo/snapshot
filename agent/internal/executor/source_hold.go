// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/go-logr/logr"

	"github.com/ai-dynamo/snapshot/agent/internal/cgrouphold"
	"github.com/ai-dynamo/snapshot/agent/internal/criu"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/agent/internal/tcphold"
)

// sourceEndPollInterval is how often a hold that waits for its source to end
// looks at the source's cgroup.
const sourceEndPollInterval = 50 * time.Millisecond

// sourceFreezeTimeout is how long the kernel has to freeze every task of a
// pod group member's source. It is the time CRIU gives the freeze that starts
// a dump.
const sourceFreezeTimeout = 10 * time.Second

// Seams: a hold attaches programs to a container's cgroup, which takes the
// agent's capabilities, as freezing the cgroup and changing the sockets of its
// processes do, and a source ends when CRIU or the agent ends it.
var (
	checkSourceFreezeFunc = snapshotruntime.CheckCgroupFreeze
	freezeSourceFunc      = snapshotruntime.FreezeCgroup
	checkSourceHoldFunc   = cgrouphold.Check
	holdSourceFunc        = func(cgroupPath string) (connectionHold, error) {
		installed, err := cgrouphold.InstallAll(cgroupPath)
		if err != nil {
			return nil, err
		}
		return installed, nil
	}
	suspendKeepaliveFunc = func(cgroupPath string) (suspendedKeepalive, error) {
		return tcphold.SuspendKeepalive(cgroupPath)
	}
	turnKeepaliveOnFunc = criu.TurnKeepaliveOn
	sourceEndedFunc     = awaitSourceEnd
)

// suspendedKeepalive is a tcphold.SuspendedKeepalive.
type suspendedKeepalive interface {
	Sockets() map[uint32]criu.TCPConnection
	Resume() (int, error)
}

// holdsSourceTraffic reports whether the agent drops the source container's
// traffic for a capture itself, in place of CRIU's network lock, which the
// dump then skips.
//
// A member of a pod group does: its hold is in place before any member's dump
// starts, and stays until its own processes are gone, which CRIU's lock cannot
// promise, since a dump that fails unlocks. A Pod captured on its own does
// when it uses hostNetwork and the capture keeps its TCP connections: CRIU
// would lock those with rules in the node's firewall, and leave them there.
// For any other Pod captured on its own, CRIU locks the Pod's network
// namespace, and that lock goes away with the Pod.
//
// A member's hold stays whatever its dump does, so a member repeats a failed
// dump without a packet leaving it in between. Its source is frozen before the
// hold is installed: see freezeSource. The hold of a Pod captured on its own
// is in place for each dump, and CRIU alone freezes that Pod: see dumpHeld.
func holdsSourceTraffic(req CheckpointRequest, tcpEstablished bool) bool {
	return req.Group != nil || (req.HostNetwork && tcpEstablished)
}

// checkSourceHold refuses a capture whose hold could not be installed on the
// source container's cgroup, at cgroupPath, before the capture touches the
// source.
func checkSourceHold(cgroupPath string) error {
	if cgroupPath == "" {
		return errors.New("the cgroup of the source Pod's container is not known, and the agent holds " +
			"the container's traffic on it during the dump: check that the node uses cgroup v2")
	}
	return checkSourceHoldFunc(cgroupPath)
}

// checkSourceFreeze refuses the capture of a pod group member whose source
// container's cgroup, at cgroupPath, the agent could not freeze, before the
// capture touches the source.
func checkSourceFreeze(cgroupPath string) error {
	return checkSourceFreezeFunc(cgroupPath)
}

// freezeSource freezes the source container of a pod group member, whose
// cgroup is at cgroupPath, before the member's traffic is held. The source
// then runs no code until its dump has ended it: not while the member waits
// for the group's other members to hold their traffic, and not between a dump
// that failed and its repeat. So no code of the workload sees its network
// silent and acts on that, and nothing opens a socket once the keepalive of
// the member's sockets is off. CRIU takes the cgroup over frozen for each
// dump, and freezes it again when the dump fails: see
// snapshotruntime.FreezeCgroup.
//
// A freeze that fails leaves the source running. A capture that fails after
// the freeze leaves it frozen: the agent terminates a member whose capture
// failed after it started, and SIGKILL ends a frozen task.
//
// Only a member is frozen here. A Pod captured on its own lives on after a
// dump that failed, so it is frozen by CRIU alone, which thaws it.
func freezeSource(ctx context.Context, log logr.Logger, cgroupPath string) error {
	start := time.Now()
	if err := freezeSourceFunc(ctx, cgroupPath, sourceFreezeTimeout); err != nil {
		return err
	}
	log.Info("Froze the source container", "cgroup", cgroupPath, "took", time.Since(start).String())
	return nil
}

// sourceHold drops every packet of a source container, in both directions, in
// place of CRIU's network lock, but TCP between two sockets of the container:
// see cgrouphold.InstallAll. It is on the container's own cgroup, so the Pod's
// other containers, which are not dumped, keep their network.
//
// The hold drops keepalive probes too, and the kernel ends a connection whose
// probes get no answer. So while the hold is in place, the source's TCP
// sockets have SO_KEEPALIVE off: see suspendKeepalive. The dump then records
// them without it, and the images get it back: see restoreKeepaliveInImages.
//
// The agent alone has the hold's links, so the hold goes when the agent does.
// A member of a pod group whose agent restarted fails, and its source is
// terminated. The sockets of a Pod captured on its own, whose agent goes
// while it is held, stay without SO_KEEPALIVE.
type sourceHold struct {
	log        logr.Logger
	cgroupPath string
	hold       connectionHold
	installed  time.Time
	// keepalive is what suspendKeepalive turned off. It is nil before that.
	keepalive suspendedKeepalive
}

// holdSource installs the hold on the cgroup at cgroupPath.
func holdSource(log logr.Logger, cgroupPath string) (*sourceHold, error) {
	hold, err := holdSourceFunc(cgroupPath)
	if err != nil {
		return nil, err
	}
	log.Info("Holding the source container's traffic", "cgroup", cgroupPath)
	return &sourceHold{log: log, cgroupPath: cgroupPath, hold: hold, installed: time.Now()}, nil
}

// suspendKeepalive turns SO_KEEPALIVE off on the source's connected TCP
// sockets that have it on. It runs right after the hold is installed, before
// a probe that the hold drops can count against a connection. A member is
// frozen by then, so it has no socket that this misses. A Pod captured on its
// own still runs until CRIU freezes it, and a socket that it connects in
// between keeps its keepalive. A member whose dump is repeated stays without
// keepalive for as long as it is held.
//
// The kernel's other TCP timers run on under the hold: a connection with
// unsent data still ends when its retransmissions, or its TCP_USER_TIMEOUT,
// are used up.
func (h *sourceHold) suspendKeepalive() error {
	keepalive, err := suspendKeepaliveFunc(h.cgroupPath)
	// Also after an error: release puts back what was turned off.
	h.keepalive = keepalive
	if err != nil {
		return fmt.Errorf("turn keepalive off on the source container's TCP sockets: %w", err)
	}
	sockets := keepalive.Sockets()
	h.log.Info("Turned keepalive off on the source container's TCP sockets", "sockets", len(sockets))
	for _, connection := range sockets {
		h.log.V(1).Info("Turned keepalive off on a connection",
			"local", connection.Local.String(), "remote", connection.Remote.String())
	}
	return nil
}

// restoreKeepaliveInImages records SO_KEEPALIVE as on, in the dump in
// checkpointDir, for the sockets that suspendKeepalive turned it off on. The
// checkpoint then has the workload's sockets as the workload had them, and a
// restore needs to know nothing of the capture's hold.
func (h *sourceHold) restoreKeepaliveInImages(checkpointDir string) error {
	sockets := h.keepalive.Sockets()
	if len(sockets) == 0 {
		return nil
	}
	changed, err := turnKeepaliveOnFunc(checkpointDir, sockets)
	if err != nil {
		return fmt.Errorf("turn keepalive back on in the checkpoint's images: %w", err)
	}
	h.log.Info("Turned keepalive back on in the checkpoint's images", "sockets", changed, "turned_off", len(sockets))
	return nil
}

// dumpHeld runs dump, one dump of a Pod captured on its own, with the traffic
// of its source container, whose cgroup is at cgroupPath, held for as long as
// CRIU's lock would hold it: until the source has ended when the dump
// succeeded, and until the dump has returned when it failed. CRIU has then
// resumed the source, which runs with its network until the dump is repeated,
// another attempt captures it, or the agent ends it.
//
// The source's sockets are without keepalive for as long as the hold is in
// place. A dump that succeeded gets it back in its images, in checkpointDir,
// and a source that a failed dump resumed gets it back in its sockets.
func dumpHeld(log logr.Logger, cgroupPath, checkpointDir string, timings *checkpointPhaseTimings, dump func() error) error {
	holdStart := time.Now()
	hold, err := holdSource(log, cgroupPath)
	if err != nil {
		return failStep(StepHoldSourceTraffic, err)
	}
	dumped := false
	defer func() { hold.release(dumped) }()
	if err := hold.suspendKeepalive(); err != nil {
		return failStep(StepHoldSourceTraffic, err)
	}
	timings.HoldInstallDuration += time.Since(holdStart)
	if err := dump(); err != nil {
		return err
	}
	dumped = true
	return hold.restoreKeepaliveInImages(checkpointDir)
}

// release lifts the hold: once the source has ended when untilSourceEnds is
// set, without waiting for that, and at once otherwise. A source that is
// released at once lives on, so its sockets get their keepalive back first.
//
// A hold acts only while a socket of the cgroup exists, so the hold of a
// source that has ended, or that the agent is about to end, stays until the
// cgroup has no process left: a dump that succeeded has killed the processes,
// and the agent terminates a pod group member whose capture failed after it
// started.
func (h *sourceHold) release(untilSourceEnds bool) {
	if !untilSourceEnds {
		h.resumeKeepalive()
		h.lift()
		return
	}
	ended := sourceEndedFunc
	go func() {
		ended(h.cgroupPath)
		h.lift()
	}()
}

// resumeKeepalive turns SO_KEEPALIVE back on on the sockets that
// suspendKeepalive turned it off on.
func (h *sourceHold) resumeKeepalive() {
	if h.keepalive == nil {
		return
	}
	resumed, err := h.keepalive.Resume()
	if err != nil {
		h.log.Error(err, "Failed to turn keepalive back on on the source container's TCP sockets", "cgroup", h.cgroupPath)
	}
	if turnedOff := len(h.keepalive.Sockets()); turnedOff > 0 {
		h.log.Info("Turned keepalive back on on the source container's TCP sockets", "sockets", resumed, "turned_off", turnedOff)
	}
}

func (h *sourceHold) lift() {
	if err := h.hold.Lift(); err != nil {
		h.log.Error(err, "Failed to lift the hold on the source container's traffic", "cgroup", h.cgroupPath)
		return
	}
	ingress, egress, err := h.hold.Dropped()
	if err != nil {
		h.log.V(1).Info("Cannot read the packets the hold dropped", "error", err.Error())
	}
	h.log.Info("Lifted the hold on the source container's traffic", "cgroup", h.cgroupPath,
		"held", time.Since(h.installed).String(), "dropped_ingress", ingress, "dropped_egress", egress)
}

// awaitSourceEnd returns once the cgroup at cgroupPath has no process left,
// in it or below it, or is gone.
func awaitSourceEnd(cgroupPath string) {
	for {
		events, err := os.ReadFile(filepath.Join(cgroupPath, "cgroup.events"))
		// A cgroup's file is unreadable only once the cgroup is removed.
		if err != nil || strings.Contains(string(events), "populated 0") {
			return
		}
		time.Sleep(sourceEndPollInterval)
	}
}
