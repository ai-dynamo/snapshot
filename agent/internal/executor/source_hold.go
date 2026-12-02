// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/go-logr/logr"

	"github.com/ai-dynamo/snapshot/agent/internal/cgrouphold"
)

// sourceEndPollInterval is how often a hold that waits for its source to end
// looks at the source's cgroup.
const sourceEndPollInterval = 50 * time.Millisecond

// Seams: a hold attaches programs to a container's cgroup, which takes the
// agent's capabilities, and a source ends when CRIU or the agent ends it.
var (
	checkSourceHoldFunc = cgrouphold.Check
	holdSourceFunc      = func(cgroupPath string) (connectionHold, error) {
		installed, err := cgrouphold.InstallAll(cgroupPath)
		if err != nil {
			return nil, err
		}
		return installed, nil
	}
	sourceEndedFunc = awaitSourceEnd
)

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
// dump without a packet leaving it in between. The hold of a Pod captured on
// its own is in place for each dump: see dumpHeld.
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

// sourceHold drops every packet of a source container, in both directions, in
// place of CRIU's network lock, but TCP between two sockets of the container:
// see cgrouphold.InstallAll. It is on the container's own cgroup, so the Pod's
// other containers, which are not dumped, keep their network.
//
// The agent alone has the hold's links, so the hold goes when the agent does.
// A member of a pod group whose agent restarted fails, and its source is
// terminated.
type sourceHold struct {
	log        logr.Logger
	cgroupPath string
	hold       connectionHold
	installed  time.Time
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

// dumpHeld runs dump, one dump of a Pod captured on its own, with the traffic
// of its source container, whose cgroup is at cgroupPath, held for as long as
// CRIU's lock would hold it: until the source has ended when the dump
// succeeded, and until the dump has returned when it failed. CRIU has then
// resumed the source, which runs with its network until the dump is repeated,
// another attempt captures it, or the agent ends it.
func dumpHeld(log logr.Logger, cgroupPath string, timings *checkpointPhaseTimings, dump func() error) error {
	holdStart := time.Now()
	hold, err := holdSource(log, cgroupPath)
	if err != nil {
		return failStep(StepHoldSourceTraffic, err)
	}
	timings.HoldInstallDuration += time.Since(holdStart)
	dumped := false
	defer func() { hold.release(dumped) }()
	err = dump()
	dumped = err == nil
	return err
}

// release lifts the hold: once the source has ended when untilSourceEnds is
// set, without waiting for that, and at once otherwise.
//
// A hold acts only while a socket of the cgroup exists, so the hold of a
// source that has ended, or that the agent is about to end, stays until the
// cgroup has no process left: a dump that succeeded has killed the processes,
// and the agent terminates a pod group member whose capture failed after it
// started.
func (h *sourceHold) release(untilSourceEnds bool) {
	if !untilSourceEnds {
		h.lift()
		return
	}
	ended := sourceEndedFunc
	go func() {
		ended(h.cgroupPath)
		h.lift()
	}()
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
