// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"

	"github.com/ai-dynamo/snapshot/agent/internal/coldstartstatus"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
	"github.com/ai-dynamo/snapshot/api/podcontract"
)

// agentRestartedBeforeColdStart is the cause for a cold start that a restart cut off.
const agentRestartedBeforeColdStart = "the agent restarted before the cold start was requested"

// coldStarted reports a Pod that has a destination which was held for a cold
// start and did not end the old way: it may now run its own command. It reads
// the cold start status of the Pod, not the text of the condition. A status it
// cannot read counts as a cold start, because the safe answer is to not restore
// into a container that may run.
func coldStarted(pod *corev1.Pod) bool {
	status, err := coldstartstatus.Parse(pod)
	if err != nil {
		return true
	}
	for _, entry := range status {
		if entry.State != types.ColdStartEnded {
			return true
		}
	}
	return false
}

// checkColdStartsAfterRestart finishes the check of the cold starts that an agent
// restart cut off. For each destination that is still held, it reads the status
// of the container the agent held, not the one that runs now:
//  1. The container does not run, or is gone: nothing to do.
//  2. Trigger exists: the proxy takes it. Nothing to do.
//  3. No trigger, PID 1 is not the proxy: the command runs. Nothing to do.
//  4. No trigger, PID 1 is the proxy, and the destination was refused: the proxy
//     keeps running, as it does for a refusal without cold start.
//  5. No trigger, PID 1 is the proxy: end it the old way, and say so.
//
// It never kills a container whose PID 1 is not the proxy. It returns true when
// a destination could not be checked, so the caller tries again.
func (w *NodeController) checkColdStartsAfterRestart(ctx context.Context, pod *corev1.Pod) (unresolved bool) {
	status, err := w.coldStartStatus.Load(pod)
	if err != nil {
		w.log.Error(err, "Cannot read the cold start status of the Pod",
			"pod", fmt.Sprintf("%s/%s", pod.Namespace, pod.Name))
		return false
	}
	var started, ended []string
	for _, destination := range slices.Sorted(maps.Keys(status)) {
		entry := status[destination]
		if entry.State != types.ColdStartHeld {
			continue
		}
		state, cause := w.checkColdStart(ctx, pod, destination, entry)
		switch state {
		case types.ColdStartStarted:
			started = append(started, destination)
		case types.ColdStartEnded:
			ended = append(ended, destination)
			w.reportColdStartNotPossible(ctx, pod, destination, cause)
		default:
			unresolved = true
		}
	}
	for _, mark := range []struct {
		state        types.ColdStartState
		destinations []string
	}{{types.ColdStartStarted, started}, {types.ColdStartEnded, ended}} {
		if len(mark.destinations) == 0 {
			continue
		}
		if err := w.coldStartStatus.Mark(ctx, pod, mark.state, mark.destinations...); err != nil {
			w.log.Error(err, "Cannot record the result of the cold start check; will check again",
				"pod", fmt.Sprintf("%s/%s", pod.Namespace, pod.Name), "destinations", mark.destinations)
			unresolved = true
		}
	}
	return unresolved
}

// checkColdStart checks one held destination. It returns the state to record, and
// for an ended destination the cause. It returns no state when it cannot tell
// what happened to the container.
func (w *NodeController) checkColdStart(ctx context.Context, pod *corev1.Pod, destination string, entry types.ColdStartEntry) (types.ColdStartState, string) {
	log := w.log.WithValues("pod", fmt.Sprintf("%s/%s", pod.Namespace, pod.Name), "destination", destination)
	running, err := w.runtime.ContainerRunning(ctx, entry.ContainerID)
	if err != nil {
		log.Error(err, "Cannot tell whether the container runs; will check again")
		return "", ""
	}
	if !running {
		return types.ColdStartStarted, ""
	}
	pid, _, err := w.runtime.ResolveContainer(ctx, entry.ContainerID)
	if errors.Is(err, snapshotruntime.ErrContainerNotFound) {
		return types.ColdStartStarted, ""
	}
	if err != nil {
		log.Error(err, "Cannot find the PID 1 of the container; will check again")
		return "", ""
	}
	exists, err := w.controlSentinelExistsFn(pid, podcontract.ColdStartFile)
	if err != nil {
		log.Error(err, "Cannot tell whether the cold start was requested; will check again")
		return "", ""
	}
	if exists || checkRestoreProxyFn(pid) != nil {
		return types.ColdStartStarted, ""
	}
	if entry.Refused {
		return types.ColdStartEnded, agentRestartedBeforeColdStart
	}
	op := w.newRestoreOperation(pod, &restorePlan{artifact: &restoreArtifact{}}, destination, entry.ContainerID, time.Now())
	cause := errors.New(agentRestartedBeforeColdStart)
	if got := op.failRestore(ctx, cause); got != cause {
		op.log.Error(got, "Failed to end the restore after the agent restarted before its cold start; will check again")
		return "", ""
	}
	return types.ColdStartEnded, agentRestartedBeforeColdStart
}
