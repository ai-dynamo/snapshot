// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"

	"github.com/ai-dynamo/snapshot/agent/internal/coldstartstatus"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
	"github.com/ai-dynamo/snapshot/api/podcontract"
)

// agentRestartedBeforeColdStart is the cause for a cold start that a restart cut off.
const agentRestartedBeforeColdStart = "the agent restarted before the cold start was requested"

// podColdStarted reports a Pod with a cold start record in which at least one
// destination is not ended: it is held, or it started. It is also true for a
// destination that is only held, whose trigger may not be written yet, and for a
// record it cannot read. That container may run its own command, or soon will, so
// no restore goes into it. It reads the record, not the text of the condition. An
// unreadable record gives true, because the safe answer is to not restore into a
// container that may run.
func podColdStarted(pod *corev1.Pod) bool {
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

// coldStartKeepsPodOut reports a Pod that podColdStarted reports, unless a
// destination runs a container other than the one in the Pod's record. Kubelet
// started that container again, and its restore proxy waits for a restore, so
// the Pod goes back into the restore flow. That pass leaves alone each
// destination whose container runs its own command. A cold start record that
// cannot be read keeps the Pod out.
func (w *NodeController) coldStartKeepsPodOut(pod *corev1.Pod) bool {
	if !podColdStarted(pod) {
		return false
	}
	if _, err := coldstartstatus.Parse(pod); err != nil {
		return true
	}
	return !w.coldStartedDestinationRestarted(pod)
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
	// Each call runs first, so a failure of one mark does not skip the other.
	unresolved = !w.markColdStarts(ctx, pod, types.ColdStartStarted, started) || unresolved
	unresolved = !w.markColdStarts(ctx, pod, types.ColdStartEnded, ended) || unresolved
	return unresolved
}

// markColdStarts records the state of the destinations. It returns false when it
// could not write the record.
func (w *NodeController) markColdStarts(ctx context.Context, pod *corev1.Pod, state types.ColdStartState, destinations []string) bool {
	if len(destinations) == 0 {
		return true
	}
	if err := w.coldStartStatus.Mark(ctx, pod, state, destinations...); err != nil {
		w.log.Error(err, "Cannot record the result of the cold start check; will check again",
			"pod", fmt.Sprintf("%s/%s", pod.Namespace, pod.Name), "destinations", destinations)
		return false
	}
	return true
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
	exists, err := w.restoreSentinelExistsFn(pid, podcontract.ColdStartFile)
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

// finishColdStartedPod does the paperwork of a Pod that cold started. Its
// container may run its own command, so the agent does not restore into it, and
// a skip request does not reopen it.
//
// A Pod that this process already finished only has its finalizer left. For any
// other Pod it first checks each held destination, which finishes a cold start
// that an agent restart cut off. A Pod that is deleted does not wait for that
// check. Then it reports the final condition of the Pod. A Pod that has none yet
// gets one from the record. The record has no result per destination, so the
// verdict is coarse: see verdictFromColdStartRecord.
func (w *NodeController) finishColdStartedPod(ctx context.Context, pod *corev1.Pod) (requeue bool) {
	if w.restoreHandled(pod) {
		return w.removeRestoreFinalizerWithEvent(ctx, pod)
	}
	if w.checkColdStartsAfterRestart(ctx, pod) && pod.DeletionTimestamp == nil {
		return true
	}
	if isRestoreTerminal(pod) {
		return w.handleTerminalRestorePod(ctx, pod)
	}
	verdict := w.verdictFromColdStartRecord(pod)
	// The agent lost the result in the restart, and with it the containers that the
	// restore reached, so it records none.
	return w.finishRestore(ctx, pod, nil, verdict.status, verdict.reason, verdict.message) != nil
}

// verdictFromColdStartRecord is the verdict of a Pod whose result the agent lost
// in a restart. The record says which destinations the agent held for a cold
// start, and whether the node refused them. It does not say what happened to the
// other destinations, so a Pod that also restored a destination gets the reason
// of a failed restore, not RestorePartiallySucceeded. The message says that the
// agent restarted, so a reader knows the verdict is not the full result.
func (w *NodeController) verdictFromColdStartRecord(pod *corev1.Pod) restoreVerdict {
	verdict := restoreVerdict{status: corev1.ConditionFalse, reason: podcontract.RestoreReasonFailed}
	status, err := w.coldStartStatus.Load(pod)
	if err != nil {
		verdict.message = "The agent restarted before it wrote the restore result, and it cannot read the cold start record of this Pod."
		return verdict
	}
	var coldStarted []string
	allRefused := len(status) != 0
	for _, destination := range slices.Sorted(maps.Keys(status)) {
		entry := status[destination]
		allRefused = allRefused && entry.Refused
		if entry.State != types.ColdStartEnded {
			coldStarted = append(coldStarted, destination)
		}
	}
	if allRefused {
		verdict.reason = podcontract.RestoreReasonIncompatible
	}
	verdict.message = "The agent restarted before it wrote the restore result."
	if len(coldStarted) != 0 {
		verdict.message += " " + fallbackSentence + " for " + strings.Join(coldStarted, ", ") + "."
	}
	return verdict
}
