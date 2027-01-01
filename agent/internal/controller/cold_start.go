// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"

	"github.com/ai-dynamo/snapshot/agent/internal/coldstartstatus"
	"github.com/ai-dynamo/snapshot/agent/internal/executor"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
	"github.com/ai-dynamo/snapshot/api/compat"
	"github.com/ai-dynamo/snapshot/api/podcontract"
)

const (
	// coldStartRequestedReason is the event for a cold start request.
	coldStartRequestedReason = "ColdStartRequested"
	// coldStartNotPossibleReason is the event for a cold start that cannot happen.
	coldStartNotPossibleReason = "ColdStartNotPossible"
)

// coldStartable reports whether the container of a failed restore can run its
// own command in place. It is false when the attempt changed the container
// (ContainerChanged), or left something it could not undo (Cleanup).
//
// The NonRetryable boolean is ignored on purpose. NonRetryable is true when
// another restore attempt cannot succeed. A cold start does not retry the
// restore, so NonRetryable does not make it unsafe.
//
// This function does not check that the restore proxy is still PID 1. Use
// coldStartTarget for that.
func coldStartable(f *executor.RestoreFailure) bool {
	return f != nil && !f.ContainerChanged && f.Cleanup == nil
}

// checkRestoreProxyFn checks that a host PID is the restore proxy, running as
// PID 1 of its container, without waiting. Tests replace it.
var checkRestoreProxyFn = executor.CheckRestoreProxy

// waitForRestoreProxyFn checks that a host PID is the restore proxy, waiting
// briefly for the runtime init process to finish execve when the container's
// OCI spec configures the proxy. Tests replace it.
var waitForRestoreProxyFn = executor.WaitForRestoreProxy

// coldStartTarget returns the host PID of PID 1 in the destination container,
// when the agent can still ask that process for a cold start: the container
// runs, and PID 1 is the restore proxy.
//
// coldStartable cannot know this. A failed restore attempt can stop the
// container, and the proxy is then gone or replaced. Only the proxy reads the
// cold-start file, so a file written to any other PID 1 does nothing.
func (op *restoreOperation) coldStartTarget(ctx context.Context) (int, error) {
	hostPID, ociSpec, err := op.controller.runtime.ResolveContainer(ctx, op.containerID)
	if err != nil {
		return 0, fmt.Errorf("find the PID 1 of container %s: %w", op.containerID, err)
	}
	if err := waitForRestoreProxyFn(ctx, hostPID, ociSpec); err != nil {
		return 0, err
	}
	return hostPID, nil
}

// coldStartState is what the agent knows about a cold start of one destination
// container after its restore failed. It keeps what the agent found, and not a
// summary of it: canColdStart answers the question, and blockedReason writes
// the reason when a caller needs the text.
type coldStartState struct {
	// optedIn is true when the Pod's policy is cold-start. When it is false,
	// the failure ends as it does without the feature, and the other fields
	// are not set.
	optedIn bool
	// failure is the failed attempt. A cold start is possible only if the
	// attempt left the container untouched (coldStartable).
	failure *executor.RestoreFailure
	// proxyPID is the host PID of the restore proxy, PID 1 of the container.
	// It is set when the proxy was found. The agent writes the cold-start file
	// to this PID, the one that was checked, and not to a PID it looks up
	// again later.
	proxyPID int
	// proxyErr is why the proxy was not found. It is not set when the agent did
	// not look, because the attempt had already changed the container.
	proxyErr error
}

// canColdStart reports whether the agent can ask this container for a cold start.
func (s coldStartState) canColdStart() bool {
	return s.optedIn && coldStartable(s.failure) && s.proxyErr == nil && s.proxyPID != 0
}

// blockedReason says why a cold start of this container cannot happen. The text
// completes the sentence "Cold start not possible: ". It is empty when the
// cold start is possible.
func (s coldStartState) blockedReason() string {
	switch {
	case !s.optedIn:
		return "the Pod did not ask for a cold start"
	case s.failure == nil:
		return "the restore failure is not known"
	case !coldStartable(s.failure):
		return "the restore " + s.failure.Changes()
	case s.proxyErr != nil:
		return fmt.Sprintf("the restore proxy is not available: %v", s.proxyErr)
	case s.proxyPID == 0:
		return "the restore proxy was not looked for"
	}
	return ""
}

// newColdStartState finds out, for the destination container of op, whether the
// agent can ask it for a cold start after restoreErr ended its restore. It does
// not write anything.
//
// The checks run in this order. The state keeps the result of each check that
// ran:
//  1. The Pod's policy is cold-start. If not, nothing else is looked at.
//  2. The failure left the container untouched (coldStartable). An error that
//     is not an executor.RestoreFailure counts as untouched, as it does for the
//     retry decision. If the container is not untouched, the proxy is not
//     looked for.
//  3. The container still runs and PID 1 is the restore proxy
//     (coldStartTarget).
func (op *restoreOperation) newColdStartState(ctx context.Context, policy podcontract.RestoreFailurePolicy, restoreErr error) coldStartState {
	if policy != podcontract.RestoreFailurePolicyColdStart {
		return coldStartState{optedIn: false}
	}
	state := coldStartState{optedIn: true, failure: restoreFailureOf(restoreErr)}
	if !coldStartable(state.failure) {
		return state
	}
	state.proxyPID, state.proxyErr = op.coldStartTarget(ctx)
	return state
}

// fallbackSentence ends the condition message when a destination cold starts.
// After an agent restart, it is how the agent finds the Pod. It names the
// destinations only when the Pod has several.
const fallbackSentence = "Falling back to the container command"

// endSentence ends message with one period. A message ends with the text of a
// cause, such as an error from CRIU or the runtime, and that text may or may
// not end with a period.
func endSentence(message string) string {
	return strings.TrimSuffix(message, ".") + "."
}

// withFallbackSentence ends message with the fallback sentence.
func withFallbackSentence(message string, coldStarted []string, total int) string {
	sentence := fallbackSentence
	if total > 1 {
		sentence += " for " + strings.Join(coldStarted, ", ")
	}
	return endSentence(message) + " " + sentence + "."
}

// fallbackFailedSentence ends the message when a cold start could not start.
const fallbackFailedSentence = "Fallback could not be prepared"

// coldStartFailure is a destination whose cold start could not start.
type coldStartFailure struct {
	destination string
	cause       string
}

// withFallbackFailedSentence ends message with the failure sentence and the
// cause of each destination. With one destination the cause follows a colon.
// With several, each cause follows the name of its destination.
func withFallbackFailedSentence(message string, failures []coldStartFailure, total int) string {
	sentence := fallbackFailedSentence + ":"
	if total > 1 {
		sentence = fallbackFailedSentence + " for"
	}
	causes := make([]string, len(failures))
	for i, failure := range failures {
		causes[i] = strings.TrimSuffix(failure.cause, ".")
		if total > 1 {
			causes[i] = failure.destination + ": " + causes[i]
		}
	}
	return endSentence(message) + " " + sentence + " " + strings.Join(causes, "; ") + "."
}

// requestColdStart writes the cold-start file of one destination, once, in the
// status directory of its container, where the proxy reads it. When the write
// fails, the caller ends the destination the old way.
func (w *NodeController) requestColdStart(ctx context.Context, pod *corev1.Pod, destination string, proxyPID int, failure string) error {
	if err := w.writeRestoreSentinelFn(proxyPID, podcontract.ColdStartFile, nil); err != nil {
		err = fmt.Errorf("write the cold-start request: %w", err)
		w.log.Error(err, "Failed to request the cold start",
			"pod", fmt.Sprintf("%s/%s", pod.Namespace, pod.Name), "destination", destination, "proxy_pid", proxyPID)
		w.reportColdStartNotPossible(ctx, pod, destination, err.Error())
		return err
	}
	w.events.emit(ctx, w.log, pod, corev1.EventTypeWarning, coldStartRequestedReason,
		fmt.Sprintf("Restore of container %s failed: %s. Starting the container's own command in place.", destination, failure))
	return nil
}

// reportColdStartBlocked says why a cold start is not possible. Only a Pod that
// asked gets the event.
func (w *NodeController) reportColdStartBlocked(ctx context.Context, pod *corev1.Pod, destination string, state coldStartState) {
	if !state.optedIn || state.canColdStart() {
		return
	}
	w.reportColdStartNotPossible(ctx, pod, destination, state.blockedReason())
}

func (w *NodeController) reportColdStartNotPossible(ctx context.Context, pod *corev1.Pod, destination, reason string) {
	w.log.Info("Cold start is not possible",
		"pod", fmt.Sprintf("%s/%s", pod.Namespace, pod.Name), "destination", destination, "reason", reason)
	w.events.emit(ctx, w.log, pod, corev1.EventTypeWarning, coldStartNotPossibleReason,
		fmt.Sprintf("Cold start of container %s is not possible: %s", destination, reason))
}

// coldStartTask is the cold start of one destination.
type coldStartTask struct {
	// pid is the restore proxy to write the trigger to. 0 means not held.
	pid int
	// containerID is the container that is held. It is the one to end the old way
	// if the cold start cannot start, unless the destination was refused.
	containerID string
	// refused is true for a destination the compatibility check refused. It has
	// not started a restore, so its container keeps running as it does today.
	refused bool
	// restoreErr is why the restore failed. The old way of ending it reports it.
	restoreErr error
	// requested is true once the trigger is written.
	requested bool
	// failure is why the cold start could not start.
	failure string
}

// held reports whether the destination waits for a cold start.
func (t coldStartTask) held() bool { return t.pid != 0 }

// coldStartedEarlierReason is the result of a destination whose container runs
// its own command after the cold start of an earlier pass.
const coldStartedEarlierReason = "not restored again: it runs its own command after an earlier cold start"

// coldStartedEarlier returns the cold start of a destination whose container
// cold started in an earlier pass, when containerID is that container. Its PID
// 1 is the command, or soon will be, so no restore goes into it. A pass runs
// on such a Pod only after another destination started again.
func coldStartedEarlier(pod *corev1.Pod, destination, containerID string) (coldStartTask, bool) {
	status, err := coldstartstatus.Parse(pod)
	entry, found := status[destination]
	if err != nil || !found || entry.State == types.ColdStartEnded ||
		entry.ContainerID != snapshotruntime.StripCRIScheme(containerID) {
		return coldStartTask{}, false
	}
	return coldStartTask{containerID: entry.ContainerID, refused: entry.Refused, requested: true}, true
}

// coldStartRecord maps each destination that cold starts to its container. A
// refused restore reaches no container, but a cold start does, so a container
// that starts again later is restored again.
func coldStartRecord(results []restoreResult) map[string]string {
	record := map[string]string{}
	for _, result := range results {
		if result.coldStart.requested {
			record[result.destination] = result.coldStart.containerID
		}
	}
	return record
}

// startPassColdStarts starts the held cold starts once the pass is over. It runs
// before the record, so the record sees the outcome.
func (w *NodeController) startPassColdStarts(ctx context.Context, pod *corev1.Pod, results []restoreResult) {
	tally := tallyRestoreResults(results)
	if len(tally.pending) != 0 || len(tally.coldStarted) == 0 {
		return
	}
	w.startColdStarts(ctx, pod, results)
}

// startColdStarts starts the cold start of each held destination, in order:
//  1. Record the held destinations on the Pod.
//  2. Write each trigger, once.
//  3. Release a destination whose write failed.
//
// The condition is not written here. The caller writes it once, after the
// triggers, with the outcome of the whole Pod.
//
// The record is what keeps the agent from restoring into a container that cold
// starts. An agent that restarts before the caller writes the condition finds the
// record, and finishColdStartedPod ends the Pod from it. So the record must be
// written before the first trigger. If it cannot be written, the agent writes no
// trigger and releases every held destination.
func (w *NodeController) startColdStarts(ctx context.Context, pod *corev1.Pod, results []restoreResult) {
	if err := w.recordColdStarts(ctx, pod, results); err != nil {
		w.log.Error(err, "Cannot record the cold start; ending the held destinations without it",
			"pod", fmt.Sprintf("%s/%s", pod.Namespace, pod.Name))
		w.releaseColdStarts(ctx, pod, results, unrequestedCauses(results, fmt.Sprintf("record the cold start: %v", err)))
		return
	}
	w.releaseColdStarts(ctx, pod, results, w.requestColdStarts(ctx, pod, results))
}

// recordColdStarts writes the held destinations on the Pod, before anything else
// tells that they cold start. A destination that has an entry for the same
// container keeps it.
func (w *NodeController) recordColdStarts(ctx context.Context, pod *corev1.Pod, results []restoreResult) error {
	entries := types.ColdStartStatus{}
	for _, result := range results {
		if result.coldStart.held() {
			entries[result.destination] = types.ColdStartEntry{
				State:       types.ColdStartHeld,
				ContainerID: result.coldStart.containerID,
				Refused:     result.coldStart.refused,
				PodUID:      pod.UID,
			}
		}
	}
	if len(entries) == 0 {
		return nil
	}
	return w.coldStartStatus.Record(ctx, pod, entries)
}

// unrequestedCauses gives each held destination with no trigger the same cause.
func unrequestedCauses(results []restoreResult, cause string) map[string]string {
	causes := map[string]string{}
	for _, result := range results {
		if result.coldStart.held() && !result.coldStart.requested {
			causes[result.destination] = cause
		}
	}
	return causes
}

// requestColdStarts writes each missing trigger. It returns the cause of each
// failure, by destination.
func (w *NodeController) requestColdStarts(ctx context.Context, pod *corev1.Pod, results []restoreResult) map[string]string {
	failures := map[string]string{}
	for i, result := range results {
		if !result.coldStart.held() || result.coldStart.requested {
			continue
		}
		if err := w.requestColdStart(ctx, pod, result.destination, result.coldStart.pid, result.reason); err != nil {
			failures[result.destination] = err.Error()
			continue
		}
		results[i].coldStart.requested = true
		w.finishedRestoreDestinations.Store(restoreContainerKey(pod.UID, result.destination), results[i])
	}
	return failures
}

// releaseColdStarts ends the old way each held destination that has a cause. A
// destination whose cleanup failed stays held in the record, so that the check
// after an agent restart ends it.
func (w *NodeController) releaseColdStarts(ctx context.Context, pod *corev1.Pod, results []restoreResult, causes map[string]string) {
	var released []string
	for i, result := range results {
		cause, failed := causes[result.destination]
		if !result.coldStart.held() || !failed {
			continue
		}
		ended := w.endHeldRestore(ctx, pod, result.destination, result.coldStart)
		result.coldStart = coldStartTask{failure: cause}
		results[i] = result
		w.finishedRestoreDestinations.Store(restoreContainerKey(pod.UID, result.destination), result)
		if ended {
			released = append(released, result.destination)
		}
	}
	if len(released) == 0 {
		return
	}
	if err := w.coldStartStatus.Mark(ctx, pod, types.ColdStartEnded, released...); err != nil {
		w.log.Error(err, "Cannot record that the cold start ended",
			"pod", fmt.Sprintf("%s/%s", pod.Namespace, pod.Name), "destinations", released)
	}
}

// endHeldRestore ends the restore of a held destination the old way: restore-failed,
// then the kill. It does nothing for a refused destination, which keeps running.
// It returns false when the cleanup failed. The proxy may still wait then, so the
// caller keeps the destination held in the record.
func (w *NodeController) endHeldRestore(ctx context.Context, pod *corev1.Pod, destination string, task coldStartTask) bool {
	if task.refused {
		return true
	}
	op := w.newRestoreOperation(pod, &restorePlan{artifact: &restoreArtifact{}}, destination, task.containerID, time.Now())
	if err := op.failRestore(ctx, task.restoreErr); err != task.restoreErr {
		op.log.Error(err, "Failed to end the restore after its cold start could not start; the destination stays held")
		return false
	}
	return true
}

// coldStartAfterRefusal cold starts the destinations of a refused Pod, if it asked.
// It returns handled=false when none can.
func (w *NodeController) coldStartAfterRefusal(ctx context.Context, pod *corev1.Pod, refusal *preflightRefusalError) (requeue, handled bool) {
	plan, incompatible := refusal.plan, refusal.incompatible
	policy, err := podcontract.RestoreFailurePolicyFromAnnotations(pod.Annotations)
	if err != nil {
		w.log.Error(err, "Using the default restore failure policy")
	}
	if policy != podcontract.RestoreFailurePolicyColdStart {
		return false, false
	}
	podKey := fmt.Sprintf("%s/%s", pod.Namespace, pod.Name)
	reason := compat.Reasons(incompatible.Mismatches)
	results := make([]restoreResult, len(plan.mappings))
	coldStarts := false
	for i, mapping := range plan.mappings {
		results[i] = restoreResult{destination: mapping.Destination, state: restoreResultIncompatible, reason: reason}
		containerID, _ := w.resolveRestoreContainerID(ctx, pod, mapping.Destination, podKey)
		if containerID == "" {
			w.reportColdStartNotPossible(ctx, pod, mapping.Destination, "the container did not start")
			continue
		}
		if earlier, ok := coldStartedEarlier(pod, mapping.Destination, containerID); ok {
			results[i].coldStart = earlier
			coldStarts = true
			continue
		}
		op := w.newRestoreOperation(pod, plan, mapping.Destination, containerID, time.Now())
		if hold := op.holdForColdStart(ctx, incompatible, false); hold != nil {
			results[i].coldStart = hold.task()
			coldStarts = true
		}
	}
	if !coldStarts {
		return false, false
	}
	w.compatibility.logRestoreRefusal(pod, incompatible, reason)
	base := restoreVerdict{
		status:  corev1.ConditionFalse,
		reason:  podcontract.RestoreReasonIncompatible,
		message: refusalMessage(reason),
	}
	w.startColdStarts(ctx, pod, results)
	verdict := tallyRestoreResults(results).withColdStart(base)
	return w.finishRestore(ctx, pod, coldStartRecord(results), verdict.status, verdict.reason, verdict.message) != nil, true
}

// heldForColdStartError is the error of a destination held for a cold start. It
// reads as the failure it wraps.
type heldForColdStartError struct {
	err error
	// pid is the proxy PID that was checked.
	pid int
	// containerID is the container that is held.
	containerID string
	// refused is true for a refused destination: its placeholder keeps running.
	refused bool
}

func (e *heldForColdStartError) Error() string { return e.err.Error() }
func (e *heldForColdStartError) Unwrap() error { return e.err }

// task is the cold start the destination is held for.
func (e *heldForColdStartError) task() coldStartTask {
	return coldStartTask{pid: e.pid, containerID: e.containerID, refused: e.refused, restoreErr: e.err}
}

// coldStartTaskOf returns the cold start that err holds its destination for. It
// returns the zero task when err is not a hold.
func coldStartTaskOf(err error) coldStartTask {
	var held *heldForColdStartError
	if !errors.As(err, &held) {
		return coldStartTask{}
	}
	return held.task()
}

// failOrHold holds the destination for a cold start if it can, and otherwise
// ends it the old way.
func (op *restoreOperation) failOrHold(ctx context.Context, restoreErr error) error {
	if held := op.holdForColdStart(ctx, restoreErr, true); held != nil {
		return held
	}
	return op.failRestore(ctx, restoreErr)
}

// holdForColdStart returns the hold, or nil when the restore ends the old way.
// A Pod that asked and cannot get one gets an event. releasable is false for a
// refused destination: its placeholder keeps running.
func (op *restoreOperation) holdForColdStart(ctx context.Context, restoreErr error, releasable bool) *heldForColdStartError {
	policy, err := podcontract.RestoreFailurePolicyFromAnnotations(op.pod.Annotations)
	if err != nil {
		op.log.Error(err, "Using the default restore failure policy")
	}
	state := op.newColdStartState(ctx, policy, restoreErr)
	if !state.canColdStart() {
		op.controller.reportColdStartBlocked(ctx, op.pod, op.destination, state)
		return nil
	}
	op.log.Info("Holding the container for a cold start", "pid", state.proxyPID)
	return &heldForColdStartError{err: restoreErr, pid: state.proxyPID, containerID: op.containerID, refused: !releasable}
}
