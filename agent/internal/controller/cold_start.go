// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"fmt"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"

	"github.com/ai-dynamo/snapshot/agent/internal/executor"
	"github.com/ai-dynamo/snapshot/api/compat"
	"github.com/ai-dynamo/snapshot/api/podcontract"
)

const (
	// coldStartRequestedReason is the event for a destination whose restore
	// proxy has been asked to run the container's own command.
	coldStartRequestedReason = "ColdStartRequested"
	// coldStartNotPossibleReason is the event for a destination that the Pod
	// asked to cold start and that cannot.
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
// PID 1 of its container. Tests replace it.
var checkRestoreProxyFn = executor.CheckRestoreProxy

// coldStartTarget returns the host PID of PID 1 in the destination container,
// when the agent can still ask that process for a cold start: the container
// runs, and PID 1 is the restore proxy.
//
// coldStartable cannot know this. A failed restore attempt can stop the
// container, and the proxy is then gone or replaced. Only the proxy reads the
// cold-start file, so a file written to any other PID 1 does nothing.
func (op *restoreOperation) coldStartTarget(ctx context.Context) (int, error) {
	hostPID, _, err := op.controller.runtime.ResolveContainer(ctx, op.containerID)
	if err != nil {
		return 0, fmt.Errorf("find the PID 1 of container %s: %w", op.containerID, err)
	}
	if err := checkRestoreProxyFn(hostPID); err != nil {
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

// fallbackSentence is the end of the Restored condition's message when the
// Pod has a destination that cold starts. It is the record that a cold start
// was chosen: after an agent restart, the agent finds a Pod by it. As the
// restore messages do, it names the destinations only when the Pod has more
// than one.
const fallbackSentence = "Falling back to the container command"

// withFallbackSentence ends message with the fallback sentence for the
// destinations that cold start, out of total destinations.
func withFallbackSentence(message string, coldStarted []string, total int) string {
	sentence := fallbackSentence
	if total > 1 {
		sentence += " for " + strings.Join(coldStarted, ", ")
	}
	if !strings.HasSuffix(message, ".") {
		message += "."
	}
	return message + " " + sentence + "."
}

// requestColdStart asks the restore proxy of one destination container to run
// the container's own command. It is the only place that writes the cold-start
// file. proxyPID is the PID that the state checked, so the file goes to the
// process that was checked. failure is the text of the restore failure that
// caused the cold start, for the event.
//
// It writes once, through the container's root filesystem, as the writers of
// restore-complete and restore-failed do. It has no fallback to the node's path
// of the control directory: that path is for a container with no process, and
// then no proxy reads the file. When the write fails, it reports that a cold
// start is not possible and returns the error. The caller then ends the
// restore of that destination as it does without the feature, so the Pod does
// not claim a cold start that does not happen.
func (w *NodeController) requestColdStart(ctx context.Context, pod *corev1.Pod, destination string, proxyPID int, failure string) error {
	if err := w.writeControlSentinelFn(proxyPID, podcontract.ColdStartFile, nil); err != nil {
		err = fmt.Errorf("write the cold-start request: %w", err)
		w.reportColdStartNotPossible(ctx, pod, destination, err.Error())
		return err
	}
	emitPodEvent(ctx, w.clientset, w.log, pod, snapshotEventComponent, corev1.EventTypeWarning, coldStartRequestedReason,
		fmt.Sprintf("Restore of container %s failed: %s. Starting the container's own command in place.", destination, failure))
	return nil
}

// reportColdStartBlocked emits the event for a destination whose Pod asked for
// a cold start and that cannot have one. A Pod that did not ask gets no event:
// its failed restore ends as it did before the feature.
func (w *NodeController) reportColdStartBlocked(ctx context.Context, pod *corev1.Pod, destination string, state coldStartState) {
	if !state.optedIn || state.canColdStart() {
		return
	}
	w.reportColdStartNotPossible(ctx, pod, destination, state.blockedReason())
}

func (w *NodeController) reportColdStartNotPossible(ctx context.Context, pod *corev1.Pod, destination, reason string) {
	emitPodEvent(ctx, w.clientset, w.log, pod, snapshotEventComponent, corev1.EventTypeWarning, coldStartNotPossibleReason,
		fmt.Sprintf("Cold start of container %s is not possible: %s", destination, reason))
}

// fallbackFailedSentence ends the Restored condition's message when the agent
// could not start the cold start of a destination that it chose to cold start.
const fallbackFailedSentence = "Fallback could not be prepared"

// coldStartFailure is a destination whose cold start the agent could not start.
type coldStartFailure struct {
	destination string
	cause       string
}

// withFallbackFailedSentence ends message with the fallback failed sentence and
// the cause of each failure. As the restore messages do, it names the
// destinations only when the Pod has more than one.
func withFallbackFailedSentence(message string, failures []coldStartFailure, total int) string {
	if !strings.HasSuffix(message, ".") {
		message += "."
	}
	if total <= 1 {
		return message + " " + fallbackFailedSentence + ": " + strings.TrimSuffix(failures[0].cause, ".") + "."
	}
	causes := make([]string, len(failures))
	for i, failure := range failures {
		causes[i] = failure.destination + ": " + strings.TrimSuffix(failure.cause, ".")
	}
	return message + " " + fallbackFailedSentence + " for " + strings.Join(causes, "; ") + "."
}

// startColdStarts ends a pass whose Pod has destinations held to cold start. It
// returns the verdict to finish the restore with. It does three things in this
// order:
//  1. Publish the condition with the fallback sentence. The condition is the
//     record that a cold start was chosen: after an agent restart, the agent
//     finds the cold start by it. If the agent cannot record it, it cannot
//     promise a cold start, and every held destination ends as it does without
//     the feature.
//  2. Write the trigger of each held destination, once.
//  3. End a destination whose trigger could not be written as it does without
//     the feature, and say so in the verdict, so that the condition never
//     promises a cold start that does not happen.
//
// verdictOf gives the verdict for the results, so that a caller says how the
// Pod's outcome reads: the counts of a pass, or the refusal of the preflight
// check. The caller calls it only when no destination is pending.
func (w *NodeController) startColdStarts(ctx context.Context, pod *corev1.Pod, results []restoreResult, verdictOf func([]restoreResult) restoreVerdict) restoreVerdict {
	verdict := verdictOf(results)
	if err := w.applyRestoredCondition(ctx, pod, verdict.status, verdict.reason, verdict.message); err != nil {
		emitPodEvent(ctx, w.clientset, w.log, pod, snapshotEventComponent, corev1.EventTypeWarning, restoreStatusUpdateFailedReason,
			fmt.Sprintf("Failed to record %s restore status: %v", verdict.reason, err))
		return w.releaseColdStarts(ctx, pod, results, verdictOf, func(restoreResult) string {
			return fmt.Sprintf("record the restore status: %v", err)
		})
	}
	failures := map[string]string{}
	for i, result := range results {
		if result.coldStartPID == 0 || result.coldStartRequested {
			continue
		}
		if err := w.requestColdStart(ctx, pod, result.destination, result.coldStartPID, result.reason); err != nil {
			failures[result.destination] = err.Error()
			continue
		}
		results[i].coldStartRequested = true
		w.finishedRestoreDestinations.Store(restoreContainerKey(pod.UID, result.destination), results[i])
	}
	if len(failures) == 0 {
		return verdict
	}
	return w.releaseColdStarts(ctx, pod, results, verdictOf, func(result restoreResult) string {
		return failures[result.destination]
	})
}

// releaseColdStarts ends, as it does without the feature, each held destination
// that why gives a cause for, and returns the verdict that says so. A held
// destination that why gives no cause for keeps its hold.
func (w *NodeController) releaseColdStarts(ctx context.Context, pod *corev1.Pod, results []restoreResult, verdictOf func([]restoreResult) restoreVerdict, why func(restoreResult) string) restoreVerdict {
	for i, result := range results {
		if result.coldStartPID == 0 {
			continue
		}
		cause := why(result)
		if cause == "" {
			continue
		}
		if result.coldStartRelease != nil {
			result.coldStartRelease(ctx)
		}
		result.coldStartPID = 0
		result.coldStartRelease = nil
		result.coldStartFailure = cause
		results[i] = result
		w.finishedRestoreDestinations.Store(restoreContainerKey(pod.UID, result.destination), result)
	}
	return verdictOf(results)
}

// preflightRefusal is the error of a restore that the compatibility check turned
// down before any destination started to restore. It reads as the refusal it
// holds, and keeps the plan, so that a Pod that asks for a cold start can start
// one in each of its destinations.
type preflightRefusal struct {
	error
	plan *restorePlan
}

func (e *preflightRefusal) Unwrap() error { return e.error }

// coldStartRefused starts the cold start of the destinations of a Pod that the
// preflight check refused, when the Pod asked for one. The check refuses the
// whole Pod, so no destination will restore, and each one that can cold start
// does. It reports handled as false when no destination can: the refusal then
// ends as it does without the feature.
func (w *NodeController) coldStartRefused(ctx context.Context, pod *corev1.Pod, plan *restorePlan, incompatible *compat.IncompatibleError) (requeue, handled bool) {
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
	held := false
	for i, mapping := range plan.mappings {
		results[i] = restoreResult{destination: mapping.Destination, state: restoreResultIncompatible, reason: reason}
		containerID, _ := w.resolveRestoreContainerID(ctx, pod, mapping.Destination, podKey)
		if containerID == "" {
			w.reportColdStartNotPossible(ctx, pod, mapping.Destination, "the container did not start")
			continue
		}
		op := w.newRestoreOperation(pod, plan, mapping.Destination, containerID, time.Now())
		if hold, ok := op.holdForColdStart(ctx, incompatible, nil).(*heldForColdStart); ok {
			results[i].coldStartPID = hold.pid
			held = true
		}
	}
	if !held {
		return false, false
	}
	w.logRestoreRefusal(pod, incompatible, reason)
	verdict := w.startColdStarts(ctx, pod, results, func(results []restoreResult) restoreVerdict {
		return tallyRestoreResults(results).withColdStart(restoreVerdict{
			status:  corev1.ConditionFalse,
			reason:  podcontract.RestoreReasonIncompatible,
			message: refusalMessage(reason),
		})
	})
	return w.finishRestore(ctx, pod, verdict.status, verdict.reason, verdict.message) != nil, true
}

// heldForColdStart is the error that ends the restore of one destination when
// the destination is held to cold start instead of ending as it does without
// the feature. It reads as the failure it holds, so a caller that reads the
// failure, such as the one that tells a refusal from a failed restore, sees no
// change. The pass at the end reads the PID and the release from it.
type heldForColdStart struct {
	err error
	// pid is the host PID of the restore proxy that the state checked.
	pid int
	// release ends the restore as it does without the feature. It is nil when
	// there is nothing to do: a refused destination keeps its placeholder
	// running.
	release func(ctx context.Context)
}

func (e *heldForColdStart) Error() string { return e.err.Error() }
func (e *heldForColdStart) Unwrap() error { return e.err }

// failOrHold ends the failed restore of one destination. A destination that
// can cold start is held: the agent writes neither restore-failed nor the
// kill, and the pass at the end starts the cold start. Any other destination
// ends as it does without the feature.
func (op *restoreOperation) failOrHold(ctx context.Context, restoreErr error) error {
	release := func(ctx context.Context) {
		if got := op.failRestore(ctx, restoreErr); got != restoreErr {
			op.log.Error(got, "Failed to end the restore after its cold start could not start")
		}
	}
	if held := op.holdForColdStart(ctx, restoreErr, release); held != nil {
		return held
	}
	return op.failRestore(ctx, restoreErr)
}

// holdForColdStart returns the error that holds this destination for a cold
// start, or nil when the restore ends as it does without the feature. When the
// Pod asked for a cold start and cannot have one, it says so in an event.
func (op *restoreOperation) holdForColdStart(ctx context.Context, restoreErr error, release func(ctx context.Context)) error {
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
	return &heldForColdStart{err: restoreErr, pid: state.proxyPID, release: release}
}
