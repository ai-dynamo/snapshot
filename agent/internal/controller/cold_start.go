// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"fmt"
	"strings"

	"github.com/ai-dynamo/snapshot/agent/internal/executor"
	"github.com/ai-dynamo/snapshot/api/podcontract"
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
// summary of it: possible answers the question, and whyNot writes the reason
// when a caller needs the text.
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

// possible reports whether the agent can ask this container for a cold start.
func (s coldStartState) possible() bool {
	return s.optedIn && coldStartable(s.failure) && s.proxyErr == nil && s.proxyPID != 0
}

// whyNot says why a cold start of this container cannot happen. The text
// completes the sentence "Cold start not possible: ". It is empty when the
// cold start is possible.
func (s coldStartState) whyNot() string {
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

// podColdStartState is what the agent knows about a cold start of the whole
// Pod, after every destination container has a result. Like coldStartState, it
// keeps what the agent found, and writes the reason in whyNot.
type podColdStartState struct {
	// optedIn is true when a destination container did not restore and the Pod
	// asked for a cold start. When it is false, the restore ends as it does
	// without the feature.
	optedIn bool
	// partial is true when some destination containers restored and others did
	// not. A Pod does not cold start only the others.
	partial bool
	// blocked holds the destination containers that did not restore and cannot
	// cold start, in the order of the results.
	blocked []blockedContainer
	// destinations is how many destination containers the Pod has.
	destinations int
}

// blockedContainer is a destination container that did not restore and cannot
// cold start.
type blockedContainer struct {
	destination string
	state       coldStartState
}

// possible reports whether the agent asks every container that did not restore
// for a cold start.
func (s podColdStartState) possible() bool {
	return s.optedIn && !s.partial && len(s.blocked) == 0
}

// whyNot says why a cold start of the Pod cannot happen. The text completes the
// sentence "Cold start not possible: ". It is empty when the cold start is
// possible, and when the Pod did not ask for one.
func (s podColdStartState) whyNot() string {
	if !s.optedIn {
		return ""
	}
	var reasons []string
	if s.partial {
		reasons = append(reasons, "some destination containers restored, and a Pod does not cold start only the others")
	}
	for _, blocked := range s.blocked {
		reason := blocked.state.whyNot()
		// As the restore result messages do, name the container only when the
		// Pod has more than one.
		if s.destinations > 1 {
			reason = blocked.destination + ": " + reason
		}
		reasons = append(reasons, reason)
	}
	return strings.Join(reasons, "; ")
}

// newPodColdStartState joins the states of the destination containers into one
// state for the Pod. A Pod cold starts as a whole or not at all:
//
//   - Every container that failed or was refused must be able to cold start.
//     One that cannot makes the Pod refuse, and then every container ends as it
//     does without the feature.
//   - No container may have restored. A Pod where some containers restored and
//     others did not is left as the restore reports it, a partial success.
//
// results is the result of every destination container. states has the state
// of each container that did not restore, by destination name. A container with
// no state cannot cold start, and does not count as the Pod asking for one.
//
// A pass with a container still pending has nothing to decide: the caller asks
// only when the pass is over. A pass where every container restored has nothing
// to decide too.
func newPodColdStartState(results []restoreResult, states map[string]coldStartState) podColdStartState {
	pod := podColdStartState{destinations: len(results)}
	var notRestored []restoreResult
	for _, result := range results {
		switch result.state {
		case restoreResultPending:
			return podColdStartState{}
		case restoreResultSucceeded:
			pod.partial = true
		case restoreResultFailed, restoreResultIncompatible:
			notRestored = append(notRestored, result)
		}
	}
	if len(notRestored) == 0 {
		return podColdStartState{}
	}

	for _, result := range notRestored {
		state, found := states[result.destination]
		pod.optedIn = pod.optedIn || state.optedIn
		if !found {
			// There is no failure to read. The reason says so.
			state = coldStartState{optedIn: true}
		}
		if !state.possible() {
			pod.blocked = append(pod.blocked, blockedContainer{destination: result.destination, state: state})
		}
	}
	return pod
}

// writeColdStart asks the restore proxy that is PID 1 at hostPID to run the
// container's own command. The file is empty: the proxy reads only that it
// exists.
//
// It writes through the container's root filesystem and has no fallback to the
// node's Pod directory. That fallback is for a container with no process
// running, and there is then no proxy to read the file.
//
// It tries once, as the writers of restore-complete and restore-failed do. A
// caller that cannot write the file ends the restore as it does without the
// feature.
func (w *NodeController) writeColdStart(hostPID int) error {
	return w.writeControlSentinelFn(hostPID, podcontract.ColdStartFile, nil)
}
