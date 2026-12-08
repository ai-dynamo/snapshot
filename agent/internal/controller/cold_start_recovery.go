// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"

	"github.com/ai-dynamo/snapshot/api/podcontract"
)

// agentRestartedBeforeColdStart is the cause for a cold start that a restart cut off.
const agentRestartedBeforeColdStart = "the agent restarted before the cold start was requested"

// fallbackSentencePattern finds the fallback sentence and the destinations it
// names. Container names are DNS labels: no space, comma or period.
var fallbackSentencePattern = regexp.MustCompile(
	regexp.QuoteMeta(fallbackSentence) + `(?: for ([a-z0-9-]+(?:, [a-z0-9-]+)*))?\.`)

// fallbackMark is where the fallback sentence is in a message.
type fallbackMark struct {
	start, end int
	// destinations are the ones the sentence names. None for a single destination.
	destinations []string
}

func findFallbackSentence(message string) (fallbackMark, bool) {
	found := fallbackSentencePattern.FindStringSubmatchIndex(message)
	if found == nil {
		return fallbackMark{}, false
	}
	mark := fallbackMark{start: found[0], end: found[1]}
	if found[2] >= 0 {
		mark.destinations = strings.Split(message[found[2]:found[3]], ", ")
	}
	return mark, true
}

// recoveredMessage rewrites the message after a restart. Kept destinations keep
// the fallback sentence, released ones get the failure sentence, and the rest
// of the message stays.
func recoveredMessage(message string, mark fallbackMark, kept []string, released []coldStartFailure, total int) string {
	recovered := strings.TrimRight(message[:mark.start], " ")
	if len(kept) != 0 {
		recovered = withFallbackSentence(recovered, kept, total)
	}
	if rest := strings.TrimSpace(message[mark.end:]); rest != "" {
		recovered += " " + rest
	}
	if len(released) != 0 {
		recovered = withFallbackFailedSentence(recovered, released, total)
	}
	return recovered
}

// recoverColdStarts finishes cold starts that an agent restart cut off. It finds
// the Pod by the fallback sentence, and returns the message to report. For each
// destination the sentence names:
//  1. Trigger exists: the proxy takes it. Nothing to do.
//  2. No trigger, PID 1 is not the proxy: the command runs. Nothing to do.
//  3. No trigger, PID 1 is the proxy: end it the old way, and say so.
//
// It never kills a container whose PID 1 is not the proxy.
func (w *NodeController) recoverColdStarts(ctx context.Context, pod *corev1.Pod, condition *corev1.PodCondition) string {
	mark, found := findFallbackSentence(condition.Message)
	if !found {
		return condition.Message
	}
	destinations := mark.destinations
	total := max(len(destinations), 2)
	if len(destinations) == 0 {
		// A Pod with one destination does not name it.
		only, err := w.restoreDestinations(ctx, pod)
		if err != nil || len(only) != 1 {
			w.log.Error(err, "Cannot find the destination whose cold start the agent restart interrupted",
				"pod", fmt.Sprintf("%s/%s", pod.Namespace, pod.Name), "destinations", only)
			return condition.Message
		}
		destinations, total = only, 1
	}

	var kept []string
	var released []coldStartFailure
	for _, destination := range destinations {
		cause := w.recoverColdStart(ctx, pod, destination)
		if cause == "" {
			kept = append(kept, destination)
			continue
		}
		released = append(released, coldStartFailure{destination: destination, cause: cause})
		w.reportColdStartNotPossible(ctx, pod, destination, cause)
	}
	if len(released) == 0 {
		return condition.Message
	}
	message := recoveredMessage(condition.Message, mark, kept, released, total)
	if _, err := w.applyRestoredCondition(ctx, pod, condition.Status, condition.Reason, message); err != nil {
		emitPodEvent(ctx, w.clientset, w.log, pod, snapshotEventComponent, corev1.EventTypeWarning, restoreStatusUpdateFailedReason,
			fmt.Sprintf("Failed to record %s restore status: %v", condition.Reason, err))
	}
	return message
}

// recoverColdStart checks one destination. It returns the cause if it ended the
// destination the old way, and "" otherwise.
func (w *NodeController) recoverColdStart(ctx context.Context, pod *corev1.Pod, destination string) string {
	containerID := restoreContainerIDFromStatus(pod, destination)
	if containerID == "" {
		return "the container is not running"
	}
	pid, _, err := w.runtime.ResolveContainer(ctx, containerID)
	if err != nil {
		return fmt.Sprintf("find the PID 1 of the container: %v", err)
	}
	exists, err := w.controlSentinelExistsFn(pid, podcontract.ColdStartFile)
	if err != nil {
		w.log.Error(err, "Cannot tell whether the cold start was requested; leaving the container as it is",
			"pod", fmt.Sprintf("%s/%s", pod.Namespace, pod.Name), "destination", destination)
		return ""
	}
	if exists {
		return ""
	}
	if checkRestoreProxyFn(pid) != nil {
		return ""
	}
	op := w.newRestoreOperation(pod, &restorePlan{artifact: &restoreArtifact{}}, destination, containerID, time.Now())
	if err := op.failRestore(ctx, errors.New(agentRestartedBeforeColdStart)); err != nil {
		op.log.Error(err, "Failed to end the restore after the agent restarted before its cold start")
	}
	return agentRestartedBeforeColdStart
}

// restoreDestinations returns the destination containers of a restore Pod.
func (w *NodeController) restoreDestinations(ctx context.Context, pod *corev1.Pod) ([]string, error) {
	snapshot, err := w.getPodSnapshotFromPod(ctx, pod)
	if err != nil {
		return nil, err
	}
	content, err := w.getPodSnapshotContentFromSnapshot(ctx, pod, snapshot)
	if err != nil {
		return nil, err
	}
	_, mappings, err := validateRestoreTarget(pod, snapshot, content)
	if err != nil {
		return nil, err
	}
	destinations := make([]string, len(mappings))
	for i, mapping := range mappings {
		destinations[i] = mapping.Destination
	}
	return destinations, nil
}
