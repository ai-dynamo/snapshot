// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"

	corev1 "k8s.io/api/core/v1"

	"github.com/ai-dynamo/snapshot/api/compat"
	"github.com/ai-dynamo/snapshot/api/podcontract"
)

// preflightRefusalError is the refusal of the compatibility check before a restore
// starts. It keeps the plan, so a cold start can find the destinations.
type preflightRefusalError struct {
	incompatible *compat.IncompatibleError
	plan         *restorePlan
}

func (e *preflightRefusalError) Error() string { return e.incompatible.Error() }
func (e *preflightRefusalError) Unwrap() error { return e.incompatible }

// preflightRefusalOf returns the refusal that err carries, or nil when err is
// not a refusal.
func preflightRefusalOf(err error) *preflightRefusalError {
	var refusal *preflightRefusalError
	if errors.As(err, &refusal) {
		return refusal
	}
	return nil
}

// refuseRestore records a restore this node will not attempt. It is terminal
// like any other restore failure and reports through the same condition, with
// its own reason so an operator can tell a checkpoint that cannot run here from
// one that tried and broke.
func (w *NodeController) refuseRestore(ctx context.Context, pod *corev1.Pod, incompatible *compat.IncompatibleError) bool {
	reason := compat.Reasons(incompatible.Mismatches)
	w.compatibility.logRestoreRefusal(pod, incompatible, reason)
	return w.finishRestore(
		ctx,
		pod,
		corev1.ConditionFalse,
		podcontract.RestoreReasonIncompatible,
		refusalMessage(reason),
	) != nil
}

// refusalMessage puts a sentence around the mismatches, which on their own read
// as a bare "<check>: source <x>, target <y>". Both gates report through it so
// the condition and the event say the same thing wherever the refusal came
// from. The log keeps the mismatches unwrapped, since that is the field an
// operator greps.
func refusalMessage(reasons string) string {
	return "Refused restore; this node cannot run the checkpoint: " + reasons
}

// restoreRefused reports a pod whose restore the gates turned down, as opposed
// to one that was attempted and failed.
func restoreRefused(pod *corev1.Pod) bool {
	condition := findRestoredCondition(pod)
	return condition != nil &&
		condition.Status == corev1.ConditionFalse &&
		condition.Reason == podcontract.RestoreReasonIncompatible
}

// skipRequestedAfterRefusal reports a pod that the gates turned down and that
// has since asked for them to be skipped. Nothing else reopens a terminal
// restore, which is what makes the skip request an escape hatch and not a retry.
func (w *NodeController) skipRequestedAfterRefusal(pod *corev1.Pod) bool {
	return restoreRefused(pod) && w.compatibility.skipCompatCheckRequested(pod)
}

// reopensOnSkipRequest reports a refused pod whose restore the skip request
// opens again.
//
// A pod that cold started is not reopened. Its container runs its own command,
// and a restore would work on that process, not on the restore proxy. The
// request is not dropped without a word: the user gets an event, once.
func (w *NodeController) reopensOnSkipRequest(ctx context.Context, pod *corev1.Pod) bool {
	if !w.skipRequestedAfterRefusal(pod) {
		return false
	}
	if mayRunOwnCommand(pod) {
		w.reportIgnoredSkipRequest(ctx, pod)
		return false
	}
	return true
}

// reportIgnoredSkipRequest tells the user that a skip request on a pod that
// cold started changed nothing. It reports once for each pod, so a resync does
// not repeat the event.
func (w *NodeController) reportIgnoredSkipRequest(ctx context.Context, pod *corev1.Pod) {
	if _, reported := w.ignoredSkipRequests.LoadOrStore(string(pod.UID), struct{}{}); reported {
		return
	}
	emitPodEvent(ctx, w.clientset, w.log, pod, snapshotEventComponent, corev1.EventTypeWarning, restoreSkipRequestIgnoredReason,
		"The skip request is ignored: the container already cold started and runs its own command. Create a new restore Pod to restore it")
}

// podEnvironment reads what one container of a pod runs as and is allowed. It serves
// both sides of a comparison: what a capture records about the source pod, and
// what a restore target offers.
//
// A container that is not in the pod leaves its environment unknown.
func podEnvironment(pod *corev1.Pod, containerName string) compat.Environment {
	env := compat.Environment{}
	for _, container := range pod.Spec.Containers {
		if container.Name != containerName {
			continue
		}
		env.Image = container.Image
		env.CPULimit = limitString(container.Resources.Limits, corev1.ResourceCPU)
		env.MemoryLimit = limitString(container.Resources.Limits, corev1.ResourceMemory)
	}
	return env
}

// limitString keeps an unset limit unset. A missing quantity formats as "0",
// which would otherwise read as a container limited to nothing.
func limitString(limits corev1.ResourceList, name corev1.ResourceName) string {
	quantity, ok := limits[name]
	if !ok {
		return ""
	}
	return quantity.String()
}
