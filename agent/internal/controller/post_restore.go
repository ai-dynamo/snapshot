// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/ai-dynamo/snapshot/agent/internal/executor"
	"github.com/ai-dynamo/snapshot/agent/internal/lifecyclehooks"
	"github.com/ai-dynamo/snapshot/agent/internal/targetstatus"
	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// errRestoreInterrupted is a restore whose post-restore action the agent
// stopped before it finished. The restore stays in progress, so the next
// agent resumes the action from restore-complete; it is not an outcome.
var errRestoreInterrupted = errors.New("the agent stopped before the post-restore action finished")

// postRestoreHandler is one kind of lifecycle.postRestore action. The
// lifecyclehooks package implements it: a file action and an HTTP action. A
// restore without an action has no handler.
type postRestoreHandler interface {
	// Check refuses an action that can never run in container. It reads the
	// Pod spec only, so the restore preflight runs it before any CRIU work.
	Check(pod *corev1.Pod, container string) error
	// Notify tells the application once, after restore-complete;
	// retryNotify repeats it.
	Notify(ctx context.Context, target lifecyclehooks.PostRestoreTarget) error
}

// postRestoreAction returns the lifecycle.postRestore action saved with the
// checkpoint for the source container, or nil. Restore reads it from the
// PodSnapshotContent only, so every restore of a checkpoint uses the settings
// it was taken with.
func postRestoreAction(content *snapshotv1alpha1.PodSnapshotContent, sourceContainer string) *snapshotv1alpha1.PostRestoreAction {
	for i := range content.Spec.Containers {
		c := &content.Spec.Containers[i]
		if c.Name == sourceContainer && c.Lifecycle != nil {
			return c.Lifecycle.PostRestore
		}
	}
	return nil
}

// newPostRestoreHandler returns the handler for the action's kind and the
// time between its attempts. It is the only place that tells the kinds apart.
// A file action runs through exec, and an HTTP action sends through client.
// Without an action, the handler is nil.
func newPostRestoreHandler(action *snapshotv1alpha1.PostRestoreAction, exec lifecyclehooks.Execer, client *http.Client) (postRestoreHandler, time.Duration, error) {
	if action == nil {
		return nil, 0, nil
	}
	period := time.Duration(max(action.PeriodSeconds, 1)) * time.Second
	timeout := time.Duration(max(action.TimeoutSeconds, 1)) * time.Second
	switch {
	case action.File != nil:
		return &lifecyclehooks.FilePostRestore{Exec: exec, Path: action.File.Path, Timeout: timeout}, period, nil
	case action.HTTPPost != nil:
		return &lifecyclehooks.HTTPPostRestore{Client: client, Action: action.HTTPPost, Timeout: timeout}, period, nil
	default:
		return nil, 0, errors.New("lifecycle.postRestore has neither file nor httpPost")
	}
}

// planPostRestore builds the restore's post-restore handler and refuses an
// action that can never run in one of the destination containers, so such an
// action restores nothing.
func planPostRestore(
	pod *corev1.Pod,
	mappings []podcontract.ContainerMapping,
	action *snapshotv1alpha1.PostRestoreAction,
	exec lifecyclehooks.Execer,
	client *http.Client,
) (postRestoreHandler, time.Duration, error) {
	handler, period, err := newPostRestoreHandler(action, exec, client)
	if err != nil {
		return nil, 0, postRestoreStepError(executor.StepCheckPostRestore, err)
	}
	if handler == nil {
		return nil, 0, nil
	}
	for _, mapping := range mappings {
		if err := handler.Check(pod, mapping.Destination); err != nil {
			return nil, 0, postRestoreStepError(executor.StepCheckPostRestore,
				fmt.Errorf("container %q: %w", mapping.Destination, err))
		}
	}
	return handler, period, nil
}

// notifyPostRestore tells the application, every postRestorePeriod until it
// succeeds or ctx ends at the restore deadline.
func (op *restoreOperation) notifyPostRestore(ctx context.Context) error {
	return op.notifyPostRestoreTarget(ctx, op.postRestoreTarget())
}

// runGroupPostRestore runs the released member's action within the attempt's
// deadline. On agent shutdown, the next agent resumes the action.
func (op *restoreOperation) runGroupPostRestore(ctx, postCtx context.Context, member *restoreMember) error {
	if op.postRestore == nil {
		return nil
	}
	if err := op.groupPostRestoreAction(postCtx, member); err != nil {
		return op.failGroupPostRestore(ctx, err)
	}
	return nil
}

// groupPostRestoreAction converts an action panic to the same error as an
// action failure. Cleanup runs outside this recovery boundary.
func (op *restoreOperation) groupPostRestoreAction(ctx context.Context, member *restoreMember) (err error) {
	defer recoverPanic(op.log, "group post-restore action", func(cause error) {
		err = postRestoreStepError(executor.StepPostRestore, cause)
	}, "destination", op.destination)
	if err := ctx.Err(); err != nil {
		return postRestoreStepError(executor.StepPostRestore,
			fmt.Errorf("the post-restore action for PodGroupRestore %s could not start: %w", member.restore.Name, err))
	}
	return op.notifyGroupPostRestore(ctx, member)
}

// notifyGroupPostRestore checks the claimed container and its pinned IP at each HTTP attempt.
// HTTP addresses a Pod IP, so it still cannot bind delivery to a container.
func (op *restoreOperation) notifyGroupPostRestore(ctx context.Context, member *restoreMember) error {
	claim, podIP := member.attempt(), member.pin.TargetPodIP
	pin := pinnedContainer(member)
	target := op.postRestoreTarget()
	target.PodIP = func(ctx context.Context) (string, error) {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		live, err := op.controller.readClaimedGroupPod(ctx, op.pod, claim)
		if err != nil {
			return "", fmt.Errorf("read the claimed restore Pod: %w", err)
		}
		if live == nil {
			return "", fmt.Errorf("%w: the original claimed restore Pod is gone or its claim changed", targetstatus.ErrReplaced)
		}
		if pin == nil {
			return "", fmt.Errorf("%w: the restore attempt pins no container %q", targetstatus.ErrContainerChanged, op.destination)
		}
		if err := op.controller.checkGroupDestination(live, pin, op.containerID); err != nil {
			return "", err
		}
		status := containerStatus(live, op.destination)
		if live.Status.PodIP != "" {
			if err := targetstatus.CheckPodIP(live, podIP); err != nil {
				return "", err
			}
		}
		if status == nil || status.ContainerID == "" || status.State.Running == nil {
			return "", fmt.Errorf("waiting to confirm the pinned container %q is running", op.destination)
		}
		return lifecyclehooks.HTTPTarget(live)
	}
	return op.notifyPostRestoreTarget(ctx, target)
}

func (op *restoreOperation) notifyPostRestoreTarget(ctx context.Context, target lifecyclehooks.PostRestoreTarget) error {
	if op.postRestore == nil {
		return nil
	}
	return retryNotify(logr.NewContext(ctx, op.log), op.log, op.postRestorePeriod, op.controller.postRestoreWaitFn,
		func(ctx context.Context) error { return op.postRestore.Notify(ctx, target) })
}

func (op *restoreOperation) postRestoreTarget() lifecyclehooks.PostRestoreTarget {
	return lifecyclehooks.PostRestoreTarget{
		Pod:         op.pod,
		Container:   op.destination,
		ContainerID: op.containerID,
		PodIP:       op.podIP,
	}
}

// retryNotify runs notifyFn every period until it succeeds, or until waitFn
// fails because ctx ended. A confirmed change of the restore Pod or its
// destination ends retries. A 404 or missing directory may mean the
// application is still starting, so those errors are retried.
func retryNotify(
	ctx context.Context,
	log logr.Logger,
	period time.Duration,
	waitFn func(context.Context, time.Duration) error,
	notifyFn func(context.Context) error,
) error {
	for n := 1; ; n++ {
		err := notifyFn(ctx)
		if err == nil {
			log.Info("Post-restore action succeeded", "attempts", n)
			return nil
		}
		if restoreDestinationChanged(err) {
			return err
		}
		log.V(1).Info("Post-restore action failed; retrying", "attempt", n, "error", err.Error())
		if waitErr := waitFn(ctx, period); waitErr != nil {
			return postRestoreStepError(executor.StepPostRestore,
				fmt.Errorf("no success before the restore deadline after %d attempt(s); last error: %w", n, err))
		}
	}
}

// failPostRestore fails the restore after its post-restore action failed,
// unless ctx ended: the agent is shutting down, and writing restore-failed or
// killing the container would keep the next agent from resuming the action.
// The restore deadline is a context of its own under ctx, so a missed
// deadline still fails the restore.
func (op *restoreOperation) failPostRestore(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		op.log.Info("Agent stopping; the next agent resumes the post-restore action", "error", err.Error())
		return errRestoreInterrupted
	}
	return op.failRestore(ctx, err)
}

func restoreDestinationChanged(err error) bool {
	return errors.Is(err, targetstatus.ErrReplaced) || errors.Is(err, targetstatus.ErrContainerChanged) ||
		errors.Is(err, targetstatus.ErrPodIPChanged)
}

// failGroupPostRestore can end only the pinned container. A host marker
// would be shared with a replacement after the member has been released.
func (op *restoreOperation) failGroupPostRestore(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return op.failPostRestore(ctx, err)
	}
	if restoreDestinationChanged(err) {
		return err
	}
	if stopErr := op.controller.stopContainer(ctx, op.containerID); stopErr != nil {
		if ctx.Err() != nil {
			return op.failPostRestore(ctx, err)
		}
		return errors.Join(err, fmt.Errorf("the pinned destination may still be running: %w", stopErr))
	}
	return err
}

func postRestoreStepError(step executor.Step, err error) error {
	return &executor.StepError{Step: step, Err: err}
}

// podIP returns the restore Pod's IP, reading the Pod again when the copy this
// pass started with doesn't have one yet.
func (op *restoreOperation) podIP(ctx context.Context) (string, error) {
	if ip, err := lifecyclehooks.HTTPTarget(op.pod); err == nil {
		return ip, nil
	}
	pod, err := op.controller.clientset.CoreV1().Pods(op.pod.Namespace).Get(ctx, op.pod.Name, metav1.GetOptions{})
	if err != nil {
		return "", fmt.Errorf("read restore Pod: %w", err)
	}
	return lifecyclehooks.HTTPTarget(pod)
}

// waitOrDone waits d, or until ctx ends.
func waitOrDone(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
