// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// A checkpoint records Started, with the container it is about to change,
// right before its first step that changes the workload. An agent process that
// finds a start it did not record cannot know how far the checkpoint got, so
// it never runs that checkpoint again: it publishes a committed artifact, or
// it stops the recorded container and fails the checkpoint.

// startedMessage is the Started condition's message on a Pod checkpointed on
// its own.
const startedMessage = "The checkpoint is about to change the source container"

// errCaptureAlreadyStarted is a start that the caller cannot continue. The
// checkpoint that recorded it was interrupted.
var errCaptureAlreadyStarted = errors.New("a checkpoint that started is never run again")

// A settled or removed work order needs no further action. A failed read
// leaves its state unknown, so the caller requeues it.
var (
	errContentSettled   = errors.New("the work order is already settled")
	errReadCaptureState = errors.New("cannot verify checkpoint start")
)

// Why a checkpoint that started cannot continue.
var (
	errAgentRestarted = fmt.Errorf("the agent restarted after the checkpoint started, and %w", errCaptureAlreadyStarted)
	errSourceReplaced = fmt.Errorf("the source container was replaced after the checkpoint started, and %w", errCaptureAlreadyStarted)
)

// startedCapture is a start that this agent process recorded.
type startedCapture struct {
	uid         types.UID
	containerID string
}

// contentStarted reports whether the PodSnapshotContent records that its
// checkpoint started.
func contentStarted(content *snapshotv1alpha1.PodSnapshotContent) bool {
	return meta.IsStatusConditionTrue(content.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionStarted)
}

// recordStarted records Started and the source container on content in one
// status write, right before the checkpoint changes the workload. It writes
// through content so later status writes use the version that recorded the
// start. A content that is Ready, Failed or being deleted returns
// errContentSettled, even when it records a start. Otherwise a content that
// already records a start is read into content, and errCaptureAlreadyStarted is
// returned. sent reports a write that reached the API server without a
// conflict, which may have landed even when it returned an error.
func recordStarted(
	ctx context.Context, c client.Client, content *snapshotv1alpha1.PodSnapshotContent, containerID, message string,
) (sent bool, err error) {
	current := content.DeepCopy()
	for attempt := 0; ; attempt++ {
		// A first start is guarded by the optimistic write below. Reusing a
		// cached start skips that write, so check the live work order first.
		if attempt > 0 || contentStarted(content) {
			current = &snapshotv1alpha1.PodSnapshotContent{}
			err := c.Get(ctx, client.ObjectKeyFromObject(content), current)
			if apierrors.IsNotFound(err) {
				return false, errContentSettled
			}
			if err != nil {
				return false, fmt.Errorf("%w for PodSnapshotContent %s: %w", errReadCaptureState, content.Name, err)
			}
			if current.UID != content.UID {
				return false, errContentSettled
			}
		}
		if !current.DeletionTimestamp.IsZero() || isContentTerminal(current) {
			return false, fmt.Errorf("%w: PodSnapshotContent %s", errContentSettled, current.Name)
		}
		if contentStarted(current) {
			*content = *current
			return false, errCaptureAlreadyStarted
		}
		// A group member cannot start without preserving the work order for
		// source cleanup, including after an optimistic-lock conflict.
		if current.Spec.PodGroup != nil && !slices.Contains(current.Finalizers, snapshotv1alpha1.SnapshotSourceCleanupFinalizer) {
			return false, errContentSettled
		}
		if attempt == readyStatusConflictLimit {
			break
		}
		patch := client.MergeFromWithOptions(current.DeepCopy(), client.MergeFromWithOptimisticLock{})
		current.Status.StartedContainerID = containerID
		meta.SetStatusCondition(&current.Status.Conditions, metav1.Condition{
			Type:    snapshotv1alpha1.PodSnapshotConditionStarted,
			Status:  metav1.ConditionTrue,
			Reason:  "CheckpointStarted",
			Message: message,
		})
		err := c.Status().Patch(ctx, current, patch)
		if err == nil {
			*content = *current
			return true, nil
		}
		if !apierrors.IsConflict(err) {
			return true, fmt.Errorf("record that the checkpoint started on PodSnapshotContent %s: %w", content.Name, err)
		}
	}
	return false, fmt.Errorf("record that the checkpoint started on PodSnapshotContent %s: the write conflicted %d times",
		content.Name, readyStatusConflictLimit)
}

// recordCaptureStarted records that a Pod's checkpoint started. A retry of a
// checkpoint this agent process started on the same container writes nothing.
// A retry on a container that replaced it is refused, because the record names
// the only container that an interrupted checkpoint stops.
func (w *NodeController) recordCaptureStarted(ctx context.Context, content *snapshotv1alpha1.PodSnapshotContent, containerID string) error {
	sent, err := recordStarted(ctx, w.client, content, containerID, startedMessage)
	if sent {
		// Remembered even when the write returned an error, because it may
		// have landed all the same.
		w.startedCaptures.Store(content.Name, startedCapture{uid: content.UID, containerID: containerID})
	}
	if !errors.Is(err, errCaptureAlreadyStarted) {
		return err
	}
	started, here := w.startedCapture(content)
	switch {
	case !here:
		return errAgentRestarted
	case started.containerID != containerID:
		return errSourceReplaced
	}
	return nil
}

// startedHere reports whether this agent process recorded that content's
// checkpoint started.
func (w *NodeController) startedHere(content *snapshotv1alpha1.PodSnapshotContent) bool {
	_, here := w.startedCapture(content)
	return here
}

// startedCapture returns the start this agent process recorded for content.
func (w *NodeController) startedCapture(content *snapshotv1alpha1.PodSnapshotContent) (startedCapture, bool) {
	value, found := w.startedCaptures.Load(content.Name)
	if !found {
		return startedCapture{}, false
	}
	started := value.(startedCapture)
	return started, started.uid == content.UID
}

// failInterruptedCapture fails a checkpoint that started and cannot continue,
// for the reason in cause. How far it got is unknown, so it is never run again.
// Only the container recorded with Started is stopped, because it may still be
// suspended. A container or Pod that replaced it was never touched.
func (w *NodeController) failInterruptedCapture(
	ctx context.Context, content *snapshotv1alpha1.PodSnapshotContent, pod *corev1.Pod, containerName string, cause error,
) error {
	logger := logr.FromContextOrDiscard(ctx)
	// Stopped before the failure is recorded: nothing reconciles a failed
	// checkpoint again, so nothing would retry a stop that failed after it.
	stopped, err := w.endRecordedSource(ctx, content, pod, containerName)
	if err != nil {
		return err
	}
	err = w.failCheckpoint(ctx, logger, content, pod, reasonCheckpointInterrupted, cause)
	if err == nil && stopped {
		emitRecoveryEvent(ctx, w.clientset, logger, pod, reasonSourcePodTerminated,
			"Terminated the recorded source container after the checkpoint was interrupted")
	}
	return err
}

// endDeletedCapture stops the source container of a checkpoint that is being
// deleted after it started under an agent process that is gone. The recorded
// container may still be suspended, so it is stopped as for any interrupted
// checkpoint. The checkpoint is not failed, because it is going away.
func (w *NodeController) endDeletedCapture(ctx context.Context, content *snapshotv1alpha1.PodSnapshotContent) error {
	containerName, err := singleTargetContainer(content.Spec.Source.PodRef.Containers)
	if err != nil {
		return nil
	}
	pod := &corev1.Pod{}
	key := client.ObjectKey{Namespace: content.Spec.PodSnapshotRef.Namespace, Name: content.Spec.Source.PodRef.Name}
	if err := w.client.Get(ctx, key, pod); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return fmt.Errorf("get source pod %s: %w", key, err)
	}
	// A Pod that replaced the source was never touched.
	if reason, _ := classifySourcePodIdentity(content, pod); reason != "" {
		return nil
	}
	// A capture of the same container in this process ends or recovers it.
	claim := string(pod.UID) + "/" + containerName
	if _, held := w.capturingContainers.LoadOrStore(claim, content.Name); held {
		return nil
	}
	defer w.releaseStandaloneSourceClaim(ctx, claim, content, pod)
	stopped, err := w.endRecordedSource(ctx, content, pod, containerName)
	if err == nil && stopped {
		emitRecoveryEvent(ctx, w.clientset, logr.FromContextOrDiscard(ctx), pod, reasonSourcePodTerminated,
			"Terminated the recorded source container after the checkpoint was interrupted")
	}
	return err
}

// endRecordedSource stops the container that content recorded with Started,
// and reports whether it did. A content that recorded none stops nothing.
func (w *NodeController) endRecordedSource(
	ctx context.Context, content *snapshotv1alpha1.PodSnapshotContent, pod *corev1.Pod, containerName string,
) (bool, error) {
	source, found := w.recordedSource(content, pod, containerName)
	if !found {
		return false, nil
	}
	stopped, err := source.End(ctx)
	if err != nil {
		return false, fmt.Errorf("end the interrupted checkpoint's source container: %w", err)
	}
	return stopped, nil
}

// recordedSource returns the container that content recorded with Started, or
// false when it recorded none.
func (w *NodeController) recordedSource(
	content *snapshotv1alpha1.PodSnapshotContent, pod *corev1.Pod, containerName string,
) (captureSource, bool) {
	id := content.Status.StartedContainerID
	if id == "" {
		return captureSource{}, false
	}
	return captureSource{client: w.client, runtime: w.runtime, pod: pod, node: w.config.NodeName, name: containerName, id: id}, true
}

// captureSource is the container a checkpoint recorded with Started.
type captureSource struct {
	client         client.Reader
	runtime        snapshotruntime.Runtime
	pod            *corev1.Pod
	node, name, id string
}

const sourceCleanupReadTimeout = 5 * time.Second

// errSourceStatusUnknown means kubelet has not identified the container.
var errSourceStatusUnknown = errors.New("waiting for kubelet to report the recorded source container")

// End stops only the recorded container, and reports whether it did. A
// replaced Pod or a new container with no record of the old one does not
// authorize a stop.
func (s captureSource) End(ctx context.Context) (bool, error) {
	key := client.ObjectKeyFromObject(s.pod)
	var live corev1.Pod
	readCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), sourceCleanupReadTimeout)
	err := s.client.Get(readCtx, key, &live)
	cancel()
	if err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("read source Pod %s before stopping its container: %w", key, err)
	}
	if live.UID != s.pod.UID || live.Spec.NodeName != s.node {
		return false, nil
	}
	target := containerStatus(&live, s.name)
	if target == nil {
		return false, errSourceStatusUnknown
	}
	last := target.LastTerminationState.Terminated
	if s.id != target.ContainerID && (last == nil || s.id != last.ContainerID) {
		if target.ContainerID == "" {
			return false, fmt.Errorf("%w ID", errSourceStatusUnknown)
		}
		return false, nil
	}
	err = snapshotruntime.StopContainer(ctx, s.runtime, s.id)
	return err == nil, err
}
