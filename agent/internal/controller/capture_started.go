// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// A checkpoint records Started, with the container it is about to change,
// right before its first step that changes the workload.

// startedMessage is the Started condition's message on a Pod checkpointed on
// its own.
const startedMessage = "The checkpoint is about to change the source container"

// errCaptureAlreadyStarted is a start that the caller did not record. The
// checkpoint that recorded it was interrupted.
var errCaptureAlreadyStarted = errors.New("the checkpoint already recorded Started")

// contentStarted reports whether the PodSnapshotContent records that its
// checkpoint started.
func contentStarted(content *snapshotv1alpha1.PodSnapshotContent) bool {
	return meta.IsStatusConditionTrue(content.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionStarted)
}

// recordStarted records Started and the source container on content in one
// status write, right before the checkpoint changes the workload. It writes
// through content so later status writes use the version that recorded the
// start. A content that already records a start is read into content, and
// errCaptureAlreadyStarted is returned. sent reports a write that reached the
// API server without a conflict, which may have landed even when it returned
// an error.
func recordStarted(
	ctx context.Context, c client.Client, content *snapshotv1alpha1.PodSnapshotContent, containerID, message string,
) (sent bool, err error) {
	current := content.DeepCopy()
	for attempt := 0; ; attempt++ {
		if contentStarted(current) {
			*content = *current
			return false, errCaptureAlreadyStarted
		}
		if !current.DeletionTimestamp.IsZero() || isContentTerminal(current) {
			return false, fmt.Errorf("PodSnapshotContent %s ended before the checkpoint started", current.Name)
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
		current = &snapshotv1alpha1.PodSnapshotContent{}
		if err := c.Get(ctx, client.ObjectKey{Name: content.Name}, current); err != nil {
			return false, fmt.Errorf("read PodSnapshotContent %s again: %w", content.Name, err)
		}
		if current.UID != content.UID {
			return false, fmt.Errorf("PodSnapshotContent %s was replaced", content.Name)
		}
	}
	return false, fmt.Errorf("record that the checkpoint started on PodSnapshotContent %s: the write conflicted %d times",
		content.Name, readyStatusConflictLimit)
}

// recordCaptureStarted records that a Pod's checkpoint started. A retry of a
// checkpoint this agent process started writes nothing.
func (w *NodeController) recordCaptureStarted(ctx context.Context, content *snapshotv1alpha1.PodSnapshotContent, containerID string) error {
	sent, err := recordStarted(ctx, w.client, content, containerID, startedMessage)
	if sent {
		// Remembered even when the write returned an error, because it may
		// have landed all the same.
		w.startedCaptures.Store(content.Name, content.UID)
	}
	if errors.Is(err, errCaptureAlreadyStarted) && w.startedHere(content) {
		return nil
	}
	return err
}

// startedHere reports whether this agent process recorded that content's
// checkpoint started.
func (w *NodeController) startedHere(content *snapshotv1alpha1.PodSnapshotContent) bool {
	uid, found := w.startedCaptures.Load(content.Name)
	return found && uid == content.UID
}
