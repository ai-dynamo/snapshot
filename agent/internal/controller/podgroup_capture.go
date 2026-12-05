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
	ktypes "k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ai-dynamo/snapshot/agent/internal/executor"
	"github.com/ai-dynamo/snapshot/agent/internal/group"
	"github.com/ai-dynamo/snapshot/agent/internal/pagebroker"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// captureMember is a PodSnapshotContent's part in the capture of a
// PodGroupSnapshot.
type captureMember struct {
	// group names the PodGroupSnapshot, and attempt is its UID, which names
	// the session.
	group   client.ObjectKey
	attempt ktypes.UID
	// id is the member's ID.
	id string
	// pinned means the group's status names this content's PodSnapshot.
	pinned bool
	// deadline is the PodGroupSnapshot's creation plus spec.deadlineSeconds.
	deadline time.Time
}

// invalidMemberError reports a PodSnapshotContent with invalid group membership.
type invalidMemberError struct{ message string }

func (e *invalidMemberError) Error() string { return e.message }

func invalidMember(format string, args ...any) error {
	return &invalidMemberError{message: fmt.Sprintf(format, args...)}
}

// captureMemberRetryInterval paces registration checks while the group
// controller records the child's identity.
const captureMemberRetryInterval = time.Second

// captureMemberOf resolves content's immutable membership, or returns nil for
// standalone content. An unpinned member waits for its status pin, bounded by
// the member's deadline.
func (w *NodeController) captureMemberOf(ctx context.Context, content *snapshotv1alpha1.PodSnapshotContent) (*captureMember, error) {
	ref := content.Spec.PodGroup
	if ref == nil {
		return nil, nil
	}
	if w.podGroups == nil {
		return nil, invalidMember("content %s names a pod group, but pod groups are off", content.Name)
	}
	snapshot := content.Spec.PodSnapshotRef
	if snapshot.UID == "" {
		return nil, invalidMember("group member content %s has no PodSnapshot UID", content.Name)
	}
	groupContent := &snapshotv1alpha1.PodGroupSnapshotContent{}
	contentKey := client.ObjectKey{Name: ref.Name}
	if err := w.client.Get(ctx, contentKey, groupContent); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, invalidMember("PodGroupSnapshotContent %s is gone", ref.Name)
		}
		return nil, fmt.Errorf("read PodGroupSnapshotContent %s: %w", ref.Name, err)
	}
	if groupContent.UID != ref.UID {
		return nil, invalidMember("PodGroupSnapshotContent %s has UID %s, not %s", ref.Name, groupContent.UID, ref.UID)
	}
	if !slices.ContainsFunc(groupContent.Spec.Members, func(m snapshotv1alpha1.PodGroupSnapshotContentMember) bool {
		return m.ID == ref.MemberID
	}) {
		return nil, invalidMember("PodGroupSnapshotContent %s has no member %q", ref.Name, ref.MemberID)
	}

	child := &snapshotv1alpha1.PodSnapshot{}
	childKey := client.ObjectKey{Namespace: snapshot.Namespace, Name: snapshot.Name}
	if err := w.client.Get(ctx, childKey, child); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, invalidMember("PodSnapshot %s is gone", childKey)
		}
		return nil, fmt.Errorf("read PodSnapshot %s: %w", childKey, err)
	}
	if child.UID != snapshot.UID {
		return nil, invalidMember("PodSnapshot %s has UID %s, not %s", childKey, child.UID, snapshot.UID)
	}
	owner := metav1.GetControllerOf(child)
	if owner == nil || owner.APIVersion != snapshotv1alpha1.GroupVersion.String() || owner.Kind != snapshotv1alpha1.KindPodGroupSnapshot {
		return nil, invalidMember("PodSnapshot %s has no PodGroupSnapshot controller", childKey)
	}
	key := client.ObjectKey{Namespace: snapshot.Namespace, Name: owner.Name}
	podGroup := &snapshotv1alpha1.PodGroupSnapshot{}
	if err := w.client.Get(ctx, key, podGroup); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, invalidMember("PodGroupSnapshot %s of content %s is gone", key, content.Name)
		}
		return nil, fmt.Errorf("read PodGroupSnapshot %s: %w", key, err)
	}
	if podGroup.UID != owner.UID {
		return nil, invalidMember("PodGroupSnapshot %s has UID %s, not %s", key, podGroup.UID, owner.UID)
	}
	if bound := podGroup.Status.BoundGroupContentRef; bound == nil || bound.Name != ref.Name || bound.UID != ref.UID {
		return nil, invalidMember("PodGroupSnapshot %s is not bound to PodGroupSnapshotContent %s (UID %s)", key, ref.Name, ref.UID)
	}
	rank := slices.IndexFunc(podGroup.Spec.Members, func(m snapshotv1alpha1.PodGroupSnapshotMember) bool {
		return m.ID == ref.MemberID
	})
	if rank < 0 {
		return nil, invalidMember("PodGroupSnapshot %s has no member %q", key, ref.MemberID)
	}
	member := &captureMember{
		group: key, attempt: podGroup.UID, id: ref.MemberID,
		deadline: podGroup.CreationTimestamp.Add(time.Duration(podGroup.Spec.DeadlineSeconds) * time.Second),
	}
	i := slices.IndexFunc(podGroup.Status.Members, func(m snapshotv1alpha1.PodGroupSnapshotMemberStatus) bool {
		return m.ID == ref.MemberID
	})
	if i < 0 || podGroup.Status.Members[i].PodSnapshot == nil {
		return member, nil
	}
	pin := podGroup.Status.Members[i].PodSnapshot
	if pin.Name != snapshot.Name || pin.UID != snapshot.UID {
		return nil, invalidMember("member %q of PodGroupSnapshot %s pins PodSnapshot %s (uid %s), not %s (uid %s)",
			ref.MemberID, key, pin.Name, pin.UID, snapshot.Name, snapshot.UID)
	}
	if !snapshotv1alpha1.PodGroupMemberSourceMatches(
		podGroup.Spec.Members[rank].Source.PodRef, podGroup.Status.Members[i].SourcePod, content.Spec.Source.PodRef,
	) {
		return nil, invalidMember("member %q of PodGroupSnapshot %s does not match the recorded source Pod", ref.MemberID, key)
	}
	member.pinned = true
	return member, nil
}

// forgetCaptureOutcome drops a retained result once its content is final or gone.
func (w *NodeController) forgetCaptureOutcome(name string) {
	if w.podGroups == nil {
		return
	}
	w.podGroups.captureOutcomes.Delete(name)
}

// captureSessionNode reads the node of the rank-0 member of m's
// PodGroupSnapshot, the node whose coordinator holds the session, as the
// coordinator reads it.
func (w *NodeController) captureSessionNode(m *captureMember) group.SessionNode {
	return func(ctx context.Context) (string, error) {
		podGroup := &snapshotv1alpha1.PodGroupSnapshot{}
		if err := w.client.Get(ctx, m.group, podGroup); err != nil {
			if apierrors.IsNotFound(err) {
				return "", fmt.Errorf("PodGroupSnapshot %s: %w", m.group, group.ErrNoAttempt)
			}
			return "", err
		}
		if podGroup.UID != m.attempt {
			return "", fmt.Errorf("PodGroupSnapshot %s was replaced: %w", m.group, group.ErrNoAttempt)
		}
		if len(podGroup.Spec.Members) == 0 {
			return "", nil
		}
		rankZero := podGroup.Spec.Members[0].ID
		for _, status := range podGroup.Status.Members {
			if status.ID == rankZero && status.SourcePod != nil {
				return status.SourcePod.NodeName, nil
			}
		}
		return "", nil
	}
}

// captureOutcome is the end of a member's capture that this agent ran.
type captureOutcome struct {
	uid ktypes.UID
	// ready is set for a capture that committed its artifact.
	ready         bool
	artifactPath  string
	containerName string
	artifact      *pagebroker.PublishedArtifact
	// reason and cause are a failed capture's.
	reason string
	cause  error
}

// recordCaptureOutcome writes outcome on content, and keeps it until the
// content is final, so a write that does not land is sent again rather than
// the member checkpointed again.
func (w *NodeController) recordCaptureOutcome(ctx context.Context, content *snapshotv1alpha1.PodSnapshotContent, outcome *captureOutcome) error {
	w.podGroups.captureOutcomes.Store(content.Name, outcome)
	if outcome.ready {
		return w.markCheckpointReady(ctx, content, outcome.artifactPath, outcome.containerName, outcome.artifact)
	}
	return w.markCheckpointFailed(ctx, content, outcome.reason, outcome.cause)
}

// pendingCaptureOutcome returns the outcome this agent holds for content, or
// nil.
func (w *NodeController) pendingCaptureOutcome(content *snapshotv1alpha1.PodSnapshotContent) *captureOutcome {
	if w.podGroups == nil {
		return nil
	}
	held, ok := w.podGroups.captureOutcomes.Load(content.Name)
	if !ok || held.(*captureOutcome).uid != content.UID {
		return nil
	}
	return held.(*captureOutcome)
}

// failInterruptedCapture ends only the container recorded before the member
// started. That container may still be suspended. It never runs a second dump.
func (w *NodeController) failInterruptedCapture(ctx context.Context, content *snapshotv1alpha1.PodSnapshotContent, pod *corev1.Pod) error {
	logger := logr.FromContextOrDiscard(ctx)
	cause := errors.New("the member already recorded Started; a member that started is never checkpointed again")
	stopped, err := w.stopRecordedSource(ctx, content, pod)
	if err != nil {
		if ctx.Err() != nil {
			return fmt.Errorf("end the interrupted checkpoint's source: %w", err)
		}
		cause = fmt.Errorf("the source could not be ended and may still be suspended: %w", err)
		w.emitRecoveryEvent(ctx, logger, pod, reasonSourcePodTerminationFailed, cause.Error())
	} else if stopped {
		w.emitRecoveryEvent(ctx, logger, pod, reasonSourcePodTerminated,
			"The recorded source container stopped after the checkpoint was interrupted")
	}
	emitPodEvent(ctx, w.clientset, logger, pod, snapshotEventComponent, corev1.EventTypeWarning, reasonCheckpointInterrupted,
		"Checkpoint interrupted: "+cause.Error())
	return w.markCheckpointFailed(ctx, content, reasonCheckpointInterrupted, cause)
}

// stopRecordedSource stops the recorded ID only if the live source Pod
// identifies it as the target container's current or last container.
func (w *NodeController) stopRecordedSource(ctx context.Context, content *snapshotv1alpha1.PodSnapshotContent, pod *corev1.Pod) (bool, error) {
	id := content.Status.StartedContainerID
	if id == "" {
		return false, nil
	}
	name, err := singleTargetContainer(content.Spec.Source.PodRef.Containers)
	if err != nil {
		return false, err
	}
	key := client.ObjectKeyFromObject(pod)
	var stopped bool
	err = snapshotruntime.RetryContainerOperation(ctx, func(ctx context.Context) error {
		live := &corev1.Pod{}
		if err := w.client.Get(ctx, key, live); err != nil {
			if apierrors.IsNotFound(err) {
				return nil
			}
			return fmt.Errorf("read source Pod %s before stopping its container: %w", key, err)
		}
		if live.UID != pod.UID || live.Spec.NodeName != w.config.NodeName {
			return nil
		}
		target := containerStatus(live, name)
		if target == nil {
			return nil
		}
		last := target.LastTerminationState.Terminated
		if id != target.ContainerID && (last == nil || id != last.ContainerID) {
			return nil
		}
		if err := w.runtime.TerminateContainer(ctx, id); err != nil {
			return err
		}
		stopped = true
		return nil
	})
	return stopped, err
}

// contentStarted reports whether a member's PodSnapshotContent records that
// the member started.
func contentStarted(content *snapshotv1alpha1.PodSnapshotContent) bool {
	return meta.IsStatusConditionTrue(content.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionStarted)
}

// runGroupCheckpoint checkpoints a pod group member: it joins the attempt and
// runs the dump as the member's part in the group's capture. The attempt
// commits at the admitted barrier, and the member records that it started,
// the Started condition on its content, before its first irreversible step.
// The attempt's deadline alone bounds the member, not checkpoint.timeoutSeconds,
// so a member that runs out of time fails as the group does.
//
// The session is single-use, and a member that fails fails the attempt for
// every member. On success the member leaves off the queue worker.
//
// A failed member reports its own reason, or the attempt's when it failed
// because the attempt ended. A member that never started is left as Snapshot
// found it, without the capture-eligible label. For a member that started,
// the agent stops the source unless the completed dump already ended it.
// A panic after the member joined fails it in the same way.
func (w *NodeController) runGroupCheckpoint(
	ctx context.Context,
	content *snapshotv1alpha1.PodSnapshotContent,
	pod *corev1.Pod,
	member *captureMember,
	containerName, runtimeContainerID string,
	containerPID int,
	cuInterposeRequested bool,
	contentUID, artifactPath string,
) (retErr error) {
	logger := logr.FromContextOrDiscard(ctx).WithValues("attempt", member.attempt, "member", member.id)
	ctx = logr.NewContext(ctx, logger)
	captureCtx, cancel := context.WithDeadline(ctx, member.deadline)
	defer cancel()

	g, err := w.joinAttempt(captureCtx, member.attempt, member.id, w.captureSessionNode(member))
	if err != nil {
		reason, _ := joinFailureReason(err, member.deadline, w.nowFn())
		w.leaveSourceAsFound(ctx, pod)
		return w.failGroupCheckpoint(ctx, logger, content, pod, reason, fmt.Errorf("join the pod group's attempt: %w", err))
	}
	logger.Info("Joined the pod group's attempt", "rank", g.Rank())

	// As restoreGroupMember does: without this, a member that panicked keeps
	// its session open and a source that started suspended.
	defer recoverPanic(logger, "group checkpoint", func(cause error) {
		retErr = w.failGroupCheckpointAfterPanic(ctx, logger, content, pod, g, cause)
	})
	storeID := ""
	if content.Spec.Storage != nil {
		storeID = content.Spec.Storage.StoreID
	}
	budget := w.config.Checkpoint.ResolveRetryLimit(content.Spec.CheckpointRetryLimit)
	artifact, err := w.checkpointFn(captureCtx, CheckpointParams{
		Pod:                  pod,
		ContainerName:        containerName,
		ContainerID:          snapshotruntime.StripCRIScheme(runtimeContainerID),
		ContainerPID:         containerPID,
		ContentUID:           contentUID,
		HostPath:             artifactPath,
		StartedAt:            time.Now(),
		CuInterposeRequested: cuInterposeRequested,
		StoreID:              storeID,
		DumpRetriesRemaining: budget,
		DumpWorthRepeating:   w.dumpWorthRepeating(ctx, containerPID),
		OnDumpRepeat: func(repeat int, dumpErr error) {
			failure, _ := w.refineFullStaging(ctx, classifyCaptureFailure(dumpErr), dumpErr, containerPID)
			w.reportAttemptFailed(ctx, logger, pod, failure.reason, repeat, budget, dumpErr)
		},
		Group: g,
		RecordMemberStarted: func(ctx context.Context) error {
			return w.recordCaptureStarted(ctx, content, runtimeContainerID)
		},
	})
	if err == nil {
		w.leaveAttempt(ctx, logger, g)
		return w.recordCaptureOutcome(ctx, content, &captureOutcome{
			uid: content.UID, ready: true, artifactPath: artifactPath, containerName: containerName, artifact: artifact,
		})
	}
	if errors.Is(err, errCaptureAlreadyStarted) {
		return w.failInterruptedCapture(ctx, content, pod)
	}
	failure, err := w.refineFullStaging(ctx, classifyCaptureFailure(err), err, containerPID)
	reason := failure.reason
	if ended := attemptEndReason(err, member.deadline, w.nowFn()); ended != "" {
		reason = ended
	}
	return w.endFailedMember(ctx, logger, content, pod, g, reason, err)
}

// endFailedMember ends a member whose capture failed after it joined its
// attempt. It fails the attempt, which closes the session. It terminates the
// container recorded when the member started unless the completed dump
// already ended it. It leaves any other source as found, then records the
// failure on the content.
func (w *NodeController) endFailedMember(
	ctx context.Context, logger logr.Logger, content *snapshotv1alpha1.PodSnapshotContent, pod *corev1.Pod,
	g *group.Member, reason string, cause error,
) error {
	g.FailAttempt(ctx, logger)
	if !contentStarted(content) {
		w.leaveSourceAsFound(ctx, pod)
	} else if _, ended := executor.SourceEndedOf(cause); content.Status.StartedContainerID != "" && !ended {
		// Finish recovering a suspended source even if the agent is stopping.
		recoveryCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), sourceRecoveryTimeout)
		defer cancel()
		stopped, err := w.stopRecordedSource(recoveryCtx, content, pod)
		if err != nil {
			logger.Error(err, "Failed to stop the source container after a failed checkpoint")
			w.emitRecoveryEvent(recoveryCtx, logger, pod, reasonSourcePodTerminationFailed,
				fmt.Sprintf("Could not terminate the source Pod after a failed checkpoint, so it may still be suspended: %v", err))
		} else if stopped {
			w.emitRecoveryEvent(recoveryCtx, logger, pod, reasonSourcePodTerminated,
				"Terminated the source Pod after a failed checkpoint: no further attempt will be made")
		}
	}
	return w.failGroupCheckpoint(ctx, logger, content, pod, reason, cause)
}

// failBeforeJoin fails content before its capture starts. A pod group member
// that fails here never joins its attempt: its source is left as Snapshot
// found it. Once the group's status records the failure, the coordinator ends
// the attempt with its group reason, or Refused for a member-specific reason.
func (w *NodeController) failBeforeJoin(
	ctx context.Context, content *snapshotv1alpha1.PodSnapshotContent, pod *corev1.Pod, member *captureMember, reason string, cause error,
) error {
	w.leaveMemberSourceAsFound(ctx, member, pod)
	return w.setSnapshotContentFailed(ctx, content, reason, cause)
}

// leaveMemberSourceAsFound leaves the source of a pod group member that never
// started as Snapshot found it. It does nothing for a content captured on its
// own.
func (w *NodeController) leaveMemberSourceAsFound(ctx context.Context, member *captureMember, pod *corev1.Pod) {
	if member != nil {
		w.leaveSourceAsFound(ctx, pod)
	}
}

// leaveUnstartedMemberSource leaves a member's source as found after a panic
// or deletion. The label may be from an earlier reconcile, so it reads the
// source again and checks its UID.
func (w *NodeController) leaveUnstartedMemberSource(ctx context.Context, content *snapshotv1alpha1.PodSnapshotContent) {
	if contentStarted(content) || content.Spec.PodGroup == nil {
		return
	}
	pod := &corev1.Pod{}
	key := client.ObjectKey{Namespace: content.Spec.PodSnapshotRef.Namespace, Name: content.Spec.Source.PodRef.Name}
	if err := w.client.Get(ctx, key, pod); err != nil {
		w.log.Error(err, "Failed to read the source of a pod group member that never started", "pod", key.String())
		return
	}
	if reason, _ := classifySourcePodIdentity(content, pod); reason == "" {
		w.removeCaptureEligibleLabel(ctx, pod)
	}
}

// leaveSourceAsFound removes the capture-eligible label from the source of a
// member that never started. reconcileCapture added it before the readiness
// wait, to the Pod on the API server rather than to pod, so it is removed
// whatever pod's labels say.
func (w *NodeController) leaveSourceAsFound(ctx context.Context, pod *corev1.Pod) {
	labeled := podLabelPatchBase(pod)
	if labeled.Labels == nil {
		labeled.Labels = map[string]string{}
	}
	labeled.Labels[snapshotv1alpha1.CaptureEligibleLabel] = "true"
	w.removeCaptureEligibleLabel(ctx, labeled)
}

// failGroupCheckpoint records a member's failure on its content, and tells the
// source Pod's owner, as failCheckpoint does for a Pod checkpointed on its
// own.
func (w *NodeController) failGroupCheckpoint(
	ctx context.Context, logger logr.Logger, content *snapshotv1alpha1.PodSnapshotContent, pod *corev1.Pod, reason string, cause error,
) error {
	logWithStep(logger, cause).Error(cause, "Pod group member's checkpoint failed", "reason", reason)
	emitPodEvent(ctx, w.clientset, logger, pod, snapshotEventComponent, corev1.EventTypeWarning,
		reason, fmt.Sprintf("Checkpoint failed: %v", cause))
	return w.recordCaptureOutcome(ctx, content, &captureOutcome{uid: content.UID, reason: reason, cause: cause})
}

// failGroupCheckpointAfterPanic fails a member whose capture panicked after it
// joined its attempt, as endFailedMember ends any failed member, and records
// AgentPanic. A capture that had already concluded keeps the outcome it holds,
// which the next reconcile records.
func (w *NodeController) failGroupCheckpointAfterPanic(
	ctx context.Context, logger logr.Logger, content *snapshotv1alpha1.PodSnapshotContent, pod *corev1.Pod,
	g *group.Member, cause error,
) error {
	if w.pendingCaptureOutcome(content) != nil {
		return cause
	}
	return w.endFailedMember(ctx, logger, content, pod, g, reasonAgentPanic, cause)
}

var errCaptureAlreadyStarted = errors.New("the member already recorded Started")

// recordCaptureStarted records the member's start and its source container
// together before the checkpoint changes the source. It writes through content
// so later status writes use the version that recorded the start.
func (w *NodeController) recordCaptureStarted(ctx context.Context, content *snapshotv1alpha1.PodSnapshotContent, containerID string) error {
	current := content.DeepCopy()
	for attempt := 0; ; attempt++ {
		if contentStarted(current) {
			*content = *current
			return errCaptureAlreadyStarted
		}
		if isContentTerminal(current) {
			return fmt.Errorf("PodSnapshotContent %s ended before the member started", current.Name)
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
			Message: "Every member of the pod group passed admission; checkpointing this member",
		})
		err := w.client.Status().Patch(ctx, current, patch)
		if err == nil {
			*content = *current
			return nil
		}
		if !apierrors.IsConflict(err) {
			return fmt.Errorf("record that the member started on PodSnapshotContent %s: %w", content.Name, err)
		}
		current = &snapshotv1alpha1.PodSnapshotContent{}
		if err := w.client.Get(ctx, client.ObjectKey{Name: content.Name}, current); err != nil {
			return fmt.Errorf("read PodSnapshotContent %s again: %w", content.Name, err)
		}
		if current.UID != content.UID {
			return fmt.Errorf("PodSnapshotContent %s was replaced", content.Name)
		}
	}
	return fmt.Errorf("record that the member started on PodSnapshotContent %s: the write conflicted %d times", content.Name, readyStatusConflictLimit)
}
