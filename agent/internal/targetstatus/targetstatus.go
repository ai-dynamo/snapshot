// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package targetstatus writes restore Pod conditions. The API server
// checks the expected Pod UID and resourceVersion. On each write, including
// after a conflict, the package checks the claim and any supplied container
// or IP pin. It also checks that an unclaimed Pod's declaration stayed the
// same. Each apply changes only the conditions its field manager owns.
package targetstatus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"k8s.io/client-go/util/retry"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	corev1apply "k8s.io/client-go/applyconfigurations/core/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// The field managers of the agent's conditions on a restore Pod.
const (
	// RestoreFieldManager owns nvidia.com/Restored, and on a group target
	// nvidia.com/GroupRestoreFailed: every restore condition the agent
	// writes but one.
	RestoreFieldManager = "snapshot-agent-restore"

	// startedFieldManager owns nvidia.com/RestoreStarted alone. A field
	// manager drops what it owned and leaves out of its next apply, so no
	// later write of the agent's other conditions can remove the record.
	startedFieldManager = "snapshot-agent-restore-started"
)

// conflictLimit bounds the reads and writes of one Apply. The kubelet writes a
// starting Pod's status often, so a write can lose a few races in a row.
const conflictLimit = 8

// ErrReplaced reports that the Pod is not the one the member is pinned to: it
// was deleted and created again under the same name.
var ErrReplaced = errors.New("the restore Pod was replaced")

// ErrPodDeleting reports a destination whose deletion has begun.
var ErrPodDeleting = errors.New("the restore Pod is being deleted")

// ErrClaimChanged reports that the Pod no longer carries the attempt's claim.
var ErrClaimChanged = errors.New("the restore Pod's claim changed")

// ErrContainerChanged reports that the Pod shows a different destination
// container from the one the restore pinned.
var ErrContainerChanged = errors.New("the pinned restore container was replaced")

// ErrPodIPChanged reports that a Pod no longer has the IP the restore pinned.
var ErrPodIPChanged = errors.New("the pinned restore Pod IP changed")

// Writer owns the field managers for restore Pod conditions.
type Writer struct {
	client kubernetes.Interface
}

// NewWriter uses the same Pod client for every group condition.
func NewWriter(client kubernetes.Interface) Writer { return Writer{client: client} }

// Fence holds the group's Pod identity and optional runtime pin.
type Fence struct {
	UID, Attempt types.UID
	Container    *snapshotv1alpha1.PodGroupRestoreContainerStatus
	PodIP        string
	Identity     IdentityCheck
}

// IdentityCheck evaluates observations beyond the Pod, such as NRI startup.
type IdentityCheck interface {
	Check(*corev1.Pod) error
}

// RecordStarted records the group's write-once start condition.
func (w Writer) RecordStarted(ctx context.Context, pod *corev1.Pod, fence Fence) (*corev1.Pod, error) {
	start := corev1.PodCondition{
		Type: podcontract.RestoreStartedCondition, Status: corev1.ConditionTrue, Reason: "RestoreStarted",
		Message: "Every member of the pod group passed admission; restoring this member",
	}
	written, _, err := w.retryStatus(ctx, pod, fence, startedFieldManager, func(current *corev1.Pod) ([]corev1.PodCondition, error) {
		if started := find(current, podcontract.RestoreStartedCondition); started != nil && started.Status == corev1.ConditionTrue {
			return nil, errors.New("the group member already recorded RestoreStarted")
		}
		return []corev1.PodCondition{start}, nil
	})
	return written, err
}

// Report writes Restored and the optional GroupRestoreFailed in one apply.
// The boolean says whether this call recorded a status transition.
func (w Writer) Report(ctx context.Context, pod *corev1.Pod, fence Fence, result corev1.PodCondition, groupReason string) (*corev1.Pod, bool, error) {
	result.Type = podcontract.RestoredCondition
	result.Message = strings.ReplaceAll(result.Message, "\n", " ")
	return w.retryStatus(ctx, pod, fence, RestoreFieldManager, func(current *corev1.Pod) ([]corev1.PodCondition, error) {
		if podcontract.ClassifyRestoreOutcome(current.Status.Conditions).Terminal() {
			return nil, nil
		}
		if result.Status == corev1.ConditionTrue {
			if previous := find(current, podcontract.RestoredCondition); previous != nil &&
				previous.Reason == podcontract.RestoreReasonPostRestoreCleanupPending {
				return nil, nil
			}
		}
		return reportConditions(current, result, groupReason), nil
	})
}

// ReportWaiting records a pending result once, preserving a recorded cleanup.
func (w Writer) ReportWaiting(ctx context.Context, pod *corev1.Pod, fence Fence, reason, message string) (*corev1.Pod, bool, error) {
	result := corev1.PodCondition{Type: podcontract.RestoredCondition, Status: corev1.ConditionFalse,
		Reason: reason, Message: strings.ReplaceAll(message, "\n", " ")}
	return w.retryStatus(ctx, pod, fence, RestoreFieldManager, func(current *corev1.Pod) ([]corev1.PodCondition, error) {
		if podcontract.ClassifyRestoreOutcome(current.Status.Conditions).Terminal() {
			return nil, nil
		}
		if previous := find(current, podcontract.RestoredCondition); previous != nil &&
			(previous.Reason == podcontract.RestoreReasonPostRestoreCleanupPending ||
				previous.Status == result.Status && previous.Reason == result.Reason && previous.Message == result.Message) {
			return nil, nil
		}
		return reportConditions(current, result, ""), nil
	})
}

// ReportProgress describes a restore whose start is already recorded.
func (w Writer) ReportProgress(ctx context.Context, pod *corev1.Pod, fence Fence, message string) (*corev1.Pod, bool, error) {
	return w.Report(ctx, pod, fence, corev1.PodCondition{
		Status: corev1.ConditionFalse, Reason: podcontract.RestoreReasonInProgress, Message: message,
	}, "")
}

// RecordPostRestoreCleanup authorizes ending this released container.
func (w Writer) RecordPostRestoreCleanup(ctx context.Context, pod *corev1.Pod, fence Fence, message, groupReason string) (*corev1.Pod, bool, error) {
	return w.Report(ctx, pod, fence, corev1.PodCondition{
		Status: corev1.ConditionFalse, Reason: podcontract.RestoreReasonPostRestoreCleanupPending, Message: message,
	}, groupReason)
}

func reportConditions(pod *corev1.Pod, result corev1.PodCondition, groupReason string) []corev1.PodCondition {
	if groupReason != "" {
		return []corev1.PodCondition{result, {
			Type: podcontract.GroupRestoreFailedCondition, Status: corev1.ConditionTrue,
			Reason: groupReason, Message: result.Message,
		}}
	}
	if kept := find(pod, podcontract.GroupRestoreFailedCondition); kept != nil {
		return []corev1.PodCondition{result, *kept}
	}
	return []corev1.PodCondition{result}
}

// retryStatus reapplies a status operation only to the original Pod and claim.
// A nil condition list means the operation has nothing left to write.
func (w Writer) retryStatus(ctx context.Context, pod *corev1.Pod, fence Fence, manager string,
	conditions func(*corev1.Pod) ([]corev1.PodCondition, error),
) (*corev1.Pod, bool, error) {
	pods := w.client.CoreV1().Pods(pod.Namespace)
	current := pod
	for range conflictLimit {
		if err := checkOwnership(current, fence, false); err != nil {
			return nil, false, err
		}
		if fence.Attempt == "" && !SameDeclaration(pod, current) {
			return nil, false, fmt.Errorf("pod %s/%s changed its restore declaration", current.Namespace, current.Name)
		}
		result, err := conditions(current)
		if err != nil {
			return nil, false, err
		}
		if len(result) == 0 {
			return current, false, nil
		}
		if err := CheckPodIP(current, fence.PodIP); err != nil {
			return nil, false, err
		}
		if err := CheckContainer(current, fence.Container); err != nil {
			return nil, false, err
		}
		if fence.Identity != nil {
			if err := fence.Identity.Check(current); err != nil {
				return nil, false, err
			}
		}
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		// A conflict read can finish at the deadline, before the context
		// timer has delivered its cancellation.
		if deadline, bounded := ctx.Deadline(); bounded && !time.Now().Before(deadline) {
			return nil, false, context.DeadlineExceeded
		}
		written, err := pods.ApplyStatus(ctx, configuration(current, result), metav1.ApplyOptions{FieldManager: manager, Force: true})
		if !apierrors.IsConflict(err) {
			return written, err == nil, err
		}
		if current, err = pods.Get(ctx, pod.Name, metav1.GetOptions{}); err != nil {
			return nil, false, err
		}
	}
	return nil, false, fmt.Errorf("pod %s/%s: the status write conflicted %d times", pod.Namespace, pod.Name, conflictLimit)
}

// SetFinalizer changes only the agent's finalizer. Deletion may clear a
// finalizer on the original Pod even if its claim has since changed.
func (w Writer) SetFinalizer(ctx context.Context, pod *corev1.Pod, fence Fence, finalizer string, present bool) (*corev1.Pod, error) {
	pods := w.client.CoreV1().Pods(pod.Namespace)
	current := pod
	var written *corev1.Pod
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		if current == nil {
			var err error
			current, err = pods.Get(ctx, pod.Name, metav1.GetOptions{})
			if err != nil {
				return err
			}
		}
		if err := checkOwnership(current, fence, !present); err != nil {
			return err
		}
		if slices.Contains(current.Finalizers, finalizer) == present {
			written = current
			return nil
		}
		finalizers := slices.Clone(current.Finalizers)
		if present {
			finalizers = append(finalizers, finalizer)
		} else {
			finalizers = slices.DeleteFunc(finalizers, func(value string) bool { return value == finalizer })
		}
		patch, err := json.Marshal(map[string]any{"metadata": map[string]any{
			"uid": current.UID, "resourceVersion": current.ResourceVersion, "finalizers": finalizers,
		}})
		if err != nil {
			return err
		}
		written, err = pods.Patch(ctx, current.Name, types.MergePatchType, patch, metav1.PatchOptions{})
		if apierrors.IsConflict(err) {
			current = nil
		}
		return err
	})
	return written, err
}

func checkOwnership(pod *corev1.Pod, fence Fence, removingFinalizer bool) error {
	if pod.UID != fence.UID {
		return fmt.Errorf("pod %s/%s has UID %s, not %s: %w", pod.Namespace, pod.Name, pod.UID, fence.UID, ErrReplaced)
	}
	if pod.DeletionTimestamp != nil {
		if removingFinalizer {
			return nil
		}
		return fmt.Errorf("pod %s/%s: %w", pod.Namespace, pod.Name, ErrPodDeleting)
	}
	if pod.Annotations[podcontract.RestoreGroupUIDAnnotation] != string(fence.Attempt) {
		return fmt.Errorf("pod %s/%s no longer claims attempt %s: %w", pod.Namespace, pod.Name, fence.Attempt, ErrClaimChanged)
	}
	return nil
}

// SameDeclaration reports whether the Pod still carries the unclaimed request
// that the caller evaluated.
func SameDeclaration(observed, live *corev1.Pod) bool {
	return maps.Equal(observed.Annotations, live.Annotations) && maps.Equal(observed.Labels, live.Labels)
}

// CheckPodIP verifies the pinned address. An empty expected address omits
// the check so a terminal report can still describe a changed pin.
func CheckPodIP(pod *corev1.Pod, expected string) error {
	if expected != "" && pod.Status.PodIP != expected {
		return fmt.Errorf("%w: the restore Pod's IP is %q, expected %q", ErrPodIPChanged, pod.Status.PodIP, expected)
	}
	return nil
}

// CheckContainer fails if the Pod shows a replacement for the expected
// destination. A nil pin leaves the destination unchecked.
func CheckContainer(pod *corev1.Pod, expected *snapshotv1alpha1.PodGroupRestoreContainerStatus) error {
	if expected == nil {
		return nil
	}
	for _, status := range pod.Status.ContainerStatuses {
		if status.Name == expected.Name && status.ContainerID != "" && status.ContainerID != expected.ContainerID {
			return fmt.Errorf("pod %s/%s shows container %q with ID %s, expected %s: %w",
				pod.Namespace, pod.Name, status.Name, status.ContainerID, expected.ContainerID, ErrContainerChanged)
		}
	}
	return nil
}

// configuration fences the apply on the observed UID and resourceVersion.
func configuration(current *corev1.Pod, conditions []corev1.PodCondition) *corev1apply.PodApplyConfiguration {
	status := corev1apply.PodStatus()
	for _, c := range conditions {
		status.WithConditions(conditionApply(current, c))
	}
	return corev1apply.Pod(current.Name, current.Namespace).
		WithUID(current.UID).
		WithResourceVersion(current.ResourceVersion).
		WithStatus(status)
}

// conditionApply returns c as an apply, with the lastTransitionTime the Pod's
// condition of its type has when the status does not change.
func conditionApply(current *corev1.Pod, c corev1.PodCondition) *corev1apply.PodConditionApplyConfiguration {
	existing := find(current, c.Type)
	switch {
	case existing != nil && existing.Status == c.Status && !existing.LastTransitionTime.IsZero():
		c.LastTransitionTime = existing.LastTransitionTime
	case c.LastTransitionTime.IsZero():
		c.LastTransitionTime = metav1.Now()
	}
	apply := corev1apply.PodCondition().
		WithType(c.Type).
		WithStatus(c.Status).
		WithLastTransitionTime(c.LastTransitionTime)
	if c.Reason != "" {
		apply.WithReason(c.Reason)
	}
	if c.Message != "" {
		apply.WithMessage(c.Message)
	}
	return apply
}

func find(pod *corev1.Pod, conditionType corev1.PodConditionType) *corev1.PodCondition {
	for i := range pod.Status.Conditions {
		if pod.Status.Conditions[i].Type == conditionType {
			return &pod.Status.Conditions[i]
		}
	}
	return nil
}
