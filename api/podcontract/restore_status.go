// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package podcontract

import corev1 "k8s.io/api/core/v1"

// RestoreOutcome is the stable, consumer-facing state of a restore request.
type RestoreOutcome string

const (
	// RestoreOutcomeUnknown means the Restored condition exists but cannot be
	// classified safely by this API version.
	RestoreOutcomeUnknown RestoreOutcome = "Unknown"
	// RestoreOutcomePending means restore has not reached a terminal outcome.
	// It includes an absent condition and active restore execution.
	RestoreOutcomePending RestoreOutcome = "Pending"
	// RestoreOutcomeSucceeded means every requested destination was restored.
	RestoreOutcomeSucceeded RestoreOutcome = "Succeeded"
	// RestoreOutcomeFailed means no requested destination was restored.
	RestoreOutcomeFailed RestoreOutcome = "Failed"
	// RestoreOutcomePartiallySucceeded means some, but not all, requested
	// destinations were restored.
	RestoreOutcomePartiallySucceeded RestoreOutcome = "PartiallySucceeded"
)

// Terminal reports whether the restore outcome is final.
func (o RestoreOutcome) Terminal() bool {
	switch o {
	case RestoreOutcomeSucceeded, RestoreOutcomeFailed, RestoreOutcomePartiallySucceeded:
		return true
	default:
		return false
	}
}

// Stable reasons used on the nvidia.com/Restored Pod condition. Consumers
// should use ClassifyRestoreOutcome to interpret them.
const (
	// RestoredCondition is the Pod status condition owned by the Snapshot node
	// agent.
	RestoredCondition = "nvidia.com/Restored"

	// RestoreStartedCondition is set to True on a group restore Pod before the
	// node agent starts restoring into the Pod, under a field manager of its own, and
	// never removed; from then on the agent never replays CRIU into the Pod.
	// Its lastTransitionTime is the member's startedAt in its PodGroupRestore.
	// Ending an unreleased destination on failure leaves this condition unset.
	RestoreStartedCondition = "nvidia.com/RestoreStarted"

	// GroupRestoreFailedCondition is set to True on a group restore Pod whose
	// member fails for a reason of the group: the session's reason, or one of
	// the agent's group checks such as PodIPChanged. The agent sets it in the
	// same server-side apply as nvidia.com/Restored, which stays the only signal
	// that the member failed. A member that fails on its own leaves it unset.
	GroupRestoreFailedCondition = "nvidia.com/GroupRestoreFailed"

	// RestoreReasonInProgress marks active restore execution.
	RestoreReasonInProgress = "RestoreInProgress"
	// RestoreReasonGroupPending means the Pod is waiting for its group to form
	// or to admit the member.
	RestoreReasonGroupPending = "GroupPending"
	// RestoreReasonSnapshotPending means the Pod is waiting for its snapshot.
	RestoreReasonSnapshotPending = "SnapshotPending"
	// RestoreReasonContentPending means the Pod is waiting for snapshot content.
	RestoreReasonContentPending = "ContentPending"
	// RestoreReasonPostRestoreCleanupPending means a released group member's
	// post-restore action failed and the agent still needs to end its container.
	RestoreReasonPostRestoreCleanupPending = "PostRestoreCleanupPending"

	// RestoreReasonSucceeded marks a terminal all-destinations success.
	RestoreReasonSucceeded = "RestoreSucceeded"
	// RestoreReasonFailed marks a terminal all-destinations failure.
	RestoreReasonFailed = "RestoreFailed"
	// RestoreReasonPartiallySucceeded marks a terminal mixed destination outcome.
	RestoreReasonPartiallySucceeded = "RestorePartiallySucceeded"
	// RestoreReasonIncompatible marks a restore refused before CRIU.
	RestoreReasonIncompatible = "RestoreIncompatible"
	// RestoreReasonStoreUnavailable marks a restore refused before any I/O
	// because the SnapshotStore of the snapshot cannot be used on the node.
	RestoreReasonStoreUnavailable = "StoreUnavailable"
)

// ClassifyRestoreOutcome returns the public restore outcome represented by Pod
// conditions. A missing Restored condition is Pending. An unrecognized status
// or reason is Unknown so callers can apply their own version-skew policy.
func ClassifyRestoreOutcome(conditions []corev1.PodCondition) RestoreOutcome {
	for _, condition := range conditions {
		if condition.Type != corev1.PodConditionType(RestoredCondition) {
			continue
		}
		if condition.Status == corev1.ConditionTrue {
			return RestoreOutcomeSucceeded
		}
		if condition.Status != corev1.ConditionFalse {
			return RestoreOutcomeUnknown
		}
		switch condition.Reason {
		case RestoreReasonFailed, RestoreReasonIncompatible, RestoreReasonStoreUnavailable:
			return RestoreOutcomeFailed
		case RestoreReasonPartiallySucceeded:
			return RestoreOutcomePartiallySucceeded
		case RestoreReasonInProgress, RestoreReasonGroupPending, RestoreReasonSnapshotPending,
			RestoreReasonContentPending, RestoreReasonPostRestoreCleanupPending:
			return RestoreOutcomePending
		default:
			return RestoreOutcomeUnknown
		}
	}
	return RestoreOutcomePending
}
