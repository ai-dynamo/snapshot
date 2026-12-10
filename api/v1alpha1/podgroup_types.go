// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import "k8s.io/apimachinery/pkg/types"

// PodGroupMaxDeadlineSeconds caps deadlineSeconds on a PodGroupSnapshot or
// PodGroupRestore, formationTimeoutSeconds on a PodGroupRestore, and the
// operator's configured restore deadline.
const PodGroupMaxDeadlineSeconds = 86400

// PodGroupSnapshot, PodGroupSnapshotContent, and PodGroupRestore condition types. Only the operator sets
// them, via meta.SetStatusCondition.
const (
	// PodGroupConditionAdmitted is True, with reason Committed, once the
	// attempt is committed: the agents commit it at their admitted barrier, and
	// the operator sees that as the first member's startedAt. Before that, it is
	// False with reason Admitting while the members' work is created and
	// admitted, and False with the wait's or the failure's reason otherwise.
	// A restore first waits for Formed.
	PodGroupConditionAdmitted = "Admitted"
	// PodGroupConditionFormed applies only to a PodGroupRestore. It turns True
	// once, when the operator writes the members. While False, its reason
	// explains what prevents formation.
	PodGroupConditionFormed = "Formed"
	// PodGroupConditionReady is True when every member of a PodGroupSnapshot is
	// Checkpointed, or every member of a PodGroupRestore is Released. On a group
	// content, every declared member is bound and its content exists with the
	// recorded UID and is Ready.
	PodGroupConditionReady = "Ready"
	// PodGroupConditionFailed is True when the attempt failed terminally.
	PodGroupConditionFailed = "Failed"
)

// Reasons on PodGroupSnapshot and PodGroupRestore conditions and member statuses.
const (
	// PodGroupReasonRefused means the attempt ended before Snapshot changed any
	// member, for example because admission refused a member.
	PodGroupReasonRefused = "Refused"
	// PodGroupReasonDeadlineExceeded means spec.deadlineSeconds expired.
	PodGroupReasonDeadlineExceeded = "DeadlineExceeded"
	// PodGroupReasonPodIPChanged means a restore Pod's IP or admitted container
	// changed after the operator pinned it.
	PodGroupReasonPodIPChanged = "PodIPChanged"
	// PodGroupReasonFormationTimeout means the restore group did not form
	// within formationTimeoutSeconds.
	PodGroupReasonFormationTimeout = "FormationTimeout"
	// PodGroupReasonTargetPodDeleted fails a restore member whose Pod is gone or
	// was replaced after formation. Like a deleted member PodSnapshot, it may hide the
	// member's start, since the Pod's nvidia.com/RestoreStarted condition went
	// with it.
	PodGroupReasonTargetPodDeleted = "TargetPodDeleted"
	// PodGroupReasonArtifactUnavailable means a member's snapshot cannot be
	// restored.
	PodGroupReasonArtifactUnavailable = "ArtifactUnavailable"
	// PodGroupReasonMemberFailed means a member failed after admission, which
	// failed the attempt.
	PodGroupReasonMemberFailed = "MemberFailed"
	// PodGroupReasonCoordinatorLost means the attempt lost its coordination
	// session, for example because the coordinator restarted.
	PodGroupReasonCoordinatorLost = "CoordinatorLost"
	// PodGroupReasonCancelled means the attempt was cancelled because its group
	// was deleted. A group reports it only when no member started; a member can
	// report it after starting, when the deletion raced the commit.
	PodGroupReasonCancelled = "Cancelled"
)

// Reasons on the Admitted condition while the attempt has not committed: a
// capture waits for a source Pod to be scheduled, for the agent on a member's
// node, or for the members of an earlier group of the same name to be deleted,
// then for the agents' admitted barrier. A restore attempt first waits on its
// Formed condition, and once formed only for the barrier. Committed marks the
// first startedAt, which shows the commit.
const (
	// PodGroupReasonSourcePodUnscheduled means admission is waiting for a
	// member's source Pod to be scheduled to a node.
	PodGroupReasonSourcePodUnscheduled = ReasonSourcePodUnscheduled
	// PodGroupReasonAgentNotReady means admission is waiting for the node agent
	// of a member's node: no agent Pod runs there, it is not Ready, or it does
	// not support a compatible group protocol. The condition's message names
	// each node and why. The attempt waits until the agent is ready or the
	// deadline expires.
	PodGroupReasonAgentNotReady = "AgentNotReady"
	// PodGroupReasonPreviousGroupCleanup means admission is waiting for a
	// PodSnapshot at a member's name to be deleted: it belongs to an earlier
	// PodGroupSnapshot of the same name, whose PodSnapshots garbage collection
	// is removing. The condition's message names each one.
	PodGroupReasonPreviousGroupCleanup = "PreviousGroupCleanup"
	// PodGroupReasonAdmitting means the operator has started creating the
	// members' work, and the attempt is waiting for the agents to pass their
	// admitted barrier.
	PodGroupReasonAdmitting = "Admitting"
	// PodGroupReasonCommitted means the agents passed their admitted barrier,
	// so the attempt is committed: a member's agent has started changing its
	// source.
	PodGroupReasonCommitted = "Committed"
)

// Reasons on a PodGroupRestore's Formed condition. While it is False, they name
// what blocks formation, and the message names the members, Pods or nodes;
// GroupFormed marks True.
const (
	PodGroupReasonMembersMissing        = "MembersMissing"
	PodGroupReasonDuplicateMember       = "DuplicateMember"
	PodGroupReasonMemberNotCaptured     = "MemberNotCaptured"
	PodGroupReasonPodContractInvalid    = "PodContractInvalid"
	PodGroupReasonPodNotScheduled       = "PodNotScheduled"
	PodGroupReasonNodeNotGroupCapable   = "NodeNotGroupCapable"
	PodGroupReasonDestinationNotRunning = "DestinationNotRunning"
	PodGroupReasonSnapshotNotReady      = "SnapshotNotReady"
	PodGroupReasonGroupFormed           = "GroupFormed"
)

// ObjectIdentity names one exact object: the object with this name and UID,
// never a later object that reuses the name. A namespaced object is in the
// namespace of the object that refers to it.
type ObjectIdentity struct {
	// Name is looked up in the referring object's namespace for namespaced
	// objects.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`
	Name string `json:"name"`

	// UID distinguishes this object from a replacement that reuses its name.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:Type=string
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=128
	UID types.UID `json:"uid"`
}

// PodGroupSnapshotMembership identifies one member of a coordinated checkpoint.
// Its name and UID identify the PodGroupSnapshotContent. The PodGroupSnapshot
// controller sets it on the member's PodSnapshot. The PodSnapshot controller
// copies it unchanged into the PodSnapshotContent. A member is checkpointed
// and restored only with its group.
type PodGroupSnapshotMembership struct {
	// ObjectIdentity names the PodGroupSnapshotContent.
	ObjectIdentity `json:",inline"`

	// MemberID identifies the member in the PodGroupSnapshotContent's spec.members.
	// Its rank is that member's position in the list.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	MemberID string `json:"memberID"`
}
