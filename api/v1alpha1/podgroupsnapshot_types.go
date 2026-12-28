// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	"slices"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// PodGroupSnapshotSpec defines the desired state of PodGroupSnapshot: the Pods
// that are checkpointed together, in rank order. The API server checks its
// shape. The operator checks the rest before admission: that the members name
// distinct Pods and that each source Pod exists. A supplied UID must match.
// +kubebuilder:validation:XValidation:rule="self.members.all(m, self.members.exists_one(n, n.id == m.id))",message="member IDs must be unique"
type PodGroupSnapshotSpec struct {
	// DeadlineSeconds bounds the whole checkpoint, counted from the
	// PodGroupSnapshot's creation, and is at most a day. Members still being
	// checkpointed when it expires fail with DeadlineExceeded; members already
	// checkpointed keep their snapshots.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=86400
	DeadlineSeconds int64 `json:"deadlineSeconds"`

	// PodSnapshotMetadata holds labels and annotations copied to every
	// member's PodSnapshot. The controller validates it once, before it
	// creates any member, using the SnapshotJob template rules. Invalid
	// metadata fails the group with ReasonInvalidSpec.
	// +optional
	// +kubebuilder:validation:XValidation:rule="!has(self.labels) || !('nvidia.com/snapshot-job' in self.labels)",message="labels must not set controller-owned label nvidia.com/snapshot-job"
	// +kubebuilder:validation:XValidation:rule="!has(self.labels) || !('nvidia.com/snapshot-job-uid' in self.labels)",message="labels must not set controller-owned label nvidia.com/snapshot-job-uid"
	PodSnapshotMetadata *PodSnapshotTemplateMetadata `json:"podSnapshotMetadata,omitempty"`

	// Members are the Pods to checkpoint together, 1 to 256 of them. A
	// member's position in the list is its rank, which every restore of the
	// group reuses, so the list is ordered: like the rest of the spec, the
	// order cannot change. The 256-member API limit is separate from the
	// size qualified for a release.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=256
	// +listType=atomic
	Members []PodGroupSnapshotMember `json:"members"`
}

// PodGroupSnapshotMember is one Pod of a PodGroupSnapshot.
// +kubebuilder:validation:XValidation:rule="has(self.source.podRef)",message="a member requires source.podRef"
// +kubebuilder:validation:XValidation:rule="!has(self.podSnapshotTemplate) || !has(self.podSnapshotTemplate.containers) || !has(self.source.podRef) || self.podSnapshotTemplate.containers.all(c, c.name in self.source.podRef.containers)",message="podSnapshotTemplate.containers must name containers in source.podRef.containers"
type PodGroupSnapshotMember struct {
	// ID names the member from checkpoint to restore: the PodGroupRestore
	// target with the same ID restores this member. It must be a DNS label.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	ID string `json:"id"`

	// Source identifies the Pod to checkpoint, as for a standalone
	// PodSnapshot. The Pod UID is optional. The controller records the Pod
	// it checked in status.members[].sourcePod and pins its UID in the member
	// PodSnapshot. A UID given here must match.
	// +kubebuilder:validation:Required
	Source PodSnapshotSource `json:"source"`

	// PodSnapshotTemplate holds the settings that this member's PodSnapshot
	// receives. A member without one gets the default settings of a
	// PodSnapshot. Settings never change the member's rank or its part in the
	// group's checkpoint and restore.
	// +optional
	PodSnapshotTemplate *PodGroupMemberTemplate `json:"podSnapshotTemplate,omitempty"`
}

// PodGroupMemberSourceMatches is the shared rule the operator and agent use to
// match a member's PodSnapshot or PodSnapshotContent. The name and containers
// must match the declaration, and the name and pinned UID must match the
// recorded source Pod. A member without a recorded source Pod cannot match.
func PodGroupMemberSourceMatches(declared PodReference, recorded *PodGroupMemberSourcePod, pinned PodReference) bool {
	return recorded != nil && recorded.UID != "" &&
		pinned.Name == declared.Name && pinned.Name == recorded.Name &&
		pinned.UID == recorded.UID && slices.Equal(pinned.Containers, declared.Containers)
}

// PodGroupMemberTemplate holds a member's container settings. Labels and
// annotations come from the group's podSnapshotMetadata. The controller also
// sets the PodSnapshot's name, owner reference, membership, and source with
// the Pod UID it checked. CheckpointRetryLimit applies only to standalone
// checkpoints. The agent makes at most one dump attempt per group member.
type PodGroupMemberTemplate struct {
	// Containers holds the settings of the member's checkpointed container,
	// matched by name to source.podRef.containers.
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=1
	Containers []ContainerSnapshotConfig `json:"containers,omitempty"`
}

// CheckpointPhase is a member's progress through the checkpoint of its
// PodGroupSnapshot. Checkpointed and Failed are final.
// +kubebuilder:validation:Enum=Pending;Admitted;Checkpointing;Checkpointed;Failed
type CheckpointPhase string

const (
	// CheckpointPhasePending means the member has not yet passed admission.
	CheckpointPhasePending CheckpointPhase = "Pending"
	// CheckpointPhaseAdmitted means the member passed admission and has its
	// PodSnapshot. The checkpoint commits only at the agents' admitted barrier.
	CheckpointPhaseAdmitted CheckpointPhase = "Admitted"
	// CheckpointPhaseCheckpointing means the member is being checkpointed.
	CheckpointPhaseCheckpointing CheckpointPhase = "Checkpointing"
	// CheckpointPhaseCheckpointed means the member's snapshot is complete.
	CheckpointPhaseCheckpointed CheckpointPhase = "Checkpointed"
	// CheckpointPhaseFailed means checkpointing the member failed; the member's
	// reason says why.
	CheckpointPhaseFailed CheckpointPhase = "Failed"
)

// PodGroupSnapshotMemberStatus is the observed state of one member. Its
// sourcePod, podSnapshot and startedAt are write-once, and its phase stops
// changing once final.
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.sourcePod) || (has(self.sourcePod) && self.sourcePod == oldSelf.sourcePod)",message="sourcePod is write-once"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.podSnapshot) || (has(self.podSnapshot) && self.podSnapshot == oldSelf.podSnapshot)",message="podSnapshot is write-once"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.startedAt) || (has(self.startedAt) && self.startedAt == oldSelf.startedAt)",message="startedAt is write-once"
// +kubebuilder:validation:XValidation:rule="!(oldSelf.phase in ['Checkpointed', 'Failed']) || self.phase == oldSelf.phase",message="Checkpointed and Failed are final phases"
type PodGroupSnapshotMemberStatus struct {
	// ID is the member's ID in spec.members.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	ID string `json:"id"`

	// Rank is the member's position in spec.members.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=255
	Rank int32 `json:"rank"`

	// SourcePod is the source Pod that admission checked, with its node.
	// The operator records it when binding the group content. Every member
	// PodSnapshot pins its UID. A member's PodSnapshot or content matches
	// the member only with that UID.
	// +optional
	SourcePod *PodGroupMemberSourcePod `json:"sourcePod,omitempty"`

	// PodSnapshot is the PodSnapshot that the PodGroupSnapshot owns for this
	// member.
	// +optional
	PodSnapshot *ObjectIdentity `json:"podSnapshot,omitempty"`

	// StartedAt is when Snapshot began changing the source Pod: the time of
	// the Started condition that the node agent sets on the member's
	// PodSnapshotContent before its first irreversible step. Absent means
	// Snapshot never changed the source Pod.
	// +optional
	StartedAt *metav1.Time `json:"startedAt,omitempty"`

	// Phase is the member's progress through the checkpoint.
	// +optional
	// +kubebuilder:default=Pending
	Phase CheckpointPhase `json:"phase,omitempty"`

	// Reason is a CamelCase word that explains the phase, such as
	// DeadlineExceeded for a Failed member.
	// +optional
	// +kubebuilder:validation:MaxLength=1024
	// +kubebuilder:validation:Pattern=`^[A-Za-z]([A-Za-z0-9_,:]*[A-Za-z0-9_])?$`
	Reason string `json:"reason,omitempty"`

	// Message explains the phase in at most 1024 characters.
	// Longer explanations belong in the group's conditions.
	// +optional
	// +kubebuilder:validation:MaxLength=1024
	Message string `json:"message,omitempty"`
}

// PodGroupMemberSourcePod is the source Pod that admission checked and its
// node. The operator records them together in one write-once field.
type PodGroupMemberSourcePod struct {
	ObjectIdentity `json:",inline"`

	// NodeName is the node the source Pod runs on.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	NodeName string `json:"nodeName"`
}

// PodGroupSnapshotStatus defines the observed state of PodGroupSnapshot. Only
// the operator writes it.
type PodGroupSnapshotStatus struct {
	// BoundGroupContentRef identifies the group snapshot's
	// PodGroupSnapshotContent by name and UID. The operator sets it once
	// before creating any member PodSnapshots, in the same status write as
	// each member's sourcePod.
	// +optional
	BoundGroupContentRef *ObjectIdentity `json:"boundGroupContentRef,omitempty"`

	// CheckpointedMembers counts members in phase Checkpointed. The operator
	// writes both counts in the same update as the member entries, which
	// remain the source of truth.
	// +optional
	CheckpointedMembers *int32 `json:"checkpointedMembers,omitempty"`
	// TotalMembers counts the members declared in spec.members.
	// +optional
	TotalMembers int32 `json:"totalMembers,omitempty"`

	// Members reports each member's progress, keyed by ID. An entry names a
	// member of spec.members and, once written, is never removed.
	// +optional
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=256
	// +listType=map
	// +listMapKey=id
	Members []PodGroupSnapshotMemberStatus `json:"members,omitempty"`

	// Conditions reflect the latest observations of the PodGroupSnapshot's
	// state. Types: Admitted, Ready, Failed.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Namespaced,shortName=podgroupsnap
// +kubebuilder:validation:XValidation:rule="size(self.metadata.name) <= 63",message="metadata.name must be no more than 63 characters because its PodGroupRestores carry it as a label value"
// +kubebuilder:validation:XValidation:rule="!has(self.status) || !has(self.status.members) || self.status.members.all(m, m.rank < size(self.spec.members) && self.spec.members[m.rank].id == m.id)",message="status.members rank must be the member's position in spec.members"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.status) || !has(oldSelf.status.members) || (has(self.status) && has(self.status.members) && oldSelf.status.members.all(o, self.status.members.exists(n, n.id == o.id)))",message="status.members entries cannot be removed"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.status) || !has(oldSelf.status.boundGroupContentRef) || (has(self.status) && has(self.status.boundGroupContentRef) && self.status.boundGroupContentRef == oldSelf.status.boundGroupContentRef)",message="status.boundGroupContentRef is write-once"
// +kubebuilder:printcolumn:name="Checkpointed",type=integer,JSONPath=".status.checkpointedMembers"
// +kubebuilder:printcolumn:name="Members",type=integer,JSONPath=".status.totalMembers"
// +kubebuilder:printcolumn:name="Ready",type="string",JSONPath=".status.conditions[?(@.type=='Ready')].status",description="Ready condition"
// +kubebuilder:printcolumn:name="Reason",type="string",JSONPath=".status.conditions[?(@.type=='Failed')].reason",description="Failure reason"
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp"

// PodGroupSnapshot checkpoints a fixed group of cooperating Pods together, so
// that a PodGroupRestore can restore them together. It owns one PodSnapshot
// per member, so each member's snapshot is stored and cleaned up like a
// standalone one.
//
// Delete a PodGroupSnapshot in the background, which is the default. Foreground
// deletion removes the member PodSnapshots before the group, while agents may
// still be checkpointing their source Pods.
//
// No conversion: this type exists only in v1alpha1 (no other API version), so
// it is not part of any conversion scheme.
type PodGroupSnapshot struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// +kubebuilder:validation:Required
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="spec is immutable"
	Spec   PodGroupSnapshotSpec   `json:"spec"`
	Status PodGroupSnapshotStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// PodGroupSnapshotList contains a list of PodGroupSnapshot.
type PodGroupSnapshotList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []PodGroupSnapshot `json:"items"`
}
