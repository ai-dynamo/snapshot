// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// PodGroupRestoreSpec is written by the operator when it creates the attempt,
// at its group's first Pod, and never changes.
// +kubebuilder:validation:XValidation:rule="!has(self.selector.matchExpressions) || size(self.selector.matchExpressions) == 0",message="selector must use matchLabels only"
// +kubebuilder:validation:XValidation:rule="has(self.selector.matchLabels) && size(self.selector.matchLabels) > 0",message="selector must hold the group key"
type PodGroupRestoreSpec struct {
	// SnapshotRef names the PodGroupSnapshot by name and UID in this namespace.
	// +kubebuilder:validation:Required
	SnapshotRef ObjectIdentity `json:"snapshotRef"`
	// Selector holds the group key in matchLabels. It lists candidate Pods; a
	// Pod belongs to the attempt only when its own group key equals
	// matchLabels exactly.
	// +kubebuilder:validation:Required
	Selector metav1.LabelSelector `json:"selector"`
	// FormationTimeoutSeconds bounds formation, counted from
	// status.formationStartTime, to at most a day; the operator sets it from
	// its configuration.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=86400
	// +kubebuilder:validation:Required
	FormationTimeoutSeconds int64 `json:"formationTimeoutSeconds"`
	// DeadlineSeconds bounds the restore, counted from status.formedTime, to
	// at most a day, PodGroupMaxDeadlineSeconds; the operator sets it from its
	// configuration.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=86400
	// +kubebuilder:validation:Required
	DeadlineSeconds int64 `json:"deadlineSeconds"`
}

// RestorePhase is a member's progress through a PodGroupRestore. Released and
// Failed are final.
// +kubebuilder:validation:Enum=Pending;Admitted;Restoring;Released;Failed
type RestorePhase string

const (
	// RestorePhasePending means the member has not yet passed admission.
	RestorePhasePending RestorePhase = "Pending"
	// RestorePhaseAdmitted means the member passed admission, and its target is
	// claimed and pinned. The restore commits only at the agents' admitted
	// barrier.
	RestorePhaseAdmitted RestorePhase = "Admitted"
	// RestorePhaseRestoring means the member's processes are being restored.
	RestorePhaseRestoring RestorePhase = "Restoring"
	// RestorePhaseReleased means the member reached its release point, its
	// restore-complete, and any postRestore notification has also succeeded.
	RestorePhaseReleased RestorePhase = "Released"
	// RestorePhaseFailed means the member's restore failed; the member's reason
	// says why.
	RestorePhaseFailed RestorePhase = "Failed"
)

// PodGroupRestorePod records a Pod that matched the attempt while it was
// unfinished, before the operator claims it. ContainerMappings is written
// once, when the Pod passes the Pod contract check, and is absent until then;
// Claimed reports what the operator last observed and authorizes nothing.
// +kubebuilder:validation:XValidation:rule="self.name == oldSelf.name && self.memberID == oldSelf.memberID",message="a recorded Pod's identity is immutable"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.containerMappings) || (has(self.containerMappings) && self.containerMappings == oldSelf.containerMappings)",message="a recorded mapping is immutable"
type PodGroupRestorePod struct {
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`
	// +kubebuilder:validation:Required
	Name string `json:"name"`
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=128
	// +kubebuilder:validation:Type=string
	// +kubebuilder:validation:Required
	UID types.UID `json:"uid"`
	// MemberID is the value of the Pod's own member label.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +kubebuilder:validation:Required
	MemberID string `json:"memberID"`
	// ContainerMappings is keyed by source, so each container in the snapshot has
	// exactly one destination, because a member is one rank. Its cap of one
	// entry limits sources, like PodReference.Containers. It is omitted, never
	// empty, while the mapping isn't validated.
	// +optional
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=1
	// +listType=map
	// +listMapKey=source
	ContainerMappings []PodGroupRestoreContainerMapping `json:"containerMappings,omitempty"`
	// +optional
	Claimed bool `json:"claimed,omitempty"`
}

// +kubebuilder:validation:XValidation:rule="self.pod == oldSelf.pod && self.containerMappings == oldSelf.containerMappings",message="a member's binding is immutable"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.nodeName) || (has(self.nodeName) && self.nodeName == oldSelf.nodeName)",message="nodeName is write-once"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.containers) || (has(self.containers) && self.containers == oldSelf.containers)",message="containers is write-once"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.targetPodIP) || (has(self.targetPodIP) && self.targetPodIP == oldSelf.targetPodIP)",message="targetPodIP is write-once"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.startedAt) || (has(self.startedAt) && self.startedAt == oldSelf.startedAt)",message="startedAt is write-once"
// +kubebuilder:validation:XValidation:rule="!(oldSelf.phase in ['Released', 'Failed']) || self.phase == oldSelf.phase",message="Released and Failed are final phases"
type PodGroupRestoreMemberStatus struct {
	// ID is a member ID that the group content declares, whose rank this
	// member takes.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +kubebuilder:validation:Required
	ID string `json:"id"`
	// Pod and ContainerMappings are the member's binding, copied at formation
	// from its status.pods entry and never resolved again.
	// +kubebuilder:validation:Required
	Pod ObjectIdentity `json:"pod"`
	// ContainerMappings has one entry per checkpointed container, capped at
	// one like PodReference.Containers. Each source has one destination
	// because a member is one rank.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=1
	// +listType=map
	// +listMapKey=source
	// +kubebuilder:validation:Required
	ContainerMappings []PodGroupRestoreContainerMapping `json:"containerMappings"`
	// NodeName, Containers, and TargetPodIP are pinned by the operator from
	// the Pod's status when it records the member Admitted.
	// +optional
	// +kubebuilder:validation:MaxLength=253
	NodeName string `json:"nodeName,omitempty"`
	// Containers are the restore Pod's destination containers, with the ID
	// each had at admission. Capped at one entry, like the mappings.
	// +optional
	// +kubebuilder:validation:MaxItems=1
	// +listType=map
	// +listMapKey=name
	Containers []PodGroupRestoreContainerStatus `json:"containers,omitempty"`
	// +optional
	// +kubebuilder:validation:MaxLength=15
	// +kubebuilder:validation:Format=ipv4
	TargetPodIP string `json:"targetPodIP,omitempty"`
	// StartedAt is the lastTransitionTime of the restore Pod's
	// nvidia.com/RestoreStarted condition, which the agent sets before the
	// member's first irreversible step. Absent means no restore start was
	// recorded; a failed attempt may still have ended the destination.
	// +optional
	StartedAt *metav1.Time `json:"startedAt,omitempty"`
	// +optional
	// +kubebuilder:default=Pending
	Phase RestorePhase `json:"phase,omitempty"`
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

// PodGroupRestoreContainerMapping maps a member's checkpointed container to
// the restore Pod's container that receives its processes.
type PodGroupRestoreContainerMapping struct {
	// Source is the member's checkpointed container.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Source string `json:"source"`

	// Destination is the restore Pod's container that receives the processes.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Destination string `json:"destination"`
}

// PodGroupRestoreContainerStatus pins one destination container of a restore
// Pod.
type PodGroupRestoreContainerStatus struct {
	// Name is the destination selected by the member's container mapping.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Name string `json:"name"`

	// ContainerID is the container's runtime ID at admission.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=1024
	ContainerID string `json:"containerID"`
}

// +kubebuilder:validation:XValidation:rule="!has(oldSelf.formationStartTime) || (has(self.formationStartTime) && self.formationStartTime == oldSelf.formationStartTime)",message="formationStartTime is write-once"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.formedTime) || (has(self.formedTime) && self.formedTime == oldSelf.formedTime)",message="formedTime is write-once"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.groupContentRef) || (has(self.groupContentRef) && self.groupContentRef == oldSelf.groupContentRef)",message="groupContentRef is write-once"
// +kubebuilder:validation:XValidation:rule="has(self.members) == has(self.formedTime) && has(self.members) == has(self.groupContentRef)",message="members, formedTime and groupContentRef are written together, at formation"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.members) || (has(self.members) && size(self.members) == size(oldSelf.members) && oldSelf.members.all(o, self.members.exists(n, n.id == o.id)))",message="members are written once, at formation"
type PodGroupRestoreStatus struct {
	// FormationStartTime is written once, from the operator's clock, when it
	// first sees a recorded Pod with a node; the formation timeout counts
	// from it.
	// +optional
	FormationStartTime *metav1.Time `json:"formationStartTime,omitempty"`
	// FormedTime is written once, at formation; the restore deadline counts
	// from it.
	// +optional
	FormedTime *metav1.Time `json:"formedTime,omitempty"`
	// GroupContentRef is the PodGroupSnapshotContent that the snapshot was
	// bound to at formation; members and ranks come from it.
	// +optional
	GroupContentRef *ObjectIdentity `json:"groupContentRef,omitempty"`
	// JoinedMembers counts declared members with a live claimed Pod during
	// formation. After formation it counts the fixed membership. The three
	// counters only report progress and keep their values after the attempt ends.
	// +optional
	JoinedMembers *int32 `json:"joinedMembers,omitempty"`
	// ReleasedMembers counts members in phase Released.
	// +optional
	ReleasedMembers *int32 `json:"releasedMembers,omitempty"`
	// TotalMembers counts the members declared by the group snapshot.
	// +optional
	TotalMembers int32 `json:"totalMembers,omitempty"`
	// Pods records at most 512 matching Pods while the attempt is unfinished.
	// The list has room for duplicates and replacements. The operator prunes
	// an entry when the API server confirms its Pod is gone. Once all recorded
	// Pods are gone, the operator deletes a finished attempt or one abandoned
	// before its formation clock started.
	// +optional
	// +kubebuilder:validation:MaxItems=512
	// +listType=map
	// +listMapKey=uid
	Pods []PodGroupRestorePod `json:"pods,omitempty"`
	// Members are written once, at formation, one per declared member ID;
	// their pins and progress keep updating.
	// +optional
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=256
	// +listType=map
	// +listMapKey=id
	Members []PodGroupRestoreMemberStatus `json:"members,omitempty"`
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// PodGroupRestore represents one restore attempt for a group.
// The operator creates it without an owner reference when the first Pod with
// a valid declaration names an existing snapshot. Its name combines the
// snapshot's name with at least 80 bits of a hash of the snapshot UID and
// group key. Once all recorded Pods are gone, the operator deletes a finished
// attempt or one abandoned before its formation clock started.
//
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Namespaced,shortName=podgrouprestore
// +kubebuilder:printcolumn:name="Joined",type=integer,JSONPath=`.status.joinedMembers`
// +kubebuilder:printcolumn:name="Released",type=integer,JSONPath=`.status.releasedMembers`
// +kubebuilder:printcolumn:name="Members",type=integer,JSONPath=`.status.totalMembers`
// +kubebuilder:printcolumn:name="Formed",type=string,JSONPath=`.status.conditions[?(@.type=="Formed")].reason`
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="Reason",type=string,JSONPath=`.status.conditions[?(@.type=="Failed")].reason`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.status) || !has(oldSelf.status.formationStartTime) || (has(self.status) && has(self.status.formationStartTime))",message="status.formationStartTime cannot be removed"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.status) || !has(oldSelf.status.formedTime) || (has(self.status) && has(self.status.formedTime) && has(self.status.groupContentRef))",message="status.formedTime and status.groupContentRef cannot be removed"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.status) || !has(oldSelf.status.members) || (has(self.status) && has(self.status.members))",message="status.members cannot be removed"
type PodGroupRestore struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="spec is immutable"
	// +kubebuilder:validation:Required
	Spec PodGroupRestoreSpec `json:"spec"`
	// +optional
	Status PodGroupRestoreStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
// PodGroupRestoreList contains a list of PodGroupRestore.
type PodGroupRestoreList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []PodGroupRestore `json:"items"`
}
