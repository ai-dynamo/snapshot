// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

// PodGroupSnapshotContentMember identifies a member of the group in rank order.
type PodGroupSnapshotContentMember struct {
	// ID is a declared member ID; its position in the list is its rank.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +kubebuilder:validation:Required
	ID string `json:"id"`
}

// PodGroupSnapshotContentSpec declares the group membership and is immutable.
//
// +kubebuilder:validation:XValidation:rule="self.members.all(m, self.members.exists_one(n, n.id == m.id))",message="member IDs must be unique"
type PodGroupSnapshotContentSpec struct {
	// Members in rank order, copied from the capturing PodGroupSnapshot.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=256
	// +listType=atomic
	// +kubebuilder:validation:Required
	Members []PodGroupSnapshotContentMember `json:"members"`
}

// PodGroupSnapshotContentMemberStatus binds one declared member to its content.
//
// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="a bound member is immutable"
type PodGroupSnapshotContentMemberStatus struct {
	// ID is the member's ID in spec.members.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Required
	ID string `json:"id"`
	// Content is the member's PodSnapshotContent, bound once: the operator
	// reaches it through the capturing request's own member PodSnapshot and
	// checks each back-reference before writing it.
	// +kubebuilder:validation:Required
	Content ObjectIdentity `json:"content"`
}

// PodGroupSnapshotContentStatus records member bindings and readiness.
type PodGroupSnapshotContentStatus struct {
	// Members holds the bindings for declared members. A binding is permanent.
	// +optional
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=256
	// +kubebuilder:validation:XValidation:rule="oldSelf.all(o, self.exists(n, n.id == o.id))",message="bound members cannot be removed"
	// +listType=map
	// +listMapKey=id
	Members []PodGroupSnapshotContentMemberStatus `json:"members,omitempty"`
	// Conditions reports the record's readiness.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// PodGroupSnapshotContent records one captured group: which member contents,
// with which IDs and ranks, must be restored together. The operator creates it
// when capture starts, before any member, named
// podgroupsnapshotcontent-<PodGroupSnapshot UID>, and is the only writer of its
// status. It holds no reference back to a request.
//
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster,shortName=podgroupsnapcontent
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:validation:XValidation:rule="!has(self.status) || !has(self.status.members) || self.status.members.all(m, self.spec.members.exists(d, d.id == m.id))",message="status must refer to declared members"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.status) || !has(oldSelf.status.members) || (has(self.status) && has(self.status.members))",message="bound members cannot be removed"
type PodGroupSnapshotContent struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="spec is immutable"
	// +kubebuilder:validation:Required
	Spec PodGroupSnapshotContentSpec `json:"spec"`
	// +optional
	Status PodGroupSnapshotContentStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// PodGroupSnapshotContentList contains a list of PodGroupSnapshotContent.
type PodGroupSnapshotContentList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []PodGroupSnapshotContent `json:"items"`
}
