// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// SnapshotCachePolicySpec selects snapshots and the nodes that hold a local
// copy of each.
type SnapshotCachePolicySpec struct {
	// NodeSelector lists Node labels. A node must have every label. Absent,
	// the policy selects every node.
	// +optional
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`

	// Snapshots selects the PodSnapshot objects.
	// +kubebuilder:validation:MinItems=1
	// +listType=atomic
	Snapshots []CachePolicySnapshot `json:"snapshots"`
}

// CachePolicySnapshot selects the PodSnapshot objects of one namespace: one
// by name, some by label, or all of them.
// +kubebuilder:validation:XValidation:rule="!has(self.name) || !has(self.selector)",message="name and selector cannot be set together"
type CachePolicySnapshot struct {
	// Namespace is the namespace of the PodSnapshot.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	Namespace string `json:"namespace"`

	// Name is the name of one PodSnapshot.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +optional
	Name string `json:"name,omitempty"`

	// Selector lists PodSnapshot labels. The entry selects the snapshots in
	// the namespace that have every label, including later ones.
	// +kubebuilder:validation:MinProperties=1
	// +optional
	Selector map[string]string `json:"selector,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Cluster
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp"

// SnapshotCachePolicy names snapshots and the nodes that hold a local copy of
// them. It has no status: the SnapshotNodeCache objects show what it selected.
type SnapshotCachePolicy struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// +kubebuilder:validation:Required
	Spec SnapshotCachePolicySpec `json:"spec"`
}

// +kubebuilder:object:root=true

// SnapshotCachePolicyList contains a list of SnapshotCachePolicy.
type SnapshotCachePolicyList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []SnapshotCachePolicy `json:"items"`
}
