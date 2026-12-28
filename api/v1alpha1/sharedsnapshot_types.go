// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// SharedSnapshotSpec names one snapshot and the namespaces that can use it.
// +kubebuilder:validation:XValidation:rule="has(self.containers) == has(oldSelf.containers) && (!has(self.containers) || self.containers == oldSelf.containers)",message="containers is immutable"
// +kubebuilder:validation:XValidation:rule="!has(self.containers) || has(self.source.storage)",message="containers is allowed only with source.storage"
// +kubebuilder:validation:XValidation:rule="!has(self.containers) || !has(self.source.storage) || self.containers.all(c, self.source.storage.artifacts.exists(a, a.containerName == c.name))",message="containers must name containers in source.storage.artifacts"
// +kubebuilder:validation:XValidation:rule="!has(self.containers) || self.containers.all(c, !has(c.checkpointReadinessProbe))",message="checkpointReadinessProbe is not allowed in containers: a SharedSnapshot does not checkpoint a pod"
type SharedSnapshotSpec struct {
	// AllowedNamespaces says which namespaces can bind a PodSnapshot to this
	// snapshot. A change applies to later bindings. A PodSnapshot that is
	// already bound keeps its binding.
	// +kubebuilder:validation:Required
	AllowedNamespaces AllowedNamespaces `json:"allowedNamespaces"`

	// Source names the snapshot.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="source is immutable"
	Source SharedSnapshotSource `json:"source"`

	// Containers holds the settings that a restore applies, matched by name to
	// source.storage.artifacts. checkpointReadinessProbe is not allowed: a
	// SharedSnapshot does not checkpoint a pod. A snapshot that is shared from
	// a PodSnapshot keeps the settings saved with it.
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=1
	Containers []ContainerSnapshotConfig `json:"containers,omitempty"`
}

// SharedSnapshotSource names a snapshot in one of two ways.
// +kubebuilder:validation:XValidation:rule="has(self.podSnapshotRef) != has(self.storage)",message="exactly one of podSnapshotRef and storage is required"
type SharedSnapshotSource struct {
	// PodSnapshotRef names a PodSnapshot of this cluster. The operator resolves
	// it once to the content that the PodSnapshot is bound to.
	// +optional
	PodSnapshotRef *SharedPodSnapshotReference `json:"podSnapshotRef,omitempty"`

	// Storage gives the location of a snapshot that this cluster has no object
	// for, such as one that another cluster took.
	// +optional
	Storage *SharedSnapshotStorageSource `json:"storage,omitempty"`
}

// SharedPodSnapshotReference names a PodSnapshot in any namespace.
type SharedPodSnapshotReference struct {
	// Namespace of the PodSnapshot.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Namespace string `json:"namespace"`

	// Name of the PodSnapshot.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`
	Name string `json:"name"`
}

// SharedSnapshotStorageSource is the location of a snapshot in a store.
type SharedSnapshotStorageSource struct {
	// SnapshotStoreName is the SnapshotStore of this cluster that points at the
	// location of the snapshot. Empty means the default store.
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^([a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*)?$`
	// +optional
	SnapshotStoreName string `json:"snapshotStoreName,omitempty"`

	// Artifacts are the artifact handles of the snapshot, copied from
	// status.storage.artifacts of the PodSnapshotContent in the cluster that
	// took it. v1alpha1 supports exactly one container.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=1
	// +listType=map
	// +listMapKey=containerName
	Artifacts []PublishedContainerArtifact `json:"artifacts"`
}

// SharedSnapshotStatus is the observed state of a SharedSnapshot.
type SharedSnapshotStatus struct {
	// ContentName is the PodSnapshotContent that this object resolves to.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +optional
	ContentName string `json:"contentName,omitempty"`

	// Conditions report the state of the object. Ready says whether a
	// PodSnapshot can bind through it.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster,shortName=sharedsnap
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.status) || !has(oldSelf.status.contentName) || (has(self.status) && has(self.status.contentName) && self.status.contentName == oldSelf.status.contentName)",message="status.contentName is write-once"
// +kubebuilder:printcolumn:name="Content",type="string",JSONPath=".status.contentName",description="PodSnapshotContent of the snapshot"
// +kubebuilder:printcolumn:name="Ready",type="string",JSONPath=".status.conditions[?(@.type=='Ready')].status",description="Ready condition"
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp"

// SharedSnapshot opens one snapshot to a set of namespaces. A PodSnapshot in
// one of them names the SharedSnapshot as its source and restores from it.
type SharedSnapshot struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// +kubebuilder:validation:Required
	Spec   SharedSnapshotSpec   `json:"spec"`
	Status SharedSnapshotStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// SharedSnapshotList contains a list of SharedSnapshot.
type SharedSnapshotList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []SharedSnapshot `json:"items"`
}
