// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// IsPodSnapshotContentSucceeded reports whether the PodSnapshotContent's Ready condition is True.
func IsPodSnapshotContentSucceeded(c *PodSnapshotContent) bool {
	return meta.IsStatusConditionTrue(c.Status.Conditions, PodSnapshotConditionReady)
}

// IsPodSnapshotContentFailed reports whether the PodSnapshotContent's Failed condition is True.
func IsPodSnapshotContentFailed(c *PodSnapshotContent) bool {
	return meta.IsStatusConditionTrue(c.Status.Conditions, PodSnapshotConditionFailed)
}

// PodSnapshotContentSpec defines the desired state of PodSnapshotContent. It is
// populated by the PodSnapshotReconciler (operator) at creation time and is
// immutable thereafter.
// +kubebuilder:validation:XValidation:rule="!has(self.containers) || self.containers.all(c, c.name in self.source.podRef.containers)",message="containers must name containers in source.podRef.containers"
type PodSnapshotContentSpec struct {
	// PodSnapshotRef is the back-pointer to the bound PodSnapshot. It may span
	// namespaces because PodSnapshotContent is cluster-scoped.
	// +kubebuilder:validation:Required
	PodSnapshotRef PodSnapshotReference `json:"snapshotRef"`

	// Source describes what to checkpoint: the source pod and the node it runs on.
	// +kubebuilder:validation:Required
	Source PodSnapshotContentSource `json:"source"`

	// Storage binds this content to one configured store. Omitted on legacy
	// content; the producer will start writing it with artifact-flow integration.
	// Like the rest of spec it cannot be added, removed or changed after creation.
	// +optional
	Storage *CheckpointStorageBinding `json:"storage,omitempty"`

	// CheckpointRetryLimit is the PodSnapshot's retry limit, copied here when the
	// content is created.
	// Unset means the request expressed no preference and the agent's cluster-wide
	// default applies, which is distinct from an explicit 0.
	// +optional
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=10
	CheckpointRetryLimit *int32 `json:"checkpointRetryLimit,omitempty"`

	// Containers is the PodSnapshot's container settings, with defaults
	// applied, saved at creation. Every restore of this snapshot uses them,
	// even if the PodSnapshot or SnapshotJob that asked for it changes or is
	// gone.
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=1
	Containers []ContainerSnapshotConfig `json:"containers,omitempty"`

	// PodGroup identifies the member in its PodGroupSnapshotContent. A member
	// is checkpointed and restored only with its group.
	// The PodSnapshot controller copies this field unchanged from the bound
	// PodSnapshot.
	// +optional
	PodGroup *PodGroupSnapshotMembership `json:"podGroup,omitempty"`
}

// PodSnapshotReference is a cross-namespace reference to a PodSnapshot.
type PodSnapshotReference struct {
	// Namespace of the referenced PodSnapshot.
	// +kubebuilder:validation:Required
	Namespace string `json:"namespace"`

	// Name of the referenced PodSnapshot.
	// +kubebuilder:validation:Required
	Name string `json:"name"`

	// UID of the referenced PodSnapshot, recorded at binding time to detect a
	// stale reference after a delete and recreate.
	// +optional
	UID types.UID `json:"uid,omitempty"`
}

// PodSnapshotContentSource is the immutable source descriptor: what to dump
// (PodRef) and where it runs (NodeName).
type PodSnapshotContentSource struct {
	// PodRef identifies the pod to dump. Its UID guards against dumping a
	// same-named recreation of the pod.
	// +kubebuilder:validation:Required
	PodRef PodReference `json:"podRef"`

	// NodeName is the node the source pod runs on, denormalized from the live
	// pod so it travels with PodRef as one immutable unit and selects the node
	// agent that performs the dump.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	NodeName string `json:"nodeName"`

	// NodeUID identifies the node incarnation that hosted the source Pod. It is
	// recorded for SnapshotJob non-target artifact cleanup so a same-named
	// replacement node cannot attest that the original containers stopped.
	// +optional
	NodeUID types.UID `json:"nodeUID,omitempty"`
}

// NonTargetArtifactContainerTermination identifies one declared non-target
// container that the source node agent observed as stopped.
type NonTargetArtifactContainerTermination struct {
	// Name is the container name from the source Pod.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Name string `json:"name"`

	// ContainerID is the exact runtime container identity checked by the node
	// agent. It includes the runtime scheme reported in Pod status.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=1024
	ContainerID string `json:"containerID"`
}

// NonTargetArtifactTermination is durable node-agent evidence that every
// declared non-target artifact container in one source Pod stopped.
type NonTargetArtifactTermination struct {
	// SourcePodUID binds the evidence to the immutable source Pod.
	SourcePodUID types.UID `json:"sourcePodUID"`

	// SourceNodeUID binds the evidence to the node incarnation whose container
	// runtime the agent queried.
	SourceNodeUID types.UID `json:"sourceNodeUID"`

	// Containers records every declared non-target artifact container and the
	// exact runtime identity that the node agent observed as stopped.
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MinItems=1
	Containers []NonTargetArtifactContainerTermination `json:"containers"`

	// ObservedAt is when the source node agent completed the runtime checks.
	ObservedAt metav1.Time `json:"observedAt"`
}

// PodSnapshotContentStatus defines the observed state of PodSnapshotContent.
type PodSnapshotContentStatus struct {
	// Conditions reflect the latest observations of the PodSnapshotContent's state.
	// Standard types are Ready and Failed.
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// StartedContainerID is the runtime ID of the container the checkpoint
	// started on, as reported in the source Pod status. The agent writes it
	// with Started, and it never changes afterwards. An agent that restarted
	// stops only this container.
	// +optional
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=1024
	StartedContainerID string `json:"startedContainerID,omitempty"`

	// NonTargetArtifactsStopped is write-once evidence from the source node
	// agent that every declared non-target artifact container stopped. Cleanup
	// fails closed when this evidence is absent or does not match the immutable
	// source Pod and node identities.
	// +optional
	NonTargetArtifactsStopped *NonTargetArtifactTermination `json:"nonTargetArtifactsStopped,omitempty"`

	// Source publishes where the snapshot was taken, written when the content
	// goes Ready.
	// +optional
	Source *CheckpointSource `json:"source,omitempty"`

	// Storage records confirmed per-container publications. Existing filesystem
	// callers leave this absent; its presence does not replace Ready/Failed.
	// +optional
	Storage *CheckpointStorageStatus `json:"storage,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster,shortName=podsnapcontent
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.status) || !has(oldSelf.status.startedContainerID) || (has(self.status) && has(self.status.startedContainerID) && self.status.startedContainerID == oldSelf.status.startedContainerID)",message="status.startedContainerID is write-once"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.status) || !has(oldSelf.status.nonTargetArtifactsStopped) || (has(self.status) && has(self.status.nonTargetArtifactsStopped) && self.status.nonTargetArtifactsStopped == oldSelf.status.nonTargetArtifactsStopped)",message="status.nonTargetArtifactsStopped is write-once"
// +kubebuilder:validation:XValidation:rule="!has(self.status) || !has(self.status.nonTargetArtifactsStopped) || (has(self.spec.source.podRef.uid) && has(self.spec.source.nodeUID) && self.spec.source.podRef.uid != '' && self.spec.source.nodeUID != '' && self.status.nonTargetArtifactsStopped.sourcePodUID == self.spec.source.podRef.uid && self.status.nonTargetArtifactsStopped.sourceNodeUID == self.spec.source.nodeUID)",message="non-target artifact termination evidence must match the source Pod and node"
// +kubebuilder:validation:XValidation:rule="!has(self.status) || !has(self.status.storage) || has(self.spec.storage)",message="publication descriptors require a storage binding"
// +kubebuilder:validation:XValidation:rule="!has(self.status) || !has(self.status.storage) || self.status.storage.artifacts.all(a, self.spec.source.podRef.containers.exists(c, c == a.containerName))",message="publication descriptors must name checkpointed containers"
// +kubebuilder:printcolumn:name="PodSnapshot",type="string",JSONPath=".spec.snapshotRef.name",description="Bound PodSnapshot"
// +kubebuilder:printcolumn:name="Namespace",type="string",JSONPath=".spec.snapshotRef.namespace",description="PodSnapshot namespace"
// +kubebuilder:printcolumn:name="Ready",type="string",JSONPath=".status.conditions[?(@.type=='Ready')].status",description="Ready condition"
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp"

// PodSnapshotContent is the Schema for the snapshotcontents API. It is the
// cluster-scoped record of one container's snapshot.
//
// No conversion: this type exists only in v1alpha1 (no other API version), so it
// is not part of any conversion scheme.
type PodSnapshotContent struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// +kubebuilder:validation:Required
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="spec is immutable"
	Spec   PodSnapshotContentSpec   `json:"spec,omitempty"`
	Status PodSnapshotContentStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// PodSnapshotContentList contains a list of PodSnapshotContent.
type PodSnapshotContentList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []PodSnapshotContent `json:"items"`
}
