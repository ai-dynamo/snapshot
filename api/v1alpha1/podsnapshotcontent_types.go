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

// IsImported reports whether the content describes a snapshot that this cluster
// did not checkpoint. Such content has no source pod and no PodSnapshot that
// asked for it.
func (c *PodSnapshotContent) IsImported() bool {
	return c.Spec.Source == nil
}

// IsCheckpointOf reports whether the content records the PodSnapshot as the
// one that asked for the checkpoint. It compares spec.snapshotRef by namespace,
// name, and UID.
func (c *PodSnapshotContent) IsCheckpointOf(snap *PodSnapshot) bool {
	ref := c.Spec.PodSnapshotRef
	return ref != nil && snap.UID != "" &&
		ref.Namespace == snap.Namespace && ref.Name == snap.Name && ref.UID == snap.UID
}

// ListsPodSnapshot reports whether status.boundPodSnapshots names the
// PodSnapshot by namespace, name, and UID.
func (c *PodSnapshotContent) ListsPodSnapshot(snap *PodSnapshot) bool {
	if snap.UID == "" {
		return false
	}
	for _, bound := range c.Status.BoundPodSnapshots {
		if bound.UID == snap.UID && bound.Namespace == snap.Namespace && bound.Name == snap.Name {
			return true
		}
	}
	return false
}

// AdmitsPodSnapshot reports whether the PodSnapshot can use the content. The
// operator and the agent share this check. status.boundPodSnapshots decides.
// Content from before the list existed has an empty list until the operator
// fills it. For such content, the PodSnapshot that asked for the checkpoint is
// admitted.
func (c *PodSnapshotContent) AdmitsPodSnapshot(snap *PodSnapshot) bool {
	if len(c.Status.BoundPodSnapshots) == 0 {
		return c.IsCheckpointOf(snap)
	}
	return c.ListsPodSnapshot(snap)
}

// PodSnapshotContentSpec defines the desired state of PodSnapshotContent. The
// operator writes it at creation and it is immutable thereafter.
// +kubebuilder:validation:XValidation:rule="has(self.snapshotRef) == has(self.source)",message="snapshotRef and source are set together"
// +kubebuilder:validation:XValidation:rule="has(self.source) || (has(self.storage) && has(self.storage.snapshotStoreName) && has(self.storage.reclaimPolicy) && self.storage.reclaimPolicy == 'Retain')",message="content with no source requires storage with snapshotStoreName and reclaimPolicy Retain"
// +kubebuilder:validation:XValidation:rule="has(self.source) || (!has(self.podGroup) && !has(self.checkpointRetryLimit))",message="podGroup and checkpointRetryLimit require a source"
// +kubebuilder:validation:XValidation:rule="!has(self.containers) || !has(self.source) || self.containers.all(c, c.name in self.source.podRef.containers)",message="containers must name containers in source.podRef.containers"
type PodSnapshotContentSpec struct {
	// PodSnapshotRef is the PodSnapshot that asked for the checkpoint. It may
	// span namespaces because PodSnapshotContent is cluster-scoped. It is
	// absent on imported content.
	// +optional
	PodSnapshotRef *PodSnapshotReference `json:"snapshotRef,omitempty"`

	// Source describes what to checkpoint: the source pod and the node it runs
	// on. It is absent on imported content.
	// +optional
	Source *PodSnapshotContentSource `json:"source,omitempty"`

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

	// Source publishes where the snapshot was taken, written when the content
	// goes Ready.
	// +optional
	Source *CheckpointSource `json:"source,omitempty"`

	// Storage records confirmed per-container publications. Existing filesystem
	// callers leave this absent; its presence does not replace Ready/Failed.
	// +optional
	Storage *CheckpointStorageStatus `json:"storage,omitempty"`

	// BoundPodSnapshots lists the PodSnapshots that can restore from this
	// content. Only the operator writes it.
	// +optional
	// +listType=map
	// +listMapKey=uid
	// +kubebuilder:validation:MaxItems=64
	BoundPodSnapshots []BoundPodSnapshot `json:"boundPodSnapshots,omitempty"`

	// SharedSnapshots lists the SharedSnapshots that resolve to this content.
	// Only the operator writes it.
	// +optional
	// +listType=map
	// +listMapKey=uid
	// +kubebuilder:validation:MaxItems=64
	SharedSnapshots []BoundSharedSnapshot `json:"sharedSnapshots,omitempty"`
}

// BoundPodSnapshot identifies one PodSnapshot that is bound to a content.
// +kubebuilder:validation:XValidation:rule="size(self.uid) > 0",message="uid is required"
type BoundPodSnapshot struct {
	// Namespace of the PodSnapshot.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	Namespace string `json:"namespace"`

	// Name of the PodSnapshot.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name"`

	// UID of the PodSnapshot. A PodSnapshot that is created again with the
	// same name is not this entry.
	// +kubebuilder:validation:Required
	UID types.UID `json:"uid"`
}

// BoundSharedSnapshot identifies one SharedSnapshot that resolves to a content.
// +kubebuilder:validation:XValidation:rule="size(self.uid) > 0",message="uid is required"
type BoundSharedSnapshot struct {
	// Name of the SharedSnapshot.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name"`

	// UID of the SharedSnapshot.
	// +kubebuilder:validation:Required
	UID types.UID `json:"uid"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster,shortName=podsnapcontent
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.status) || !has(oldSelf.status.startedContainerID) || (has(self.status) && has(self.status.startedContainerID) && self.status.startedContainerID == oldSelf.status.startedContainerID)",message="status.startedContainerID is write-once"
// +kubebuilder:validation:XValidation:rule="!has(self.status) || !has(self.status.storage) || has(self.spec.storage)",message="publication descriptors require a storage binding"
// +kubebuilder:validation:XValidation:rule="!has(self.status) || !has(self.status.storage) || !has(self.spec.source) || self.status.storage.artifacts.all(a, self.spec.source.podRef.containers.exists(c, c == a.containerName))",message="publication descriptors must name checkpointed containers"
// +kubebuilder:validation:XValidation:rule="has(self.spec.source) || !has(self.spec.containers) || !has(self.status) || !has(self.status.storage) || self.spec.containers.all(c, self.status.storage.artifacts.exists(a, a.containerName == c.name))",message="containers of imported content must name containers in status.storage.artifacts"
// +kubebuilder:printcolumn:name="PodSnapshot",type="string",JSONPath=".spec.snapshotRef.name",description="PodSnapshot that took the checkpoint"
// +kubebuilder:printcolumn:name="Namespace",type="string",JSONPath=".spec.snapshotRef.namespace",description="Namespace of that PodSnapshot"
// +kubebuilder:printcolumn:name="Store",type="string",JSONPath=".spec.storage.snapshotStoreName",description="SnapshotStore of the content"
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
