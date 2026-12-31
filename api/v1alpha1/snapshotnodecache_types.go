// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// With both lists full, actual Kubernetes names at their maximum lengths,
// Snapshot messages within the proposed writer budget, and ordinary metadata,
// a SnapshotNodeCache with 256-byte artifact UIDs uses about 1.48 MiB of the
// default 1.5 MiB etcd request limit.
// The schema alone does not guarantee this size: other clients can exceed it.
// Names beyond the bounds are counted, not listed.
const (
	// NodeCacheMaxSnapshots is the most copies one SnapshotNodeCache lists.
	NodeCacheMaxSnapshots = 500
	// NodeCacheMaxPolicies is the most policy names one listed copy carries.
	NodeCacheMaxPolicies = 4
	// NodeCacheMaxArtifactUIDLength matches the storage limit of 256 bytes.
	// Directory UIDs use only ASCII path characters.
	NodeCacheMaxArtifactUIDLength = 256
	// NodeCacheMaxAttempts is the number of fill attempts for one copy.
	NodeCacheMaxAttempts = 3
	// NodeCacheMaxMessageLength is the schema limit in characters. The proposed
	// Snapshot writer budget is 256 JSON-encoded bytes, excluding the outer
	// quotes. Writers must account for escaping and cut at a UTF-8 boundary.
	NodeCacheMaxMessageLength = 256
)

// NodeCacheSourceFrom says where a node fills a copy from.
// +kubebuilder:validation:Enum=Store
type NodeCacheSourceFrom string

// NodeCacheSourceFromStore fills the copy from the snapshot store.
const NodeCacheSourceFromStore NodeCacheSourceFrom = "Store"

// NodeCacheCopyState is the state of one copy on a node.
// +kubebuilder:validation:Enum=Pending;Filling;Ready;Removing;Failed
type NodeCacheCopyState string

const (
	// NodeCacheCopyPending means the copy is waiting for a fill or retry.
	NodeCacheCopyPending NodeCacheCopyState = "Pending"
	// NodeCacheCopyFilling means a fill attempt has started.
	NodeCacheCopyFilling NodeCacheCopyState = "Filling"
	// NodeCacheCopyReady means a restore can use the copy while it is selected.
	NodeCacheCopyReady NodeCacheCopyState = "Ready"
	// NodeCacheCopyRemoving means removal has started, even if the copy is selected again.
	NodeCacheCopyRemoving NodeCacheCopyState = "Removing"
	// NodeCacheCopyFailed means the node has stopped automatic fill attempts.
	NodeCacheCopyFailed NodeCacheCopyState = "Failed"
)

// NodeCacheCopyReason says why a copy is Failed.
// +kubebuilder:validation:Enum=SizeLimit;RetriesExhausted;Missing
type NodeCacheCopyReason string

const (
	// NodeCacheCopySizeLimit means the copy does not fit within the size limit.
	NodeCacheCopySizeLimit NodeCacheCopyReason = "SizeLimit"
	// NodeCacheCopyRetriesExhausted means every fill attempt failed.
	NodeCacheCopyRetriesExhausted NodeCacheCopyReason = "RetriesExhausted"
	// NodeCacheCopyMissing means a restore did not find a copy reported as Ready.
	NodeCacheCopyMissing NodeCacheCopyReason = "Missing"
)

// SnapshotNodeCacheSpec lists the copies that one node should hold.
// +kubebuilder:validation:XValidation:rule="!has(self.source) || (has(self.snapshots) && self.snapshots.exists(s, s.contentUID == self.source.contentUID))",message="source must name a listed copy"
type SnapshotNodeCacheSpec struct {
	// Source is set while the node may fill one listed copy.
	// +optional
	Source *NodeCacheSource `json:"source,omitempty"`

	// Snapshots lists the copies that the node should hold.
	// +kubebuilder:validation:MaxItems=500
	// +listType=map
	// +listMapKey=contentUID
	// +optional
	Snapshots []NodeCacheSnapshot `json:"snapshots,omitempty"`

	// UnlistedSnapshotCount counts the selected snapshots beyond the listed
	// entries. They are not filled.
	// +kubebuilder:validation:Minimum=0
	// +optional
	UnlistedSnapshotCount int32 `json:"unlistedSnapshotCount,omitempty"`
}

// NodeCacheSnapshot is one copy that a node should hold.
type NodeCacheSnapshot struct {
	// Namespace is the namespace of the PodSnapshot that the copy is listed under.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	Namespace string `json:"namespace"`

	// Name is the name of the PodSnapshot that the copy is listed under.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name"`

	// ContentUID identifies the local PodSnapshotContent and its managed directory.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=36
	ContentUID string `json:"contentUID"`

	// ContentName is the name of the PodSnapshotContent.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	ContentName string `json:"contentName"`

	// ArtifactUID identifies the source checkpoint. Imports use the UID
	// in their artifact handle. Native copies use the content UID.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=256
	// +required
	ArtifactUID string `json:"artifactUID"`

	// Policies names the policies that select this copy for the node, in
	// name order. When more policies select it, these are the first.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=4
	// +kubebuilder:validation:items:MaxLength=253
	// +listType=set
	Policies []string `json:"policies"`

	// UnlistedPolicyCount counts the policies that select this copy beyond
	// the listed names.
	// +kubebuilder:validation:Minimum=0
	// +optional
	UnlistedPolicyCount int32 `json:"unlistedPolicyCount,omitempty"`
}

// NodeCacheSource grants permission to fill one copy.
type NodeCacheSource struct {
	// GrantUID identifies one authorized fill attempt. Each retry gets a new UID.
	// +optional
	// +kubebuilder:validation:MaxLength=36
	// +kubebuilder:validation:Pattern="^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"
	GrantUID string `json:"grantUID,omitempty"`

	// ContentUID identifies the selected copy to fill.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=36
	ContentUID string `json:"contentUID"`

	// From is where the copy comes from.
	From NodeCacheSourceFrom `json:"from"`

	// GrantedAt is when the coordinator granted this source.
	// +optional
	GrantedAt *metav1.Time `json:"grantedAt,omitempty"`
}

// SnapshotNodeCacheStatus reports the copies of one node.
type SnapshotNodeCacheStatus struct {
	// Initialized is true after the agent clears the managed cache for this
	// object. It stays true until the object is deleted, even with no copies.
	// +optional
	Initialized bool `json:"initialized,omitempty"`

	// LastGrantUID identifies the last incoming grant the agent claimed or completed.
	// +optional
	// +kubebuilder:validation:MaxLength=36
	// +kubebuilder:validation:Pattern="^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"
	LastGrantUID string `json:"lastGrantUID,omitempty"`

	// UpdatedAt is when the node last wrote the status.
	// +optional
	UpdatedAt *metav1.Time `json:"updatedAt,omitempty"`

	// Used is the total size of Ready and Removing copies.
	// +optional
	Used *resource.Quantity `json:"used,omitempty"`

	// MaxSize is the configured size limit of the copies on the node.
	// +optional
	MaxSize *resource.Quantity `json:"maxSize,omitempty"`

	// Snapshots reports the state of each copy tracked by the node.
	// +kubebuilder:validation:MaxItems=500
	// +listType=map
	// +listMapKey=contentUID
	// +optional
	Snapshots []NodeCacheSnapshotStatus `json:"snapshots,omitempty"`
}

// NodeCacheSnapshotStatus reports one copy on a node.
// +kubebuilder:validation:XValidation:rule="!has(self.reason) || self.state == 'Failed'",message="reason is allowed only with state Failed"
type NodeCacheSnapshotStatus struct {
	// Namespace is the namespace of the PodSnapshot that the copy is listed under.
	// +kubebuilder:validation:MaxLength=63
	// +optional
	Namespace string `json:"namespace,omitempty"`

	// Name is the name of the PodSnapshot that the copy is listed under.
	// +kubebuilder:validation:MaxLength=253
	// +optional
	Name string `json:"name,omitempty"`

	// ContentUID identifies the local PodSnapshotContent and its managed directory.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=36
	ContentUID string `json:"contentUID"`

	// ArtifactUID identifies the source of the fill.
	// ContentUID names the local directory, even for imports.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=256
	// +optional
	ArtifactUID string `json:"artifactUID,omitempty"`

	// State is the state of the copy.
	State NodeCacheCopyState `json:"state"`

	// LastTransitionTime records when the copy entered its current state.
	// Heartbeats and other updates to the same state leave it unchanged.
	// +optional
	LastTransitionTime *metav1.Time `json:"lastTransitionTime,omitempty"`

	// Reason says why the copy is Failed.
	// +optional
	Reason NodeCacheCopyReason `json:"reason,omitempty"`

	// Message describes the last failure.
	// +kubebuilder:validation:MaxLength=256
	// +optional
	Message string `json:"message,omitempty"`

	// Attempts counts the failed fill attempts.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=3
	// +optional
	Attempts int32 `json:"attempts,omitempty"`

	// LastFailureTime is when the last attempt failed.
	// +optional
	LastFailureTime *metav1.Time `json:"lastFailureTime,omitempty"`

	// Size is the size of the copy, recorded when its fill ends.
	// +optional
	Size *resource.Quantity `json:"size,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster
// +kubebuilder:selectablefield:JSONPath=".spec.source.from"
// +kubebuilder:printcolumn:name="Used",type="string",JSONPath=".status.used",description="Size in use"
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp"

// SnapshotNodeCache lists the local copies of snapshots that one node should
// hold, and reports the ones it holds. It has the name of its Node.
type SnapshotNodeCache struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// +optional
	Spec SnapshotNodeCacheSpec `json:"spec,omitempty"`
	// +optional
	Status SnapshotNodeCacheStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// SnapshotNodeCacheList contains a list of SnapshotNodeCache.
type SnapshotNodeCacheList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []SnapshotNodeCache `json:"items"`
}
