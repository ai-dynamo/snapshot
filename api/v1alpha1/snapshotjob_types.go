// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// SnapshotJob condition types. The controller sets these via meta.SetStatusCondition.
const (
	// SnapshotJobConditionRunning is True when the source pod is running and ready
	// (readiness probe passed).
	SnapshotJobConditionRunning = "Running"
	// SnapshotJobConditionCaptured is True when the CRIU dump of the target
	// container is complete (PodSnapshot Ready=True).
	SnapshotJobConditionCaptured = "Captured"
	// SnapshotJobConditionCompleted is True when the snapshot is durable
	// (PodSnapshot Ready=True) AND the source Job has
	// finished. The checkpoint terminates the target container (its exit is
	// expected and never required to be zero), but every other container must
	// run to completion and exit 0 before cleanup: deleting the Job earlier
	// would kill helper containers (e.g. a GMS saver writing weight artifacts
	// concurrently with the dump) mid-work.
	SnapshotJobConditionCompleted = "Completed"
	// SnapshotJobConditionFailed is True on terminal failure. The batch/v1 Job is
	// preserved for status and debugging; Kubernetes controls failed pod retention.
	SnapshotJobConditionFailed = "Failed"
)

// SnapshotJob condition reasons.
const (
	// Running
	ReasonPodPending = "PodPending"
	ReasonPodReady   = "PodReady"

	// Captured
	ReasonCaptureInProgress = "CaptureInProgress"
	ReasonCaptureCompleted  = "CaptureCompleted"

	// Completed. WaitingForPodCompletion covers the window where the snapshot
	// is Ready but the source pod's other containers (helpers such as
	// a GMS saver) are still running. JobCompleted means the source Job
	// finished with every non-target container exiting 0; the target
	// container's own exit is expected to be the checkpoint's kill.
	ReasonWaitingForPodCompletion = "WaitingForPodCompletion"
	ReasonJobCompleted            = "JobCompleted"

	// Failed=False. ReasonNoFailure means no failure has been observed
	// (metav1.Condition requires a non-empty reason, so the condition cannot
	// be present without one). All four conditions are present from the first
	// status write and are only updated afterwards (status/reason/message),
	// never removed, so consumers can always distinguish "known False" from
	// "not yet evaluated".
	ReasonNoFailure = "NoFailure"

	// Failed=True
	ReasonCaptureFailed     = "CaptureFailed"
	ReasonPodSnapshotFailed = "PodSnapshotFailed"
	ReasonJobFailed         = "JobFailed"
	ReasonDeadlineExceeded  = "DeadlineExceeded"
	// ReasonSourceCompletedWithoutCapture means the BatchJob reported Complete=True,
	// but the authoritative PodSnapshotContent remained nonterminal after the source
	// pod exited. There is no observed capture error; the required capture result is
	// missing after the source exited.
	ReasonSourceCompletedWithoutCapture = "SourceCompletedWithoutCapture"
	ReasonPodSnapshotNameConflict       = "PodSnapshotNameConflict"
	// ReasonPodSnapshotDeleted means a previously recorded PodSnapshot no
	// longer exists. SnapshotJob is one-shot, so the capture is not recreated.
	ReasonPodSnapshotDeleted = "PodSnapshotDeleted"
	// ReasonJobNameConflict means the deterministic Job name is held by a
	// foreign object or by a different Job UID than the one already recorded.
	ReasonJobNameConflict = "JobNameConflict"
	ReasonJobDeleted      = "JobDeleted"
	// ReasonInvalidSpec covers spec-level validation failures caught before
	// building the source Job, for objects that bypassed CEL admission, and a
	// source Job the API server rejects as invalid, such as a pod template
	// that the SnapshotJob schema admits but Pod validation refuses.
	ReasonInvalidSpec = "InvalidSpec"
)

// SnapshotJobOwnerLabel maps a produced PodSnapshot back to the SnapshotJob that
// created it. The PodSnapshot deliberately carries no ownerReference (artifacts
// must outlive the SnapshotJob), so this label is the lookup key controllers use
// instead of an owner-based watch.
const SnapshotJobOwnerLabel = "nvidia.com/snapshot-job"

// SnapshotJobOwnerUIDLabel binds SnapshotJob-created resources to one concrete
// SnapshotJob incarnation. It is stamped into the source Job's immutable pod
// template and onto the produced PodSnapshot; the name label alone is
// insufficient because names can be reused.
const SnapshotJobOwnerUIDLabel = "nvidia.com/snapshot-job-uid"

// IsSnapshotJobCompleted reports whether the SnapshotJob's Completed condition is True.
func IsSnapshotJobCompleted(j *SnapshotJob) bool {
	return meta.IsStatusConditionTrue(j.Status.Conditions, SnapshotJobConditionCompleted)
}

// IsSnapshotJobFailed reports whether the SnapshotJob's Failed condition is True.
func IsSnapshotJobFailed(j *SnapshotJob) bool {
	return meta.IsStatusConditionTrue(j.Status.Conditions, SnapshotJobConditionFailed)
}

// IsSnapshotJobTerminal reports whether the SnapshotJob has reached a terminal
// state (Completed=True or Failed=True). Completed objects may still reconcile
// to retry source Job cleanup.
func IsSnapshotJobTerminal(j *SnapshotJob) bool {
	return IsSnapshotJobCompleted(j) || IsSnapshotJobFailed(j)
}

// NonTargetArtifactOnFailurePolicy controls only attempt-owned non-target bytes.
// +kubebuilder:validation:Enum=Retain;Cleanup
type NonTargetArtifactOnFailurePolicy string

const (
	NonTargetArtifactRetain  NonTargetArtifactOnFailurePolicy = "Retain"
	NonTargetArtifactCleanup NonTargetArtifactOnFailurePolicy = "Cleanup"
)

// NonTargetArtifactPolicy opts regular non-target containers into attempt-owned
// storage. Cleanup is permitted only for a positively failed attempt after
// writer termination is proven; omitted onFailure retains the bytes.
type NonTargetArtifactPolicy struct {
	// Containers names the regular non-target containers publishing extra bytes.
	// +kubebuilder:validation:MinItems=1
	// +listType=set
	// +kubebuilder:validation:items:MinLength=1
	// +kubebuilder:validation:items:MaxLength=63
	// +kubebuilder:validation:items:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Containers []string `json:"containers"`

	// OnFailure governs only these containers' UID-owned artifact directory.
	// +optional
	OnFailure NonTargetArtifactOnFailurePolicy `json:"onFailure,omitempty"`
}

// SnapshotJobSpec defines the desired state of SnapshotJob.
// +kubebuilder:validation:XValidation:rule="self.podSnapshotTemplate.targetContainers.all(c, c in self.podTemplate.spec.containers.map(x, x.name))",message="targetContainers must name containers present in podTemplate"
// +kubebuilder:validation:XValidation:rule="!has(self.nonTargetArtifacts) || !has(self.podTemplate.metadata) || !has(self.podTemplate.metadata.annotations) || !('nvidia.com/snapshot-non-target-artifact-containers' in self.podTemplate.metadata.annotations)",message="nonTargetArtifacts and the legacy container annotation cannot both be set"
// +kubebuilder:validation:XValidation:rule="!has(self.nonTargetArtifacts) || self.nonTargetArtifacts.containers.all(c, !(c in self.podSnapshotTemplate.targetContainers))",message="nonTargetArtifacts.containers must not name target containers"
type SnapshotJobSpec struct {
	// The rules on restore annotations below apply on create only. Kubernetes
	// 1.32 checks an unchanged spec again on a status write, so the controller
	// could not fail a SnapshotJob that was stored before the rules.

	// PodTemplate defines the workload to run and checkpoint. The controller injects
	// the snapshot contract (control volume, readiness probe, seccomp, sidecar
	// opt-outs) before creating the batch/v1 Job. Everything else — image,
	// command, GPU resources, sidecars, DRA claims, shared memory — is the
	// caller's responsibility.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:XValidation:rule="!has(self.metadata) || !has(self.metadata.annotations) || !('nvidia.com/snapshot-multi-gpu' in self.metadata.annotations) || self.metadata.annotations['nvidia.com/snapshot-multi-gpu'].trim() in ['enabled', 'disabled']",message="annotation nvidia.com/snapshot-multi-gpu must be enabled or disabled"
	// +kubebuilder:validation:XValidation:rule="oldSelf.hasValue() || !has(self.metadata) || !has(self.metadata.annotations) || !('nvidia.com/restore-from' in self.metadata.annotations)",message="metadata.annotations must not set restore annotation nvidia.com/restore-from",optionalOldSelf=true
	// +kubebuilder:validation:XValidation:rule="oldSelf.hasValue() || !has(self.metadata) || !has(self.metadata.annotations) || !('nvidia.com/restore-container-map' in self.metadata.annotations)",message="metadata.annotations must not set restore annotation nvidia.com/restore-container-map",optionalOldSelf=true
	PodTemplate corev1.PodTemplateSpec `json:"podTemplate"`

	// ActiveDeadlineSeconds bounds the total time allowed for pod scheduling,
	// quiesce, and dump. Applied to the batch/v1 Job. Failed non-target artifact
	// cleanup can give the source Pod a deadline up to 5% shorter.
	// +optional
	// +kubebuilder:default=3600
	// +kubebuilder:validation:Minimum=1
	ActiveDeadlineSeconds *int64 `json:"activeDeadlineSeconds,omitempty"`

	// NonTargetArtifacts declares regular non-target writers and their opt-in
	// failed-attempt cleanup policy. Omission retains their bytes and does not
	// change snapshot or source-object deletion. The controller derives
	// the source Pod annotation from this typed declaration.
	// +optional
	NonTargetArtifacts *NonTargetArtifactPolicy `json:"nonTargetArtifacts,omitempty"`

	// PodSnapshotTemplate defines the properties of the PodSnapshot produced by
	// this job. The controller fills in spec.source from the pod it creates.
	// +kubebuilder:validation:Required
	PodSnapshotTemplate PodSnapshotTemplate `json:"podSnapshotTemplate"`
}

// PodSnapshotTemplate mirrors the PodSnapshot fields the user controls. The
// controller fills in identity, ownership, and spec.source automatically.
// +kubebuilder:validation:XValidation:rule="!has(self.metadata) || !has(self.metadata.labels) || !('nvidia.com/snapshot-job' in self.metadata.labels)",message="metadata.labels must not set controller-owned label nvidia.com/snapshot-job"
// +kubebuilder:validation:XValidation:rule="!has(self.metadata) || !has(self.metadata.labels) || !('nvidia.com/snapshot-job-uid' in self.metadata.labels)",message="metadata.labels must not set controller-owned label nvidia.com/snapshot-job-uid"
// +kubebuilder:validation:XValidation:rule="!has(self.containers) || self.containers.all(c, c.name in self.targetContainers)",message="containers must name containers in targetContainers"
type PodSnapshotTemplate struct {
	// Metadata contains labels and annotations copied to the generated
	// PodSnapshot. SnapshotJob ownership labels are reserved for the controller
	// and cannot be supplied here.
	// +optional
	Metadata *PodSnapshotTemplateMetadata `json:"metadata,omitempty"`

	// TargetContainers names the container(s) to checkpoint with CRIU. The pod
	// may contain any number of additional containers (helpers, sidecars, etc.)
	// — this field controls only the CRIU dump target.
	//
	// v1alpha1: exactly one target is required. The plural form is
	// intentional: future versions may checkpoint more than one container.
	// Per-container settings go in containers, not here.
	//
	// Defaults to ["main"]. Each entry must be a valid DNS label
	// (1-63 chars, ^[a-z0-9]([-a-z0-9]*[a-z0-9])?$).
	// +optional
	// +kubebuilder:default={"main"}
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=1
	// +kubebuilder:validation:items:MinLength=1
	// +kubebuilder:validation:items:MaxLength=63
	// +kubebuilder:validation:items:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	TargetContainers []string `json:"targetContainers,omitempty"`

	// CheckpointRetryLimit is copied to the generated PodSnapshot: how many
	// times a failed checkpoint may be retried, over and above the first
	// attempt, to a maximum of 10. Unset defers to the agent's cluster-wide default, which is
	// distinct from an explicit 0 asking for no retry.
	// +optional
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=10
	CheckpointRetryLimit *int32 `json:"checkpointRetryLimit,omitempty"`

	// Containers is copied to the generated PodSnapshot: settings for the
	// checkpointed containers, matched by name to targetContainers.
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=1
	Containers []ContainerSnapshotConfig `json:"containers,omitempty"`

	// SnapshotStoreName is the SnapshotStore that holds the snapshot. It
	// is copied to the PodSnapshot. Empty means the default store.
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^([a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*)?$`
	// +optional
	SnapshotStoreName string `json:"snapshotStoreName,omitempty"`
}

// PodSnapshotTemplateMetadata is the caller-owned metadata propagated to a
// SnapshotJob's generated PodSnapshot. It intentionally exposes only labels and
// annotations; identity and ownership remain controller-owned. The SnapshotJob
// spec is immutable, so metadata rejected by the controller as InvalidSpec
// requires deleting and recreating the SnapshotJob.
// +kubebuilder:validation:XValidation:rule="!has(self.labels) || self.labels.all(k, !format.qualifiedName().validate(k).hasValue())",message="metadata.labels keys must be valid Kubernetes qualified names"
// +kubebuilder:validation:XValidation:rule="!has(self.labels) || self.labels.all(k, size(self.labels[k]) <= 63)",message="metadata.labels values must be no more than 63 characters"
// +kubebuilder:validation:XValidation:rule="!has(self.annotations) || self.annotations.all(k, !format.qualifiedName().validate(k).hasValue())",message="metadata.annotations keys must be valid Kubernetes qualified names"
type PodSnapshotTemplateMetadata struct {
	// Labels are copied to the generated PodSnapshot.
	// +optional
	// +kubebuilder:validation:MaxProperties=4096
	Labels map[string]string `json:"labels,omitempty"`

	// Annotations are copied to the generated PodSnapshot.
	// +optional
	// +kubebuilder:validation:MaxProperties=4096
	Annotations map[string]string `json:"annotations,omitempty"`
}

// SnapshotJobStatus defines the observed state of SnapshotJob.
type SnapshotJobStatus struct {
	// SourceJobUID identifies the one source batch/v1 Job incarnation accepted
	// for this one-shot SnapshotJob. Once set, a missing Job or a same-name Job
	// with another UID is terminal and must never cause the workload to run again.
	// +optional
	SourceJobUID types.UID `json:"sourceJobUID,omitempty"`

	// PodSnapshotName is the name of the PodSnapshot produced by this job. Set
	// when the PodSnapshot is created. Distinguishes "never created" (empty)
	// from "created but missing" (set, not found).
	// +optional
	PodSnapshotName string `json:"podSnapshotName,omitempty"`

	// PodSnapshotUID identifies the one PodSnapshot incarnation accepted for
	// this one-shot checkpoint. Once set, a missing PodSnapshot or a same-name
	// object with another UID is terminal and must never start another checkpoint.
	// +optional
	PodSnapshotUID types.UID `json:"podSnapshotUID,omitempty"`

	// StartedAt is when the controller first observed the source pod Ready
	// (job.status.ready > 0), not the pod's own Ready transition time — it can
	// lag the pod's actual transition by up to one reconcile interval.
	// +optional
	StartedAt *metav1.Time `json:"startedAt,omitempty"`

	// CompletedAt is when a terminal condition (Completed or Failed) was set.
	// +optional
	CompletedAt *metav1.Time `json:"completedAt,omitempty"`

	// Conditions reflect the current state of the SnapshotJob. Types: Running,
	// Captured, Completed, Failed.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Namespaced,shortName=snapjob
// +kubebuilder:validation:XValidation:rule="size(self.metadata.name) <= 63",message="metadata.name must be no more than 63 characters because SnapshotJob uses it as a label value"
// +kubebuilder:printcolumn:name="Running",type="string",JSONPath=".status.conditions[?(@.type=='Running')].status"
// +kubebuilder:printcolumn:name="Captured",type="string",JSONPath=".status.conditions[?(@.type=='Captured')].status"
// +kubebuilder:printcolumn:name="Completed",type="string",JSONPath=".status.conditions[?(@.type=='Completed')].status"
// +kubebuilder:printcolumn:name="PodSnapshot",type="string",JSONPath=".status.podSnapshotName"
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp"

// SnapshotJob is the Schema for the snapshotjobs API. It fuses running a
// checkpoint-ready workload pod and checkpointing it into a PodSnapshot into one
// declarative, checkpoint-only object. SnapshotJob has zero awareness of any
// specific consumer (Dynamo, GMS, or otherwise).
//
// No conversion: this type exists only in v1alpha1 (no other API version), so
// it is not part of any conversion scheme.
type SnapshotJob struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// +kubebuilder:validation:Required
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="spec is immutable"
	Spec   SnapshotJobSpec   `json:"spec"`
	Status SnapshotJobStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// SnapshotJobList contains a list of SnapshotJob.
type SnapshotJobList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []SnapshotJob `json:"items"`
}
