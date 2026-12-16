// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import "k8s.io/apimachinery/pkg/util/intstr"

// ContainerSnapshotConfig holds the settings for one checkpointed container,
// matched to it by name. Snapshot copies them into the PodSnapshotContent at
// checkpoint time, and every restore of that snapshot uses that copy.
// +kubebuilder:validation:XValidation:rule="!has(self.checkpointReadinessProbe) || !has(self.checkpointReadinessProbe.file) || !has(self.lifecycle) || !has(self.lifecycle.postRestore) || !has(self.lifecycle.postRestore.file) || self.checkpointReadinessProbe.file.path != self.lifecycle.postRestore.file.path",message="checkpointReadinessProbe and lifecycle.postRestore must use different file paths"
type ContainerSnapshotConfig struct {
	// Name of the checkpointed container these settings apply to.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Name string `json:"name"`

	// CheckpointReadinessProbe tells when the application is safe to
	// checkpoint. When it is set, Snapshot waits for it instead of the
	// container's Ready condition. When it is omitted, Snapshot waits for the
	// container to be Ready, as before.
	// +optional
	CheckpointReadinessProbe *CheckpointReadinessProbe `json:"checkpointReadinessProbe,omitempty"`

	// Lifecycle holds actions Snapshot runs at points in the checkpoint and
	// restore lifecycle.
	// +optional
	Lifecycle *SnapshotLifecycle `json:"lifecycle,omitempty"`
}

// CheckpointReadinessProbe checks whether the application is safe to
// checkpoint. Snapshot checks it every periodSeconds until it succeeds
// successThreshold times in a row. A failed check resets the count and
// Snapshot keeps waiting; the container is never restarted.
// +kubebuilder:validation:XValidation:rule="has(self.file) != has(self.httpGet)",message="set exactly one of file or httpGet"
type CheckpointReadinessProbe struct {
	CheckpointReadinessProbeHandler `json:",inline"`

	// InitialDelaySeconds is how long to wait after the container starts
	// before the first check.
	// +optional
	// +kubebuilder:default=0
	// +kubebuilder:validation:Minimum=0
	InitialDelaySeconds int32 `json:"initialDelaySeconds,omitempty"`

	// PeriodSeconds is the time between checks.
	// +optional
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=1
	PeriodSeconds int32 `json:"periodSeconds,omitempty"`

	// TimeoutSeconds limits each check.
	// +optional
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=1
	TimeoutSeconds int32 `json:"timeoutSeconds,omitempty"`

	// SuccessThreshold is how many checks in a row must succeed.
	// +optional
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=1
	SuccessThreshold int32 `json:"successThreshold,omitempty"`
}

// CheckpointReadinessProbeHandler is how the probe checks the application.
type CheckpointReadinessProbeHandler struct {
	// File succeeds when a regular file exists at the path, inside the
	// container. Like an exec probe, Snapshot checks it by running a shell
	// in the container, as the container's user, so the image needs a shell.
	// +optional
	File *ControlFileAction `json:"file,omitempty"`

	// HTTPGet succeeds when a GET to the Pod IP returns a 2xx status.
	// Snapshot does not follow redirects, so a 3xx fails.
	// +optional
	HTTPGet *HTTPGetAction `json:"httpGet,omitempty"`
}

// SnapshotLifecycle holds actions Snapshot runs at points in the checkpoint
// and restore lifecycle.
type SnapshotLifecycle struct {
	// PostRestore tells the application, after Snapshot restored its process
	// and GPU state, that it may resume.
	// +optional
	PostRestore *PostRestoreAction `json:"postRestore,omitempty"`
}

// PostRestoreAction tells a restored application that it may resume. Snapshot
// retries it every periodSeconds until it succeeds or the restore deadline
// passes; the restore succeeds only after it does. The application must
// handle the same notification more than once.
// +kubebuilder:validation:XValidation:rule="has(self.file) != has(self.httpPost)",message="set exactly one of file or httpPost"
type PostRestoreAction struct {
	PostRestoreHandler `json:",inline"`

	// PeriodSeconds is the time between attempts.
	// +optional
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=1
	PeriodSeconds int32 `json:"periodSeconds,omitempty"`

	// TimeoutSeconds limits each attempt.
	// +optional
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=1
	TimeoutSeconds int32 `json:"timeoutSeconds,omitempty"`
}

// PostRestoreHandler is how Snapshot notifies the restored application.
type PostRestoreHandler struct {
	// File creates an empty regular file at the path, inside the container.
	// Like an exec probe, Snapshot creates it by running a shell in the
	// container, as the container's user, so the image needs a shell. The
	// parent directory must exist. The file must not exist before the
	// restore: Snapshot takes an existing file as the notification.
	// +optional
	File *ControlFileAction `json:"file,omitempty"`

	// HTTPPost sends a POST with an empty body to the Pod IP. A 2xx status
	// means the application accepted the notification. Snapshot does not
	// follow redirects, so a 3xx fails.
	// +optional
	HTTPPost *HTTPPostAction `json:"httpPost,omitempty"`
}

// ControlFileAction names a file inside the container's filesystem.
type ControlFileAction struct {
	// The path rule finds "." and ".." parts with contains rather than split.
	// It accepts the same paths, at a cost that the API server can bound
	// tightly enough for settings repeated per member of a PodGroupSnapshot.

	// Path is an absolute, clean path inside the container: no empty, "." or
	// ".." parts and no trailing slash, so two paths name the same file only
	// if they are equal. Any path the container's user can reach works,
	// volumes included, except the files Snapshot itself writes in
	// /tmp/snapshot-restore or the snapshot-control volume. A file on a volume
	// that outlives the Pod stays there for the next checkpoint or restore
	// unless the application removes it.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=2
	// +kubebuilder:validation:MaxLength=4096
	// +kubebuilder:validation:XValidation:rule="self.startsWith('/') && !self.endsWith('/') && !self.contains('//') && !self.contains('/./') && !self.endsWith('/.') && !self.contains('/../') && !self.endsWith('/..')",message="path must be absolute and clean: no empty, . or .. parts and no trailing slash"
	Path string `json:"path"`
}

// HTTPGetAction is a GET to a port on the Pod IP. Like Kubernetes' own
// httpGet, it has a path and a port. Snapshot does not follow redirects, so a
// 3xx fails. As with a Kubernetes probe, the Pod IP of a Pod on the host
// network is the node's IP.
type HTTPGetAction struct {
	// Path of the request. Empty means "/".
	// +optional
	Path string `json:"path,omitempty"`

	// Port names use MaxLength and Pattern because Kubernetes 1.32 ignores
	// MaxLength when estimating CEL on IntOrString. Name checks repeated per
	// group member then exceed the budget. Use `in` for the type check because
	// 1.32 also overestimates `type(self) == string`.

	// Port on the Pod IP: a number from 1 to 65535, or the name of a port of
	// the container, resolved when the request is sent.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:XIntOrString
	// +kubebuilder:validation:MaxLength=15
	// +kubebuilder:validation:Pattern=`^([0-9]+-)*[0-9]*[a-z][a-z0-9]*(-[a-z0-9]+)*$`
	// +kubebuilder:validation:XValidation:rule="type(self) in [string] || (self >= 1 && self <= 65535)",message="port must be 1-65535 or a valid port name"
	Port intstr.IntOrString `json:"port"`
}

// HTTPPostAction is a POST with an empty body to a port on the Pod IP. Like
// Kubernetes' own httpGet, it has a path and a port. Snapshot does not follow
// redirects, so a 3xx fails. As with a Kubernetes probe, the Pod IP of a Pod
// on the host network is the node's IP. It is a separate type from
// HTTPGetAction so either can grow fields of its own.
type HTTPPostAction struct {
	// Path of the request. Empty means "/".
	// +optional
	Path string `json:"path,omitempty"`

	// Port names use MaxLength and Pattern because Kubernetes 1.32 ignores
	// MaxLength when estimating CEL on IntOrString. Name checks repeated per
	// group member then exceed the budget. Use `in` for the type check because
	// 1.32 also overestimates `type(self) == string`.

	// Port on the Pod IP: a number from 1 to 65535, or the name of a port of
	// the container, resolved when the request is sent.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:XIntOrString
	// +kubebuilder:validation:MaxLength=15
	// +kubebuilder:validation:Pattern=`^([0-9]+-)*[0-9]*[a-z][a-z0-9]*(-[a-z0-9]+)*$`
	// +kubebuilder:validation:XValidation:rule="type(self) in [string] || (self >= 1 && self <= 65535)",message="port must be 1-65535 or a valid port name"
	Port intstr.IntOrString `json:"port"`
}
