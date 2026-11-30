// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

// Snapshot control-plane labels and storage vocabulary shared by the operator
// and node agent. Workload Pod contract constants live in api/podcontract.
const (
	// CaptureEligibleLabel is the gate-applied promotion label: the node agent's pre-bind gate
	// adds it only after the source pod passes validation. The agent's source-pod capture
	// informer keys on it so only gate-validated pods drive the capture path.
	CaptureEligibleLabel = "nvidia.com/snapshot-capture-eligible"

	// SnapshotNodeLabel mirrors PodSnapshotContent.spec.source.nodeName onto the
	// object so the per-node agent's cache can label-select work for its node.
	SnapshotNodeLabel = "nvidia.com/snapshot-node"

	CheckpointVolumeName = "checkpoint-storage"

	// PodGroupProtocolsAnnotation on the node agent DaemonSet's Pod template,
	// and so on every agent Pod, lists the group protocol versions that the
	// agent supports, as a comma-separated list such as "v1,v2". The group
	// controllers place member work only on nodes whose agent lists a
	// compatible version.
	PodGroupProtocolsAnnotation = "nvidia.com/snapshot-podgroup-protocols"

	// PodGroupSnapshotLabel holds the snapshot name on a PodGroupRestore.
	// The operator also copies the group labels so workload managers can find
	// their attempts. Match spec.snapshotRef.uid to select one snapshot.
	// The recorded Pod UIDs identify the exact Pods.
	PodGroupSnapshotLabel = "nvidia.com/podgroupsnapshot"

	// PodGroupInUseFinalizer keeps a group resource, of either kind, while its
	// own attempt runs, and a PodGroupSnapshot, with the snapshots of its
	// members, also while any unfinished PodGroupRestore references its UID.
	// The controller removes it from a PodGroupSnapshot after deleting the
	// group content. The group content has no finalizer.
	PodGroupInUseFinalizer = "nvidia.com/snapshot-podgroup-in-use"
)
