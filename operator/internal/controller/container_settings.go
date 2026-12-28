// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// copyContainerSettings deep-copies container settings from a request into
// the object it produces, so the two never share pointers.
func copyContainerSettings(in []snapshotv1alpha1.ContainerSnapshotConfig) []snapshotv1alpha1.ContainerSnapshotConfig {
	if in == nil {
		return nil
	}
	out := make([]snapshotv1alpha1.ContainerSnapshotConfig, len(in))
	for i := range in {
		in[i].DeepCopyInto(&out[i])
	}
	return out
}

// restoreSettings returns the container settings that a restore uses. A
// checkpoint readiness probe applies only when the checkpoint is taken, so it
// is left out. A container that has no other setting is left out with it.
func restoreSettings(in []snapshotv1alpha1.ContainerSnapshotConfig) []snapshotv1alpha1.ContainerSnapshotConfig {
	var out []snapshotv1alpha1.ContainerSnapshotConfig
	for _, settings := range in {
		settings.CheckpointReadinessProbe = nil
		if settings == (snapshotv1alpha1.ContainerSnapshotConfig{Name: settings.Name}) {
			continue
		}
		out = append(out, settings)
	}
	return out
}
