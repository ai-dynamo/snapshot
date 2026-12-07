// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Temporary until v0.5.0: this file refuses a restore Pod whose probe reads
// restore-complete on the control volume, where agents before v0.4.0 wrote it.
// In v0.5.0, delete this file and legacy_restore_probe_test.go, and the
// validateNoLegacyRestoreProbe call in validateRestoreDestinations
// (restore_pod.go).

package podcontract

import (
	"fmt"
	"path"
	"strings"

	corev1 "k8s.io/api/core/v1"
)

// legacyRestoreCompletePath is where agents before v0.4.0 wrote
// RestoreCompleteFile, on the control volume.
const legacyRestoreCompletePath = SnapshotControlMountPath + "/" + RestoreCompleteFile

// validateNoLegacyRestoreProbe refuses a probe that reads
// legacyRestoreCompletePath. Nothing writes it any more, so the restore fails
// here with a reason instead of the container failing its probe.
func validateNoLegacyRestoreProbe(container *corev1.Container) error {
	probes := []struct {
		kind  string
		probe *corev1.Probe
	}{
		{"startup", container.StartupProbe},
		{"readiness", container.ReadinessProbe},
		{"liveness", container.LivenessProbe},
	}
	for _, p := range probes {
		if p.probe == nil || p.probe.Exec == nil {
			continue
		}
		for _, arg := range p.probe.Exec.Command {
			if strings.Contains(arg, legacyRestoreCompletePath) {
				return fmt.Errorf(
					"container %q has a %s probe that reads %s, which Snapshot no longer writes; "+
						"rebuild the restore Pod to read %s",
					container.Name, p.kind, legacyRestoreCompletePath,
					path.Join(RestoreSentinelDirPath, RestoreCompleteFile),
				)
			}
		}
	}
	return nil
}
