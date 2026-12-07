// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Temporary until v0.5.0: tests for legacy_restore_probe.go. Delete this file
// with it.

package podcontract

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
)

func builtGatedRestorePod(t *testing.T) *corev1.Pod {
	t.Helper()
	pod, err := Build(restorePodFixture(), restoreRequest(), Options{EnableStartupGate: true})
	if err != nil {
		t.Fatalf("Build() failed: %v", err)
	}
	return pod
}

func execProbe(command ...string) *corev1.Probe {
	return &corev1.Probe{ProbeHandler: corev1.ProbeHandler{Exec: &corev1.ExecAction{Command: command}}}
}

func TestValidateAcceptsStartupGateOnSentinelDir(t *testing.T) {
	if err := Validate(builtGatedRestorePod(t), restoreRequest()); err != nil {
		t.Fatalf("Validate() rejected the startup gate on the sentinel directory: %v", err)
	}
}

func TestValidateRefusesLegacyRestoreProbe(t *testing.T) {
	tests := map[string]struct {
		mutate func(*corev1.Container)
		want   string
	}{
		"startup gate": {
			mutate: func(c *corev1.Container) {
				c.StartupProbe = execProbe("cat", "/snapshot-control/restore-complete")
			},
			want: `container "main" has a startup probe that reads /snapshot-control/restore-complete, ` +
				`which Snapshot no longer writes; rebuild the restore Pod to read /tmp/snapshot-restore/restore-complete`,
		},
		"readiness shell": {
			mutate: func(c *corev1.Container) {
				c.ReadinessProbe = execProbe("sh", "-c", "test -f /snapshot-control/restore-complete && curl -f localhost")
			},
			want: `container "main" has a readiness probe that reads /snapshot-control/restore-complete, ` +
				`which Snapshot no longer writes; rebuild the restore Pod to read /tmp/snapshot-restore/restore-complete`,
		},
		"liveness": {
			mutate: func(c *corev1.Container) {
				c.LivenessProbe = execProbe("cat", "/snapshot-control/restore-complete")
			},
			want: `container "main" has a liveness probe that reads /snapshot-control/restore-complete, ` +
				`which Snapshot no longer writes; rebuild the restore Pod to read /tmp/snapshot-restore/restore-complete`,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			pod := builtGatedRestorePod(t)
			tc.mutate(&pod.Spec.Containers[0])
			err := Validate(pod, restoreRequest())
			if err == nil || err.Error() != tc.want {
				t.Fatalf("Validate() error = %v, want %q", err, tc.want)
			}
		})
	}
}

func TestValidateAcceptsProbesThatDoNotReadLegacyRestorePath(t *testing.T) {
	pod := builtGatedRestorePod(t)
	pod.Spec.Containers[0].ReadinessProbe = execProbe("cat", "/snapshot-control/ready-for-snapshot")
	pod.Spec.Containers[0].LivenessProbe = &corev1.Probe{
		ProbeHandler: corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Path: "/snapshot-control/restore-complete"}},
	}
	if err := Validate(pod, restoreRequest()); err != nil {
		t.Fatalf("Validate() rejected probes that do not read the legacy path: %v", err)
	}
}

func TestValidateIgnoresLegacyRestoreProbeOnSidecar(t *testing.T) {
	pod := builtGatedRestorePod(t)
	pod.Spec.Containers[1].StartupProbe = execProbe("cat", "/snapshot-control/restore-complete")
	if err := Validate(pod, restoreRequest()); err != nil {
		t.Fatalf("Validate() checked a container that is not a destination: %v", err)
	}
}

func TestValidateGroupTargetRefusesLegacyRestoreProbe(t *testing.T) {
	pod := builtGroupTarget(t)
	pod.Spec.Containers[0].ReadinessProbe = execProbe("cat", "/snapshot-control/restore-complete")
	if err := ValidateGroupTarget(pod, ContainerMapping{Source: "main", Destination: "server"}); err == nil {
		t.Fatal("accepted a group restore Pod with a probe that reads the old restore-complete path")
	}
}
