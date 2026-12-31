// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

func minimalSnapshotJob() *snapshotv1alpha1.SnapshotJob {
	return &snapshotv1alpha1.SnapshotJob{
		ObjectMeta: metav1.ObjectMeta{Name: "warm-worker", Namespace: "inference", UID: "sj-uid"},
		Spec: snapshotv1alpha1.SnapshotJobSpec{
			PodTemplate: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "worker", Image: "test:latest"}},
				},
			},
			ActiveDeadlineSeconds: ptr.To(int64(1800)),
			PodSnapshotTemplate: snapshotv1alpha1.PodSnapshotTemplate{
				TargetContainers: []string{"worker"},
			},
		},
	}
}

func TestBuildSourceJobKeepsTheReadinessProbeForACheckpointReadinessProbe(t *testing.T) {
	serving := &corev1.Probe{ProbeHandler: corev1.ProbeHandler{Exec: &corev1.ExecAction{Command: []string{"serving-check"}}}}
	for _, tc := range []struct {
		name     string
		settings []snapshotv1alpha1.ContainerSnapshotConfig
		keep     bool
	}{
		{"no settings", nil, false},
		{"settings without a probe", []snapshotv1alpha1.ContainerSnapshotConfig{{Name: "worker"}}, false},
		{"a probe on the target", []snapshotv1alpha1.ContainerSnapshotConfig{{
			Name:                     "worker",
			CheckpointReadinessProbe: &snapshotv1alpha1.CheckpointReadinessProbe{},
		}}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sj := minimalSnapshotJob()
			sj.Spec.PodTemplate.Spec.Containers[0].ReadinessProbe = serving
			sj.Spec.PodSnapshotTemplate.Containers = tc.settings

			job, err := buildSourceJob(sj, podcontract.DefaultSeccompLocalhostProfile)
			require.NoError(t, err)

			probe := requireContainer(t, job.Spec.Template.Spec.Containers, "worker").ReadinessProbe
			require.NotNil(t, probe)
			require.NotNil(t, probe.Exec)
			if tc.keep {
				assert.Equal(t, []string{"serving-check"}, probe.Exec.Command, "the workload's own readiness probe is kept")
				return
			}
			assert.Equal(t, []string{"test", "-e", "/tmp/snapshot-status/ready-for-snapshot", "-o", "-e", "/snapshot-control/ready-for-snapshot"},
				probe.Exec.Command, "Ready gates the checkpoint, so the ready-file probe replaces the workload's")
		})
	}
}

func TestBuildSourceJobNonTargetArtifactContract(t *testing.T) {
	makeJob := func() *snapshotv1alpha1.SnapshotJob {
		sj := minimalSnapshotJob()
		sj.Spec.NonTargetArtifacts = &snapshotv1alpha1.NonTargetArtifactPolicy{Containers: []string{"saver"}}
		sj.Spec.PodTemplate.Spec.Containers = append(sj.Spec.PodTemplate.Spec.Containers, corev1.Container{Name: "saver"})
		return sj
	}
	sj := makeJob()
	job, err := buildSourceJob(sj, podcontract.DefaultSeccompLocalhostProfile)
	require.NoError(t, err)
	saver := requireContainer(t, job.Spec.Template.Spec.Containers, "saver")
	assert.Contains(t, saver.Env, corev1.EnvVar{Name: podcontract.SnapshotJobUIDEnv, Value: "sj-uid"})
	assert.Contains(t, saver.Env, corev1.EnvVar{Name: podcontract.NonTargetArtifactSubdirEnv, Value: "non-target-artifacts/sj-uid"})
	assert.Equal(t, "saver", job.Spec.Template.Annotations[podcontract.NonTargetArtifactContainersAnnotation])
	assert.Empty(t, sj.Spec.PodTemplate.Spec.Containers[1].Env, "injection must not mutate the caller's template")
	snap, err := buildPodSnapshot(sj, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "source", UID: "pod-uid"}})
	require.NoError(t, err)
	assert.Equal(t, "saver", snap.Annotations[podcontract.NonTargetArtifactContainersAnnotation])
	assert.Equal(t, "sj-uid", snap.Labels[snapshotv1alpha1.SnapshotJobOwnerUIDLabel])
	legacy := minimalSnapshotJob()
	legacy.Spec.PodTemplate.Annotations = map[string]string{podcontract.NonTargetArtifactContainersAnnotation: "saver"}
	legacy.Spec.PodTemplate.Spec.Containers = append(legacy.Spec.PodTemplate.Spec.Containers, corev1.Container{Name: "saver"})
	legacyJob, err := buildSourceJob(legacy, podcontract.DefaultSeccompLocalhostProfile)
	require.NoError(t, err, "existing annotation-only jobs remain runnable after an operator upgrade")
	assert.Equal(t, "saver", legacyJob.Spec.Template.Annotations[podcontract.NonTargetArtifactContainersAnnotation])
	legacySnap, err := buildPodSnapshot(legacy, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "source", UID: "pod-uid"}})
	require.NoError(t, err)
	assert.Equal(t, "saver", legacySnap.Annotations[podcontract.NonTargetArtifactContainersAnnotation])

	withOutputPath := makeJob()
	withOutputPath.Spec.PodTemplate.Spec.Containers[1].Env = []corev1.EnvVar{{
		Name: "OUT", Value: "/mnt/$(SNAPSHOT_NON_TARGET_ARTIFACT_SUBDIR)",
	}}
	outputJob, err := buildSourceJob(withOutputPath, podcontract.DefaultSeccompLocalhostProfile)
	require.NoError(t, err)
	outputSaver := requireContainer(t, outputJob.Spec.Template.Spec.Containers, "saver")
	require.Len(t, outputSaver.Env, 3)
	assert.Equal(t, podcontract.SnapshotJobUIDEnv, outputSaver.Env[0].Name)
	assert.Equal(t, podcontract.NonTargetArtifactSubdirEnv, outputSaver.Env[1].Name)
	assert.Equal(t, "OUT", outputSaver.Env[2].Name)
	assert.Len(t, withOutputPath.Spec.PodTemplate.Spec.Containers[1].Env, 1, "injection must not mutate the caller's template")

	for _, tc := range []struct {
		name   string
		mutate func(*snapshotv1alpha1.SnapshotJob)
	}{
		{"target", func(sj *snapshotv1alpha1.SnapshotJob) {
			sj.Spec.NonTargetArtifacts.Containers = []string{"worker"}
		}},
		{"missing", func(sj *snapshotv1alpha1.SnapshotJob) {
			sj.Spec.NonTargetArtifacts.Containers = []string{"missing"}
		}},
		{"duplicate", func(sj *snapshotv1alpha1.SnapshotJob) {
			sj.Spec.NonTargetArtifacts.Containers = []string{"saver", "saver"}
		}},
		{"empty", func(sj *snapshotv1alpha1.SnapshotJob) {
			sj.Spec.NonTargetArtifacts.Containers = nil
		}},
		{"competing annotation", func(sj *snapshotv1alpha1.SnapshotJob) {
			sj.Spec.PodTemplate.Annotations = map[string]string{podcontract.NonTargetArtifactContainersAnnotation: "worker"}
		}},
		{"init helper", func(sj *snapshotv1alpha1.SnapshotJob) {
			sj.Spec.PodTemplate.Spec.Containers = sj.Spec.PodTemplate.Spec.Containers[:1]
			sj.Spec.PodTemplate.Spec.InitContainers = []corev1.Container{{Name: "saver"}}
		}},
		{"reserved uid", func(sj *snapshotv1alpha1.SnapshotJob) {
			sj.Spec.PodTemplate.Spec.Containers[1].Env = []corev1.EnvVar{{Name: podcontract.SnapshotJobUIDEnv, Value: "foreign"}}
		}},
		{"reserved path", func(sj *snapshotv1alpha1.SnapshotJob) {
			sj.Spec.PodTemplate.Spec.Containers[1].Env = []corev1.EnvVar{{Name: podcontract.NonTargetArtifactSubdirEnv, Value: "foreign"}}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sj := makeJob()
			tc.mutate(sj)
			_, err := buildSourceJob(sj, podcontract.DefaultSeccompLocalhostProfile)
			require.Error(t, err)
		})
	}
}

func TestBuildSourceJobNonTargetArtifactCleanupDeadline(t *testing.T) {
	tests := []struct {
		name             string
		jobDeadline      *int64
		podDeadline      *int64
		terminationGrace *int64
		policy           *snapshotv1alpha1.NonTargetArtifactPolicy
		wantPodDeadline  *int64
	}{
		{
			name:        "cleanup reserves five percent after the default grace period",
			jobDeadline: ptr.To(int64(3600)),
			policy: &snapshotv1alpha1.NonTargetArtifactPolicy{
				Containers: []string{"saver"}, OnFailure: snapshotv1alpha1.NonTargetArtifactCleanup,
			},
			wantPodDeadline: ptr.To(int64(3420)),
		},
		{
			name:        "explicit retain keeps the full Pod budget",
			jobDeadline: ptr.To(int64(3600)),
			policy: &snapshotv1alpha1.NonTargetArtifactPolicy{
				Containers: []string{"saver"}, OnFailure: snapshotv1alpha1.NonTargetArtifactRetain,
			},
		},
		{name: "no declaration keeps the full Pod budget", jobDeadline: ptr.To(int64(3600))},
		{
			name: "missing Job deadline cannot derive a Pod deadline",
			policy: &snapshotv1alpha1.NonTargetArtifactPolicy{
				Containers: []string{"saver"}, OnFailure: snapshotv1alpha1.NonTargetArtifactCleanup,
			},
		},
		{
			name:        "margin shorter than default grace skips the optimization",
			jobDeadline: ptr.To(int64(600)),
			policy: &snapshotv1alpha1.NonTargetArtifactPolicy{
				Containers: []string{"saver"}, OnFailure: snapshotv1alpha1.NonTargetArtifactCleanup,
			},
		},
		{
			name:             "margin equal to configured grace skips the optimization",
			jobDeadline:      ptr.To(int64(600)),
			terminationGrace: ptr.To(int64(30)),
			policy: &snapshotv1alpha1.NonTargetArtifactPolicy{
				Containers: []string{"saver"}, OnFailure: snapshotv1alpha1.NonTargetArtifactCleanup,
			},
		},
		{
			name:             "custom shorter grace enables the optimization",
			jobDeadline:      ptr.To(int64(600)),
			terminationGrace: ptr.To(int64(29)),
			policy: &snapshotv1alpha1.NonTargetArtifactPolicy{
				Containers: []string{"saver"}, OnFailure: snapshotv1alpha1.NonTargetArtifactCleanup,
			},
			wantPodDeadline: ptr.To(int64(570)),
		},
		{
			name:             "short deadline whose margin rounds to zero is unchanged",
			jobDeadline:      ptr.To(int64(19)),
			terminationGrace: ptr.To(int64(0)),
			policy: &snapshotv1alpha1.NonTargetArtifactPolicy{
				Containers: []string{"saver"}, OnFailure: snapshotv1alpha1.NonTargetArtifactCleanup,
			},
		},
		{
			name:             "explicit Pod deadline remains caller owned",
			jobDeadline:      ptr.To(int64(3600)),
			podDeadline:      ptr.To(int64(1200)),
			terminationGrace: ptr.To(int64(10)),
			policy: &snapshotv1alpha1.NonTargetArtifactPolicy{
				Containers: []string{"saver"}, OnFailure: snapshotv1alpha1.NonTargetArtifactCleanup,
			},
			wantPodDeadline: ptr.To(int64(1200)),
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			sj := minimalSnapshotJob()
			sj.Spec.ActiveDeadlineSeconds = test.jobDeadline
			sj.Spec.NonTargetArtifacts = test.policy
			sj.Spec.PodTemplate.Spec.ActiveDeadlineSeconds = test.podDeadline
			sj.Spec.PodTemplate.Spec.TerminationGracePeriodSeconds = test.terminationGrace
			if test.policy != nil {
				sj.Spec.PodTemplate.Spec.Containers = append(sj.Spec.PodTemplate.Spec.Containers,
					corev1.Container{Name: "saver"})
			}

			job, err := buildSourceJob(sj, podcontract.DefaultSeccompLocalhostProfile)
			require.NoError(t, err)
			assert.Equal(t, test.jobDeadline, job.Spec.ActiveDeadlineSeconds, "the Job keeps its full deadline")
			assert.Equal(t, test.wantPodDeadline, job.Spec.Template.Spec.ActiveDeadlineSeconds)
		})
	}
}

func TestBuildSourceJob(t *testing.T) {
	t.Run("wires identity, target, and options through to NewSourceJob", func(t *testing.T) {
		sj := minimalSnapshotJob()

		job, err := buildSourceJob(sj, podcontract.DefaultSeccompLocalhostProfile)
		require.NoError(t, err)

		assert.Equal(t, "warm-worker", job.Name)
		assert.Equal(t, "inference", job.Namespace)
		assert.Equal(t, ptr.To(int64(1800)), job.Spec.ActiveDeadlineSeconds)
		assert.Equal(t, ptr.To(int32(0)), job.Spec.BackoffLimit)
		assert.Nil(t, job.Spec.TTLSecondsAfterFinished, "SnapshotJob cleanup is controller-driven, not TTL-driven")

		main := requireContainer(t, job.Spec.Template.Spec.Containers, "worker")
		require.NotNil(t, main.ReadinessProbe, "target container must get the ready-for-snapshot probe")
		require.NotNil(t, job.Spec.Template.Spec.SecurityContext)
		require.NotNil(t, job.Spec.Template.Spec.SecurityContext.SeccompProfile)
		profile := job.Spec.Template.Spec.SecurityContext.SeccompProfile
		assert.Equal(t, corev1.SeccompProfileTypeLocalhost, profile.Type)
		assert.Equal(t, ptr.To(podcontract.DefaultSeccompLocalhostProfile), profile.LocalhostProfile)
	})

	t.Run("stamps the owner label without clobbering existing pod template labels", func(t *testing.T) {
		sj := minimalSnapshotJob()
		sj.Spec.PodTemplate.Labels = map[string]string{"existing": "label"}

		job, err := buildSourceJob(sj, podcontract.DefaultSeccompLocalhostProfile)
		require.NoError(t, err)

		assert.Equal(t, "warm-worker", job.Spec.Template.Labels[snapshotv1alpha1.SnapshotJobOwnerLabel])
		assert.Equal(t, "sj-uid", job.Spec.Template.Labels[snapshotv1alpha1.SnapshotJobOwnerUIDLabel])
		assert.Equal(t, "label", job.Spec.Template.Labels["existing"])
	})

	// SnapshotJob must preserve the caller's pod shape. In particular, it may
	// not inject another long-running container that has an independent
	// lifecycle or changes the capture target.
	t.Run("no extra workload containers are injected", func(t *testing.T) {
		sj := minimalSnapshotJob()
		sj.Spec.PodTemplate.Spec.Containers = append(sj.Spec.PodTemplate.Spec.Containers,
			corev1.Container{Name: "helper", Image: "test:latest"})

		job, err := buildSourceJob(sj, podcontract.DefaultSeccompLocalhostProfile)
		require.NoError(t, err)

		var names []string
		for _, c := range job.Spec.Template.Spec.Containers {
			names = append(names, c.Name)
		}
		assert.ElementsMatch(t, []string{"worker", "helper"}, names,
			"only the caller's containers may run; an injected extra container would never exit")
		assert.Empty(t, job.Spec.Template.Spec.InitContainers)

		// A restartPolicy other than Never would restart the target after it
		// exits 0, so the pod never reaches Succeeded.
		assert.Equal(t, corev1.RestartPolicyNever, job.Spec.Template.Spec.RestartPolicy)

		// Service-mesh sidecars are the classic cause of a Job that captures
		// fine and then hangs forever: they never exit on their own.
		assert.Equal(t, "disabled", job.Spec.Template.Annotations["linkerd.io/inject"])
		assert.Equal(t, "false", job.Spec.Template.Annotations["sidecar.istio.io/inject"])
	})

	// The workload signals readiness by writing this file, and the agent
	// writes its post-dump sentinel next to it. If the probe and the workload
	// ever disagree on the path, the pod never goes Ready and the capture
	// never starts — a silent hang rather than a failure.
	t.Run("readiness probe reads the ready file from the control mount", func(t *testing.T) {
		sj := minimalSnapshotJob()

		job, err := buildSourceJob(sj, podcontract.DefaultSeccompLocalhostProfile)
		require.NoError(t, err)

		main := requireContainer(t, job.Spec.Template.Spec.Containers, "worker")
		require.NotNil(t, main.ReadinessProbe)
		require.NotNil(t, main.ReadinessProbe.Exec)
		assert.Equal(t,
			[]string{"test", "-e", "/tmp/snapshot-status/ready-for-snapshot", "-o", "-e", "/snapshot-control/ready-for-snapshot"},
			main.ReadinessProbe.Exec.Command)

		var mountPaths []string
		for _, m := range main.VolumeMounts {
			mountPaths = append(mountPaths, m.MountPath)
		}
		assert.Contains(t, mountPaths, podcontract.SnapshotControlMountPath,
			"the target container must mount the control volume the probe and sentinel live in")
	})

	t.Run("WrapLaunchJob is always false: command/args pass through unchanged", func(t *testing.T) {
		sj := minimalSnapshotJob()
		sj.Spec.PodTemplate.Spec.Containers[0].Command = []string{"python3", "-m", "worker"}

		job, err := buildSourceJob(sj, podcontract.DefaultSeccompLocalhostProfile)
		require.NoError(t, err)

		main := requireContainer(t, job.Spec.Template.Spec.Containers, "worker")
		assert.Equal(t, []string{"python3", "-m", "worker"}, main.Command,
			"PodSnapshotTemplate has no multi-GPU field (spec §5.4) — command must never be wrapped")
	})

	t.Run("SnapshotJob name longer than a label value is a terminal spec error", func(t *testing.T) {
		// Admission rejects this today, but construction keeps the check for
		// objects that predate or bypass the current CRD schema.
		sj := minimalSnapshotJob()
		sj.Name = strings.Repeat("a", 64)

		_, err := buildSourceJob(sj, podcontract.DefaultSeccompLocalhostProfile)
		require.Error(t, err)
	})

	t.Run("valid dotted and 63-character SnapshotJob names are accepted", func(t *testing.T) {
		for _, name := range []string{"warm.worker", strings.Repeat("a", 63)} {
			sj := minimalSnapshotJob()
			sj.Name = name

			_, err := buildSourceJob(sj, podcontract.DefaultSeccompLocalhostProfile)
			require.NoError(t, err)
		}
	})

	t.Run("empty targetContainers is a terminal spec error, not a panic", func(t *testing.T) {
		sj := minimalSnapshotJob()
		sj.Spec.PodSnapshotTemplate.TargetContainers = nil

		_, err := buildSourceJob(sj, podcontract.DefaultSeccompLocalhostProfile)
		require.Error(t, err)
	})

	t.Run("invalid PodSnapshot metadata is a terminal spec error", func(t *testing.T) {
		tests := map[string]*snapshotv1alpha1.PodSnapshotTemplateMetadata{
			"invalid label": {
				Labels: map[string]string{"example.com/team": strings.Repeat("x", 64)},
			},
			"invalid annotation": {
				Annotations: map[string]string{"not a qualified annotation key": "value"},
			},
			"reserved owner label": {
				Labels: map[string]string{snapshotv1alpha1.SnapshotJobOwnerLabel: "caller"},
			},
		}
		for name, metadata := range tests {
			t.Run(name, func(t *testing.T) {
				sj := minimalSnapshotJob()
				sj.Spec.PodSnapshotTemplate.Metadata = metadata

				_, err := buildSourceJob(sj, podcontract.DefaultSeccompLocalhostProfile)
				require.Error(t, err)
			})
		}
	})

	t.Run("more than one targetContainers entry is a terminal spec error", func(t *testing.T) {
		// The CRD caps this at MaxItems=1, but this is defense in depth for an
		// object that bypassed CEL validation — v1alpha1 supports exactly one
		// target, so a second entry must not be silently ignored.
		sj := minimalSnapshotJob()
		sj.Spec.PodTemplate.Spec.Containers = append(sj.Spec.PodTemplate.Spec.Containers,
			corev1.Container{Name: "helper", Image: "test:latest"})
		sj.Spec.PodSnapshotTemplate.TargetContainers = []string{"worker", "helper"}

		_, err := buildSourceJob(sj, podcontract.DefaultSeccompLocalhostProfile)
		require.Error(t, err)
	})

	t.Run("target container absent from podTemplate is a terminal spec error", func(t *testing.T) {
		sj := minimalSnapshotJob()
		sj.Spec.PodSnapshotTemplate.TargetContainers = []string{"does-not-exist"}

		_, err := buildSourceJob(sj, podcontract.DefaultSeccompLocalhostProfile)
		require.Error(t, err)
	})

	t.Run("empty podTemplate containers is a terminal spec error", func(t *testing.T) {
		sj := minimalSnapshotJob()
		sj.Spec.PodTemplate.Spec.Containers = nil

		_, err := buildSourceJob(sj, podcontract.DefaultSeccompLocalhostProfile)
		require.Error(t, err)
	})
}

func TestBuildSourceJobSeccompProfile(t *testing.T) {
	runtimeDefault := &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault}
	for _, tc := range []struct {
		name     string
		profile  string
		template *corev1.SeccompProfile
		want     *corev1.SeccompProfile
	}{
		{
			name:    "sets the configured profile",
			profile: "profiles/custom.json",
			want:    &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeLocalhost, LocalhostProfile: ptr.To("profiles/custom.json")},
		},
		{
			name:     "replaces the Pod template's profile",
			profile:  "profiles/custom.json",
			template: runtimeDefault,
			want:     &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeLocalhost, LocalhostProfile: ptr.To("profiles/custom.json")},
		},
		{
			name: "empty sets no profile",
		},
		{
			name:     "empty keeps the Pod template's profile",
			template: runtimeDefault,
			want:     runtimeDefault,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sj := minimalSnapshotJob()
			if tc.template != nil {
				sj.Spec.PodTemplate.Spec.SecurityContext = &corev1.PodSecurityContext{SeccompProfile: tc.template.DeepCopy()}
			}

			job, err := buildSourceJob(sj, tc.profile)
			require.NoError(t, err)

			var got *corev1.SeccompProfile
			if sc := job.Spec.Template.Spec.SecurityContext; sc != nil {
				got = sc.SeccompProfile
			}
			assert.Equal(t, tc.want, got)
		})
	}
}

func requireContainer(t *testing.T, containers []corev1.Container, name string) *corev1.Container {
	t.Helper()
	for i := range containers {
		if containers[i].Name == name {
			return &containers[i]
		}
	}
	t.Fatalf("container %q not found in %#v", name, containers)
	return nil
}

// getBatchJobByName finds a Job in a fake client's tracked objects by name. Shared
// across this file and snapshotjob_reconciler_test.go — those tests only care
// whether/what got created, not the full build matrix already covered above.
func getBatchJobByName(jobs *batchv1.JobList, name string) *batchv1.Job {
	for i := range jobs.Items {
		if jobs.Items[i].Name == name {
			return &jobs.Items[i]
		}
	}
	return nil
}
