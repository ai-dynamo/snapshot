// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"runtime"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/ai-dynamo/snapshot/agent/internal/executor"
	"github.com/ai-dynamo/snapshot/agent/internal/pagebroker"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
	"github.com/ai-dynamo/snapshot/api/compat"
	"github.com/ai-dynamo/snapshot/api/podcontract"
)

// A checkpoint whose manifest cannot be read is not incompatible, it is broken.
// The restore path reads the manifest again and reports that; refusing here
// would report the wrong outcome and hide the real error.
func TestPreflightCompatibilityAllowsUnreadableManifest(t *testing.T) {
	r := newGatedRestore(t, compat.Mismatch{Check: "kernel-version"})
	path := writeTestArtifact(t, r.controller.config.Storage.BasePath, "no-manifest-here", nil)

	err := r.controller.compatibility.preflightCompatibility(context.Background(), r.pod, &restoreArtifact{
		SourceContainerName: gatedRestoreContainer,
		Path:                path,
	}, gatedRestoreMappings(), false)

	require.NoError(t, err)
	assert.Empty(t, r.comparison.calls, "comparison ran without a manifest")

	// Allowed, but not in silence: an operator has to be able to tell that the
	// gate did not run.
	events := r.events(t, restoreCompatUncheckedReason)
	require.Len(t, events, 1)
	assert.Equal(t, corev1.EventTypeWarning, events[0].Type)
	assert.Contains(t, events[0].Message, "manifest at "+path+" is unreadable")
	require.Len(t, r.logs.fieldsOf("Skipping restore compatibility gate; checkpoint manifest is unreadable"), 1)
}

func TestPreflightCompatibilityComparesTheRecordedEnvironment(t *testing.T) {
	r := newGatedRestore(t)
	path := writeTestArtifact(t, r.controller.config.Storage.BasePath, "mounted-content", &types.CheckpointManifest{
		Artifact: types.ArtifactManifest{ContentUID: "mounted-content", ContainerName: gatedRestoreContainer},
		CRIUDump: types.CRIUDumpManifest{
			ExtMnt: map[string]string{
				"/model-cache": "/model-cache",
				"/etc/hosts":   "/etc/hosts",
			},
		},
	})

	err := r.controller.compatibility.preflightCompatibility(context.Background(), r.pod, &restoreArtifact{
		SourceContainerName: gatedRestoreContainer,
		Path:                path,
	}, gatedRestoreMappings(), false)

	require.NoError(t, err)
	require.Len(t, r.comparison.calls, 1)
	assert.Equal(t, compat.GatePreflight, r.comparison.calls[0].gate)
	assert.Equal(t, []string{"/etc/hosts", "/model-cache"}, r.comparison.calls[0].source.ExternalizedMounts)
}

// Bound content has no local manifest path; the gate fetches it from
// PageBroker the same way the restore path itself does, so a bound checkpoint
// gets the same preflight scrutiny as a legacy one.
func TestPreflightCompatibilityFetchesTheManifestForBoundContentFromPageBroker(t *testing.T) {
	r := newGatedRestore(t)
	artifact := &pagebroker.PublishedArtifact{StoreId: "store-a", ArtifactHandle: "artifacts/mounted-content/containers/" + gatedRestoreContainer}
	manifest := &types.CheckpointManifest{
		Artifact: types.ArtifactManifest{ContentUID: "mounted-content", ContainerName: gatedRestoreContainer},
		CRIUDump: types.CRIUDumpManifest{
			ExtMnt: map[string]string{"/model-cache": "/model-cache"},
		},
	}
	var requested *pagebroker.PublishedArtifact
	r.controller.manifests.fetch = func(_ context.Context, a *pagebroker.PublishedArtifact) (*types.CheckpointManifest, error) {
		requested = a
		return manifest, nil
	}

	err := r.controller.compatibility.preflightCompatibility(context.Background(), r.pod, &restoreArtifact{
		SourceContainerName: gatedRestoreContainer,
		PublishedArtifact:   artifact,
	}, gatedRestoreMappings(), false)

	require.NoError(t, err)
	assert.Same(t, artifact, requested)
	require.Len(t, r.comparison.calls, 1)
	assert.Equal(t, compat.GatePreflight, r.comparison.calls[0].gate)
	assert.Equal(t, []string{"/model-cache"}, r.comparison.calls[0].source.ExternalizedMounts)
}

// A broker that accepts the metadata request and never answers must not hold
// the restore worker: the preflight fetch runs under its own deadline.
func TestPreflightCompatibilityBoundsTheManifestFetch(t *testing.T) {
	r := newGatedRestore(t)
	var deadline time.Time
	var hasDeadline bool
	r.controller.manifests.fetch = func(ctx context.Context, _ *pagebroker.PublishedArtifact) (*types.CheckpointManifest, error) {
		deadline, hasDeadline = ctx.Deadline()
		return nil, errors.New("no reply from PageBroker")
	}

	err := r.controller.compatibility.preflightCompatibility(context.Background(), r.pod, &restoreArtifact{
		SourceContainerName: gatedRestoreContainer,
		PublishedArtifact:   &pagebroker.PublishedArtifact{StoreId: "store-a", ArtifactHandle: "artifacts/mounted-content/containers/" + gatedRestoreContainer},
	}, gatedRestoreMappings(), false)

	require.NoError(t, err)
	require.True(t, hasDeadline)
	assert.WithinDuration(t, time.Now().Add(restorePreflightManifestTimeout), deadline, 5*time.Second)
}

// This is the regression the gate exists to catch: a bound capture restored
// into less memory than it was taken with has to be refused before any CRIU
// work, exactly like a legacy one.
func TestPreflightCompatibilityRefusesBoundContentOnMismatch(t *testing.T) {
	mismatch := compat.Mismatch{Check: "memory-limit", Source: "32Gi", Target: "1Gi"}
	r := newGatedRestore(t, mismatch)
	r.controller.manifests.fetch = func(context.Context, *pagebroker.PublishedArtifact) (*types.CheckpointManifest, error) {
		return &types.CheckpointManifest{
			Artifact: types.ArtifactManifest{ContentUID: "mounted-content", ContainerName: gatedRestoreContainer},
		}, nil
	}

	err := r.controller.compatibility.preflightCompatibility(context.Background(), r.pod, &restoreArtifact{
		SourceContainerName: gatedRestoreContainer,
		PublishedArtifact:   &pagebroker.PublishedArtifact{StoreId: "store-a", ArtifactHandle: "artifacts/mounted-content/containers/" + gatedRestoreContainer},
	}, gatedRestoreMappings(), false)

	var incompatible *compat.IncompatibleError
	require.ErrorAs(t, err, &incompatible)
	assert.Equal(t, []compat.Mismatch{mismatch}, incompatible.Mismatches)
}

// A bound artifact PageBroker cannot (yet) produce a manifest for is treated
// the same as an unreadable local one: not an incompatibility, since the
// restore path itself reports the real error.
func TestPreflightCompatibilityAllowsAnUnreachableBoundManifest(t *testing.T) {
	r := newGatedRestore(t, compat.Mismatch{Check: "kernel-version"})
	r.controller.manifests.fetch = func(context.Context, *pagebroker.PublishedArtifact) (*types.CheckpointManifest, error) {
		return nil, errors.New("artifact not found")
	}

	err := r.controller.compatibility.preflightCompatibility(context.Background(), r.pod, &restoreArtifact{
		SourceContainerName: gatedRestoreContainer,
		PublishedArtifact:   &pagebroker.PublishedArtifact{StoreId: "store-a", ArtifactHandle: "artifacts/mounted-content/containers/" + gatedRestoreContainer},
	}, gatedRestoreMappings(), false)

	require.NoError(t, err)
	assert.Empty(t, r.comparison.calls, "comparison ran without a manifest")
	require.Len(t, r.events(t, restoreCompatUncheckedReason), 1)
}

// The gate compares the checkpoint against every destination, so each target
// side has to describe this node and its destination container.
func TestPreflightCompatibilityDescribesEveryRestoreTarget(t *testing.T) {
	r := newGatedRestore(t)
	r.controller.config.HostKernelVersion = "5.15.0-1071-aws"
	r.controller.config.HostCPUFeatures = []string{"avx2", "sse2"}
	r.pod.Spec.Containers[0].Image = "nvcr.io/nvidia/tritonserver:24.09-py3"
	r.pod.Status.ContainerStatuses[0].ImageID = "sha256:deadbeef"
	r.pod.Spec.Containers = append(r.pod.Spec.Containers, corev1.Container{
		Name:  "engine-1",
		Image: "nvcr.io/nvidia/tritonserver:25.01-py3",
	})
	r.pod.Status.ContainerStatuses = append(r.pod.Status.ContainerStatuses, corev1.ContainerStatus{
		Name:    "engine-1",
		ImageID: "sha256:cafebabe",
	})

	mappings := append(gatedRestoreMappings(), podcontract.ContainerMapping{
		Source:      gatedRestoreContainer,
		Destination: "engine-1",
	})
	require.NoError(t, r.controller.compatibility.preflightCompatibility(context.Background(), r.pod, r.artifact, mappings, false))

	require.Len(t, r.comparison.calls, 2)
	assert.Equal(t, compat.Environment{
		CPUArch:       runtime.GOARCH,
		KernelVersion: "5.15.0-1071-aws",
		CPUFeatures:   []string{"avx2", "sse2"},
		Image:         "nvcr.io/nvidia/tritonserver:24.09-py3",
	}, r.comparison.calls[0].target)
	assert.Equal(t, compat.Environment{
		CPUArch:       runtime.GOARCH,
		KernelVersion: "5.15.0-1071-aws",
		CPUFeatures:   []string{"avx2", "sse2"},
		Image:         "nvcr.io/nvidia/tritonserver:25.01-py3",
	}, r.comparison.calls[1].target)
}

// The rule is tested in api/compat. This runs it through the gate, so the two
// sides it compares are what the checkpoint recorded and what this agent read
// at startup.
func TestPreflightRefusesACPUMissingAnInstructionSet(t *testing.T) {
	for name, tc := range map[string]struct {
		recorded []string
		offered  []string
		missing  string
	}{
		"the target lacks one the source had": {
			recorded: []string{"avx2", "avx512f", "sse2"},
			offered:  []string{"avx2", "sse2"},
			missing:  "avx512f",
		},
		"the target offers more": {
			recorded: []string{"sse2"},
			offered:  []string{"avx2", "sse2"},
		},
		"a checkpoint that recorded none": {
			offered: []string{"avx2", "sse2"},
		},
		"a node that could not read its own": {
			recorded: []string{"avx512f"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			r := newGatedRestore(t)
			r.controller.compatibility.compare = compat.Compare
			r.controller.config.HostCPUFeatures = tc.offered
			path := writeTestArtifact(t, r.controller.config.Storage.BasePath, "cpu-content", &types.CheckpointManifest{
				Artifact: types.ArtifactManifest{ContentUID: "cpu-content", ContainerName: gatedRestoreContainer},
				Host:     types.NewHostManifest(r.controller.config.HostKernelVersion, tc.recorded),
			})

			err := r.controller.compatibility.preflightCompatibility(context.Background(), r.pod, &restoreArtifact{
				SourceContainerName: gatedRestoreContainer,
				Path:                path,
			}, gatedRestoreMappings(), false)

			if tc.missing == "" {
				require.NoError(t, err)
				return
			}
			var incompatible *compat.IncompatibleError
			require.ErrorAs(t, err, &incompatible)
			assert.Equal(t, []compat.Mismatch{
				{Check: compat.CheckCPUFeatures, Source: tc.missing, Target: "missing"},
			}, incompatible.Mismatches)
		})
	}
}

// The refusal event is its own reason, so alerting that pages on restore
// failures does not fire on a restore that was never attempted.
func TestRefusalEmitsOneIncompatibleEventAtBothGates(t *testing.T) {
	mismatch := compat.Mismatch{Check: "cpu-arch", Source: "amd64", Target: "arm64"}
	wantMessage := "cpu-arch: source amd64, target arm64"

	assertOneEvent := func(t *testing.T, r *gatedRestore) {
		t.Helper()
		events := r.events(t, podcontract.RestoreReasonIncompatible)
		require.Len(t, events, 1)
		assert.Contains(t, events[0].Message, wantMessage)
		assert.Equal(t, corev1.EventTypeWarning, events[0].Type)
		assert.Empty(t, r.events(t, podcontract.RestoreReasonFailed), "refusal also reported a restore failure")
	}

	t.Run("preflight gate", func(t *testing.T) {
		r := newGatedRestore(t, mismatch)

		r.reconcile(t)

		assertOneEvent(t, r)
		assert.Empty(t, r.events(t, restoreRequestedReason), "refused restore still announced a request")
	})

	t.Run("inspect gate", func(t *testing.T) {
		r := newGatedRestore(t)
		r.controller.restoreFn = refuseWith(mismatch)

		r.runRestore(t)

		assertOneEvent(t, r)
	})
}

// The pod carries its own verdict on the condition every other restore outcome
// is published on, so a refusal is visible to anything that reads pods and is
// told apart from a failure by its reason alone.
func TestRefusalPublishesTheRestoredConditionAtBothGates(t *testing.T) {
	mismatch := compat.Mismatch{Check: "gpu-model", Source: "Tesla T4", Target: "NVIDIA A100-SXM4-40GB"}
	wantMessage := "gpu-model: source Tesla T4, target NVIDIA A100-SXM4-40GB"

	assertPublished := func(t *testing.T, r *gatedRestore) {
		t.Helper()
		condition := r.condition(t)
		assert.Equal(t, corev1.PodConditionType(podcontract.RestoredCondition), condition.Type)
		assert.Equal(t, corev1.ConditionFalse, condition.Status)
		assert.Equal(t, podcontract.RestoreReasonIncompatible, condition.Reason)
		// The condition and the event read as prose while the log keeps the
		// mismatch on its own, so an operator greps the same string a reader
		// starting from the pod is shown.
		assert.Contains(t, condition.Message, wantMessage)
		assert.Equal(t, wantMessage, r.refusalLog(t)["reason"])
	}

	t.Run("preflight gate", func(t *testing.T) {
		r := newGatedRestore(t, mismatch)

		r.reconcile(t)

		assertPublished(t, r)
	})

	t.Run("inspect gate", func(t *testing.T) {
		r := newGatedRestore(t)
		r.controller.restoreFn = refuseWith(mismatch)

		r.runRestore(t)

		assertPublished(t, r)
	})
}

func TestRefusalRecordsNoContainer(t *testing.T) {
	pod := restorePod(map[string]string{podcontract.RestoreFromAnnotation: "snapshot-a"})
	w := makeTestController(t, pod)

	w.refuseRestore(context.Background(), pod, &compat.IncompatibleError{
		Mismatches: []compat.Mismatch{{Check: "cpu-arch", Source: "amd64", Target: "arm64"}},
	})

	assertNoContainerRecorded(t, w, pod)
}

func TestRecordRestoreResultsReportsEveryIncompatibleDestination(t *testing.T) {
	r := newGatedRestore(t)
	requeue := r.controller.recordRestoreResults(
		context.Background(),
		r.pod,
		r.artifact,
		[]restoreResult{
			{destination: "engine-0", state: restoreResultIncompatible, reason: "gpu-model: source Tesla T4, target NVIDIA A100"},
			{destination: "engine-1", state: restoreResultIncompatible, reason: "gpu-count: source 1, target 0"},
		},
	)

	assert.False(t, requeue)
	condition := r.condition(t)
	assert.Equal(t, podcontract.RestoreReasonIncompatible, condition.Reason)
	assert.Contains(t, condition.Message, "engine-0: gpu-model")
	assert.Contains(t, condition.Message, "engine-1: gpu-count")
	assert.Empty(t, r.events(t, podcontract.RestoreReasonSucceeded))
}

// A refusal is terminal like any other restore failure: the pod is not compared
// again on the next resync, and the queue worker says why rather than silently
// dropping it.
func TestReconcileRestorePodLeavesARefusedPodAlone(t *testing.T) {
	r := newGatedRestore(t, compat.Mismatch{Check: "cpu-arch", Source: "amd64", Target: "arm64"})
	r.pod.Status.Conditions = append(r.pod.Status.Conditions, corev1.PodCondition{
		Type:    corev1.PodConditionType(podcontract.RestoredCondition),
		Status:  corev1.ConditionFalse,
		Reason:  podcontract.RestoreReasonIncompatible,
		Message: "cpu-arch: source amd64, target arm64",
	})

	r.reconcile(t)

	assert.Empty(t, r.comparison.calls, "already refused restore was compared again")
	assert.Empty(t, r.events(t, podcontract.RestoreReasonIncompatible), "already refused restore was refused again")
	assert.Len(t, r.events(t, restoreAlreadyFailedReason), 1)
}

// The escape hatches: with either one set, neither gate runs, so a checkpoint
// the policy table would turn down is still attempted.
func TestSkipCompatCheckTurnsOffTheGates(t *testing.T) {
	mismatch := compat.Mismatch{Check: "cpu-arch", Source: "amd64", Target: "arm64"}

	// Lets the restore start and end quickly, since the point here is only
	// whether the gate let it through.
	stopEarly := func(r *gatedRestore) {
		r.controller.restoreFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
			return executor.RestoreResult{}, errors.New("test restore stopped")
		}
	}

	t.Run("the pod annotation turns it off", func(t *testing.T) {
		r := newGatedRestore(t, mismatch)
		r.pod.Annotations[podcontract.SkipCompatCheckAnnotation] = "true"
		r.seedPod(t)
		stopEarly(r)

		r.reconcile(t)

		assert.Empty(t, r.comparison.calls, "skipped gate compared anyway")
		assert.Empty(t, r.events(t, podcontract.RestoreReasonIncompatible), "skipped gate refused the restore")
	})

	// A node with the gate off skips every restore it handles, whether or not
	// the pod asked for it.
	t.Run("the node config turns it off for an unannotated pod", func(t *testing.T) {
		r := newGatedRestore(t, mismatch)
		r.controller.config.Restore.SkipCompatCheck = true
		stopEarly(r)

		r.reconcile(t)

		assert.Empty(t, r.comparison.calls, "skipped gate compared anyway")
		assert.Empty(t, r.events(t, podcontract.RestoreReasonIncompatible), "skipped gate refused the restore")
	})

	// Gate B is inside the executor, past the point where either switch can be
	// read again, so the decision travels with the request. Without it, a
	// skipped restore would still be refused a few steps later.
	t.Run("the decision travels to the second gate", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			set  func(*gatedRestore)
			want bool
		}{
			{name: "checked", set: func(*gatedRestore) {}},
			{
				name: "skipped by pod",
				set: func(r *gatedRestore) {
					r.pod.Annotations[podcontract.SkipCompatCheckAnnotation] = "true"
				},
				want: true,
			},
			{
				name: "skipped by node",
				set:  func(r *gatedRestore) { r.controller.config.Restore.SkipCompatCheck = true },
				want: true,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				r := newGatedRestore(t)
				tc.set(r)
				r.seedPod(t)
				var requested executor.RestoreRequest
				r.controller.restoreFn = func(_ context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
					requested = req
					return executor.RestoreResult{}, errors.New("test restore stopped")
				}

				r.reconcile(t)

				assert.Equal(t, tc.want, requested.SkipCompatCheck)
			})
		}
	})

	// The annotation has to reach a pod the gate already turned down, or the
	// only way out of a wrong refusal is deleting and recreating the pod.
	t.Run("it reopens a pod that was already refused", func(t *testing.T) {
		r := newGatedRestore(t, mismatch)
		stopEarly(r)

		r.reconcile(t)
		require.Len(t, r.events(t, podcontract.RestoreReasonIncompatible), 1, "the gate did not refuse the restore")

		r.pod.Status.Conditions = append(r.pod.Status.Conditions, corev1.PodCondition{
			Type:    corev1.PodConditionType(podcontract.RestoredCondition),
			Status:  corev1.ConditionFalse,
			Reason:  podcontract.RestoreReasonIncompatible,
			Message: mismatch.Reason(),
		})
		r.pod.Annotations[podcontract.SkipCompatCheckAnnotation] = "true"
		r.seedPod(t)
		r.comparison.calls = nil
		restoreCalls := 0
		r.controller.restoreFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
			restoreCalls++
			return executor.RestoreResult{}, errors.New("test restore stopped")
		}

		r.reconcile(t)

		assert.Equal(t, 1, restoreCalls)
		assert.Empty(t, r.comparison.calls, "the reopened restore was compared anyway")
		assert.Len(t, r.events(t, podcontract.RestoreReasonIncompatible), 1, "the reopened restore was refused again")
	})
}

// Both gates log the same sentence for the same refusal, and each names the gate
// it came from, so an operator greps one field and learns how far the restore got
// before the node turned it down.
func TestRefusalIsLoggedWithTheSameReasonAtBothGates(t *testing.T) {
	mismatch := compat.Mismatch{Check: "memory-limit", Source: "32Gi", Target: "1Gi"}
	wantReason := "memory-limit: source 32Gi, target 1Gi"

	t.Run("preflight gate", func(t *testing.T) {
		r := newGatedRestore(t, mismatch)

		r.reconcile(t)

		refusal := r.refusalLog(t)
		assert.Equal(t, wantReason, refusal["reason"])
		assert.Equal(t, string(compat.GatePreflight), refusal["gate"])
		// The refusal names the pod it belongs to, so a reader does not have to
		// correlate on time.
		assert.Equal(t, "inference/restore-worker", refusal["pod"])
	})

	t.Run("inspect gate", func(t *testing.T) {
		r := newGatedRestore(t)
		r.controller.restoreFn = refuseWith(mismatch)

		r.runRestore(t)

		refusal := r.refusalLog(t)
		assert.Equal(t, wantReason, refusal["reason"])
		assert.Equal(t, string(compat.GateInspect), refusal["gate"])
	})
}

// A refusal from the second gate is not a CRIU failure, so it neither reports
// one nor kills the placeholder: killing it would restart the container straight
// back into the same answer.
func TestRunRestoreTreatsIncompatibleAsTerminal(t *testing.T) {
	r := newGatedRestore(t)
	rt := &fakeRuntime{}
	r.controller.runtime = rt
	sentinels := 0
	r.controller.writeRestoreSentinelFn = func(int, string, []byte) error {
		sentinels++
		return nil
	}
	r.controller.restoreFn = refuseWith(compat.Mismatch{Check: "cpu-arch", Source: "amd64", Target: "arm64"})

	requeue := r.runRestore(t)

	assert.False(t, requeue, "a refusal asked to be driven again")
	assert.Empty(t, r.events(t, podcontract.RestoreReasonFailed), "refusal reported itself as a restore failure")
	assert.Zero(t, sentinels, "refusal wrote restore-complete or restore-failed")
	assert.Empty(t, rt.resolvedContainerIDs, "refusal reached the placeholder kill path")
}

// The gate runs in preflight, before the restore is entered at all, so a refusal
// leaves no in-flight entry and no restore worker behind.
func TestReconcileRestorePodRefusesBeforeEnteringRestore(t *testing.T) {
	r := newGatedRestore(t, compat.Mismatch{Check: "memory-limit", Source: "32Gi", Target: "1Gi"})
	r.controller.restoreFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
		t.Error("a refused restore was entered")
		return executor.RestoreResult{}, nil
	}

	r.reconcile(t)

	assert.Len(t, r.comparison.calls, 1)
	assert.Empty(t, r.events(t, restoreRequestedReason), "refused restore still announced a request")
}

func refuseWith(mismatches ...compat.Mismatch) func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
	return func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
		return executor.RestoreResult{}, compat.NewIncompatibleError(compat.GateInspect, mismatches)
	}
}

// What is recorded at capture describes one container, so a multi-container pod
// must not contribute another container's image or limits.
func TestPodEnvironmentReadsTheTargetContainer(t *testing.T) {
	pod := &corev1.Pod{
		Spec: corev1.PodSpec{Containers: []corev1.Container{
			{
				Name:  "sidecar",
				Image: "busybox:1.36",
				Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("1"),
					corev1.ResourceMemory: resource.MustParse("256Mi"),
				}},
			},
			{
				Name:  "main",
				Image: "nvcr.io/nvidia/tritonserver:24.09-py3",
				Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("4"),
					corev1.ResourceMemory: resource.MustParse("16Gi"),
				}},
			},
		}},
		Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{
			{Name: "sidecar", ImageID: "sha256:sidecar"},
			{Name: "main", ImageID: "docker-pullable://nvcr.io/nvidia/tritonserver@sha256:deadbeef"},
		}},
	}

	assert.Equal(t, compat.Environment{
		Image:       "nvcr.io/nvidia/tritonserver:24.09-py3",
		CPULimit:    "4",
		MemoryLimit: "16Gi",
	}, podEnvironment(pod, "main"))
}

// A value the pod does not carry stays unknown. An unlimited container is not a
// container limited to zero.
func TestPodEnvironmentLeavesWhatThePodDoesNotSayUnknown(t *testing.T) {
	pod := &corev1.Pod{
		Spec: corev1.PodSpec{Containers: []corev1.Container{{
			Name:  "main",
			Image: "busybox:1.36",
			Resources: corev1.ResourceRequirements{Limits: corev1.ResourceList{
				corev1.ResourceMemory: resource.MustParse("16Gi"),
			}},
		}}},
	}

	assert.Equal(t, compat.Environment{Image: "busybox:1.36", MemoryLimit: "16Gi"}, podEnvironment(pod, "main"))
	assert.Equal(t, compat.Environment{}, podEnvironment(pod, "absent"), "a container not in the pod")
}

// The refresh environment can hold Secret values. The agent warns, once per
// restore, when the control volume keeps them on the node's disk.
func TestRestoreWarnsAboutAControlVolumeOnDisk(t *testing.T) {
	tests := []struct {
		name   string
		medium corev1.StorageMedium
		want   int
	}{
		{name: "in memory", medium: corev1.StorageMediumMemory},
		{name: "on disk", medium: corev1.StorageMediumDefault, want: 1},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := newGatedRestore(t)
			for i := range r.pod.Spec.Volumes {
				if r.pod.Spec.Volumes[i].Name == podcontract.SnapshotControlVolumeName {
					r.pod.Spec.Volumes[i].EmptyDir.Medium = tc.medium
				}
			}
			r.seedPod(t)
			r.controller.restoreFn = func(context.Context, snapshotruntime.Runtime, logr.Logger, executor.RestoreRequest, executor.RestoreMounter) (executor.RestoreResult, error) {
				return executor.RestoreResult{PlaceholderHostPID: 100, RestoredPID: 1}, nil
			}

			r.runRestore(t)

			events := r.events(t, controlVolumeOnDiskReason)
			require.Len(t, events, tc.want)
			if tc.want != 0 {
				assert.Equal(t, corev1.EventTypeWarning, events[0].Type)
			}
		})
	}
}
