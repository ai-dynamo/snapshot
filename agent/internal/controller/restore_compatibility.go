// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"fmt"
	"runtime"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/ai-dynamo/snapshot/agent/internal/pagebroker"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
	"github.com/ai-dynamo/snapshot/api/compat"
	"github.com/ai-dynamo/snapshot/api/podcontract"
)

// artifactManifestReader shares the PageBroker manifest fetch with capture status.
type artifactManifestReader struct {
	fetch func(context.Context, *pagebroker.PublishedArtifact) (*types.CheckpointManifest, error)
}

// restoreCompatibility compares the checkpoint manifest with the target environment.
type restoreCompatibility struct {
	config    *types.AgentConfig
	clientset kubernetes.Interface
	log       logr.Logger
	compare   func(compat.Gate, compat.Environment, compat.Environment) []compat.Mismatch
	manifests *artifactManifestReader
}

func (w restoreCompatibility) logRestoreRefusal(pod *corev1.Pod, incompatible *compat.IncompatibleError, reason string) {
	w.log.Info("Refusing restore; this node cannot run the checkpoint",
		"pod", fmt.Sprintf("%s/%s", pod.Namespace, pod.Name),
		"gate", string(incompatible.Gate),
		"reason", reason,
	)
}

func (w restoreCompatibility) skipCompatCheckRequested(pod *corev1.Pod) bool {
	return w.config.Restore.SkipCompatCheck ||
		podcontract.SkipCompatCheckFromAnnotations(pod.Annotations)
}

// preflightCompatibility returns nil when the restore may be attempted.
func (w restoreCompatibility) preflightCompatibility(
	ctx context.Context,
	pod *corev1.Pod,
	artifact *restoreArtifact,
	mappings []podcontract.ContainerMapping,
	skipCompatCheck bool,
) error {
	log := w.log.WithValues("pod", fmt.Sprintf("%s/%s", pod.Namespace, pod.Name), "container", artifact.SourceContainerName)
	if skipCompatCheck {
		log.Info("Restore compatibility check skipped by request", "gate", string(compat.GatePreflight))
		return nil
	}

	manifest, manifestLocation, err := w.preflightManifest(ctx, artifact)
	if err != nil {
		// An unreadable manifest is not an incompatibility. The restore path
		// reads it again and reports the real error from there, so refusing here
		// would relabel a broken artifact as an incompatible one.
		log.Info("Skipping restore compatibility gate; checkpoint manifest is unreadable",
			"artifact_path", manifestLocation,
			"error", err.Error(),
		)
		emitPodEvent(ctx, w.clientset, log, pod, snapshotEventComponent, corev1.EventTypeWarning,
			restoreCompatUncheckedReason,
			fmt.Sprintf("Restore compatibility not checked for container %s: checkpoint manifest at %s is unreadable: %v",
				artifact.SourceContainerName, manifestLocation, err),
		)
		return nil
	}

	sourceEnv := manifest.CompatEnvironment()
	for _, mapping := range mappings {
		mismatches := w.compare(
			compat.GatePreflight,
			sourceEnv,
			w.preflightTargetEnvironment(pod, mapping.Destination),
		)
		if len(mismatches) != 0 {
			return compat.NewIncompatibleError(compat.GatePreflight, mismatches)
		}
	}
	return nil
}

// preflightManifest returns the checkpoint manifest this gate compares against,
// branching on how the artifact resolves: the manifest already parsed during
// source selection for a node cache copy, a local path for legacy content, or
// a PageBroker metadata fetch (the same one the restore path itself uses) for
// bound content. The second return value names where it looked, for the
// unreadable-manifest log and event.
func (w restoreCompatibility) preflightManifest(ctx context.Context, artifact *restoreArtifact) (*types.CheckpointManifest, string, error) {
	if artifact.Manifest != nil {
		return artifact.Manifest, artifact.Path, nil
	}
	if artifact.PublishedArtifact != nil {
		location := artifact.PublishedArtifact.GetArtifactHandle()
		if w.manifests.fetch == nil {
			return nil, location, fmt.Errorf("no manifest fetcher configured for bound restore")
		}
		fetchCtx, cancel := context.WithTimeout(ctx, restorePreflightManifestTimeout)
		defer cancel()
		manifest, err := w.manifests.fetch(fetchCtx, artifact.PublishedArtifact)
		return manifest, location, err
	}
	manifest, err := types.ReadManifest(artifact.Path)
	return manifest, artifact.Path, err
}

// preflightTargetEnvironment describes what this node and this pod offer a
// restore before the placeholder container exists. It is assembled from what
// the agent already holds, so the gate costs no syscalls and no API reads.
func (w restoreCompatibility) preflightTargetEnvironment(pod *corev1.Pod, containerName string) compat.Environment {
	env := podEnvironment(pod, containerName)
	env.CPUArch = runtime.GOARCH
	env.KernelVersion = w.config.HostKernelVersion
	env.CPUFeatures = w.config.HostCPUFeatures
	return env
}
