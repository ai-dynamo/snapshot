// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"

	"github.com/ai-dynamo/snapshot/api/podcontract"
)

// restoreResultFiles end a restore proxy's wait. A destination container with
// one of them has a result: a restore reached it, or the agent asked for a cold
// start.
var restoreResultFiles = []string{
	podcontract.RestoreCompleteFile,
	podcontract.RestoreFailedFile,
	podcontract.ColdStartFile,
}

// runningDestination is a destination container that runs. The agent reaches
// its root filesystem through hostPID.
type runningDestination struct {
	name        string
	containerID string
	hostPID     int
}

// runningDestinations returns the restore Pod's destination containers that
// run, found as the restore finds them. A destination that does not run, or
// whose process cannot be found, is left out: a later run looks at it again.
func (w *NodeController) runningDestinations(ctx context.Context, pod *corev1.Pod) ([]runningDestination, error) {
	names, err := w.RestoreDestinations(ctx, pod)
	if err != nil {
		return nil, err
	}
	podKey := fmt.Sprintf("%s/%s", pod.Namespace, pod.Name)
	running := make([]runningDestination, 0, len(names))
	for _, name := range names {
		containerID := restoreContainerIDFromStatus(pod, name)
		if containerID == "" {
			continue
		}
		hostPID, _, err := w.runtime.ResolveContainer(ctx, containerID)
		if err != nil {
			w.log.V(1).Info("Cannot find the process of a destination container", "pod", podKey, "container", name, "container_id", containerID, "error", err.Error())
			continue
		}
		running = append(running, runningDestination{name: name, containerID: containerID, hostPID: hostPID})
	}
	return running, nil
}

// hasRestoreResult reports whether dir, in the container that hostPID runs in,
// holds one of restoreResultFiles.
func (w *NodeController) hasRestoreResult(hostPID int, dir string) (bool, error) {
	for _, name := range restoreResultFiles {
		exists, err := w.restoreSentinelExistsFn(hostPID, dir, name)
		if err != nil || exists {
			return exists, err
		}
	}
	return false, nil
}

// markDestinationsFailed writes restore-failed in each destination container
// that runs and has no restore result, for a restore that ended before it
// reached them: a failed preflight, a refusal, or a panic. Their restore
// proxies then end the containers instead of waiting for a restore that will
// not come. It is best effort, like markRestoreFailed.
func (w *NodeController) markDestinationsFailed(ctx context.Context, pod *corev1.Pod) {
	podKey := fmt.Sprintf("%s/%s", pod.Namespace, pod.Name)
	destinations, err := w.runningDestinations(ctx, pod)
	if err != nil {
		w.log.Error(err, "Cannot find the destination containers to write restore-failed in", "pod", podKey)
		return
	}
	for _, destination := range destinations {
		log := w.log.WithValues("pod", podKey, "container", destination.name, "container_id", destination.containerID)
		hasResult, err := w.hasRestoreResult(destination.hostPID, podcontract.RestoreSentinelDirPath)
		if err != nil {
			log.Error(err, "Cannot check the destination container for a restore result")
			continue
		}
		if hasResult {
			continue
		}
		if err := w.writeRestoreSentinelFn(destination.hostPID, podcontract.RestoreFailedFile, restoreFailedSentinelContents); err != nil {
			log.Error(err, "Failed to write restore-failed sentinel")
			continue
		}
		log.Info("Wrote restore-failed; the restore proxy ends the container")
	}
}
