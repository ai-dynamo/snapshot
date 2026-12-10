// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"fmt"
	"os"

	"github.com/go-logr/logr"
	"k8s.io/client-go/kubernetes"

	"github.com/ai-dynamo/snapshot/agent/internal/executor"
	"github.com/ai-dynamo/snapshot/agent/internal/pagebroker"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
)

type checkpointRunner struct {
	config    *types.AgentConfig
	runtime   snapshotruntime.Runtime
	clientset kubernetes.Interface
}

// executorCheckpoint is the production checkpointFn. The reconciler has already resolved the
// container ID and host PID. It runs executor.Checkpoint to the destination and verifies the
// artifact directory. On dump or verification failure it SIGKILLs the CUDA-locked process before
// returning the error; on success the dump itself has already terminated the source process.
//
// When params.StoreID is set, PageBroker's descriptor is the proof of
// success, so the filesystem verification below does not run.
func (w *NodeController) executorCheckpoint(ctx context.Context, params CheckpointParams) (*pagebroker.PublishedArtifact, error) {
	log := logr.FromContextOrDiscard(ctx)

	req := executor.CheckpointRequest{
		ContainerID:          params.ContainerID,
		ContainerName:        params.ContainerName,
		ContentUID:           params.ContentUID,
		StartedAt:            params.StartedAt,
		NodeName:             w.config.NodeName,
		PodName:              params.Pod.Name,
		PodNamespace:         params.Pod.Namespace,
		PodIP:                params.Pod.Status.PodIP,
		Pod:                  podEnvironment(params.Pod, params.ContainerName),
		Clientset:            w.clientset,
		CuInterposeRequested: params.CuInterposeRequested,
		StoreID:              params.StoreID,
		Storage:              params.Storage,
		Origin:               params.Origin,
		CheckStagingCapacity: func() error { return w.staging.checkStagingCapacity(ctx, params.ContainerPID) },
		DumpRetriesRemaining: params.DumpRetriesRemaining,
		DumpWorthRepeating:   params.DumpWorthRepeating,
		OnDumpRepeat:         params.OnDumpRepeat,
		RecordStarted:        params.RecordStarted,
	}
	// Recovering the source belongs to runCheckpoint, which is the only place that
	// knows whether another attempt follows.
	artifact, err := executor.Checkpoint(ctx, w.runtime, log, req, w.config)
	if err != nil {
		return nil, fmt.Errorf("checkpoint: %w", err)
	}

	if params.StoreID != "" {
		return artifact, nil
	}

	info, statErr := os.Stat(params.HostPath)
	if statErr != nil || !info.IsDir() {
		var verifyErr error
		if statErr != nil {
			verifyErr = fmt.Errorf("verify checkpoint path %s: %w", params.HostPath, statErr)
		} else {
			verifyErr = fmt.Errorf("verify checkpoint path %s: not a directory", params.HostPath)
		}
		if killErr := w.killCheckpointProcess(log, params.ContainerPID, "checkpoint verification failed"); killErr != nil {
			log.Error(killErr, "Failed to kill target after checkpoint verification failure")
		}
		return nil, verifyErr
	}

	return nil, nil
}

// CheckpointMember returns the evidence the member needs to settle its capture.
func (w checkpointRunner) CheckpointMember(ctx context.Context, params CheckpointParams) (executor.CheckpointResult, error) {
	log := logr.FromContextOrDiscard(ctx)
	req := checkpointRequest(w.config.NodeName, w.clientset, params)
	result, err := executor.CheckpointMember(ctx, w.runtime, log, req, w.config)
	if err != nil {
		return result, fmt.Errorf("checkpoint: %w", err)
	}
	if params.StoreID == "" {
		err = verifyCheckpointPath(params.HostPath)
	}
	return result, err
}

func checkpointRequest(node string, pods kubernetes.Interface, params CheckpointParams) executor.CheckpointRequest {
	return executor.CheckpointRequest{
		ContainerID:          params.ContainerID,
		ContainerName:        params.ContainerName,
		ContentUID:           params.ContentUID,
		StartedAt:            params.StartedAt,
		NodeName:             node,
		PodName:              params.Pod.Name,
		PodNamespace:         params.Pod.Namespace,
		PodUID:               string(params.Pod.UID),
		PodIP:                params.Pod.Status.PodIP,
		Pod:                  podEnvironment(params.Pod, params.ContainerName),
		Clientset:            pods,
		CuInterposeRequested: params.CuInterposeRequested,
		StoreID:              params.StoreID,
		DumpRetriesRemaining: params.DumpRetriesRemaining,
		DumpWorthRepeating:   params.DumpWorthRepeating,
		OnDumpRepeat:         params.OnDumpRepeat,
		Group:                params.Group,
		RecordStarted:        params.RecordStarted,
	}
}

func verifyCheckpointPath(path string) error {
	info, statErr := os.Stat(path)
	if statErr != nil || !info.IsDir() {
		var verifyErr error
		if statErr != nil {
			verifyErr = fmt.Errorf("verify checkpoint path %s: %w", path, statErr)
		} else {
			verifyErr = fmt.Errorf("verify checkpoint path %s: not a directory", path)
		}
		return verifyErr
	}
	return nil
}
