// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"fmt"

	"github.com/ai-dynamo/snapshot/agent/internal/executor"
	"github.com/ai-dynamo/snapshot/api/podcontract"
)

// coldStartable reports whether the container of a failed restore can run its
// own command in place. It is false when the attempt changed the container
// (ContainerChanged), or left something it could not undo (Cleanup).
//
// The NonRetryable boolean is ignored on purpose. NonRetryable is true when
// another restore attempt cannot succeed. A cold start does not retry the
// restore, so NonRetryable does not make it unsafe.
//
// This function does not check that the restore proxy is still PID 1. Use
// coldStartTarget for that.
func coldStartable(f *executor.RestoreFailure) bool {
	return f != nil && !f.ContainerChanged && f.Cleanup == nil
}

// checkRestoreProxyFn checks that a host PID is the restore proxy, running as
// PID 1 of its container. Tests replace it.
var checkRestoreProxyFn = executor.CheckRestoreProxy

// coldStartTarget returns the host PID of PID 1 in the destination container,
// when the agent can still ask that process for a cold start: the container
// runs, and PID 1 is the restore proxy.
//
// coldStartable cannot know this. A failed restore attempt can stop the
// container, and the proxy is then gone or replaced. Only the proxy reads the
// cold-start file, so a file written to any other PID 1 does nothing.
func (op *restoreOperation) coldStartTarget(ctx context.Context) (int, error) {
	hostPID, _, err := op.controller.runtime.ResolveContainer(ctx, op.containerID)
	if err != nil {
		return 0, fmt.Errorf("find the PID 1 of container %s: %w", op.containerID, err)
	}
	if err := checkRestoreProxyFn(hostPID); err != nil {
		return 0, err
	}
	return hostPID, nil
}

// writeColdStart asks the restore proxy that is PID 1 at hostPID to run the
// container's own command. The file is empty: the proxy reads only that it
// exists.
//
// It writes through the container's root filesystem and has no fallback to the
// node's Pod directory. That fallback is for a container with no process
// running, and there is then no proxy to read the file.
func (w *NodeController) writeColdStart(hostPID int) error {
	return w.writeControlSentinelFn(hostPID, podcontract.ColdStartFile, nil)
}
