// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package executor

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/ai-dynamo/snapshot/agent/internal/nsmount"
	"github.com/ai-dynamo/snapshot/agent/internal/pagebroker"
)

const failedRestoreTerminationTimeout = 30 * time.Second

type restoreMount struct {
	action        string
	point         nsmount.MountPoint
	keepOnSuccess bool
}

func cleanupRestoreMounts(ctx context.Context, mounts []restoreMount, restored bool) error {
	var cleanupErr error
	cleanupCtx := context.WithoutCancel(ctx)
	for i := len(mounts) - 1; i >= 0; i-- {
		if restored && mounts[i].keepOnSuccess {
			if err := mounts[i].point.Release(); err != nil {
				cleanupErr = errors.Join(cleanupErr, fmt.Errorf("release retained mount namespace: %w", err))
			}
			continue
		}
		if err := mounts[i].point.Unmount(cleanupCtx); err != nil {
			cleanupErr = errors.Join(cleanupErr, fmt.Errorf("%s: %w", mounts[i].action, err))
		}
	}
	return cleanupErr
}

// abortRestoreTransaction keeps failed targets alive until the broker confirms
// that all imported CUDA mappings and storage transfers have been drained.
func abortRestoreTransaction(ctx context.Context, gpu *pagebroker.CustomStorageExecution, terminate func(context.Context) error) error {
	abortErr := gpu.Abort(ctx)
	if terminate != nil {
		stopCtx, stop := context.WithTimeout(context.Background(), failedRestoreTerminationTimeout)
		defer stop()
		if err := terminate(stopCtx); err != nil {
			return errors.Join(abortErr, fmt.Errorf("terminate failed restore after GPU drain: %w", err))
		}
	}
	return abortErr
}
