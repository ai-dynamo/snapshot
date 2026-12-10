// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/util/wait"
)

const (
	containerOperationTimeout  = 30 * time.Second
	containerOperationAttempts = 4
)

// retryContainerOperation bounds runtime work and its verification in one retry budget.
func retryContainerOperation(ctx context.Context, operation func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, containerOperationTimeout)
	defer cancel()
	var lastErr error
	err := wait.ExponentialBackoffWithContext(ctx, wait.Backoff{
		Duration: 100 * time.Millisecond,
		Factor:   2,
		Steps:    containerOperationAttempts,
	}, func(ctx context.Context) (bool, error) {
		lastErr = operation(ctx)
		return lastErr == nil, nil
	})
	if lastErr != nil {
		return lastErr
	}
	return err
}

type containerStopper interface {
	TerminateContainer(context.Context, string) error
}

// StopContainer stops an exact container within its own cleanup budget. Its
// caller may have reached a checkpoint or restore deadline already. A
// container that is already gone counts as stopped.
func StopContainer(ctx context.Context, rt containerStopper, id string) error {
	return retryContainerOperation(context.WithoutCancel(ctx), func(ctx context.Context) error {
		err := rt.TerminateContainer(ctx, id)
		if status.Code(err) == codes.NotFound {
			return nil
		}
		return err
	})
}
