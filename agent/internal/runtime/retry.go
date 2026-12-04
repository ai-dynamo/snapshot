// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"time"

	"k8s.io/apimachinery/pkg/util/wait"
)

const (
	containerOperationTimeout  = 30 * time.Second
	containerOperationAttempts = 4
)

// RetryContainerOperation bounds runtime work and its verification in one retry budget.
func RetryContainerOperation(ctx context.Context, operation func(context.Context) error) error {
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
