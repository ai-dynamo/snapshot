// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"
	"errors"
	"fmt"

	ktypes "k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

// Broker owns all filesystem changes in the managed cache.
type Broker interface {
	Clean(context.Context) error
	ResetNodeCache(context.Context) error
}

var (
	errCacheReplaced = errors.New("node cache object replaced or deleted")
	errCacheShutdown = errors.New("cache controller stopped")
)

type operation struct {
	cacheUID ktypes.UID
	reset    bool
	cancel   context.CancelCauseFunc
}

type outcome struct {
	op  *operation
	err error
}

func (c *Controller) startOperation(ctx context.Context, op *operation) {
	opCtx, cancel := context.WithCancelCause(ctx)
	op.cancel = cancel
	op.cacheUID = c.cacheUID
	c.local = op
	go func() {
		defer cancel(nil)
		c.done <- outcome{op: op, err: c.clean(opCtx, op)}
	}()
}

// A reset belongs to one live object. Draining a failed Abort on an
// initialized cache must leave all published copies in place.
func (c *Controller) clean(ctx context.Context, op *operation) error {
	drainCtx, cancel := context.WithTimeout(ctx, cacheBrokerCallTimeout)
	err := c.broker.Clean(drainCtx)
	cancel()
	if err != nil {
		return fmt.Errorf("drain node cache fills: %w", err)
	}
	if !op.reset {
		return nil
	}
	obj, err := c.read(ctx)
	if err != nil {
		return fmt.Errorf("confirm node cache before reset: %w", err)
	}
	if obj == nil || obj.UID != op.cacheUID {
		return errCacheReplaced
	}
	if obj.Status.Initialized {
		return nil
	}
	resetCtx, stop := context.WithTimeout(ctx, cacheBrokerCallTimeout)
	defer stop()
	if err := c.broker.ResetNodeCache(resetCtx); err != nil {
		return fmt.Errorf("reset node cache %s/%s: %w", c.node, op.cacheUID, err)
	}
	return nil
}

// report logs a failure once, and its recovery once.
func report(ctx context.Context, operation string, err error, lastError *string) {
	message := ""
	if err != nil {
		message = err.Error()
	}
	if *lastError == message {
		return
	}
	*lastError = message
	if err != nil {
		log.FromContext(ctx).Error(err, "Node cache operation failed", "operation", operation)
		return
	}
	log.FromContext(ctx).Info("Node cache operation recovered", "operation", operation)
}
