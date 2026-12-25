// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/go-logr/logr"

	"github.com/ai-dynamo/snapshot/agent/internal/executor"
	"github.com/ai-dynamo/snapshot/agent/internal/lifecyclehooks"
)

var errNotificationOwnershipUnknown = errors.New("ownership is unknown before post-restore notification")

type groupNotification struct {
	destination destination
	action      postRestoreHandler
	target      lifecyclehooks.PostRestoreTarget
	// warnFn gets the errors of the action itself, not those of the checks
	// before it.
	warnFn func(context.Context, error)
}

func (n groupNotification) Notify(ctx context.Context) (bool, error) {
	live, err := n.destination.verifiedPod(ctx)
	if kind := classifyDestinationError(err); kind == destinationChanged || kind == destinationGone {
		return false, err
	}
	if err != nil {
		return false, fmt.Errorf("%w: %w", errNotificationOwnershipUnknown, err)
	}
	n.target.Pod = live
	if _, http := n.action.(*lifecyclehooks.HTTPPostRestore); http {
		ip, err := n.destination.httpAddress(live)
		if err != nil {
			return classifyDestinationError(err) == destinationUnknown, err
		}
		n.target.PodIP = func(context.Context) (string, error) { return ip, nil }
	}
	if err := ctx.Err(); err != nil {
		return false, postRestoreStepError(executor.StepPostRestore, err)
	}
	if err := n.action.Notify(ctx, n.target); err != nil {
		n.warnFn(ctx, err)
		return true, err
	}
	return true, nil
}

// retryGroupNotify retries an action that failed while the application starts.
// An inconclusive ownership check must return to reconciliation. The
// standalone loop retries every action error.
func retryGroupNotify(ctx context.Context, log logr.Logger, period time.Duration, wait func(context.Context, time.Duration) error, notification groupNotification) error {
	for n := 1; ; n++ {
		retry, err := notification.Notify(ctx)
		if err == nil {
			log.Info("Post-restore action succeeded", "attempts", n)
			return nil
		}
		if !retry {
			return err
		}
		log.V(1).Info("Post-restore action failed; retrying", "attempt", n, "error", err.Error())
		if waitErr := wait(ctx, period); waitErr != nil {
			return postRestoreStepError(executor.StepPostRestore,
				fmt.Errorf("no success before the restore deadline after %d attempt(s); last error: %w", n, err))
		}
	}
}
