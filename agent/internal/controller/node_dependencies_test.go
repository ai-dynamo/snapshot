// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"syscall"
	"time"

	"github.com/go-logr/logr"
)

type testNodeProcesses struct {
	signal func(logr.Logger, int, syscall.Signal, string) error
	revive func(context.Context, []int, string, logr.Logger) error
}

func (p *testNodeProcesses) Signal(log logr.Logger, pid int, sig syscall.Signal, reason string) error {
	if p.signal != nil {
		return p.signal(log, pid, sig, reason)
	}
	return nil
}

func (p *testNodeProcesses) Revive(ctx context.Context, pids []int, helper string, log logr.Logger) error {
	if p.revive != nil {
		return p.revive(ctx, pids, helper, log)
	}
	return nil
}

func observeCaptureRequeue(w *NodeController, addAfter func(string, time.Duration)) {
	queue := &recordedQueue[string]{TypedRateLimitingInterface: w.captureQueue, addAfter: addAfter}
	w.captureQueue = queue
	w.requeueCaptureFn = queue.AddAfter
}
