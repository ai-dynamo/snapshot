// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"sync"
	"time"
)

// restoreShutdownDrainBudget leaves time for process exit within the default
// Pod termination grace period.
const restoreShutdownDrainBudget = 10 * time.Second

// restoreDrain keeps group publication alive briefly after shutdown. The
// mutex closes admission to new group workers before close waits for them.
type restoreDrain struct {
	ctx    context.Context
	cancel context.CancelFunc

	mu      sync.Mutex
	closed  bool
	workers int
	drained chan struct{}
}

func newRestoreDrain(ctx context.Context) *restoreDrain {
	publication, cancel := context.WithCancel(context.WithoutCancel(ctx))
	return &restoreDrain{ctx: publication, cancel: cancel, drained: make(chan struct{})}
}

func (d *restoreDrain) begin() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return false
	}
	d.workers++
	return true
}

func (d *restoreDrain) end() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.workers--
	if d.closed && d.workers == 0 {
		close(d.drained)
	}
}

func (d *restoreDrain) close(deadline time.Time) {
	d.mu.Lock()
	d.closed = true
	if d.workers == 0 {
		close(d.drained)
	}
	d.mu.Unlock()

	cutoff := time.AfterFunc(time.Until(deadline), d.cancel)
	defer cutoff.Stop()
	defer d.cancel()
	select {
	case <-d.drained:
	case <-d.ctx.Done():
	}
}
