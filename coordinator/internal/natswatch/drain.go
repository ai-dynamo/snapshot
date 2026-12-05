// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package natswatch starts and drains JetStream watches.
package natswatch

import (
	"context"
	"slices"

	"github.com/nats-io/nats.go/jetstream"
)

// Start bounds watch creation by ctx and its lifetime by life. If it returns
// a watcher with an error, the caller still drains that watcher.
func Start(ctx, life context.Context, bucket jetstream.KeyValue, keys []string, opts ...jetstream.WatchOpt) (
	jetstream.KeyWatcher, context.CancelFunc, error,
) {
	watch, cancel := context.WithCancel(life)
	stop := context.AfterFunc(ctx, cancel)
	// WatchFiltered rewrites its list of keys.
	w, err := bucket.WatchFiltered(watch, slices.Clone(keys), opts...)
	if !stop() {
		err = context.Cause(ctx)
	}
	if err != nil {
		cancel()
	}
	return w, cancel, err
}

// Drain consumes updates after the watch is cancelled. A watch cancelled during
// WatchFiltered can leave its channel open (nats-io/nats.go#2223). Once the
// connection closes, drain the remaining updates to free any blocked delivery.
func Drain(w jetstream.KeyWatcher, connClosed <-chan struct{}) {
	for {
		select {
		case _, ok := <-w.Updates():
			if !ok {
				return
			}
		case <-connClosed:
			for {
				select {
				case _, ok := <-w.Updates():
					if !ok {
						return
					}
				default:
					return
				}
			}
		}
	}
}
