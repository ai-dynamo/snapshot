// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package natswatch starts and drains JetStream watches.
package natswatch

import (
	"context"
	"slices"

	"github.com/nats-io/nats.go/jetstream"
)

// Watch owns a JetStream watch and its cancellation.
type Watch struct {
	watcher jetstream.KeyWatcher
	cancel  context.CancelFunc
}

// Updates returns the entries delivered by the watch.
func (w *Watch) Updates() <-chan jetstream.KeyValueEntry { return w.watcher.Updates() }

// Stop cancels the watch without waiting for delivery to stop.
func (w *Watch) Stop() { w.cancel() }

// Start bounds watch creation by ctx and its lifetime by life. If it returns
// a watch with an error, the watch is already cancelled and still needs draining.
func Start(
	ctx, life context.Context, bucket jetstream.KeyValue, keys []string, opts ...jetstream.WatchOpt,
) (*Watch, error) {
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
	if w == nil {
		return nil, err
	}
	return &Watch{watcher: w, cancel: cancel}, err
}

// Drain consumes updates after the watch is cancelled. A watch cancelled during
// WatchFiltered can leave its channel open (nats-io/nats.go#2223). Once the
// connection closes, drain the remaining updates to free any blocked delivery.
func (w *Watch) Drain(connClosed <-chan struct{}) {
	updates := w.Updates()
	for {
		select {
		case _, ok := <-updates:
			if !ok {
				return
			}
		case <-connClosed:
			for {
				select {
				case _, ok := <-updates:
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
