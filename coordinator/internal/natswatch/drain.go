// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package natswatch contains shared JetStream watch cleanup.
package natswatch

import "github.com/nats-io/nats.go/jetstream"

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
