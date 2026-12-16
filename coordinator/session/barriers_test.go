// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package session

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestBarrierArrivals checks changes, release, and pruning as updates arrive.
func TestBarrierArrivals(t *testing.T) {
	arrivals := make(BarrierArrivals)
	for _, tt := range []struct {
		name, member string
		present      bool
		changed      bool
		released     bool
		waiting      bool
		size         int
	}{
		{name: "absent deletion", member: "a"},
		{name: "first arrival", member: "a", present: true, changed: true, waiting: true, size: 1},
		{name: "duplicate arrival", member: "a", present: true, waiting: true, size: 1},
		{name: "last arrival", member: "b", present: true, changed: true, released: true, size: 1},
		{name: "lost arrival", member: "b", changed: true, waiting: true, size: 1},
		{name: "last deletion", member: "a", changed: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.changed, arrivals.Record("admitted", tt.member, tt.present))
			assert.Equal(t, tt.released, arrivals.Released("admitted", 2))
			assert.Equal(t, tt.waiting, arrivals.Waiting(2))
			assert.Len(t, arrivals, tt.size)
		})
	}
}
