// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package session

// BarrierArrivals holds the current arrivals by barrier and member.
// Callers validate membership before recording an arrival.
type BarrierArrivals map[string]map[string]struct{}

// Record applies a put or deletion and reports whether an arrival changed.
func (a BarrierArrivals) Record(barrier, member string, present bool) bool {
	members := a[barrier]
	_, arrived := members[member]
	if present == arrived {
		return false
	}
	if present {
		if members == nil {
			members = make(map[string]struct{})
			a[barrier] = members
		}
		members[member] = struct{}{}
	} else {
		delete(members, member)
		if len(members) == 0 {
			delete(a, barrier)
		}
	}
	return true
}

// Released reports whether every member has arrived at a barrier.
func (a BarrierArrivals) Released(barrier string, members int) bool {
	return len(a[barrier]) == members
}

// Waiting reports whether any barrier has some arrivals but still needs more.
func (a BarrierArrivals) Waiting(members int) bool {
	for name := range a {
		if !a.Released(name, members) {
			return true
		}
	}
	return false
}
