// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package server

import (
	"strings"
	"time"

	"github.com/ai-dynamo/snapshot/coordinator/session"
)

const (
	barrierLogInterval      = 10 * time.Second
	maxLoggedMissingMembers = 8
)

// barrierArrivals holds the current member arrivals for each barrier, including
// completed barriers. A deletion can make a completed barrier wait again.
type barrierArrivals map[string]map[string]struct{}

// record applies a put or deletion of one valid member's arrival.
func (arrivals barrierArrivals) record(a *attempt, key string, present bool) {
	parts := strings.Split(key, ".")
	if len(parts) != 3 || session.ValidateName(parts[1]) != nil || !a.has(parts[2]) {
		return
	}
	name, member := parts[1], parts[2]
	atBarrier := arrivals[name]
	if present {
		if atBarrier == nil {
			atBarrier = make(map[string]struct{})
			arrivals[name] = atBarrier
		}
		atBarrier[member] = struct{}{}
		return
	}
	delete(atBarrier, member)
	if len(atBarrier) == 0 {
		delete(arrivals, name)
	}
}

// waiting reports whether at least one barrier has arrivals and needs more.
func (arrivals barrierArrivals) waiting(members int) bool {
	for _, atBarrier := range arrivals {
		if len(atBarrier) < members {
			return true
		}
	}
	return false
}

// logWaitingBarriers reports the members that have yet to reach each barrier.
func (s *Server) logWaitingBarriers(a *attempt, arrivals barrierArrivals) {
	for name, atBarrier := range arrivals {
		missingCount := len(a.members) - len(atBarrier)
		if missingCount == 0 {
			continue
		}
		missing := make([]string, 0, min(missingCount, maxLoggedMissingMembers))
		for _, member := range a.members {
			if _, arrived := atBarrier[member.ID]; !arrived {
				missing = append(missing, member.ID)
				if len(missing) == maxLoggedMissingMembers {
					break
				}
			}
		}
		s.log.Info("Waiting for members at a barrier", "attempt", a.spec.UID,
			"barrier", name, "arrived", len(atBarrier), "members", len(a.members),
			"missingMembers", missing, "additionalMissingMembers", missingCount-len(missing))
	}
}
