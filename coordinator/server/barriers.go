// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package server

import (
	"time"

	"github.com/ai-dynamo/snapshot/coordinator/session"
)

const (
	barrierLogInterval      = 10 * time.Second
	maxLoggedMissingMembers = 8
)

// logWaitingBarriers reports the members that have yet to reach each barrier.
func (s *Server) logWaitingBarriers(a *hostedSession, arrivals session.BarrierArrivals) {
	for name, atBarrier := range arrivals {
		if arrivals.Released(name, len(a.members)) {
			continue
		}
		missingCount := len(a.members) - len(atBarrier)
		missing := make([]string, 0, min(missingCount, maxLoggedMissingMembers))
		for _, member := range a.members {
			if _, arrived := atBarrier[member.ID]; !arrived {
				missing = append(missing, member.ID)
				if len(missing) == maxLoggedMissingMembers {
					break
				}
			}
		}
		s.cfg.Log.Info("Waiting for members at a barrier", "attempt", a.spec.UID,
			"barrier", name, "arrived", len(atBarrier), "members", len(a.members),
			"missingMembers", missing, "additionalMissingMembers", missingCount-len(missing))
	}
}
