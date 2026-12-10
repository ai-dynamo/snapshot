// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package coordinator

import "context"

// resetControlGate wakes the watcher to start a fresh replay. Even before the
// callback runs, the connection counter prevents using the previous gate.
func (s *client) resetControlGate() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.replayed = false
	close(s.watchChanged)
	s.watchChanged = make(chan struct{})
}

// replayedControl opens the gate for the connection that delivered the
// initial control values.
func (s *client) replayedControl(connection uint64, watchChanged <-chan struct{}) {
	if !s.onConnection(connection) {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.watchChanged != watchChanged {
		return
	}
	s.replayed, s.replayedOn = true, connection
	close(s.wake)
	s.wake = make(chan struct{})
}

func (s *client) onConnection(connection uint64) bool {
	return !s.nc.IsReconnecting() && s.connection() == connection
}

// readyConnection numbers the connection an operation is starting on. A
// request already inside nats.go may cross a reconnect. The server grants
// read-only access to a lost session, and retry discards a cross-connection
// reply.
func (s *client) readyConnection(ctx context.Context) (uint64, error) {
	if !s.joined {
		return s.connection(), nil
	}
	for {
		if err := s.alive(); err != nil {
			return 0, err
		}
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		s.mu.Lock()
		replayed, connection := s.replayed, s.replayedOn
		changed, wake := s.watchChanged, s.wake
		s.mu.Unlock()
		if replayed && s.onConnection(connection) {
			s.mu.Lock()
			ready := s.replayed && s.replayedOn == connection && s.watchChanged == changed
			s.mu.Unlock()
			if ready {
				return connection, nil
			}
		}
		select {
		case <-wake:
		case <-s.life.Done():
			return 0, s.alive()
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
}
