// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package coordinator

import (
	"context"
	"sync"
	"time"

	"github.com/ai-dynamo/snapshot/coordinator/internal/backoff"
	"github.com/ai-dynamo/snapshot/coordinator/session"
	"github.com/nats-io/nats.go/jetstream"
)

// controlWatcher records arrivals and the session's end from one ordered watch.
// Waiters retain no state here: only the barriers' arrivals, by member, remain.
// A recorded end freezes those arrivals before the connection closes.
type controlWatcher struct {
	s *client

	mu       sync.Mutex
	arrivals map[string]map[string]struct{}
	changed  chan struct{}
	err      error
}

func newControlWatcher(s *client) *controlWatcher {
	return &controlWatcher{s: s, arrivals: make(map[string]map[string]struct{}), changed: make(chan struct{})}
}

// run replays a fresh control watch on each connection. No normal
// operation can use the connection until replay completes.
func (c *controlWatcher) run() {
	defer c.s.wg.Done()
	s := c.s
	waits := backoff.New()
	for s.life.Err() == nil {
		s.mu.Lock()
		changed := s.watchChanged
		s.mu.Unlock()
		connection := s.connection()
		if !s.nc.IsConnected() {
			select {
			case <-changed:
			case <-s.life.Done():
			}
			continue
		}

		err := c.follow(connection, changed)
		if s.life.Err() != nil {
			return
		}
		if missing(err) && s.onConnection(connection) {
			s.log.Info("The coordinator lost the session")
			s.finish(session.ErrCoordinatorLost)
			return
		}
		if err == nil {
			waits = backoff.New()
			continue
		}
		select {
		case <-changed:
			waits = backoff.New()
		case <-time.After(waits.Step()):
		case <-s.life.Done():
		}
	}
}

func (c *controlWatcher) follow(connection uint64, changed <-chan struct{}) error {
	s := c.s
	var w watcher
	err := s.try(s.life, connection, func(ctx context.Context) error {
		var err error
		w, err = s.startWatch(ctx, s.control.kv, []string{session.KeyMeta, session.BarrierKey("*", "*"), session.KeyEnded})
		return err
	})
	if w.KeyWatcher != nil {
		defer s.stop(w)
	}
	if err != nil {
		return err
	}
	var epoch uint64
	for {
		select {
		case <-changed:
			return nil
		case <-s.life.Done():
			return nil
		case entry, open := <-w.Updates():
			if !s.onConnection(connection) {
				return nil
			}
			if !open {
				return errRetry
			}
			if entry == nil {
				if epoch == 0 || epoch != s.epoch.Load() {
					s.finish(session.ErrCoordinatorLost)
					return nil
				}
				s.replayedControl(connection, changed)
				continue
			}
			key, present := entry.Key(), entry.Operation() == jetstream.KeyValuePut
			if key == session.KeyMeta {
				var meta session.Meta
				if present && decodeMeta(entry.Value(), &meta) == nil {
					epoch = meta.Epoch
				}
				continue
			}
			// An old waiter can use only arrivals from its own session.
			// A replacement's terminal record can still report its outcome.
			if epoch != 0 && (epoch == s.epoch.Load() || key == session.KeyEnded) &&
				c.record(key, entry.Value(), present) {
				return nil
			}
		}
	}
}

func (c *controlWatcher) record(key string, value []byte, present bool) bool {
	if key == session.KeyEnded {
		if present {
			c.s.finish(session.EndedError(value))
			return true
		}
		return false
	}
	name, member, ok := session.ParseBarrierKey(key)
	if !ok {
		return false
	}
	if _, ok := c.s.ranks[member]; !ok {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return true
	}
	arrived := c.arrivals[name]
	if present {
		if _, ok := arrived[member]; ok {
			return false
		}
		if arrived == nil {
			arrived = make(map[string]struct{})
			c.arrivals[name] = arrived
		}
		arrived[member] = struct{}{}
	} else {
		if _, ok := arrived[member]; !ok {
			return false
		}
		delete(arrived, member)
		if len(arrived) == 0 {
			delete(c.arrivals, name)
		}
	}
	close(c.changed)
	c.changed = make(chan struct{})
	return false
}

// end freezes the ordered evidence and wakes every waiter. Local deadline and
// coordinator-loss paths also call it through finish.
func (c *controlWatcher) end(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err == nil {
		c.err = err
		close(c.changed)
	}
}

// wait reports a release recorded before the end, even if the end woke the
// caller first. Otherwise it returns the end's reason or the caller's error.
func (c *controlWatcher) wait(ctx context.Context, name string) error {
	for {
		c.mu.Lock()
		released := len(c.arrivals[name]) == len(c.s.ranks)
		err, changed := c.err, c.changed
		c.mu.Unlock()
		if released {
			return nil
		}
		if err != nil {
			return err
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		case <-c.s.life.Done():
			if c.s.Err() == nil {
				return c.s.alive()
			}
		}
	}
}
