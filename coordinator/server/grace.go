// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package server

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/ai-dynamo/snapshot/coordinator/session"
	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/clock"
)

// followConnections follows members' connections through the server's
// connect and disconnect events, which the server publishes in the system
// account. One subscription carries both, so they are handled in the order
// the server sent them.
func (s *Server) followConnections() error {
	if _, err := s.events.Subscribe("$SYS.ACCOUNT."+appAccount+".*", s.event); err != nil {
		return fmt.Errorf("follow members' connections: %w", err)
	}
	if err := s.events.Flush(); err != nil {
		return fmt.Errorf("follow members' connections: %w", err)
	}
	return nil
}

// event handles one connect or disconnect event. Only an admitted connection
// produces one in the application account, so a refused client cannot pose as
// a member here.
func (s *Server) event(m *nats.Msg) {
	switch {
	case strings.HasSuffix(m.Subject, ".CONNECT"):
		var ev natsserver.ConnectEventMsg
		if err := json.Unmarshal(m.Data, &ev); err == nil {
			s.connected(ev.Client)
		}
	case strings.HasSuffix(m.Subject, ".DISCONNECT"):
		var ev natsserver.DisconnectEventMsg
		if err := json.Unmarshal(m.Data, &ev); err == nil {
			s.disconnected(ev.Client)
		}
	}
}

// memberLocked returns the session and member of a client, and false for a client
// that is not a member of an open session. The caller holds Server.mu.
func (s *Server) memberLocked(c natsserver.ClientInfo) (*hostedSession, string, bool) {
	uid, member, ok := session.ParseUserName(c.User)
	if !ok {
		return nil, "", false
	}
	a := s.attempts[types.UID(uid)]
	if a == nil || a.stopped() || !a.has(member) {
		return nil, "", false
	}
	return a, member, true
}

// connected records a member's connection, which ends its grace period.
func (s *Server) connected(c natsserver.ClientInfo) {
	s.mu.Lock()
	defer s.mu.Unlock()
	a, member, ok := s.memberLocked(c)
	if !ok {
		return
	}
	a.connectedLocked(member, c.ID)
}

// connectedLocked counts a CID from the application account's CONNECT event.
// The caller holds the host's mu.
func (a *hostedSession) connectedLocked(member string, id uint64) {
	if _, admitted := a.admitted[id]; !admitted {
		return
	}
	delete(a.admitted, id)
	s := a.host
	if a.conns[member] == nil {
		a.conns[member] = make(map[uint64]struct{})
	}
	a.conns[member][id] = struct{}{}
	// A timer that no longer stops has fired: the member's grace period ran
	// out, and its timer stays until the session's end is recorded.
	if timer := a.grace[member]; timer != nil && timer.Stop() {
		delete(a.grace, member)
		s.cfg.Log.Info("Member reconnected within its grace period", "attempt", a.spec.UID, "member", member)
	}
}

// disconnected records that one of a member's connections closed, and starts
// its grace period once it has none left. A member that has left still gets
// one: its relay and its libraries may still use the connection, and losing it
// fails the attempt.
func (s *Server) disconnected(c natsserver.ClientInfo) {
	s.mu.Lock()
	defer s.mu.Unlock()
	a, member, ok := s.memberLocked(c)
	if !ok {
		return
	}
	a.disconnectedLocked(member, c.ID)
}

// disconnectedLocked uncounts a CID and starts grace when it was the last one.
// The caller holds the host's mu.
func (a *hostedSession) disconnectedLocked(member string, id uint64) {
	delete(a.admitted, id)
	s := a.host
	if _, counted := a.conns[member][id]; !counted {
		return
	}
	delete(a.conns[member], id)
	if len(a.conns[member]) > 0 || a.grace[member] != nil {
		return
	}
	var timer clock.Timer
	timer = s.cfg.Clock.AfterFunc(s.cfg.Grace, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if a.grace[member] != timer {
			return
		}
		s.cfg.Log.Info("Member did not reconnect within its grace period", "attempt", a.spec.UID, "member", member)
		a.endEventuallyLocked([]byte(session.ReasonMemberFailed))
	})
	a.grace[member] = timer
	s.cfg.Log.Info("Member lost its connection; its grace period started", "attempt", a.spec.UID, "member", member,
		"grace", s.cfg.Grace)
}
