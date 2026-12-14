// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package testlog reads what the coordinator logs of its sessions, for tests.
package testlog

import (
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"

	"k8s.io/apimachinery/pkg/types"
)

// Recorder collects log lines for test assertions and failure diagnostics.
type Recorder struct {
	mu    sync.Mutex
	lines []string
}

// Logger returns a logger that records messages up to the given verbosity.
func (r *Recorder) Logger(verbosity int) logr.Logger {
	return funcr.New(func(prefix, args string) {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.lines = append(r.lines, prefix+" "+args)
	}, funcr.Options{Verbosity: verbosity})
}

// All returns a copy of the lines recorded so far.
func (r *Recorder) All() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.lines)
}

// DumpIfFailed shows the recorded lines only if the test failed.
func (r *Recorder) DumpIfFailed(t testing.TB, source string) {
	if t.Failed() {
		for _, line := range r.All() {
			t.Logf("%s: %s", source, line)
		}
	}
}

// SessionEvents returns what the coordinator logged of the life of uid's
// session in lines, in order: "opened", "closed" once every member has left,
// or "failed" and the reason. lines are funcr's, with its default options.
func SessionEvents(lines []string, uid types.UID) []string {
	var events []string
	for _, line := range lines {
		if !strings.Contains(line, `"attempt"="`+string(uid)+`"`) {
			continue
		}
		switch {
		case strings.Contains(line, `"msg"="Session opened"`):
			events = append(events, "opened")
		case strings.Contains(line, `"msg"="Session closed"`):
			events = append(events, "closed")
		case strings.Contains(line, `"msg"="Session failed"`):
			_, rest, _ := strings.Cut(line, `"reason"="`)
			reason, _, _ := strings.Cut(rest, `"`)
			events = append(events, "failed "+reason)
		}
	}
	return events
}
