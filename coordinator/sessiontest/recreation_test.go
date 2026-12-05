// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package sessiontest

import (
	"testing"
	"time"

	"github.com/ai-dynamo/snapshot/coordinator/internal/testclock"
	"github.com/ai-dynamo/snapshot/coordinator/session"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
)

// TestRecreatedSessionFencesOldClient checks that a reconnect cannot change
// the replacement's buckets and that an existing terminal outcome wins.
func TestRecreatedSessionFencesOldClient(t *testing.T) {
	for _, tt := range []struct {
		name, outcome string
		ended         bool
	}{
		{name: "live replacement", outcome: session.ReasonCoordinatorLost},
		{name: "ended replacement", outcome: session.ReasonDeadlineExceeded, ended: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t)
			ctx := testclock.Deadline(t, 20*time.Second)
			ses := h.session(t, 2)
			old := ses.connect(t, 0)
			h.replace()
			if tt.ended {
				ses.spec.Deadline = h.clock.Now()
			}
			require.NoError(t, h.srv.Ensure(ctx, ses.spec))
			h.srv.MarkReady()

			want := &session.AbortError{Reason: tt.outcome}
			require.ErrorIs(t, old.Snapshot().Insert(ctx, "stale", []byte("old")), want)
			awaitDone(t, old)
			require.ErrorIs(t, old.Err(), want)
			key, err := ses.raw(t, 1).Get(ctx, session.KeyEnded)
			require.NoError(t, err)
			require.Equal(t, tt.outcome, string(key.Value()))
			if !tt.ended {
				snapshot := ses.rawBucket(t, 1, session.SnapshotBucket(string(ses.spec.UID)))
				_, err := snapshot.Get(ctx, string(session.NamespaceSnapshot)+".stale")
				require.ErrorIs(t, err, jetstream.ErrKeyNotFound)
			}
		})
	}
}
