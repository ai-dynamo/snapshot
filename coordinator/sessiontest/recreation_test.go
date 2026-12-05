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
			ctx := testclock.Within(t)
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

// TestInsertAcrossReconnect holds a successful write's reply across a
// coordinator restart. The client observes the new session's outcome.
func TestInsertAcrossReconnect(t *testing.T) {
	h := newHarness(t)
	ctx := testclock.Within(t)
	ses := h.session(t, 2)
	old := ses.connect(t, 0)
	const key = "stale"
	store := old.Snapshot()
	// Wait for the first control replay before holding replies.
	_, err := store.Get(ctx, key, 0)
	require.ErrorIs(t, err, session.ErrNotFound)

	bucket := session.SnapshotBucket(string(ses.spec.UID))
	source := ses.rawBucket(t, 1, bucket)
	snapshotKey := string(session.NamespaceSnapshot) + "." + key
	p := ses.proxies[0]
	p.hold()
	defer p.release()
	result := make(chan error, 1)
	go func() { result <- store.Insert(ctx, key, []byte("old")) }()
	require.Eventually(t, func() bool {
		_, err := source.Get(ctx, snapshotKey)
		return err == nil
	}, time.Second, time.Millisecond, "the write must land on the first coordinator")
	select {
	case err := <-result:
		t.Fatalf("Insert returned before its reply was released: %v", err)
	default:
	}

	h.restart(ses.spec)
	p.release()
	want := &session.AbortError{Reason: session.ReasonCoordinatorLost}
	select {
	case err := <-result:
		require.ErrorIs(t, err, want)
	case <-ctx.Done():
		t.Fatal("Insert did not return after reconnecting")
	}
	require.ErrorIs(t, old.Err(), want)
	destination := ses.rawBucket(t, 1, bucket)
	_, err = destination.Get(ctx, snapshotKey)
	require.ErrorIs(t, err, jetstream.ErrKeyNotFound)
}
