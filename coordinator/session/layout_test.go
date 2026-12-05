// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package session

import (
	"encoding/json"
	"math"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestValidateAttempt covers the longest attempt UID.
func TestValidateAttempt(t *testing.T) {
	require.NoError(t, ValidateAttempt(strings.Repeat("u", MaxAttemptLength)))
	require.ErrorIs(t, ValidateAttempt(strings.Repeat("u", MaxAttemptLength+1)), ErrInvalid)
	require.Len(t, "KV_"+SnapshotBucket(strings.Repeat("u", MaxAttemptLength)), maxStreamName)
}

// TestUserName round-trips a member's user name, and refuses any other.
func TestUserName(t *testing.T) {
	attempt, member, ok := ParseUserName(UserName("0b7e-uid", "worker-1"))
	require.True(t, ok)
	assert.Equal(t, "0b7e-uid", attempt)
	assert.Equal(t, "worker-1", member)
	for _, user := range []string{"", "admin", "uid/", "/member", "uid/m/x", "uid.x/m"} {
		_, _, ok := ParseUserName(user)
		assert.False(t, ok, "user %q", user)
	}
}

// TestValidateName covers what may name an attempt, a member, or a barrier.
func TestValidateName(t *testing.T) {
	for _, name := range []string{"a", "admitted", "net-freeze", "Pod_0", "4c1f1a5e-9b4b-4f0c-9a51-3a7d1c2e9f00",
		strings.Repeat("n", MaxNameLength)} {
		require.NoError(t, ValidateName(name), "name %q", name)
	}
	for _, name := range []string{"", "a.b", "a/b", "*", ">", "a b", "é", strings.Repeat("n", MaxNameLength+1)} {
		require.ErrorIs(t, ValidateName(name), ErrInvalid, "name %q", name)
	}
}

// TestParseBarrierKey accepts a barrier arrival and rejects malformed keys.
func TestParseBarrierKey(t *testing.T) {
	for _, tc := range []struct {
		name string
		key  string
		ok   bool
	}{
		{name: "arrival", key: BarrierKey("admitted", "worker-1"), ok: true},
		{name: "wrong prefix", key: "left.admitted.worker-1"},
		{name: "invalid barrier", key: BarrierKey("not allowed", "worker-1")},
		{name: "dotted member", key: BarrierKey("admitted", "worker.1")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			name, member, ok := ParseBarrierKey(tc.key)
			require.Equal(t, tc.ok, ok)
			if tc.ok {
				assert.Equal(t, "admitted", name)
				assert.Equal(t, "worker-1", member)
			}
		})
	}
}

// TestParseLeftKey accepts a departure key and rejects other prefixes.
func TestParseLeftKey(t *testing.T) {
	for _, tc := range []struct {
		name   string
		key    string
		member string
		ok     bool
	}{
		{name: "departure", key: LeftKey("worker-1"), member: "worker-1", ok: true},
		{name: "wrong prefix", key: "barrier.admitted.worker-1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			member, ok := ParseLeftKey(tc.key)
			require.Equal(t, tc.ok, ok)
			if tc.ok {
				assert.Equal(t, tc.member, member)
			}
		})
	}
}

// TestNamespaceBucket checks the one mapping from a namespace to its bucket,
// which refuses any other namespace, and that every bucket name fits a stream
// name.
func TestNamespaceBucket(t *testing.T) {
	for ns, want := range map[Namespace]string{
		NamespaceSnapshot:    SnapshotBucket("a"),
		NamespaceCuInterpose: SnapshotBucket("a"),
		NamespaceLibrary:     LibraryBucket("a"),
	} {
		bucket, err := ns.Bucket("a")
		require.NoError(t, err)
		assert.Equal(t, want, bucket, "namespace %s", ns)
	}
	assert.ElementsMatch(t, []Namespace{NamespaceSnapshot, NamespaceCuInterpose, NamespaceLibrary}, Namespaces())
	for _, ns := range []Namespace{"", "other", "Snapshot"} {
		_, err := ns.Bucket("a")
		require.ErrorIs(t, err, ErrInvalid, "namespace %q", ns)
	}
	assert.ElementsMatch(t, []string{ControlBucket("a"), SnapshotBucket("a"), LibraryBucket("a")}, Buckets("a"))
	for _, bucket := range Buckets(strings.Repeat("u", MaxAttemptLength)) {
		assert.LessOrEqual(t, len("KV_"+bucket), maxStreamName, bucket)
	}
}

// TestMaxControlValue checks that the longest reason fills the largest value
// of a control key, and that no longer one is a reason.
func TestMaxControlValue(t *testing.T) {
	require.NoError(t, ValidateReason(strings.Repeat("A", MaxControlValue)))
	require.ErrorIs(t, ValidateReason(strings.Repeat("A", MaxControlValue+1)), ErrInvalid)
}

// TestMaxMetaBytes checks that the largest Meta of a membership holds every
// Meta of it, with each field at its widest, and only those.
func TestMaxMetaBytes(t *testing.T) {
	for _, members := range []int{1, 10, MaxMembers} {
		meta := Meta{
			Epoch:           math.MaxUint64,
			Deadline:        time.Date(2026, 10, 30, 12, 0, 0, 123456789, time.FixedZone("", 5*60*60+30*60)),
			MaxValue:        math.MaxInt,
			MaxLibraryValue: math.MaxInt,
		}
		for rank := range members {
			meta.Members = append(meta.Members, Member{ID: strings.Repeat("m", MaxNameLength), Rank: rank})
		}
		encoded, err := json.Marshal(meta)
		require.NoError(t, err)
		assert.LessOrEqual(t, len(encoded), MaxMetaBytes(members), "%d members", members)
		// Every field is at its widest but the ranks below the last, which
		// take fewer digits.
		slack := 0
		for rank := range members - 1 {
			slack += len(strconv.Itoa(members-1)) - len(strconv.Itoa(rank))
		}
		assert.Equal(t, len(encoded)+slack, MaxMetaBytes(members), "%d members", members)
	}
}

// TestReadBudget checks that the shared reply subscription can hold the
// largest reads and a library read beside them.
func TestReadBudget(t *testing.T) {
	assert.LessOrEqual(t, ReplyHeadroom, PayloadHeadroom)
	replies := int64(MaxConcurrentGets*(MaxValue+ReplyHeadroom) + MaxLibraryValue + ReplyHeadroom)
	budget := ReadBudget(int64(MaxPayload(MaxValue)))
	assert.LessOrEqual(t, replies, budget)
	assert.LessOrEqual(t, budget, int64(nats.DefaultSubPendingBytesLimit),
		"the reads must fit the client's shared reply subscription")
}

// TestMaxPendingAllowsInFlightWrite covers the socket writer still accounting
// for a batch the client received before queueing the client's next replies.
func TestMaxPendingAllowsInFlightWrite(t *testing.T) {
	const maxValue = 1 << 20
	replies := int64(MaxConcurrentGets * (maxValue + ReplyHeadroom))
	assert.LessOrEqual(t, 2*replies, MaxPending(maxValue))
}
