// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package session

import (
	"fmt"
	"regexp"
	"strings"
	"time"
)

// LayoutVersion versions the bucket names and the key layout below. It is part
// of every bucket name, so a client and a coordinator that disagree on the
// layout never share a bucket.
const LayoutVersion = "v1"

// bucketPrefix starts every bucket name.
const bucketPrefix = "snapshot-" + LayoutVersion + "-"

// ControlBucket names the bucket of an attempt that holds the session's own
// keys: how it started, who arrived and left, and how it ended. It lives in
// file storage, which the coordinator's memory cap does not limit, so a session
// can always end however full that cap is.
func ControlBucket(attempt string) string { return bucketPrefix + attempt + "-c" }

// SnapshotBucket names the bucket of an attempt that Snapshot's own components
// use: the agents and the cuInterpose relays.
func SnapshotBucket(attempt string) string { return bucketPrefix + attempt + "-s" }

// LibraryBucket names the bucket of an attempt that workload libraries use,
// through the agent's per-Pod endpoint.
func LibraryBucket(attempt string) string { return bucketPrefix + attempt + "-l" }

// Buckets lists the buckets of an attempt.
func Buckets(attempt string) []string {
	return []string{ControlBucket(attempt), SnapshotBucket(attempt), LibraryBucket(attempt)}
}

// Subject is the subject a write of key in bucket publishes to, and its
// record in the bucket's stream has.
func Subject(bucket, key string) string { return "$KV." + bucket + "." + key }

// The keys of the control bucket, ControlBucket(attempt), which the session
// itself uses:
//
//	meta                     the Meta, written by the coordinator only
//	ended                    how the session ended, created once
//	barrier.<name>.<member>  a member's arrival, written by its own connection
//	left.<member>            a member's departure, written by its own connection
//
// The Snapshot bucket, SnapshotBucket(attempt), serves Snapshot's components:
//
//	snapshot.<key>           the agents' keys
//	cuinterpose.<key>        the cuInterpose relays' keys
//
// The library bucket, LibraryBucket(attempt), holds library.<key> keys, which
// any workload library writes through the agent's library endpoint.
// Namespace.Bucket maps each namespace to its bucket.
const (
	// KeyMeta holds the session's Meta, as JSON. Only the coordinator writes it.
	KeyMeta = "meta"

	// KeyEnded holds how the session ended: the reason it failed, or no bytes
	// at all when it closed because every member left. It is only ever
	// created, so the first outcome wins. Every member's connection may write
	// it, so a misbehaving member can overwrite or delete it within its own
	// attempt. A delete marker blocks a new terminal write while it remains.
	// A watcher that recorded the end keeps it. One that missed it may wait
	// until its deadline. A member can also fill the control bucket with
	// arrivals so that no end fits. In that case the
	// coordinator keeps trying to record the end, and the host removes the
	// session once its deadline has passed.
	KeyEnded = "ended"

	// barrierPrefix starts each member's arrival at a barrier:
	// barrier.<name>.<member>.
	barrierPrefix = "barrier."

	// leftPrefix starts each member's report that it is done: left.<member>.
	leftPrefix = "left."
)

// BarrierKey is the key of member's arrival at the barrier name. A "*" for
// either matches every barrier or every member.
func BarrierKey(name, member string) string { return barrierPrefix + name + "." + member }

// BarrierAdmitted is the barrier each member's agent arrives at once its
// member has passed admission. The attempt commits when it completes: before
// that, no member has crossed its point of no return, so the coordinator fails
// the session of a group resource whose deletion starts, or one of whose
// members fails; after that, the attempt runs to its end.
const BarrierAdmitted = "admitted"

// ParseBarrierKey reads the name and member from a barrier arrival key.
func ParseBarrierKey(key string) (name, member string, ok bool) {
	rest, ok := strings.CutPrefix(key, barrierPrefix)
	if !ok {
		return "", "", false
	}
	name, member, ok = strings.Cut(rest, ".")
	return name, member, ok && ValidateName(name) == nil && !strings.Contains(member, ".")
}

// LeftKey is the key a member writes when it leaves. A "*" matches every
// member.
func LeftKey(member string) string { return leftPrefix + member }

// ParseLeftKey reads the member from a departure key.
func ParseLeftKey(key string) (member string, ok bool) {
	return strings.CutPrefix(key, leftPrefix)
}

// Namespace is one client's part of a session. The agent reaches all three, and
// hands the relay only the cuInterpose namespace, and a workload's libraries
// only the library namespace, which confines them.
type Namespace string

// The namespaces of a session. Each is also the first token of its keys.
const (
	// NamespaceSnapshot holds the agents' keys, in the Snapshot bucket.
	NamespaceSnapshot Namespace = "snapshot"

	// NamespaceCuInterpose holds the cuInterpose relays' keys, in the Snapshot
	// bucket.
	NamespaceCuInterpose Namespace = "cuinterpose"

	// NamespaceLibrary holds workload libraries' keys, in the library bucket.
	// The agent's library endpoint serves any library and cannot tell which
	// one sent a key, so the namespace names none.
	NamespaceLibrary Namespace = "library"
)

// namespaces maps every namespace to the bucket that holds its keys. It is
// the one place that does, so the client, the coordinator and the member
// permissions agree.
var namespaces = []struct {
	ns     Namespace
	bucket func(attempt string) string
}{
	{NamespaceSnapshot, SnapshotBucket},
	{NamespaceCuInterpose, SnapshotBucket},
	{NamespaceLibrary, LibraryBucket},
}

// Namespaces lists every namespace.
func Namespaces() []Namespace {
	all := make([]Namespace, len(namespaces))
	for i, n := range namespaces {
		all[i] = n.ns
	}
	return all
}

// Bucket names the bucket of an attempt that holds the namespace's keys. It
// reports ErrInvalid for a namespace that Namespaces does not list.
func (n Namespace) Bucket(attempt string) (string, error) {
	for _, m := range namespaces {
		if m.ns == n {
			return m.bucket(attempt), nil
		}
	}
	return "", fmt.Errorf("no namespace %q: %w", n, ErrInvalid)
}

// nameRE matches one key token that is safe in a user name and an inbox
// subject too.
var nameRE = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)

// ValidateName reports ErrInvalid unless s can name a member or a barrier: a
// single key token of letters, digits, '-' and '_', of at most MaxNameLength
// bytes. Object names without dots qualify.
func ValidateName(s string) error {
	if len(s) > MaxNameLength || !nameRE.MatchString(s) {
		return fmt.Errorf("%q is not a name of letters, digits, '-' and '_', of at most %d bytes: %w",
			s, MaxNameLength, ErrInvalid)
	}
	return nil
}

// ValidateAttempt reports ErrInvalid unless s can name an attempt: a name, as
// ValidateName defines it, of at most MaxAttemptLength bytes. Kubernetes UIDs
// qualify.
func ValidateAttempt(s string) error {
	if len(s) > MaxAttemptLength {
		return fmt.Errorf("an attempt of %d bytes is over the %d-byte limit: %w", len(s), MaxAttemptLength, ErrInvalid)
	}
	return ValidateName(s)
}

// UserName identifies a member's connection by attempt and member.
func UserName(attempt, member string) string { return attempt + "/" + member }

// ParseUserName splits a user name made by UserName. It reports false for any
// other user name, such as the coordinator's own.
func ParseUserName(user string) (attempt, member string, ok bool) {
	attempt, member, ok = strings.Cut(user, "/")
	if !ok || ValidateName(attempt) != nil || ValidateName(member) != nil {
		return "", "", false
	}
	return attempt, member, true
}

// InboxPrefix is the prefix of a member's reply subjects. It is the member's
// own, so no other connection can subscribe to the replies it receives.
func InboxPrefix(attempt, member string) string { return "_INBOX." + attempt + "." + member }

// Member is one member of an attempt.
type Member struct {
	// ID identifies the member. It is a name, as ValidateName defines.
	ID string `json:"id"`

	// Rank is the member's position among the attempt's members. The ranks of
	// an attempt are a permutation of 0 to len(members)-1.
	Rank int `json:"rank"`
}

// Meta carries the session's epoch and the attempt's membership, deadline and value limits.
type Meta struct {
	// Members is the whole membership, ordered by rank, so Members[i].Rank is
	// i.
	Members []Member `json:"members"`

	// Epoch identifies the session. It is nonzero and stays fixed for its life.
	Epoch uint64 `json:"epoch"`

	// Deadline bounds the whole attempt.
	Deadline time.Time `json:"deadline"`

	// MaxValue is the largest value the Snapshot bucket holds.
	MaxValue int `json:"maxValue"`

	// MaxLibraryValue is the largest value the library bucket holds.
	MaxLibraryValue int `json:"maxLibraryValue"`
}
