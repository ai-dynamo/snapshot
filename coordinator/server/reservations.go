// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package server

import (
	"encoding/base64"
	"math"
	"strings"

	"github.com/ai-dynamo/snapshot/coordinator/session"
)

// dataBytes returns the memory reserved by the Snapshot and library buckets.
// The message limits include headers. The reservation always holds the largest
// Snapshot record, and the largest library record for each allowed key. ok is
// false when the reservations cannot be represented.
func dataBytes(members int, memberBytes int64, snapshotMessageBytes, libraryMessageBytes, libraryKeys int) (
	snapshot, library int64, ok bool,
) {
	attempt := longestAttempt()
	snapshotSubject := session.Subject(session.SnapshotBucket(attempt), string(session.NamespaceCuInterpose)+".")
	librarySubject := session.Subject(session.LibraryBucket(attempt), string(session.NamespaceLibrary)+".")
	// The memory store adds the sequence and timestamp to the subject and message.
	const memoryRecordFraming = 8 + 8
	snapshotOverhead := int64(len(snapshotSubject) + session.MaxKeyLength + memoryRecordFraming)
	libraryKeyLength := base64.RawURLEncoding.EncodedLen(session.MaxKeyLength)
	libraryOverhead := int64(len(librarySubject) + libraryKeyLength + memoryRecordFraming)
	if members <= 0 || memberBytes < 0 || snapshotMessageBytes < 0 || libraryMessageBytes < 0 || libraryKeys < 0 ||
		int64(snapshotMessageBytes) > math.MaxInt64-snapshotOverhead ||
		int64(libraryMessageBytes) > math.MaxInt64-libraryOverhead ||
		memberBytes > math.MaxInt64/int64(members) {
		return 0, 0, false
	}
	snapshot = max(snapshotOverhead+int64(snapshotMessageBytes), int64(members)*memberBytes)
	libraryRecord := libraryOverhead + int64(libraryMessageBytes)
	if int64(libraryKeys) > (math.MaxInt64-snapshot)/libraryRecord {
		return 0, 0, false
	}
	return snapshot, int64(libraryKeys) * libraryRecord, true
}

// The control bucket holds only keys the session needs to end, so its size
// follows the membership: see ControlBytes. It is bounded so that a member
// cannot fill the coordinator's file storage, and sized so that a session of
// honest members never reaches the bound.
// arrivalsPerMember is how many barrier arrivals the control bucket holds
// for each member. An attempt's agents arrive at a handful of barriers;
// sixteen leaves room for more.
const arrivalsPerMember = 16

// recordFraming is what the coordinator's file store adds to each record
// beyond its subject, headers and value, in bytes: the record's length,
// sequence, timestamp, subject length, header length, and checksum.
const recordFraming = 4 + 8 + 8 + 2 + 4 + 8

// ControlBytes is the size of the control bucket of a session of members
// members, in bytes: the worst case of what the session writes there, which
// is each member's arrivals and departure, the session's end, and Meta. The
// coordinator's file storage holds the control buckets of every session, so
// it bounds them in total by their sum.
func ControlBytes(members int) int64 {
	records := int64(members)*(arrivalsPerMember+1) + 1
	return records*int64(maxControlRecord()) + int64(metaRecord(members))
}

// maxControlRecord is the most a record of the control bucket takes, apart
// from Meta's: its framing, the longest subject, which an arrival with the
// longest attempt UID, barrier name and member ID has, and the largest value.
// The ended key's creation is the one write that carries headers, and its
// subject is shorter than an arrival's by more than they take.
func maxControlRecord() int {
	name := strings.Repeat("n", session.MaxNameLength)
	subject := session.Subject(session.ControlBucket(longestAttempt()), session.BarrierKey(name, name))
	return recordFraming + len(subject) + session.MaxControlValue
}

// metaRecord is the most Meta's record takes in the control bucket of a
// session of members members.
func metaRecord(members int) int {
	subject := session.Subject(session.ControlBucket(longestAttempt()), session.KeyMeta)
	return recordFraming + len(subject) + session.MaxMetaBytes(members)
}

// longestAttempt returns the longest attempt UID ValidateAttempt accepts.
func longestAttempt() string { return strings.Repeat("u", session.MaxAttemptLength) }
