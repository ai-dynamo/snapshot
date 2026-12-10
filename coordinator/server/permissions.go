// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package server

import "github.com/ai-dynamo/snapshot/coordinator/session"

// connectionPermissions lists the subjects a member's connection may publish to and
// subscribe to, which the coordinator grants when it admits the connection.
type connectionPermissions struct {
	// Publish lists the subjects the connection may publish to.
	Publish []string

	// Subscribe lists the subjects the connection may subscribe to.
	Subscribe []string
}

// memberPermissions returns the permissions of a member's connection: its
// attempt's buckets and nothing else, never another attempt's buckets, the
// system account, or the API that creates and deletes buckets. In the control
// bucket it may write the ended key, its own arrivals and its own departure,
// never meta or another member's barrier or left key; it may write each
// namespace's keys in the bucket Namespace.Bucket names. Its JetStream API
// requests are limited to what a client needs to bind a bucket, Get a key,
// and Watch keys, and the only subscriptions it may make are on its own inbox,
// where replies and watched entries arrive.
//
// The permissions guard against an agent's mistakes, not a compromised agent:
// every agent is equally trusted. The permissions do not bound
// a request's reply subject, through which an agent could write any key in the
// shared account. Nor do they bound where a consumer the member creates
// delivers (nats-server#8274), so a member can add messages to another
// attempt's buckets under its own subjects, which count against that attempt's
// limits. Such a delivery keeps its own subject, so it never changes a key.
func memberPermissions(attempt, member string) connectionPermissions {
	controlKeys := []string{session.KeyEnded, session.BarrierKey("*", member), session.LeftKey(member)}
	namespaces := session.Namespaces()
	writes := make([]string, 0, len(controlKeys)+len(namespaces))
	for _, key := range controlKeys {
		writes = append(writes, session.Subject(session.ControlBucket(attempt), key))
	}
	for _, n := range namespaces {
		bucket, _ := n.Bucket(attempt)
		writes = append(writes, session.Subject(bucket, string(n)+".>"))
	}
	return permissions(attempt, member, writes)
}

// readOnlyPermissions returns memberPermissions without a subject that writes
// a key: the connection may still bind its attempt's buckets, Get keys, and
// Watch them. The coordinator grants them to a member it admits while it holds
// no session for the attempt. Such a member learns that its session is gone,
// and cannot write to a session created for the attempt later, whose buckets
// have the same names.
func readOnlyPermissions(attempt, member string) connectionPermissions {
	return permissions(attempt, member, nil)
}

// permissions returns the permissions of a member's connection that may make
// the JetStream API requests bucketAPI lists, on each of its attempt's
// buckets, and publish to writes.
func permissions(attempt, member string, writes []string) connectionPermissions {
	buckets := session.Buckets(attempt)
	publish := make([]string, 0, len(buckets)*len(bucketAPI)+len(writes))
	for _, bucket := range buckets {
		for _, api := range bucketAPI {
			publish = append(publish, api.prefix+"KV_"+bucket+api.suffix)
		}
	}
	publish = append(publish, writes...)
	return connectionPermissions{Publish: publish, Subscribe: []string{session.InboxPrefix(attempt, member) + ".>"}}
}

// bucketAPI lists the JetStream API subjects a member's connection may publish
// to for each of its attempt's buckets, around the name of the bucket's
// stream.
var bucketAPI = []struct{ prefix, suffix string }{
	{"$JS.API.STREAM.INFO.", ""},       // binding the bucket
	{"$JS.API.DIRECT.GET.", ".>"},      // Get
	{"$JS.API.CONSUMER.CREATE.", ".>"}, // Watch, through an ordered consumer
	{"$JS.API.CONSUMER.DELETE.", ".*"}, // stopping a watch
	// A watch's flow control replies, which nats.go sends whenever the server
	// asks, once a value past its threshold has been delivered. Refusing one
	// logs a violation on both sides, and stalls a watch that then receives a
	// second large value.
	{"$JS.FC.", ".>"},
}
