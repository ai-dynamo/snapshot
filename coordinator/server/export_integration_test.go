//go:build integration

// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package server

import (
	"context"
	"errors"

	"github.com/nats-io/nats.go/jetstream"
)

// FailFirstBucketDeletion injects an error at the storage boundary of the
// first deletion of bucket. The channel closes once it is deleted. Install it
// before the server ensures any sessions.
func (s *Server) FailFirstBucketDeletion(bucket string) <-chan struct{} {
	deleted := make(chan struct{})
	s.js = &failFirstBucketDeletion{JetStream: s.js, bucket: bucket, deleted: deleted}
	return deleted
}

type failFirstBucketDeletion struct {
	jetstream.JetStream
	bucket  string
	deleted chan struct{}
	failed  bool
}

func (js *failFirstBucketDeletion) DeleteKeyValue(ctx context.Context, bucket string) error {
	if bucket == js.bucket && !js.failed {
		js.failed = true
		return errors.New("injected rollback deletion failure")
	}
	err := js.JetStream.DeleteKeyValue(ctx, bucket)
	if bucket == js.bucket && err == nil {
		close(js.deleted)
	}
	return err
}
