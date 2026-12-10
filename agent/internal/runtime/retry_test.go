// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestStopContainer(t *testing.T) {
	for _, tc := range []struct {
		name    string
		expired bool
		errs    []error
		calls   int
		wantErr string
	}{
		{name: "stop succeeds", calls: 1},
		{name: "already gone", errs: []error{status.Error(codes.NotFound, "container is gone")}, calls: 1},
		{name: "caller deadline already expired", expired: true, calls: 1},
		{name: "a transient failure is retried", errs: []error{status.Error(codes.Unavailable, "runtime restarting")}, calls: 2},
		{name: "the last failure is returned once the budget is spent", calls: containerOperationAttempts,
			errs: []error{
				status.Error(codes.Unavailable, "runtime restarting"), status.Error(codes.Unavailable, "runtime restarting"),
				status.Error(codes.Unavailable, "runtime restarting"), status.Error(codes.Internal, "still stopping"),
			}, wantErr: "still stopping"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			if tc.expired {
				var cancel context.CancelFunc
				ctx, cancel = context.WithDeadline(ctx, time.Now().Add(-time.Second))
				defer cancel()
				require.ErrorIs(t, ctx.Err(), context.DeadlineExceeded)
			}
			rt := &recordedStop{errs: tc.errs}
			err := StopContainer(ctx, rt, "containerd://container-id")
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}
			assert.Len(t, rt.ids, tc.calls)
			for _, id := range rt.ids {
				assert.Equal(t, "containerd://container-id", id)
			}
		})
	}
}

type recordedStop struct {
	ids  []string
	errs []error
}

func (s *recordedStop) TerminateContainer(ctx context.Context, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.ids = append(s.ids, id)
	if len(s.errs) == 0 {
		return nil
	}
	err := s.errs[0]
	s.errs = s.errs[1:]
	return err
}

// TestStopContainerPreservesBackendIdentity passes both forms through the
// helper and the actual backend validator.
func TestStopContainerPreservesBackendIdentity(t *testing.T) {
	for _, id := range []string{"container-id", "containerd://container-id", "cri-o://container-id"} {
		t.Run(id, func(t *testing.T) {
			service, _ := newRecordingRuntimeService()
			rt := &ContainerdRuntime{cri: service}
			err := StopContainer(t.Context(), rt, id)
			if id == "cri-o://container-id" {
				require.ErrorContains(t, err, "mismatched runtime scheme")
				assert.Zero(t, service.stopCalls)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, 1, service.stopCalls)
			assert.Equal(t, "container-id", service.stopID)
		})
	}
}
