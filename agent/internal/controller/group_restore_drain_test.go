// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/api/podcontract"
)

// TestGroupRestorePublicationDrain drives the SNEP shutdown budget through
// Run while a reconstructed member is publishing its release.
// See SNEP-324, Failure handling and recovery (agent shutdown).
func TestGroupRestorePublicationDrain(t *testing.T) {
	for _, row := range []struct {
		name   string
		finish bool
	}{
		{name: "group worker finishes", finish: true},
		{name: "group worker outlives the cutoff"},
	} {
		t.Run(row.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				t.Log("Hold release publication while the controller begins shutdown")
				rg := newRestoreGroup(t)
				pod := rg.pods[0]
				rg.pods[1].Spec.NodeName = "another-node"
				h := newRestoreHarness(t, rg)
				h.setup().join = (&notificationTestSession{}).join
				dump := &successfulMemberRestore{}
				h.setup().restore = dump.restore
				publication := &heldGroupPublication{
					volumes: h.volumes, entered: make(chan context.Context, 1),
					release: make(chan struct{}), finished: make(chan error, 1),
				}
				h.markers.write = publication.write
				h.start()
				var ctx context.Context
				select {
				case ctx = <-publication.entered:
				case <-time.After(5 * time.Second):
					t.Fatal("the member did not begin publishing")
				}
				stopping := time.Now()
				h.cancel()
				synctest.Wait()
				require.NoError(t, ctx.Err(), "publication remains live after the agent context is cancelled")
				select {
				case <-h.done:
					t.Fatal("Run returned while publication still held the drain")
				default:
				}
				if row.finish {
					t.Log("Allow the existing worker to finish inside the shutdown budget")
					close(publication.release)
				} else {
					t.Log("Keep the worker blocked until the shutdown budget expires")
				}

				select {
				case err := <-publication.finished:
					if row.finish {
						assert.NoError(t, err)
					} else {
						assert.ErrorIs(t, err, context.Canceled)
						assert.Equal(t, restoreShutdownDrainBudget, time.Since(stopping))
					}
				case <-time.After(2 * restoreShutdownDrainBudget):
					t.Fatal("the publication did not observe cancellation or finish")
				}
				h.stop()
				assert.EqualValues(t, 1, dump.calls.Load())
				assert.Empty(t, h.stops.list())
				data, err := h.marker(pod, podcontract.RestoreCompleteFile)
				require.NoError(t, err)
				if row.finish {
					assert.NotEmpty(t, data)
				} else {
					assert.Empty(t, data)
				}
			})
		})
	}
}

type heldGroupPublication struct {
	volumes  snapshotruntime.PodControlVolumes
	entered  chan context.Context
	release  chan struct{}
	finished chan error
}

func (p *heldGroupPublication) write(ctx context.Context, uid, dest, name string, data []byte) (err error) {
	if name != podcontract.RestoreCompleteFile {
		return p.volumes.Write(ctx, uid, dest, name, data)
	}
	defer func() { p.finished <- err }()
	p.entered <- ctx
	select {
	case <-p.release:
		return p.volumes.Write(ctx, uid, dest, name, data)
	case <-ctx.Done():
		return ctx.Err()
	}
}
