// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"

	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/stretchr/testify/require"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

// The broker reports the same denial at the manifest, container or ancestor.
func denyCacheInspection(t *testing.T, h *cacheHarness, _ string) func() {
	t.Helper()
	writeManagedCopy(t, h.broker.basePath, "content-uid", "content-uid", "main")
	var restored atomic.Bool
	h.broker.inspect = func(_ context.Context, uid string) (CopyStatus, error) {
		if uid == "content-uid" && !restored.Load() {
			return CopyStatus{}, errInspectionDenied
		}
		return h.broker.fixture(uid)
	}
	return func() { restored.Store(true) }
}

func TestCachePermissionDenialRetainsInterruptedCopy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		obj, content := cacheFixture(false)
		row := cachePending(obj.Spec.Snapshots[0], nil)
		row.State, row.ArtifactUID, row.Attempts = snapshotv1alpha1.NodeCacheCopyFilling, "content-uid", 2
		obj.Status.Snapshots = []snapshotv1alpha1.NodeCacheSnapshotStatus{*row}
		h := newCacheHarness(t, obj, content, interceptor.Funcs{})
		restore := denyCacheInspection(t, h, "container")
		h.start()
		h.call("clean")
		synctest.Wait()
		require.Equal(t, obj.Status.Snapshots, h.liveCache().Status.Snapshots)
		restore()
		h.tick(time.Minute)
		ready := h.status(cacheHasState(snapshotv1alpha1.NodeCacheCopyReady))
		require.Zero(t, cacheRow(ready, "content-uid").Attempts)
		require.Equal(t, []string{"clean"}, cacheOperations(h.broker))
	})
}
