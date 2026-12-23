// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/ai-dynamo/snapshot/agent/internal/executor"
	"github.com/ai-dynamo/snapshot/agent/internal/pagebroker"
	"github.com/ai-dynamo/snapshot/agent/internal/snapshotstore"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/ai-dynamo/snapshot/coordinator/session"
)

// groupStoreTestAccess resolves a mounted claim or a fixture S3 store.
func groupStoreTestAccess(backend string) storeAccess {
	if backend == "pvc" {
		return storeAccess{resolveStorage: testStoreResolver(pvcStoreOn("team-a", "prod"), nil, mountedClaims("/checkpoints/.claims/team-a"))}
	}
	return storeAccess{resolveStorage: testStoreResolver(s3StoreWith(snapshotv1alpha1.S3StoreSpec{
		Endpoint: "https://s3.example.com", Region: "us-east-1", Bucket: "checkpoints", Prefix: "group",
	}),
		func(context.Context, *snapshotv1alpha1.S3StoreSpec) (snapshotstore.S3Access, error) {
			return snapshotstore.S3Access{Credentials: []byte("fake-credentials"), CABundle: []byte("fake-ca-bundle")}, nil
		}),
	}
}

func TestGroupCaptureSendsResolvedStorage(t *testing.T) {
	for _, backend := range []string{"pvc", "s3"} {
		t.Run(backend, func(t *testing.T) {
			t.Log("Checkpoint a member whose work order binds to the store")
			g := newCaptureGroup()
			content := g.contents[0]
			content.CreationTimestamp = metav1.NewTime(time.Now().Truncate(time.Second))
			content.Spec.Storage = &snapshotv1alpha1.CheckpointStorageBinding{StoreID: testStoreID}
			h := newCaptureHarness(t, g, withAttemptSession(captureGroupUID))
			access := groupStoreTestAccess(backend)
			access.clusterIDFn = func(context.Context) (string, error) { return "test-cluster", nil }
			fc := &fakeCheckpointer{artifact: &pagebroker.PublishedArtifact{StoreId: testStoreID, ArtifactHandle: "group-artifact"}}
			h.setup().storage = &access
			h.setup().checkpointMember = fc.fnMember
			h.step()
			h.capture(content.Name)

			t.Log("Check the executor request and the published artifact")
			require.True(t, fc.wasCalled())
			got := fc.lastParams()
			assert.Equal(t, testStoreID, got.StoreID)
			require.NotNil(t, got.Storage)
			if backend == "pvc" {
				assert.Equal(t, "/checkpoints/.claims/team-a/prod", got.Storage.GetFilesystem().GetDirectory())
			} else {
				s3 := got.Storage.GetS3()
				require.NotNil(t, s3)
				assert.Equal(t, "https://s3.example.com", s3.GetEndpoint())
				assert.Equal(t, "us-east-1", s3.GetRegion())
				assert.Equal(t, "checkpoints", s3.GetBucket())
				assert.Equal(t, "group", s3.GetPrefix())
				assert.Equal(t, []byte("fake-credentials"), s3.GetCredentials())
				assert.Equal(t, []byte("fake-ca-bundle"), s3.GetCaBundle())
			}
			wantOrigin, err := snapshotstore.BuildOrigin("test-cluster", content.CreationTimestamp.Time,
				content.Spec.PodSnapshotRef.Namespace, content.Spec.PodSnapshotRef.Name)
			require.NoError(t, err)
			assert.Equal(t, wantOrigin, got.Origin)
			stored := h.liveContent(content.Name).Status.Storage
			require.NotNil(t, stored)
			require.Len(t, stored.Artifacts, 1)
			assert.Equal(t, "group-artifact", stored.Artifacts[0].ArtifactHandle)
		})
	}
}

func TestGroupCaptureWaitsForStoreUntilDeadline(t *testing.T) {
	type retryTiming int
	const (
		available retryTiming = iota
		alreadyExpired
		expiresDuringLookup
	)
	for _, tc := range []struct {
		name   string
		timing retryTiming
	}{
		{"available before deadline", available},
		{"retry after deadline", alreadyExpired},
		{"lookup succeeds after deadline", expiresDuringLookup},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Log("Try a bound capture while the store lookup is unavailable")
			g := newCaptureGroup()
			g.group.CreationTimestamp = metav1.NewTime(time.Now().Truncate(time.Second))
			deadline := g.group.CreationTimestamp.Add(time.Duration(g.group.Spec.DeadlineSeconds) * time.Second)
			content, pod := g.contents[0], g.pods[0]
			content.Spec.Storage = &snapshotv1alpha1.CheckpointStorageBinding{StoreID: testStoreID}
			pod.Labels = map[string]string{snapshotv1alpha1.CaptureEligibleLabel: "true"}
			h := newCaptureHarness(t, g, withAttemptSession(captureGroupUID))
			fc := &fakeCheckpointer{}
			h.setup().checkpointMember = fc.fnMember
			lookups := 0
			access := groupStoreTestAccess("s3")
			read := access.resolveStorage
			access.resolveStorage = func(ctx context.Context, binding *snapshotv1alpha1.CheckpointStorageBinding) (*pagebroker.StorageBackend, error) {
				lookups++
				until, ok := ctx.Deadline()
				assert.True(t, ok)
				assert.True(t, deadline.Equal(until), "lookup deadline = %s, want %s", until, deadline)
				if lookups == 1 {
					return nil, &snapshotstore.UnavailableError{Message: "test store is unavailable"}
				}
				if tc.timing == expiresDuringLookup {
					h.at(deadline)
				}
				return read(ctx, binding)
			}
			h.setup().storage = &access
			h.at(deadline.Add(-time.Second))
			h.step()
			h.capture(content.Name)

			require.Zero(t, h.joins.Load())
			require.Equal(t, 1, lookups)
			assert.Equal(t, 1, h.captureRetryCount(content.Name))
			live := h.liveContent(content.Name)
			assert.Nil(t, condition(live, snapshotv1alpha1.PodSnapshotConditionStarted))
			assert.Nil(t, condition(live, snapshotv1alpha1.PodSnapshotConditionFailed))
			assert.Equal(t, "true", h.live(pod).Labels[snapshotv1alpha1.CaptureEligibleLabel])
			assert.Empty(t, h.stops.list())

			t.Log("Drive the store retry at the selected point relative to the deadline")
			if tc.timing == alreadyExpired {
				h.at(deadline)
			}
			h.capture(content.Name)

			if tc.timing == available {
				assert.EqualValues(t, 1, h.joins.Load())
				assert.True(t, fc.wasCalled())
				return
			}

			failed := condition(h.liveContent(content.Name), snapshotv1alpha1.PodSnapshotConditionFailed)
			require.NotNil(t, failed)
			assert.Equal(t, session.ReasonDeadlineExceeded, failed.Reason)
			assert.Zero(t, h.joins.Load())
			assert.False(t, fc.wasCalled())
			assert.Empty(t, h.stops.list())
			if tc.timing == alreadyExpired {
				assert.Equal(t, 1, lookups, "an expired retry skips the store lookup")
			} else {
				assert.Equal(t, 2, lookups)
			}
		})
	}
}

// TestGroupCheckpointStagingRunsInExecutor covers the worker-to-executor
// wiring. The executor's own tests cover when it calls the staging check.
func TestGroupCheckpointStagingRunsInExecutor(t *testing.T) {
	for _, staged := range []bool{false, true} {
		name := "direct PVC capture"
		if staged {
			name = "staged capture"
		}
		t.Run(name, func(t *testing.T) {
			t.Log("Run a member on a node whose staging volume cannot hold the image")
			g := newCaptureGroup()
			content := g.contents[0]
			content.Spec.Storage = &snapshotv1alpha1.CheckpointStorageBinding{StoreID: testStoreID}
			h := newCaptureHarness(t, g, withAttemptSession(captureGroupUID))
			access := groupStoreTestAccess("pvc")
			h.setup().storage = &access
			h.configureAgent().PageBroker.StagingPath = "/staging"
			h.setup().stagingCapacity = func(string) (int64, error) { return 1 << 20, nil }
			h.setup().stagingImageSize = func(string, []int) (int64, error) { return 2 << 20, nil }
			var req executor.CheckpointRequest
			h.setup().checkpointMember = func(_ context.Context, params CheckpointParams) (executor.CheckpointResult, error) {
				req = checkpointRequest("node-a", nil, params)
				if staged {
					if req.CheckStagingCapacity == nil {
						return executor.CheckpointResult{}, errors.New("missing staging callback")
					}
					return executor.CheckpointResult{}, &executor.StagingCapacityError{Err: req.CheckStagingCapacity()}
				}
				return executor.CheckpointResult{Artifact: &pagebroker.PublishedArtifact{StoreId: testStoreID, ArtifactHandle: "direct"}}, nil
			}
			h.step()
			h.capture(content.Name)

			t.Log("Confirm the worker joined and left the staging decision to the executor")
			assert.EqualValues(t, 1, h.joins.Load())
			require.NotNil(t, req.CheckStagingCapacity)
			require.NotNil(t, req.Storage.GetFilesystem())
			live := h.liveContent(content.Name)
			assert.Nil(t, condition(live, snapshotv1alpha1.PodSnapshotConditionStarted))
			assert.Empty(t, h.stops.list())
			if staged {
				failed := condition(live, snapshotv1alpha1.PodSnapshotConditionFailed)
				require.NotNil(t, failed)
				assert.Equal(t, reasonImageTooLarge, failed.Reason)
			} else {
				assert.NotNil(t, condition(live, snapshotv1alpha1.PodSnapshotConditionReady))
			}
		})
	}
}
