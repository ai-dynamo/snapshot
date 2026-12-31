// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/ai-dynamo/snapshot/agent/internal/localcopy/testutil"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/ai-dynamo/snapshot/agent/internal/executor"
	snapshotruntime "github.com/ai-dynamo/snapshot/agent/internal/runtime"
	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

func TestGroupRestoreSendsResolvedStorage(t *testing.T) {
	for _, backend := range []string{"pvc", "s3"} {
		t.Run(backend, func(t *testing.T) {
			t.Log("Restore a pinned member from a published checkpoint")
			g := newRestoreGroup(t)
			pod := g.pods[0]
			published := g.contents[0].Status.Storage.Artifacts[0]
			h := newRestoreHarness(t, g, withAttemptSession(restoreGroupUID))
			access := groupStoreTestAccess(backend)
			h.setup().storage = &access
			var got executor.RestoreRequest
			h.setup().restore = func(_ context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
				got = req
				return executor.RestoreResult{}, errors.New("test stops at the restore executor")
			}
			h.step()
			h.reconcile(pod)

			t.Log("Check that the group executor received the handle and store settings")
			require.NotNil(t, got.PublishedArtifact)
			assert.Equal(t, published.ArtifactHandle, got.PublishedArtifact.GetArtifactHandle())
			if backend == "pvc" {
				assert.Equal(t, "/checkpoints/.claims/team-a/prod", got.PublishedArtifact.GetStorage().GetFilesystem().GetDirectory())
			} else {
				s3 := got.PublishedArtifact.GetStorage().GetS3()
				require.NotNil(t, s3)
				assert.Equal(t, "https://s3.example.com", s3.GetEndpoint())
				assert.Equal(t, "checkpoints", s3.GetBucket())
				assert.Equal(t, "group", s3.GetPrefix())
				assert.Equal(t, []byte("fake-credentials"), s3.GetCredentials())
				assert.Equal(t, []byte("fake-ca-bundle"), s3.GetCaBundle())
			}
		})
	}
}

func TestGroupRestoreFailsBeforeJoinWhenStoreIsUnavailable(t *testing.T) {
	t.Log("Restore a pinned member whose store cannot be resolved")
	g := newRestoreGroup(t)
	pod := g.pods[0]
	h := newRestoreHarness(t, g)
	h.setup().storage = &storeAccess{resolveStorage: testStoreResolver(storeUnavailable, nil)}
	h.step()
	h.reconcile(pod)

	t.Log("Check the terminal report and unreleased cleanup")
	condition := h.condition(pod.Name, podcontract.RestoredCondition)
	require.NotNil(t, condition)
	assert.Equal(t, corev1.ConditionFalse, condition.Status)
	assert.Equal(t, podcontract.RestoreReasonStoreUnavailable, condition.Reason)
	assert.Equal(t, podcontract.RestoreOutcomeFailed, podcontract.ClassifyRestoreOutcome([]corev1.PodCondition{*condition}))
	assert.Zero(t, h.joins.Load())
	assert.Equal(t, []string{"target-0-engine"}, h.stops.list())
}

func TestGroupRestoreSkipsStoreWhenItDoesNotNeedTheArtifact(t *testing.T) {
	for _, test := range []string{"released", "node cache"} {
		t.Run(test, func(t *testing.T) {
			g := newRestoreGroup(t)
			pod, content := g.pods[0], g.contents[0]
			if test == "released" {
				markStarted(pod)
				withPostRestore(g, intstr.FromInt32(8000))
			}
			t.Log("Make the original store unavailable")
			h := newRestoreHarness(t, g, withAttemptSession(restoreGroupUID))
			lookups := 0
			h.setup().storage = &storeAccess{resolveStorage: testStoreResolver(func(binding *snapshotv1alpha1.CheckpointStorageBinding) (*snapshotv1alpha1.SnapshotStore, error) {
				lookups++
				return storeUnavailable(binding)
			}, nil)}
			var calls atomic.Int32
			h.setup().hookHTTP = successfulGroupNotification(&calls)
			var got executor.RestoreRequest
			h.setup().restore = func(_ context.Context, _ snapshotruntime.Runtime, _ logr.Logger, req executor.RestoreRequest, _ executor.RestoreMounter) (executor.RestoreResult, error) {
				got = req
				return executor.RestoreResult{}, errors.New("test stops at the restore executor")
			}
			h.step()

			if test == "released" {
				t.Log("Resume the released member's notification")
				h.markers.release(t, string(pod.UID), "engine", restoreGroupUID)
				assert.False(t, h.reconcile(pod))
				assert.EqualValues(t, 1, calls.Load())
				condition := h.condition(pod.Name, podcontract.RestoredCondition)
				require.NotNil(t, condition)
				assert.Equal(t, podcontract.RestoreReasonSucceeded, condition.Reason)
				assert.Empty(t, h.stops.list())
			} else {
				t.Log("Use a verified copy in the node cache")
				cache := t.TempDir()
				testutil.WriteNodeCacheCopy(t, cache, string(content.UID), string(content.UID), "main")
				h.controller.groupRestore.artifacts.nodeCacheBasePath = cache
				h.reconcile(pod)
				assert.Equal(t, cache, got.BasePath)
				assert.Equal(t, string(content.UID), got.ContentUID)
				assert.Equal(t, restoreModeDirect, got.PageBrokerRestoreMode)
				assert.Nil(t, got.PublishedArtifact)
			}
			assert.Zero(t, lookups)
		})
	}
}
