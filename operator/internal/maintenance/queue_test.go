// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package maintenance

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/ai-dynamo/snapshot/agent/pkg/artifact"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/ai-dynamo/snapshot/operator/internal/maintenance/backends"
	operatortypes "github.com/ai-dynamo/snapshot/operator/internal/types"
	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func TestEnqueueDeleteContentCoalescesDuplicates(t *testing.T) {
	q, _ := newTestQueue(t, t.TempDir())

	q.EnqueueDeleteContent("content", "uid-1")
	q.EnqueueDeleteContent("content", "uid-1")
	q.EnqueueDeleteContent("content", "uid-1")

	assert.Equal(t, 1, q.queue.Len())
}

func TestEnqueueSweepCoalescesDuplicates(t *testing.T) {
	q, _ := newTestQueue(t, t.TempDir())

	q.EnqueueSweep()
	q.EnqueueSweep()

	assert.Equal(t, 2, q.queue.Len(), "each sweep mode has its own coalesced deadline")
}

func TestStartRunsImmediateSweepAndShutsDownCleanly(t *testing.T) {
	q, _ := newTestQueue(t, t.TempDir())
	q.config.Workers = 2
	q.config.ScanInterval = time.Hour
	swept := make(chan struct{}, 1)
	q.apiReader = &metadataReader{list: func(list *metav1.PartialObjectMetadataList, _ *client.ListOptions) error {
		emptyMetadataPage(list, "1", "")
		select {
		case swept <- struct{}{}:
		default:
		}
		return nil
	}}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- q.Start(ctx) }()

	select {
	case <-swept:
	case <-time.After(5 * time.Second):
		t.Fatal("Start did not run the initial sweep")
	}
	cancel()

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("Start did not return after context cancellation and queue drain")
	}
}

func TestProcessNextItemSkipsItemsAfterCancellation(t *testing.T) {
	base, root := prepareTestArtifactRoot(t, "uid-1")
	now := metav1.Now()
	content := &snapshotv1alpha1.PodSnapshotContent{ObjectMeta: metav1.ObjectMeta{
		Name: "content", UID: "uid-1", ResourceVersion: "1", DeletionTimestamp: &now,
		Finalizers: []string{PodSnapshotContentArtifactCleanupFinalizer},
	}}
	q, _ := newTestQueue(t, base, content)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	key := newDeleteContentKey(content.Name, content.UID)
	q.EnqueueDeleteContent(key.Name, key.UID)

	require.True(t, q.processNextItem(ctx, logr.Discard()))
	assert.DirExists(t, root)
	assert.Zero(t, q.queue.Len())
	assert.Zero(t, q.queue.NumRequeues(key))
}

type cancellingPatchClient struct {
	client.Client
	cancel context.CancelFunc
}

func (c *cancellingPatchClient) Patch(ctx context.Context, _ client.Object, _ client.Patch, _ ...client.PatchOption) error {
	c.cancel()
	return ctx.Err()
}

func TestProcessNextItemDoesNotRequeueItemCancelledInFlight(t *testing.T) {
	base, _ := prepareTestArtifactRoot(t, "uid-1")
	now := metav1.Now()
	content := &snapshotv1alpha1.PodSnapshotContent{ObjectMeta: metav1.ObjectMeta{
		Name: "content", UID: "uid-1", ResourceVersion: "1", DeletionTimestamp: &now,
		Finalizers: []string{PodSnapshotContentArtifactCleanupFinalizer},
	}}
	q, _ := newTestQueue(t, base, content)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	q.client = &cancellingPatchClient{Client: q.client, cancel: cancel}

	key := newDeleteContentKey(content.Name, content.UID)
	q.EnqueueDeleteContent(key.Name, key.UID)

	require.True(t, q.processNextItem(ctx, logr.Discard()))
	assert.Zero(t, q.queue.Len())
	assert.Zero(t, q.queue.NumRequeues(key))
}

func newQueue(t *testing.T, cfg operatortypes.ArtifactCleanupConfig) *Queue {
	t.Helper()
	q, err := NewQueue(context.Background(), nil, nil, nil, cfg)
	require.NoError(t, err)
	t.Cleanup(q.queue.ShutDown)
	return q
}

func TestNewQueueDefaults(t *testing.T) {
	q := newQueue(t, testConfig("/checkpoints"))
	require.NotNil(t, q.queue)
	assert.Equal(t, "/checkpoints", q.config.BasePath)
	assert.Equal(t, backends.NamePVC, q.configuredBackend)
	_, ok := q.registry.Get(backends.NamePVC)
	require.True(t, ok)
}

func TestNewQueueFailsWhenConfiguredBackendIsNotRegistered(t *testing.T) {
	cfg := testConfig("/checkpoints")
	cfg.BackendType = "gcs"
	_, err := NewQueue(context.Background(), nil, nil, nil, cfg)
	require.ErrorContains(t, err, `no maintenance backend implementation registered for configured store "gcs"`)
}

func TestNewQueueFailsWhenS3IsConfiguredBackendWithoutS3Config(t *testing.T) {
	cfg := testConfig("")
	cfg.BackendType = "s3"
	_, err := NewQueue(context.Background(), nil, nil, nil, cfg)
	require.ErrorContains(t, err, "artifact cleanup s3 config is required when the backend type is s3")
}

func TestQueueBackendReturnsTheConfiguredBackend(t *testing.T) {
	q := newQueue(t, testConfig("/checkpoints"))

	backend, err := q.backend()
	require.NoError(t, err)
	registered, _ := q.registry.Get(backends.NamePVC)
	assert.Same(t, registered, backend)
}

func TestQueueBackendFailsWhenConfiguredBackendIsNotRegistered(t *testing.T) {
	q := newQueue(t, testConfig("/checkpoints"))
	q.configuredBackend = "S3"

	_, err := q.backend()
	require.ErrorContains(t, err, `no maintenance backend implementation registered for configured store "S3"`)
}

func TestNewQueueRegistersS3BackendWhenItIsTheConfiguredBackend(t *testing.T) {
	cfg := testConfig("")
	cfg.BackendType = "s3"
	cfg.S3 = &operatortypes.S3Config{
		Bucket: "checkpoints", Region: "us-east-1", CredentialsPath: t.TempDir() + "/credentials",
	}
	q := newQueue(t, cfg)

	backend, ok := q.registry.Get(backends.NameS3)
	require.True(t, ok)
	assert.Equal(t, backends.NameS3, backend.Name())
	_, ok = q.registry.Get(backends.NamePVC)
	assert.False(t, ok, "PVC must not register when S3 is the configured backend")
}

func TestNewQueueDoesNotRegisterS3BackendWhenPVCIsConfigured(t *testing.T) {
	cfg := testConfig("/checkpoints")
	cfg.BackendType = "pvc"
	cfg.S3 = &operatortypes.S3Config{
		Bucket: "checkpoints", Region: "us-east-1", CredentialsPath: t.TempDir() + "/credentials",
	}
	q := newQueue(t, cfg)

	_, ok := q.registry.Get(backends.NameS3)
	assert.False(t, ok, "S3 must not register when it is not the configured backend")
}

func TestQueueBackendResolvesHelmsLowercaseBackendType(t *testing.T) {
	cfg := testConfig("/checkpoints")
	cfg.BackendType = "pvc"
	q := newQueue(t, cfg)

	backend, err := q.backend()
	require.NoError(t, err)
	registered, _ := q.registry.Get(backends.NamePVC)
	assert.Same(t, registered, backend)
}

func TestNewQueueRejectsInvalidConfig(t *testing.T) {
	cfg := testConfig("/checkpoints")
	cfg.Workers = 0
	_, err := NewQueue(context.Background(), nil, nil, nil, cfg)
	require.ErrorContains(t, err, "worker count must be positive")
}

type failingPatchClient struct {
	client.Client
	fail bool
}

func (c *failingPatchClient) Patch(ctx context.Context, object client.Object, patch client.Patch, options ...client.PatchOption) error {
	if c.fail {
		return apierrors.NewServiceUnavailable("temporary API write failure")
	}
	return c.Client.Patch(ctx, object, patch, options...)
}

func TestSweepRecoversDeleteContentAfterRetryExhaustion(t *testing.T) {
	for _, failure := range []string{"storage failure", "finalizer patch failure"} {
		t.Run(failure, func(t *testing.T) {
			ctx := context.Background()
			base, root := prepareTestArtifactRoot(t, "pending-uid")
			now := metav1.Now()
			content := &snapshotv1alpha1.PodSnapshotContent{ObjectMeta: metav1.ObjectMeta{
				Name: "pending", UID: "pending-uid", ResourceVersion: "1", DeletionTimestamp: &now,
				Finalizers: []string{PodSnapshotContentArtifactCleanupFinalizer},
			}}
			withHandle(content)
			q, recorder := newTestQueue(t, base, content)
			patchClient := &failingPatchClient{Client: q.client, fail: failure == "finalizer patch failure"}
			q.client = patchClient
			if failure == "storage failure" {
				require.NoError(t, os.RemoveAll(root))
				require.NoError(t, os.WriteFile(root, []byte("not a directory"), 0o600))
			}
			// Keep the real retry budget, but avoid waiting for exponential backoff.
			q.queue.ShutDown()
			q.queue = workqueue.NewTypedRateLimitingQueue[WorkItemKey](workqueue.NewTypedItemExponentialFailureRateLimiter[WorkItemKey](0, 0))
			t.Cleanup(q.queue.ShutDown)
			key := newDeleteContentKey(content.Name, content.UID)
			q.EnqueueDeleteContent(key.Name, key.UID)
			for attempt := 0; attempt <= maxKeyRetries; attempt++ {
				require.Equal(t, 1, q.queue.Len())
				require.Equal(t, attempt, q.queue.NumRequeues(key))
				require.True(t, q.processNextItem(ctx, logr.Discard()))
				if failure == "storage failure" {
					<-recorder.Events
				}
			}
			require.Zero(t, q.queue.Len())
			require.Equal(t, maxKeyRetries, q.queue.NumRequeues(key))

			q.EnqueueDeleteContent(key.Name, key.UID)
			require.True(t, q.processNextItem(ctx, logr.Discard()))
			if failure == "storage failure" {
				<-recorder.Events
			}
			require.Zero(t, q.queue.Len(), "an exhausted item must get one attempt per re-add")
			require.Equal(t, maxKeyRetries, q.queue.NumRequeues(key))
			current := &snapshotv1alpha1.PodSnapshotContent{}
			require.NoError(t, q.client.Get(ctx, client.ObjectKey{Name: content.Name}, current))
			require.Contains(t, current.Finalizers, PodSnapshotContentArtifactCleanupFinalizer)

			patchClient.fail = false
			if failure == "storage failure" {
				require.NoError(t, os.Remove(root))
				require.NoError(t, os.Mkdir(root, 0o750))
			} else {
				require.NoDirExists(t, filepath.Join(root, "containers", "main"), "artifacts were removed before the finalizer patch failed")
			}
			q.apiReader = &metadataReader{list: func(list *metav1.PartialObjectMetadataList, _ *client.ListOptions) error {
				emptyMetadataPage(list, "10", "")
				list.Items = []metav1.PartialObjectMetadata{{ObjectMeta: current.ObjectMeta}}
				return nil
			}}
			q.EnqueueSweep()
			require.True(t, q.processNextItem(ctx, logr.Discard()))
			require.Equal(t, 2, q.queue.Len(), "content sweep rediscovers deletion beside the independent non-target sweep")
			require.True(t, q.processNextItem(ctx, logr.Discard()))
			require.True(t, q.processNextItem(ctx, logr.Discard()))
			require.Zero(t, q.queue.Len())
			require.Zero(t, q.queue.NumRequeues(key), "success must reset the retry count")
			require.NoDirExists(t, filepath.Join(root, "containers", "main"))
			err := q.client.Get(ctx, client.ObjectKey{Name: content.Name}, current)
			require.True(t, apierrors.IsNotFound(err), "finalizer removal must finish deletion: %v", err)
		})
	}
}

func TestFailedSweepWaitsForNextTrigger(t *testing.T) {
	q, _ := newTestQueue(t, t.TempDir())
	reader := &metadataReader{list: func(*metav1.PartialObjectMetadataList, *client.ListOptions) error {
		return apierrors.NewServiceUnavailable("temporary API read failure")
	}}
	q.apiReader = reader

	q.EnqueueSweep()
	require.True(t, q.processNextItem(context.Background(), logr.Discard()))
	require.True(t, q.processNextItem(context.Background(), logr.Discard()))

	assert.Equal(t, q.config.ListAttempts, reader.calls)
	assert.Zero(t, q.queue.Len())
	assert.Zero(t, q.queue.NumRequeues(newSweepKey()))
	assert.Zero(t, q.queue.NumRequeues(newNonTargetSweepKey()))
}

type stubBackend struct {
	delete func(ctx context.Context) error
}

func (b stubBackend) Name() string { return backends.NamePVC }

func (b stubBackend) ReadMarker(context.Context, string, string) ([]byte, bool, error) {
	return nil, false, nil
}

func (b stubBackend) WriteMarker(context.Context, string, string, []byte) (bool, error) {
	return false, nil
}

func (b stubBackend) Delete(ctx context.Context, _ string) error { return b.delete(ctx) }

func (b stubBackend) DeleteHandles(ctx context.Context, _ string, _ []string) error {
	return b.delete(ctx)
}

func (b stubBackend) Candidates(context.Context, logr.Logger) (map[string]struct{}, error) {
	return map[string]struct{}{}, nil
}

func queueWithPendingDelete(t *testing.T, backend Backend) (*Queue, WorkItemKey) {
	t.Helper()
	now := metav1.Now()
	content := &snapshotv1alpha1.PodSnapshotContent{ObjectMeta: metav1.ObjectMeta{
		Name: "content", UID: "uid-1", ResourceVersion: "1", DeletionTimestamp: &now,
		Finalizers: []string{PodSnapshotContentArtifactCleanupFinalizer},
	}}
	withHandle(content)
	q, _ := newTestQueue(t, t.TempDir(), content)
	q.registry = BackendRegistry{backends: map[string]Backend{backends.NamePVC: backend}}
	key := newDeleteContentKey(content.Name, content.UID)
	q.EnqueueDeleteContent(key.Name, key.UID)
	return q, key
}

func requireFinalizerRetained(t *testing.T, q *Queue) {
	t.Helper()
	current := &snapshotv1alpha1.PodSnapshotContent{}
	require.NoError(t, q.client.Get(context.Background(), client.ObjectKey{Name: "content"}, current))
	assert.Contains(t, current.Finalizers, PodSnapshotContentArtifactCleanupFinalizer)
}

func TestProcessNextItemRetriesItemThatPanicked(t *testing.T) {
	q, key := queueWithPendingDelete(t, stubBackend{delete: func(context.Context) error {
		panic("backend bug")
	}})

	require.True(t, q.processNextItem(context.Background(), logr.Discard()))
	assert.Equal(t, 1, q.queue.NumRequeues(key))
	requireFinalizerRetained(t, q)
}

func TestProcessNextItemRetriesItemThatOverranItsTimeout(t *testing.T) {
	q, key := queueWithPendingDelete(t, stubBackend{delete: func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	}})
	q.config.TaskTimeout = 20 * time.Millisecond

	done := make(chan bool, 1)
	go func() { done <- q.processNextItem(context.Background(), logr.Discard()) }()
	select {
	case keepGoing := <-done:
		require.True(t, keepGoing)
	case <-time.After(5 * time.Second):
		t.Fatal("a stalled backend call held the worker past the task timeout")
	}
	assert.Equal(t, 1, q.queue.NumRequeues(key))
	requireFinalizerRetained(t, q)
}

func TestSweepRetainsCompletedAndCanaryArtifactRoots(t *testing.T) {
	base := t.TempDir()
	for _, uid := range []string{testUID(11), testUID(12), testUID(13)} {
		root, err := artifact.ResolveContentRoot(base, uid)
		require.NoError(t, err)
		require.NoError(t, os.MkdirAll(root, 0o750))
		writeTestOrigin(t, root)
	}
	q, _ := newTestQueue(t, base)
	q.config.ClusterID = thisCluster
	q.apiReader = &metadataReader{list: func(list *metav1.PartialObjectMetadataList, _ *client.ListOptions) error {
		emptyMetadataPage(list, "1", "")
		list.Items = []metav1.PartialObjectMetadata{
			{ObjectMeta: metav1.ObjectMeta{UID: types.UID(testUID(11))}},
			// A live content UID is an active writer's lease on its artifact
			// root. Sweeping it would race the writer.
			{ObjectMeta: metav1.ObjectMeta{UID: types.UID(testUID(12))}},
		}
		return nil
	}}

	require.NoError(t, q.processSweep(context.Background(), logr.Discard()))
	for _, uid := range []string{testUID(11), testUID(12)} {
		root, err := artifact.ResolveContentRoot(base, uid)
		require.NoError(t, err)
		require.DirExists(t, root)
	}
	orphanRoot, err := artifact.ResolveContentRoot(base, testUID(13))
	require.NoError(t, err)
	require.NoDirExists(t, orphanRoot)
}
