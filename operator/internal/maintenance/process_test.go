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
	"github.com/ai-dynamo/snapshot/api/storage/coordination"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/ai-dynamo/snapshot/operator/internal/maintenance/backends"
	operatortypes "github.com/ai-dynamo/snapshot/operator/internal/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

func maintenanceTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, snapshotv1alpha1.AddToScheme(scheme))
	require.NoError(t, corev1.AddToScheme(scheme))
	require.NoError(t, batchv1.AddToScheme(scheme))
	return scheme
}

func prepareTestArtifactRoot(t *testing.T, uid string) (string, string) {
	t.Helper()
	base := t.TempDir()
	root, err := artifact.ResolveContentRoot(base, uid)
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(filepath.Join(root, ".tmp"), 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(root, ".tmp", "partial"), []byte("x"), 0o600))
	require.NoError(t, os.MkdirAll(filepath.Join(root, "containers", "main"), 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(root, "containers", "main", "checkpoint"), []byte("x"), 0o600))
	return base, root
}

// withHandle records the handle of one published container on the content.
func withHandle(content *snapshotv1alpha1.PodSnapshotContent) *snapshotv1alpha1.PodSnapshotContent {
	content.Status.Storage = &snapshotv1alpha1.CheckpointStorageStatus{
		Artifacts: []snapshotv1alpha1.PublishedContainerArtifact{{
			ContainerName:  "main",
			ArtifactHandle: "artifacts/" + string(content.UID) + "/containers/main",
		}},
	}
	return content
}

func testConfig(basePath string) operatortypes.ArtifactCleanupConfig {
	return operatortypes.ArtifactCleanupConfig{
		StoreID:  "store-v1-" + fixedHex(),
		BasePath: basePath, ScanInterval: time.Hour, BatchSize: 10, ListAttempts: 3, Workers: 1, TaskTimeout: time.Minute, BackendType: backends.NamePVC,
	}
}

func TestProcessDeleteContentRequiresConfiguredStore(t *testing.T) {
	for _, tt := range []struct {
		name       string
		configured string
		wantMatch  bool
	}{
		{name: "matching", configured: "store-v1-" + fixedHex(), wantMatch: true},
		{name: "different", configured: "store-v1-" + fixedHex()[1:] + "0"},
		{name: "unconfigured"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			base, root := prepareTestArtifactRoot(t, "uid-bound")
			content := boundTestContent(t, "content", "uid-bound")
			now := metav1.Now()
			content.DeletionTimestamp = &now
			content.Finalizers = []string{"example.com/keep", PodSnapshotContentArtifactCleanupFinalizer}
			q, _ := newTestQueue(t, base, content)
			q.config.StoreID = tt.configured

			err := q.processDeleteContent(context.Background(), newDeleteContentKey(content.Name, content.UID))
			current := &snapshotv1alpha1.PodSnapshotContent{}
			require.NoError(t, q.client.Get(context.Background(), client.ObjectKeyFromObject(content), current))
			if tt.wantMatch {
				require.NoError(t, err)
				assert.NoDirExists(t, filepath.Join(root, "containers", "main"))
				assert.DirExists(t, root, "the sweep removes the rest of the directory")
				assert.Equal(t, []string{"example.com/keep"}, current.Finalizers)
			} else {
				require.ErrorIs(t, err, coordination.ErrStoreMismatch)
				assert.DirExists(t, root)
				assert.Contains(t, current.Finalizers, PodSnapshotContentArtifactCleanupFinalizer)
			}
		})
	}
}

func TestProcessDeleteContentDoesNotFinalizeAgainstAnEmptyReplacementStore(t *testing.T) {
	_, originalRoot := prepareTestArtifactRoot(t, "uid-original")
	content := boundTestContent(t, "content", "uid-original")
	now := metav1.Now()
	content.DeletionTimestamp = &now
	content.Finalizers = []string{"example.com/keep", PodSnapshotContentArtifactCleanupFinalizer}
	q, _ := newTestQueue(t, t.TempDir(), content)
	q.config.StoreID = "store-v1-" + fixedHex()[1:] + "0"

	err := q.processDeleteContent(context.Background(), newDeleteContentKey(content.Name, content.UID))
	require.ErrorIs(t, err, coordination.ErrStoreMismatch)
	current := &snapshotv1alpha1.PodSnapshotContent{}
	require.NoError(t, q.client.Get(context.Background(), client.ObjectKeyFromObject(content), current))
	assert.Contains(t, current.Finalizers, PodSnapshotContentArtifactCleanupFinalizer)
	assert.DirExists(t, originalRoot)
}

func newTestQueue(t *testing.T, basePath string, objects ...client.Object) (*Queue, *record.FakeRecorder) {
	t.Helper()
	kubeClient := ctrlfake.NewClientBuilder().WithScheme(maintenanceTestScheme(t)).
		WithStatusSubresource(&snapshotv1alpha1.PodSnapshotContent{}).WithObjects(objects...).Build()
	recorder := record.NewFakeRecorder(10)
	q, err := NewQueue(context.Background(), kubeClient, kubeClient, recorder, testConfig(basePath))
	require.NoError(t, err)
	t.Cleanup(q.queue.ShutDown)
	return q, recorder
}

func TestProcessDeleteContentRemovesRootAndFinalizer(t *testing.T) {
	base, root := prepareTestArtifactRoot(t, "uid-2")
	now := metav1.Now()
	content := tookCheckpoint(&snapshotv1alpha1.PodSnapshotContent{ObjectMeta: metav1.ObjectMeta{
		Name: "content", UID: types.UID("uid-2"), ResourceVersion: "1", DeletionTimestamp: &now,
		Finalizers: []string{"example.com/other", PodSnapshotContentArtifactCleanupFinalizer},
	}})
	withHandle(content)
	q, _ := newTestQueue(t, base, content)

	require.NoError(t, q.processDeleteContent(context.Background(), newDeleteContentKey("content", "uid-2")))
	_, err := os.Lstat(filepath.Join(root, "containers", "main"))
	require.True(t, os.IsNotExist(err))
	require.DirExists(t, filepath.Join(root, ".tmp"), "only the recorded handle is removed")

	current := &snapshotv1alpha1.PodSnapshotContent{}
	require.NoError(t, q.client.Get(context.Background(), client.ObjectKey{Name: content.Name}, current))
	assert.Equal(t, []string{"example.com/other"}, current.Finalizers)

	require.NoError(t, q.processDeleteContent(context.Background(), newDeleteContentKey("content", "uid-2")))
	require.NoError(t, q.client.Get(context.Background(), client.ObjectKey{Name: content.Name}, current))
	assert.Equal(t, []string{"example.com/other"}, current.Finalizers,
		"a retried cleanup must be a no-op after its finalizer was removed")
}

// Imported content has no directory of its own: its handle is below the
// directory of the content that took the checkpoint. Its deletion reads
// nothing from the store and writes nothing to it, also when the policy is
// Retain and when the store of the content is not the configured one.
func TestProcessDeleteContentReleasesImportedContentWithoutTheStore(t *testing.T) {
	base, originRoot := prepareTestArtifactRoot(t, "uid-origin")
	now := metav1.Now()
	content := &snapshotv1alpha1.PodSnapshotContent{
		ObjectMeta: metav1.ObjectMeta{
			Name: "imported", UID: types.UID("uid-imported"), ResourceVersion: "1", DeletionTimestamp: &now,
			Finalizers: []string{"example.com/other", PodSnapshotContentArtifactCleanupFinalizer},
		},
		Spec: snapshotv1alpha1.PodSnapshotContentSpec{
			Storage: &snapshotv1alpha1.CheckpointStorageBinding{
				StoreID: "store-v1-" + fixedHex()[1:] + "0", ReclaimPolicy: snapshotv1alpha1.ReclaimPolicyRetain,
			},
		},
		Status: snapshotv1alpha1.PodSnapshotContentStatus{
			Storage: &snapshotv1alpha1.CheckpointStorageStatus{
				Artifacts: []snapshotv1alpha1.PublishedContainerArtifact{{
					ContainerName: "main", ArtifactHandle: "artifacts/uid-origin/containers/main",
				}},
			},
		},
	}
	require.True(t, content.IsImported())
	q, recorder := newTestQueue(t, base, content)
	q.config.ClusterID = thisCluster

	require.NoError(t, q.processDeleteContent(context.Background(), newDeleteContentKey("imported", "uid-imported")))

	current := &snapshotv1alpha1.PodSnapshotContent{}
	require.NoError(t, q.client.Get(context.Background(), client.ObjectKey{Name: content.Name}, current))
	assert.Equal(t, []string{"example.com/other"}, current.Finalizers)

	assert.FileExists(t, filepath.Join(originRoot, "containers", "main", "checkpoint"), "the artifact stays")
	assert.NoFileExists(t, filepath.Join(originRoot, backends.MarkerRetained), "no file is written beside the artifact")
	assert.NoFileExists(t, filepath.Join(originRoot, backends.MarkerOrigin))
	entries, err := os.ReadDir(filepath.Join(base, artifact.DirectoryName))
	require.NoError(t, err)
	require.Len(t, entries, 1, "no directory is created for the imported content")
	assert.Equal(t, "uid-origin", entries[0].Name())
	assert.Empty(t, recorder.Events, "the deletion reports nothing about the store")
}

func TestProcessDeleteContentNoopWhenArtifactsRootAbsent(t *testing.T) {
	now := metav1.Now()
	content := tookCheckpoint(&snapshotv1alpha1.PodSnapshotContent{ObjectMeta: metav1.ObjectMeta{
		Name: "content", UID: types.UID("uid-absent"), ResourceVersion: "1", DeletionTimestamp: &now,
		Finalizers: []string{PodSnapshotContentArtifactCleanupFinalizer},
	}})
	q, _ := newTestQueue(t, t.TempDir(), content)

	require.NoError(t, q.processDeleteContent(context.Background(), newDeleteContentKey("content", "uid-absent")))

	current := &snapshotv1alpha1.PodSnapshotContent{}
	err := q.client.Get(context.Background(), client.ObjectKey{Name: content.Name}, current)
	assert.True(t, apierrors.IsNotFound(err))
}

func TestProcessDeleteContentRetainsFinalizerWhenRootIsUnsafe(t *testing.T) {
	base := t.TempDir()
	root, err := artifact.ResolveContentRoot(base, "uid-3")
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(filepath.Dir(root), 0o750))
	require.NoError(t, os.Symlink(t.TempDir(), root))
	now := metav1.Now()
	content := tookCheckpoint(&snapshotv1alpha1.PodSnapshotContent{ObjectMeta: metav1.ObjectMeta{
		Name: "content", UID: types.UID("uid-3"), ResourceVersion: "1", DeletionTimestamp: &now,
		Finalizers: []string{PodSnapshotContentArtifactCleanupFinalizer},
	}})
	withHandle(content)
	q, recorder := newTestQueue(t, base, content)

	err = q.processDeleteContent(context.Background(), newDeleteContentKey("content", "uid-3"))
	require.ErrorContains(t, err, "must be a non-symlink directory")

	current := &snapshotv1alpha1.PodSnapshotContent{}
	require.NoError(t, q.client.Get(context.Background(), client.ObjectKey{Name: content.Name}, current))
	assert.Contains(t, current.Finalizers, PodSnapshotContentArtifactCleanupFinalizer)
	assert.Contains(t, <-recorder.Events, "Warning ArtifactCleanupBlocked")
}

func TestProcessDeleteContentRetainsFinalizerWhenArtifactsRootIsSymlink(t *testing.T) {
	base := t.TempDir()
	artifactsRoot, err := artifact.ResolveRoot(base)
	require.NoError(t, err)
	externalRoot := t.TempDir()
	require.NoError(t, os.Symlink(externalRoot, artifactsRoot))
	externalContentRoot := filepath.Join(externalRoot, "uid-4")
	require.NoError(t, os.MkdirAll(externalContentRoot, 0o750))
	now := metav1.Now()
	content := tookCheckpoint(&snapshotv1alpha1.PodSnapshotContent{ObjectMeta: metav1.ObjectMeta{
		Name: "content", UID: types.UID("uid-4"), ResourceVersion: "1", DeletionTimestamp: &now,
		Finalizers: []string{PodSnapshotContentArtifactCleanupFinalizer},
	}})
	withHandle(content)
	q, recorder := newTestQueue(t, base, content)

	err = q.processDeleteContent(context.Background(), newDeleteContentKey("content", "uid-4"))
	require.ErrorContains(t, err, "must be a non-symlink directory")
	_, err = os.Lstat(externalContentRoot)
	require.NoError(t, err, "cleanup must not follow the artifacts symlink")

	current := &snapshotv1alpha1.PodSnapshotContent{}
	require.NoError(t, q.client.Get(context.Background(), client.ObjectKey{Name: content.Name}, current))
	assert.Contains(t, current.Finalizers, PodSnapshotContentArtifactCleanupFinalizer)
	assert.Contains(t, <-recorder.Events, "Warning ArtifactCleanupBlocked")
}

func TestProcessDeleteContentNoopWhenContentGone(t *testing.T) {
	q, _ := newTestQueue(t, t.TempDir())
	require.NoError(t, q.processDeleteContent(context.Background(), newDeleteContentKey("missing", "uid-5")))
}

func TestProcessDeleteContentNoopWhenUIDMismatch(t *testing.T) {
	now := metav1.Now()
	content := tookCheckpoint(&snapshotv1alpha1.PodSnapshotContent{ObjectMeta: metav1.ObjectMeta{
		Name: "content", UID: types.UID("current-uid"), ResourceVersion: "1", DeletionTimestamp: &now,
		Finalizers: []string{PodSnapshotContentArtifactCleanupFinalizer},
	}})
	q, _ := newTestQueue(t, t.TempDir(), content)

	require.NoError(t, q.processDeleteContent(context.Background(), newDeleteContentKey("content", "stale-uid")))

	current := &snapshotv1alpha1.PodSnapshotContent{}
	require.NoError(t, q.client.Get(context.Background(), client.ObjectKey{Name: content.Name}, current))
	assert.Contains(t, current.Finalizers, PodSnapshotContentArtifactCleanupFinalizer)
}

func TestProcessDeleteContentFailsWhenConfiguredBackendIsNotRegistered(t *testing.T) {
	base, root := prepareTestArtifactRoot(t, "uid-7")
	now := metav1.Now()
	content := tookCheckpoint(&snapshotv1alpha1.PodSnapshotContent{ObjectMeta: metav1.ObjectMeta{
		Name: "content", UID: types.UID("uid-7"), ResourceVersion: "1", DeletionTimestamp: &now,
		Finalizers: []string{PodSnapshotContentArtifactCleanupFinalizer},
	}})
	q, _ := newTestQueue(t, base, content)
	q.configuredBackend = "S3"

	err := q.processDeleteContent(context.Background(), newDeleteContentKey("content", "uid-7"))
	require.ErrorContains(t, err, `no maintenance backend implementation registered for configured store "S3"`)
	require.DirExists(t, root, "an unimplemented backend must not fall back to deleting via PVC")

	current := &snapshotv1alpha1.PodSnapshotContent{}
	require.NoError(t, q.client.Get(context.Background(), client.ObjectKey{Name: content.Name}, current))
	assert.Contains(t, current.Finalizers, PodSnapshotContentArtifactCleanupFinalizer)
}

type metadataReader struct {
	list  func(*metav1.PartialObjectMetadataList, *client.ListOptions) error
	calls int
}

func (r *metadataReader) Get(context.Context, client.ObjectKey, client.Object, ...client.GetOption) error {
	return assert.AnError
}

func (r *metadataReader) List(_ context.Context, object client.ObjectList, options ...client.ListOption) error {
	r.calls++
	list, ok := object.(*metav1.PartialObjectMetadataList)
	if !ok {
		return assert.AnError
	}
	return r.list(list, (&client.ListOptions{}).ApplyOptions(options))
}

func emptyMetadataPage(list *metav1.PartialObjectMetadataList, resourceVersion, continueToken string) {
	list.ResourceVersion = resourceVersion
	list.Continue = continueToken
	list.Items = nil
}

func TestProcessSweepDeletesOnFirstAuthoritativeAbsence(t *testing.T) {
	base, root := prepareTestArtifactRoot(t, testUID(1))
	writeTestOrigin(t, root)
	reader := &metadataReader{list: func(list *metav1.PartialObjectMetadataList, options *client.ListOptions) error {
		require.Equal(t, int64(500), options.Limit)
		require.Empty(t, options.Continue)
		require.Empty(t, options.Raw.ResourceVersion)
		emptyMetadataPage(list, "10", "")
		return nil
	}}
	q := &Queue{apiReader: reader, config: operatortypes.ArtifactCleanupConfig{BasePath: base, BatchSize: 10, ListAttempts: 3, ClusterID: thisCluster}, registry: BackendRegistry{backends: map[string]Backend{backends.NamePVC: backends.NewPVCBackend(base)}}, configuredBackend: backends.NamePVC, locker: coordination.NewLocker()}
	require.NoError(t, q.processSweep(context.Background(), log.Log))
	_, err := os.Lstat(root)
	require.True(t, os.IsNotExist(err))
}

func TestProcessSweepProtectsUIDOnFinalPage(t *testing.T) {
	base, root := prepareTestArtifactRoot(t, testUID(2))
	reader := &metadataReader{list: func(list *metav1.PartialObjectMetadataList, options *client.ListOptions) error {
		switch options.Continue {
		case "":
			emptyMetadataPage(list, "20", "next")
		case "next":
			emptyMetadataPage(list, "20", "")
			list.Items = []metav1.PartialObjectMetadata{{ObjectMeta: metav1.ObjectMeta{Name: "content", UID: types.UID(testUID(2))}}}
		default:
			return assert.AnError
		}
		return nil
	}}
	q := &Queue{apiReader: reader, config: operatortypes.ArtifactCleanupConfig{BasePath: base, BatchSize: 10, ListAttempts: 3}, registry: BackendRegistry{backends: map[string]Backend{backends.NamePVC: backends.NewPVCBackend(base)}}, configuredBackend: backends.NamePVC, locker: coordination.NewLocker()}
	require.NoError(t, q.processSweep(context.Background(), log.Log))
	_, err := os.Lstat(root)
	require.NoError(t, err)
	assert.Equal(t, 2, reader.calls)
}

func TestProcessSweepFailsClosedAfterListAttemptsExhausted(t *testing.T) {
	base, root := prepareTestArtifactRoot(t, testUID(1))
	reader := &metadataReader{list: func(*metav1.PartialObjectMetadataList, *client.ListOptions) error {
		return assert.AnError
	}}
	q := &Queue{apiReader: reader, config: operatortypes.ArtifactCleanupConfig{BasePath: base, BatchSize: 10, ListAttempts: 3}, registry: BackendRegistry{backends: map[string]Backend{backends.NamePVC: backends.NewPVCBackend(base)}}, configuredBackend: backends.NamePVC, locker: coordination.NewLocker()}
	require.Error(t, q.processSweep(context.Background(), log.Log))
	assert.Equal(t, 3, reader.calls)
	_, err := os.Lstat(root)
	require.NoError(t, err)
}

func TestProcessSweepProcessesBoundedBatch(t *testing.T) {
	base := t.TempDir()
	for i := 0; i < 11; i++ {
		root, err := artifact.ResolveContentRoot(base, fmtUID(i))
		require.NoError(t, err)
		require.NoError(t, os.MkdirAll(root, 0o750))
		writeTestOrigin(t, root)
	}
	reader := &metadataReader{list: func(list *metav1.PartialObjectMetadataList, _ *client.ListOptions) error {
		emptyMetadataPage(list, "30", "")
		return nil
	}}
	q := &Queue{apiReader: reader, config: operatortypes.ArtifactCleanupConfig{BasePath: base, BatchSize: 10, ListAttempts: 3, ClusterID: thisCluster}, registry: BackendRegistry{backends: map[string]Backend{backends.NamePVC: backends.NewPVCBackend(base)}}, configuredBackend: backends.NamePVC, locker: coordination.NewLocker()}
	require.NoError(t, q.processSweep(context.Background(), log.Log))
	artifactsRoot, err := artifact.ResolveRoot(base)
	require.NoError(t, err)
	entries, err := os.ReadDir(artifactsRoot)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	require.NoError(t, q.processSweep(context.Background(), log.Log))
	entries, err = os.ReadDir(artifactsRoot)
	require.NoError(t, err)
	assert.Empty(t, entries)
}

func fmtUID(i int) string {
	return testUID(100 + i)
}

func TestProcessSweepEnqueuesOnlyPendingFinalizers(t *testing.T) {
	now := metav1.Now()
	q, _ := newTestQueue(t, t.TempDir()) // No artifact directories exist.
	reader := &metadataReader{list: func(list *metav1.PartialObjectMetadataList, options *client.ListOptions) error {
		switch options.Continue {
		case "":
			emptyMetadataPage(list, "10", "next")
			list.Items = []metav1.PartialObjectMetadata{
				{ObjectMeta: metav1.ObjectMeta{Name: "active", UID: "active", Finalizers: []string{PodSnapshotContentArtifactCleanupFinalizer}}},
				{ObjectMeta: metav1.ObjectMeta{Name: "other-finalizer", UID: "other", DeletionTimestamp: &now, Finalizers: []string{"example.com/other"}}},
				{ObjectMeta: metav1.ObjectMeta{Name: "no-finalizer", UID: "none", DeletionTimestamp: &now}},
			}
		case "next":
			require.Zero(t, q.queue.Len(), "wait for the complete metadata list before enqueuing")
			emptyMetadataPage(list, "10", "")
			list.Items = []metav1.PartialObjectMetadata{{ObjectMeta: metav1.ObjectMeta{
				Name: "pending", UID: "pending-uid", DeletionTimestamp: &now,
				Finalizers: []string{PodSnapshotContentArtifactCleanupFinalizer, "example.com/other"},
			}}}
		default:
			t.Fatalf("unexpected continuation token %q", options.Continue)
		}
		return nil
	}}
	q.apiReader = reader

	require.NoError(t, q.processSweep(context.Background(), log.Log))
	require.Equal(t, 1, q.queue.Len())
	key, shutdown := q.queue.Get()
	require.False(t, shutdown)
	defer q.queue.Done(key)
	assert.Equal(t, newDeleteContentKey("pending", "pending-uid"), key)
	assert.Equal(t, 2, reader.calls)
}

func TestProcessSweepDiscardsPendingFinalizersFromIncompleteList(t *testing.T) {
	for _, failure := range []string{"list error", "resource version drift", "repeated continuation"} {
		t.Run(failure, func(t *testing.T) {
			base, root := prepareTestArtifactRoot(t, "orphan-uid")
			q, _ := newTestQueue(t, base)
			now := metav1.Now()
			reader := &metadataReader{list: func(list *metav1.PartialObjectMetadataList, options *client.ListOptions) error {
				if options.Continue == "" {
					emptyMetadataPage(list, "10", "next")
					list.Items = []metav1.PartialObjectMetadata{{ObjectMeta: metav1.ObjectMeta{
						Name: "pending", UID: "pending-uid", DeletionTimestamp: &now,
						Finalizers: []string{PodSnapshotContentArtifactCleanupFinalizer},
					}}}
					return nil
				}
				switch failure {
				case "list error":
					return assert.AnError
				case "resource version drift":
					emptyMetadataPage(list, "11", "")
				case "repeated continuation":
					emptyMetadataPage(list, "10", "next")
				}
				return nil
			}}
			q.apiReader = reader

			require.Error(t, q.processSweep(context.Background(), log.Log))
			assert.Equal(t, 2*q.config.ListAttempts, reader.calls)
			assert.Zero(t, q.queue.Len(), "partial metadata must not schedule finalization")
			assert.DirExists(t, root, "partial metadata must not authorize orphan removal")
		})
	}
}

func TestProcessSweepEnqueuesPendingFinalizersWhenEnumerationFails(t *testing.T) {
	base := t.TempDir()
	artifactsRoot, err := artifact.ResolveRoot(base)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(artifactsRoot, []byte("not a directory"), 0o600))
	q, _ := newTestQueue(t, base)
	now := metav1.Now()
	q.apiReader = &metadataReader{list: func(list *metav1.PartialObjectMetadataList, _ *client.ListOptions) error {
		emptyMetadataPage(list, "10", "")
		list.Items = []metav1.PartialObjectMetadata{{ObjectMeta: metav1.ObjectMeta{
			Name: "pending", UID: "pending-uid", DeletionTimestamp: &now,
			Finalizers: []string{PodSnapshotContentArtifactCleanupFinalizer},
		}}}
		return nil
	}}

	require.ErrorContains(t, q.processSweep(context.Background(), log.Log), "must be a non-symlink directory")
	require.Equal(t, 1, q.queue.Len(), "filesystem enumeration must not block rediscovery of pending finalizers")
	key, shutdown := q.queue.Get()
	require.False(t, shutdown)
	defer q.queue.Done(key)
	assert.Equal(t, newDeleteContentKey("pending", "pending-uid"), key)
}

func TestProcessDeleteContentSerializesOnSameArtifactKey(t *testing.T) {
	base, _ := prepareTestArtifactRoot(t, "uid-lock")
	now := metav1.Now()
	content := tookCheckpoint(&snapshotv1alpha1.PodSnapshotContent{ObjectMeta: metav1.ObjectMeta{
		Name: "content", UID: types.UID("uid-lock"), ResourceVersion: "1", DeletionTimestamp: &now,
		Finalizers: []string{PodSnapshotContentArtifactCleanupFinalizer},
	}})
	q, _ := newTestQueue(t, base, content)

	unlock := q.locker.Lock(storeKey(content))
	done := make(chan error, 1)
	go func() {
		done <- q.processDeleteContent(context.Background(), newDeleteContentKey("content", "uid-lock"))
	}()
	select {
	case <-done:
		unlock()
		t.Fatal("processDeleteContent proceeded while the artifact lock was held")
	case <-time.After(50 * time.Millisecond):
	}
	unlock()
	require.NoError(t, <-done)
}

func boundTestContent(t *testing.T, name, uid string) *snapshotv1alpha1.PodSnapshotContent {
	t.Helper()
	return withHandle(tookCheckpoint(&snapshotv1alpha1.PodSnapshotContent{
		ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID(uid), ResourceVersion: "1"},
		Spec: snapshotv1alpha1.PodSnapshotContentSpec{
			Storage: &snapshotv1alpha1.CheckpointStorageBinding{
				StoreID: "store-v1-" + fixedHex(),
			},
		},
	}))
}

// tookCheckpoint gives a test content the source pod and the PodSnapshot of
// content that took a checkpoint. Content with neither is imported content,
// and the cleanup leaves the store alone for it.
func tookCheckpoint(content *snapshotv1alpha1.PodSnapshotContent) *snapshotv1alpha1.PodSnapshotContent {
	content.Spec.PodSnapshotRef = &snapshotv1alpha1.PodSnapshotReference{Namespace: "team", Name: "snap"}
	content.Spec.Source = &snapshotv1alpha1.PodSnapshotContentSource{
		PodRef:   snapshotv1alpha1.PodReference{Name: "source", Containers: []string{"main"}},
		NodeName: "node-a",
	}
	return content
}

// fixedHex returns a syntactically valid 64-hex-character store ID suffix.
func fixedHex() string {
	const hex = "0123456789abcdef"
	out := make([]byte, 64)
	for i := range out {
		out[i] = hex[i%len(hex)]
	}
	return string(out)
}

// writeTestOrigin marks a directory as one of this cluster, as the operator does at binding.
func writeTestOrigin(t *testing.T, root string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(root, 0o750))
	require.NoError(t, os.WriteFile(filepath.Join(root, backends.MarkerOrigin), origin(t, thisCluster), 0o600))
}
