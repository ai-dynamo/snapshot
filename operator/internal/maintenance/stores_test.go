// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package maintenance

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/ai-dynamo/snapshot/operator/internal/maintenance/backends"
)

const (
	thisCluster  = "cluster-this"
	otherCluster = "cluster-other"
)

// pvcStores gives each store name its own directory.
type pvcStores map[string]string

func (p pvcStores) BackendFor(_ context.Context, store *snapshotv1alpha1.SnapshotStore) (Backend, error) {
	return backends.NewPVCBackend(p[store.Name]), nil
}

func readyStore(name, storeID string) *snapshotv1alpha1.SnapshotStore {
	return &snapshotv1alpha1.SnapshotStore{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Status: snapshotv1alpha1.SnapshotStoreStatus{
			StoreID: storeID,
			Conditions: []metav1.Condition{{
				Type: snapshotv1alpha1.PodSnapshotConditionReady, Status: metav1.ConditionTrue, Reason: "Ready",
			}},
		},
	}
}

func storeContent(name, uid, store, storeID string, policy snapshotv1alpha1.ReclaimPolicy) *snapshotv1alpha1.PodSnapshotContent {
	now := metav1.Now()
	return &snapshotv1alpha1.PodSnapshotContent{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, UID: types.UID(uid), ResourceVersion: "1", DeletionTimestamp: &now,
			Finalizers: []string{PodSnapshotContentArtifactCleanupFinalizer},
		},
		Spec: snapshotv1alpha1.PodSnapshotContentSpec{
			PodSnapshotRef: &snapshotv1alpha1.PodSnapshotReference{Namespace: "team", Name: "snap"},
			Storage: &snapshotv1alpha1.CheckpointStorageBinding{
				StoreID: storeID, SnapshotStoreName: store, ReclaimPolicy: policy,
			},
		},
	}
}

func origin(t *testing.T, cluster string) []byte {
	t.Helper()
	data, err := json.Marshal(originRecord{Version: markerVersion, ClusterID: cluster, Time: time.Now()})
	require.NoError(t, err)
	return data
}

func writeDirectory(t *testing.T, base, uid string, markers map[string][]byte) string {
	t.Helper()
	root := filepath.Join(base, "artifacts", uid)
	require.NoError(t, os.MkdirAll(filepath.Join(root, "containers", "main"), 0o755))
	for name, data := range markers {
		require.NoError(t, os.WriteFile(filepath.Join(root, name), data, 0o644))
	}
	return root
}

func storeQueue(t *testing.T, stores pvcStores, objects ...client.Object) (*Queue, *record.FakeRecorder) {
	t.Helper()
	q, recorder := newTestQueue(t, t.TempDir(), objects...)
	q.config.ClusterID = thisCluster
	q.config.StoreID = ""
	q.UseStores(stores)
	return q, recorder
}

func finalizers(t *testing.T, q *Queue, name string) []string {
	t.Helper()
	current := &snapshotv1alpha1.PodSnapshotContent{}
	err := q.client.Get(context.Background(), client.ObjectKey{Name: name}, current)
	if apierrors.IsNotFound(err) {
		// The fake client deletes an object that has no finalizer left.
		return nil
	}
	require.NoError(t, err)
	return current.Finalizers
}

// listContent makes the sweep see exactly these content UIDs. The fake client
// returns no resource version for a metadata list.
func listContent(q *Queue, uids ...types.UID) {
	q.apiReader = &metadataReader{list: func(list *metav1.PartialObjectMetadataList, _ *client.ListOptions) error {
		emptyMetadataPage(list, "10", "")
		for _, uid := range uids {
			list.Items = append(list.Items, metav1.PartialObjectMetadata{ObjectMeta: metav1.ObjectMeta{Name: "c-" + string(uid), UID: uid}})
		}
		return nil
	}}
}

func TestDeleteContentRetainWritesTheMarkerAndKeepsTheDirectory(t *testing.T) {
	base := t.TempDir()
	root := writeDirectory(t, base, "uid-1", map[string][]byte{backends.MarkerOrigin: origin(t, thisCluster)})
	content := withHandle(storeContent("content", "uid-1", "team-a", "id-a", snapshotv1alpha1.ReclaimPolicyRetain))
	q, recorder := storeQueue(t, pvcStores{"team-a": base}, readyStore("team-a", "id-a"), content)

	require.NoError(t, q.processDeleteContent(context.Background(), newDeleteContentKey("content", "uid-1")))

	assert.DirExists(t, filepath.Join(root, "containers", "main"))
	data, err := os.ReadFile(filepath.Join(root, backends.MarkerRetained))
	require.NoError(t, err)
	var record retainedRecord
	require.NoError(t, json.Unmarshal(data, &record))
	assert.Equal(t, retainedRecord{Version: 1, ClusterID: thisCluster, StoreName: "team-a", StoreID: "id-a", Time: record.Time}, record)
	assert.Empty(t, finalizers(t, q, "content"))
	assert.Contains(t, <-recorder.Events, SnapshotsRetainedReason)
}

func TestDeleteContentKeepsADirectoryWithARetainedFileUnderDelete(t *testing.T) {
	base := t.TempDir()
	root := writeDirectory(t, base, "uid-1", map[string][]byte{
		backends.MarkerOrigin: origin(t, thisCluster), backends.MarkerRetained: []byte("{}"),
	})
	content := withHandle(storeContent("content", "uid-1", "team-a", "id-a", snapshotv1alpha1.ReclaimPolicyDelete))
	q, recorder := storeQueue(t, pvcStores{"team-a": base}, readyStore("team-a", "id-a"), content)

	require.NoError(t, q.processDeleteContent(context.Background(), newDeleteContentKey("content", "uid-1")))

	assert.DirExists(t, root)
	assert.DirExists(t, filepath.Join(root, "containers", "main"), "a retained directory keeps its artifacts")
	assert.Empty(t, finalizers(t, q, "content"))
	assert.Contains(t, <-recorder.Events, SnapshotsRetainedReason)
}

func TestDeleteContentSkipsADirectoryThatNamesAnotherCluster(t *testing.T) {
	base := t.TempDir()
	root := writeDirectory(t, base, "uid-1", map[string][]byte{backends.MarkerOrigin: origin(t, otherCluster)})
	content := withHandle(storeContent("content", "uid-1", "team-a", "id-a", snapshotv1alpha1.ReclaimPolicyDelete))
	q, recorder := storeQueue(t, pvcStores{"team-a": base}, readyStore("team-a", "id-a"), content)

	require.NoError(t, q.processDeleteContent(context.Background(), newDeleteContentKey("content", "uid-1")))

	assert.DirExists(t, root)
	assert.DirExists(t, filepath.Join(root, "containers", "main"), "another cluster's artifacts stay")
	assert.Empty(t, finalizers(t, q, "content"))
	assert.Contains(t, <-recorder.Events, OtherClusterSnapshotsSkippedReason)
}

func TestDeleteContentRemovesTheDirectoryOfThisClusterOrWithNoOrigin(t *testing.T) {
	for name, markers := range map[string]map[string][]byte{
		"own origin": {backends.MarkerOrigin: nil},
		"no origin":  {},
	} {
		t.Run(name, func(t *testing.T) {
			base := t.TempDir()
			if _, ok := markers[backends.MarkerOrigin]; ok {
				markers[backends.MarkerOrigin] = origin(t, thisCluster)
			}
			root := writeDirectory(t, base, "uid-1", markers)
			content := withHandle(storeContent("content", "uid-1", "team-a", "id-a", snapshotv1alpha1.ReclaimPolicyDelete))
			q, _ := storeQueue(t, pvcStores{"team-a": base}, readyStore("team-a", "id-a"), content)

			require.NoError(t, q.processDeleteContent(context.Background(), newDeleteContentKey("content", "uid-1")))

			assert.NoDirExists(t, filepath.Join(root, "containers", "main"))
			assert.DirExists(t, root, "the sweep removes the rest of the directory, markers included")
			assert.Empty(t, finalizers(t, q, "content"))
		})
	}
}

func TestDeleteContentWaitsForAStoreThatIsGone(t *testing.T) {
	content := storeContent("content", "uid-1", "team-a", "id-a", snapshotv1alpha1.ReclaimPolicyDelete)
	content.Status.Storage = &snapshotv1alpha1.CheckpointStorageStatus{
		Artifacts: []snapshotv1alpha1.PublishedContainerArtifact{{ContainerName: "main", ArtifactHandle: "artifacts/uid-1/containers/main"}},
	}
	q, recorder := storeQueue(t, pvcStores{}, content)

	err := q.processDeleteContent(context.Background(), newDeleteContentKey("content", "uid-1"))

	require.ErrorIs(t, err, errStoreInactive)
	assert.Contains(t, finalizers(t, q, "content"), PodSnapshotContentArtifactCleanupFinalizer)
	assert.Contains(t, <-recorder.Events, StoreInactiveReason)
}

func TestDeleteContentWithNoRecordedHandleDropsTheFinalizerWhenTheStoreIsGone(t *testing.T) {
	content := storeContent("content", "uid-1", "team-a", "id-a", snapshotv1alpha1.ReclaimPolicyDelete)
	q, _ := storeQueue(t, pvcStores{}, content)

	require.NoError(t, q.processDeleteContent(context.Background(), newDeleteContentKey("content", "uid-1")))

	assert.Empty(t, finalizers(t, q, "content"))
}

func TestDeleteContentRefusesAStoreWithAnotherID(t *testing.T) {
	base := t.TempDir()
	root := writeDirectory(t, base, "uid-1", nil)
	content := storeContent("content", "uid-1", "team-a", "id-a", snapshotv1alpha1.ReclaimPolicyDelete)
	content.Status.Storage = &snapshotv1alpha1.CheckpointStorageStatus{
		Artifacts: []snapshotv1alpha1.PublishedContainerArtifact{{ContainerName: "main", ArtifactHandle: "h"}},
	}
	q, _ := storeQueue(t, pvcStores{"team-a": base}, readyStore("team-a", "id-replaced"), content)

	err := q.processDeleteContent(context.Background(), newDeleteContentKey("content", "uid-1"))

	require.ErrorIs(t, err, errStoreInactive)
	assert.DirExists(t, root)
}

func TestContentWithNoStoreNameResolvesByIDAndPrefersAStoreThatIsNotADuplicate(t *testing.T) {
	duplicate := readyStore("a-duplicate", "id-a")
	duplicate.Status.Conditions = []metav1.Condition{{
		Type: snapshotv1alpha1.PodSnapshotConditionReady, Status: metav1.ConditionFalse, Reason: duplicateStoreReason,
	}}
	original := readyStore("b-original", "id-a")
	dirs := pvcStores{"a-duplicate": t.TempDir(), "b-original": t.TempDir()}
	root := writeDirectory(t, dirs["b-original"], "uid-1", nil)
	content := withHandle(storeContent("content", "uid-1", "", "id-a", snapshotv1alpha1.ReclaimPolicyDelete))
	q, _ := storeQueue(t, dirs, duplicate, original, content)

	require.NoError(t, q.processDeleteContent(context.Background(), newDeleteContentKey("content", "uid-1")))

	assert.NoDirExists(t, filepath.Join(root, "containers", "main"))
}

func TestSweepDeletesOnlyOrphansOfThisClusterThatNothingKeeps(t *testing.T) {
	base := t.TempDir()
	orphan := writeDirectory(t, base, testUID(1), map[string][]byte{backends.MarkerOrigin: origin(t, thisCluster)})
	foreign := writeDirectory(t, base, testUID(2), map[string][]byte{backends.MarkerOrigin: origin(t, otherCluster)})
	unmarked := writeDirectory(t, base, testUID(3), nil)
	retained := writeDirectory(t, base, testUID(4), map[string][]byte{
		backends.MarkerOrigin: origin(t, thisCluster), backends.MarkerRetained: []byte("{}"),
	})
	live := writeDirectory(t, base, testUID(5), map[string][]byte{backends.MarkerOrigin: origin(t, thisCluster)})
	q, _ := storeQueue(t, pvcStores{"team-a": base}, readyStore("team-a", "id-a"))
	listContent(q, types.UID(testUID(5)))

	require.NoError(t, q.processSweep(context.Background(), log.Log))

	assert.NoDirExists(t, orphan)
	for _, kept := range []string{foreign, unmarked, retained, live} {
		assert.DirExists(t, kept)
	}
}

func TestSweepNeverCrossesStores(t *testing.T) {
	dirs := pvcStores{"team-a": t.TempDir(), "team-b": t.TempDir()}
	inA := writeDirectory(t, dirs["team-a"], testUID(6), map[string][]byte{backends.MarkerOrigin: origin(t, thisCluster)})
	inB := writeDirectory(t, dirs["team-b"], testUID(7), map[string][]byte{backends.MarkerOrigin: origin(t, thisCluster)})
	// team-b is not ready, so its directory is outside the sweep.
	notReady := readyStore("team-b", "id-b")
	notReady.Status.Conditions[0].Status = metav1.ConditionFalse
	q, _ := storeQueue(t, dirs, readyStore("team-a", "id-a"), notReady)
	listContent(q)

	require.NoError(t, q.processSweep(context.Background(), log.Log))

	assert.NoDirExists(t, inA)
	assert.DirExists(t, inB)
}

func TestSweepVisitsATerminatingStore(t *testing.T) {
	dirs := pvcStores{"team-a": t.TempDir()}
	orphan := writeDirectory(t, dirs["team-a"], testUID(8), map[string][]byte{backends.MarkerOrigin: origin(t, thisCluster)})
	terminating := readyStore("team-a", "id-a")
	terminating.Status.Conditions[0].Status = metav1.ConditionFalse
	now := metav1.Now()
	terminating.DeletionTimestamp = &now
	terminating.Finalizers = []string{"example.com/keep"}
	q, _ := storeQueue(t, dirs, terminating)
	listContent(q)

	require.NoError(t, q.processSweep(context.Background(), log.Log))

	assert.NoDirExists(t, orphan)
}

func TestEnsureOriginWritesTheRecordOnceForBoundContent(t *testing.T) {
	base := t.TempDir()
	content := storeContent("content", "uid-1", "team-a", "id-a", snapshotv1alpha1.ReclaimPolicyDelete)
	content.DeletionTimestamp = nil
	content.Finalizers = nil
	created := metav1.NewTime(time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC))
	content.CreationTimestamp = created
	q, _ := storeQueue(t, pvcStores{"team-a": base}, readyStore("team-a", "id-a"), content)

	require.NoError(t, q.processEnsureOrigin(context.Background(), newEnsureOriginKey("content", "uid-1")))

	data, err := os.ReadFile(filepath.Join(base, "artifacts", "uid-1", backends.MarkerOrigin))
	require.NoError(t, err)
	var record originRecord
	require.NoError(t, json.Unmarshal(data, &record))
	assert.Equal(t, originRecord{Version: 1, ClusterID: thisCluster, Time: created.UTC(), Namespace: "team", Name: "snap"}, record)

	// An existing record is never changed.
	q.config.ClusterID = otherCluster
	q.originEnsured.Delete(types.UID("uid-1"))
	require.NoError(t, q.processEnsureOrigin(context.Background(), newEnsureOriginKey("content", "uid-1")))
	again, err := os.ReadFile(filepath.Join(base, "artifacts", "uid-1", backends.MarkerOrigin))
	require.NoError(t, err)
	assert.Equal(t, data, again)
}

func TestEnqueueEnsureOriginSkipsAConfirmedContentAndAnUnknownCluster(t *testing.T) {
	q, _ := storeQueue(t, pvcStores{})
	q.EnqueueEnsureOrigin("content", "uid-1")
	assert.Equal(t, 1, q.queue.Len())

	q.originEnsured.Store(types.UID("uid-2"), struct{}{})
	q.EnqueueEnsureOrigin("other", "uid-2")
	assert.Equal(t, 1, q.queue.Len())

	q.config.ClusterID = ""
	q.EnqueueEnsureOrigin("third", "uid-3")
	assert.Equal(t, 1, q.queue.Len())
}

func TestOriginNamesClusterRejectsUnreadableAndUnknownVersions(t *testing.T) {
	assert.True(t, originNamesCluster(origin(t, thisCluster), thisCluster))
	assert.False(t, originNamesCluster(origin(t, otherCluster), thisCluster))
	assert.False(t, originNamesCluster([]byte("not json"), thisCluster))
	assert.False(t, originNamesCluster([]byte(`{"version":2,"clusterID":"cluster-this"}`), thisCluster))
	assert.False(t, originNamesCluster([]byte(`{"version":1}`), ""))
}

func TestDeleteContentWithNoRecordedHandleLeavesTheDirectoryToTheSweep(t *testing.T) {
	base := t.TempDir()
	root := writeDirectory(t, base, "uid-1", map[string][]byte{backends.MarkerOrigin: origin(t, thisCluster)})
	content := storeContent("content", "uid-1", "team-a", "id-a", snapshotv1alpha1.ReclaimPolicyDelete)
	q, _ := storeQueue(t, pvcStores{"team-a": base}, readyStore("team-a", "id-a"), content)

	require.NoError(t, q.processDeleteContent(context.Background(), newDeleteContentKey("content", "uid-1")))
	assert.Empty(t, finalizers(t, q, "content"))
	assert.DirExists(t, filepath.Join(root, "containers", "main"), "nothing was recorded, so nothing is removed")
}

type countingFactory struct{ builds int }

func (c *countingFactory) BackendFor(_ context.Context, _ *snapshotv1alpha1.SnapshotStore) (Backend, error) {
	c.builds++
	return backends.NewPVCBackend(""), nil
}

func TestStoreBackendIsBuiltAgainWhenTheStoreIsEditedOrTheLifetimeEnds(t *testing.T) {
	factory := &countingFactory{}
	clock := time.Now()
	stores := newStoreBackends(nil, factory)
	stores.now = func() time.Time { return clock }
	store := readyStore("team-a", "id-a")
	store.Generation = 1
	ctx := context.Background()

	_, err := stores.backend(ctx, store)
	require.NoError(t, err)
	_, err = stores.backend(ctx, store)
	require.NoError(t, err)
	assert.Equal(t, 1, factory.builds, "an unchanged store reuses its backend")

	store.Generation = 2
	_, err = stores.backend(ctx, store)
	require.NoError(t, err)
	assert.Equal(t, 2, factory.builds, "an edit of the store, such as another Secret, builds a new backend")

	store.UID = "recreated"
	_, err = stores.backend(ctx, store)
	require.NoError(t, err)
	assert.Equal(t, 3, factory.builds, "a store that was deleted and created again with the same name builds a new backend")

	clock = clock.Add(backendLifetime)
	_, err = stores.backend(ctx, store)
	require.NoError(t, err)
	assert.Equal(t, 4, factory.builds, "the lifetime ends so that a rotated CA bundle is read again")
}

func TestStoreBackendOfADeletedStoreIsDropped(t *testing.T) {
	factory := &countingFactory{}
	stores := newStoreBackends(nil, factory)
	_, err := stores.backend(context.Background(), readyStore("team-a", "id-a"))
	require.NoError(t, err)

	stores.forget(map[string]struct{}{"team-b": {}})

	assert.Empty(t, stores.cache)
}

func TestDeleteContentWithNoClusterIDStillKeepsTheDataOfRetainContent(t *testing.T) {
	base := t.TempDir()
	root := writeDirectory(t, base, "uid-1", nil)
	content := withHandle(storeContent("content", "uid-1", "team-a", "id-a", snapshotv1alpha1.ReclaimPolicyRetain))
	q, _ := storeQueue(t, pvcStores{"team-a": base}, readyStore("team-a", "id-a"), content)
	q.config.ClusterID = ""

	require.NoError(t, q.processDeleteContent(context.Background(), newDeleteContentKey("content", "uid-1")))

	assert.DirExists(t, filepath.Join(root, "containers", "main"))
	assert.FileExists(t, filepath.Join(root, backends.MarkerRetained))
	assert.Empty(t, finalizers(t, q, "content"))

	reclaimed, err := q.reclaimOrphan(context.Background(), logr.Discard(),
		sweepTarget{name: "team-a", backend: backends.NewPVCBackend(base)}, "uid-1")
	require.NoError(t, err)
	assert.False(t, reclaimed, "a sweep keeps a retained directory without a cluster ID too")
	assert.DirExists(t, root)
}

func TestDeleteContentWritesTheOriginOfAContentThatNeverGotOne(t *testing.T) {
	base := t.TempDir()
	root := writeDirectory(t, base, "uid-1", nil)
	content := storeContent("content", "uid-1", "team-a", "id-a", snapshotv1alpha1.ReclaimPolicyDelete)
	q, _ := storeQueue(t, pvcStores{"team-a": base}, readyStore("team-a", "id-a"), content)

	require.NoError(t, q.processDeleteContent(context.Background(), newDeleteContentKey("content", "uid-1")))

	data, err := os.ReadFile(filepath.Join(root, backends.MarkerOrigin))
	require.NoError(t, err)
	assert.True(t, originNamesCluster(data, thisCluster))
	reclaimed, err := q.reclaimOrphan(context.Background(), logr.Discard(),
		sweepTarget{name: "team-a", backend: backends.NewPVCBackend(base)}, "uid-1")
	require.NoError(t, err)
	assert.True(t, reclaimed, "the next sweep removes the directory")
	assert.NoDirExists(t, root)
}

func TestSweepKeepsADirectoryThatIsNotNamedByAContentUID(t *testing.T) {
	base := t.TempDir()
	named := writeDirectory(t, base, "e2e-orphan", map[string][]byte{backends.MarkerOrigin: origin(t, thisCluster)})
	orphan := writeDirectory(t, base, testUID(1), map[string][]byte{backends.MarkerOrigin: origin(t, thisCluster)})
	q, _ := storeQueue(t, pvcStores{"team-a": base}, readyStore("team-a", "id-a"))
	listContent(q)

	require.NoError(t, q.processSweep(context.Background(), log.Log))

	assert.DirExists(t, named, "a name that is not a content UID is never deleted, whatever its .origin says")
	assert.NoDirExists(t, orphan)
}

func TestSweepKeepsADirectoryThatIsNotAContentUIDWhenNoClusterIDIsSet(t *testing.T) {
	base := t.TempDir()
	named := writeDirectory(t, base, "shared-data", nil)
	q, _ := storeQueue(t, pvcStores{"team-a": base}, readyStore("team-a", "id-a"))
	q.config.ClusterID = ""
	listContent(q)

	require.NoError(t, q.processSweep(context.Background(), log.Log))

	assert.DirExists(t, named, "without a cluster ID the UID check is the only guard")
}

func TestSweepBatchCountsOnlyTheDirectoriesItDeletes(t *testing.T) {
	base := t.TempDir()
	// More directories that a sweep keeps than the batch holds, in no useful order.
	for i := 10; i < 16; i++ {
		writeDirectory(t, base, testUID(i), nil)
	}
	orphan := writeDirectory(t, base, testUID(1), map[string][]byte{backends.MarkerOrigin: origin(t, thisCluster)})
	q, _ := storeQueue(t, pvcStores{"team-a": base}, readyStore("team-a", "id-a"))
	q.config.BatchSize = 2
	listContent(q)

	require.NoError(t, q.processSweep(context.Background(), log.Log))

	assert.NoDirExists(t, orphan, "kept directories do not use the batch, so the orphan is reached in one scan")
}

type markerFailingBackend struct {
	Backend
	err error
}

func (b markerFailingBackend) WriteMarker(context.Context, string, string, []byte) (bool, error) {
	return false, b.err
}

type markerFailingStores struct {
	base string
	err  error
}

func (m markerFailingStores) BackendFor(context.Context, *snapshotv1alpha1.SnapshotStore) (Backend, error) {
	return markerFailingBackend{Backend: backends.NewPVCBackend(m.base), err: m.err}, nil
}

func TestDeleteContentEmitsAnEventWhenTheStoreCannotCreateAMarker(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"a filesystem with no atomic marker write", backends.ErrNoAtomicMarker},
		{"an S3 service without conditional writes", fmt.Errorf("put marker: %w", backends.ErrMarkerNotSupported)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := t.TempDir()
			writeDirectory(t, base, testUID(1), nil)
			content := storeContent("content", testUID(1), "team-a", "id-a", snapshotv1alpha1.ReclaimPolicyDelete)
			q, recorder := storeQueue(t, pvcStores{"team-a": base}, readyStore("team-a", "id-a"), content)
			q.UseStores(markerFailingStores{base: base, err: tc.err})

			err := q.processDeleteContent(context.Background(), newDeleteContentKey("content", types.UID(testUID(1))))

			require.ErrorIs(t, err, tc.err)
			assert.NotEmpty(t, finalizers(t, q, "content"), "the content keeps its finalizer")
			select {
			case event := <-recorder.Events:
				assert.Contains(t, event, ArtifactCleanupBlockedReason)
				assert.Contains(t, event, "cannot create the marker")
			case <-time.After(2 * time.Second):
				t.Fatal("no event says that the store cannot create the marker")
			}
		})
	}
}

func TestSweepDeletesNothingWhenTheClusterIDIsUnknown(t *testing.T) {
	base := t.TempDir()
	// A directory that no content uses, with each kind of `.origin`, in a store that clusters share.
	ours := writeDirectory(t, base, testUID(1), map[string][]byte{backends.MarkerOrigin: origin(t, thisCluster)})
	foreign := writeDirectory(t, base, testUID(2), map[string][]byte{backends.MarkerOrigin: origin(t, otherCluster)})
	unmarked := writeDirectory(t, base, testUID(3), nil)
	q, _ := storeQueue(t, pvcStores{"team-a": base}, readyStore("team-a", "id-a"))
	q.config.ClusterID = ""
	listContent(q)

	require.NoError(t, q.processSweep(context.Background(), log.Log))

	for _, kept := range []string{ours, foreign, unmarked} {
		assert.DirExists(t, kept, "without a cluster ID no directory can be shown to belong to this cluster")
	}
}

func TestContentBoundToAStoreThatNoStoreHasIsInactiveEvenWithAConfiguredStore(t *testing.T) {
	// The configured store can have another ID than the content, or the same one: no store serves the
	// content in either case, and the content never falls back to the configured store.
	for _, configuredStoreID := range []string{"", "id-other", "id-gone"} {
		t.Run("configured store ID "+configuredStoreID, func(t *testing.T) {
			content := storeContent("content", "uid-1", "", "id-gone", snapshotv1alpha1.ReclaimPolicyDelete)
			content.Status.Storage = &snapshotv1alpha1.CheckpointStorageStatus{
				Artifacts: []snapshotv1alpha1.PublishedContainerArtifact{{ContainerName: "main", ArtifactHandle: "artifacts/uid-1/containers/main"}},
			}
			q, _ := storeQueue(t, pvcStores{}, content)
			q.config.StoreID = configuredStoreID

			err := q.processDeleteContent(context.Background(), newDeleteContentKey("content", "uid-1"))

			require.ErrorIs(t, err, errStoreInactive)
			assert.Contains(t, finalizers(t, q, "content"), PodSnapshotContentArtifactCleanupFinalizer)
		})
	}
}

func TestSweepTargetsAreTheStoresAloneWhenTheConfiguredBackendHasNoImplementation(t *testing.T) {
	base := t.TempDir()
	q, _ := storeQueue(t, pvcStores{"team-a": base}, readyStore("team-a", "id-a"))
	q.configuredBackend = "S3"

	targets, err := q.sweepTargets(context.Background())

	require.NoError(t, err)
	require.Len(t, targets, 1)
	assert.Equal(t, "team-a", targets[0].name)
}

// publishIn writes a complete publication of container main below base.
func publishIn(t *testing.T, base, uid string) {
	t.Helper()
	root := writeDirectory(t, base, uid, nil)
	require.NoError(t, os.WriteFile(filepath.Join(root, "containers", "main", "manifest.yaml"), []byte("x"), 0o644))
}

func TestPublicationExistsReadsTheLocationOfTheNamedStore(t *testing.T) {
	const handle = "artifacts/uid-of-another-cluster/containers/main"
	stores := pvcStores{"store-a": t.TempDir(), "store-b": t.TempDir()}
	storeA, storeB := readyStore("store-a", "id-a"), readyStore("store-b", "id-b")
	q, _ := storeQueue(t, stores, storeA, storeB)
	publishIn(t, stores["store-a"], "uid-of-another-cluster")

	exists, err := q.PublicationExists(context.Background(), storeA, handle)
	require.NoError(t, err)
	assert.True(t, exists)

	exists, err = q.PublicationExists(context.Background(), storeB, handle)
	require.NoError(t, err)
	assert.False(t, exists, "the publication is in the other store")

	_, err = q.PublicationExists(context.Background(), storeA, "artifacts/uid-of-another-cluster")
	require.ErrorIs(t, err, ErrInvalidHandle)
}

// unreachableStores builds no Backend.
type unreachableStores struct{ err error }

func (u unreachableStores) BackendFor(context.Context, *snapshotv1alpha1.SnapshotStore) (Backend, error) {
	return nil, u.err
}

func TestPublicationExistsFailsWhenTheStoreCannotBeReached(t *testing.T) {
	q, _ := newTestQueue(t, t.TempDir())
	q.UseStores(unreachableStores{err: errors.New("no credentials")})

	_, err := q.PublicationExists(context.Background(), readyStore("store-a", "id-a"), "artifacts/uid-1/containers/main")

	require.ErrorContains(t, err, `reach SnapshotStore "store-a"`)
}

func TestPublicationExistsFailsWhenTheOperatorServesNoStores(t *testing.T) {
	base := t.TempDir()
	q, _ := newTestQueue(t, base)
	publishIn(t, base, "uid-1")

	exists, err := q.PublicationExists(context.Background(), readyStore("store-a", "id-a"), "artifacts/uid-1/containers/main")

	require.ErrorContains(t, err, "does not serve SnapshotStores")
	assert.False(t, exists, "the store of the installation is not read in place of the named store")
}
