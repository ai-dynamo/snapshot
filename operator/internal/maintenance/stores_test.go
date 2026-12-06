// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package maintenance

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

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
			PodSnapshotRef: snapshotv1alpha1.PodSnapshotReference{Namespace: "team", Name: "snap"},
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
	content := storeContent("content", "uid-1", "team-a", "id-a", snapshotv1alpha1.ReclaimPolicyRetain)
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
	content := storeContent("content", "uid-1", "team-a", "id-a", snapshotv1alpha1.ReclaimPolicyDelete)
	q, recorder := storeQueue(t, pvcStores{"team-a": base}, readyStore("team-a", "id-a"), content)

	require.NoError(t, q.processDeleteContent(context.Background(), newDeleteContentKey("content", "uid-1")))

	assert.DirExists(t, root)
	assert.Empty(t, finalizers(t, q, "content"))
	assert.Contains(t, <-recorder.Events, SnapshotsRetainedReason)
}

func TestDeleteContentSkipsADirectoryThatNamesAnotherCluster(t *testing.T) {
	base := t.TempDir()
	root := writeDirectory(t, base, "uid-1", map[string][]byte{backends.MarkerOrigin: origin(t, otherCluster)})
	content := storeContent("content", "uid-1", "team-a", "id-a", snapshotv1alpha1.ReclaimPolicyDelete)
	q, recorder := storeQueue(t, pvcStores{"team-a": base}, readyStore("team-a", "id-a"), content)

	require.NoError(t, q.processDeleteContent(context.Background(), newDeleteContentKey("content", "uid-1")))

	assert.DirExists(t, root)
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
	orphan := writeDirectory(t, base, "orphan", map[string][]byte{backends.MarkerOrigin: origin(t, thisCluster)})
	foreign := writeDirectory(t, base, "foreign", map[string][]byte{backends.MarkerOrigin: origin(t, otherCluster)})
	unmarked := writeDirectory(t, base, "unmarked", nil)
	retained := writeDirectory(t, base, "retained", map[string][]byte{
		backends.MarkerOrigin: origin(t, thisCluster), backends.MarkerRetained: []byte("{}"),
	})
	live := writeDirectory(t, base, "live", map[string][]byte{backends.MarkerOrigin: origin(t, thisCluster)})
	q, _ := storeQueue(t, pvcStores{"team-a": base}, readyStore("team-a", "id-a"))
	listContent(q, "live")

	require.NoError(t, q.processSweep(context.Background(), log.Log))

	assert.NoDirExists(t, orphan)
	for _, kept := range []string{foreign, unmarked, retained, live} {
		assert.DirExists(t, kept)
	}
}

func TestSweepNeverCrossesStores(t *testing.T) {
	dirs := pvcStores{"team-a": t.TempDir(), "team-b": t.TempDir()}
	inA := writeDirectory(t, dirs["team-a"], "orphan-a", map[string][]byte{backends.MarkerOrigin: origin(t, thisCluster)})
	inB := writeDirectory(t, dirs["team-b"], "orphan-b", map[string][]byte{backends.MarkerOrigin: origin(t, thisCluster)})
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
	orphan := writeDirectory(t, dirs["team-a"], "orphan", map[string][]byte{backends.MarkerOrigin: origin(t, thisCluster)})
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
