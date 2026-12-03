// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package snapshotstore

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/cache"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

const (
	storeIDA = "store-v1-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	storeIDB = "store-v1-bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
)

var baseTime = time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)

type fakeSource struct {
	notSynced bool
	stores    []*snapshotv1alpha1.SnapshotStore
}

func (s fakeSource) Synced() bool { return !s.notSynced }

func (s fakeSource) Get(name string) (*snapshotv1alpha1.SnapshotStore, bool) {
	for _, store := range s.stores {
		if store.Name == name {
			return store, true
		}
	}
	return nil, false
}

func (s fakeSource) List() []*snapshotv1alpha1.SnapshotStore { return s.stores }

func store(name, storeID string, created time.Time) *snapshotv1alpha1.SnapshotStore {
	return &snapshotv1alpha1.SnapshotStore{
		ObjectMeta: metav1.ObjectMeta{Name: name, CreationTimestamp: metav1.NewTime(created)},
		Status:     snapshotv1alpha1.SnapshotStoreStatus{StoreID: storeID},
	}
}

func refusedAsDuplicate(s *snapshotv1alpha1.SnapshotStore) *snapshotv1alpha1.SnapshotStore {
	s.Status.Conditions = []metav1.Condition{{
		Type: snapshotv1alpha1.PodSnapshotConditionReady, Status: metav1.ConditionFalse, Reason: reasonDuplicateStore,
	}}
	return s
}

func requireUnavailable(t *testing.T, err error, contains string) {
	t.Helper()
	var unavailable *UnavailableError
	require.ErrorAs(t, err, &unavailable)
	assert.Contains(t, unavailable.Message, contains)
	assert.Contains(t, err.Error(), ReasonStoreUnavailable)
}

func TestResolveReturnsTheNamedStore(t *testing.T) {
	source := fakeSource{stores: []*snapshotv1alpha1.SnapshotStore{
		store("default", storeIDA, baseTime), store("gold", storeIDB, baseTime),
	}}

	got, err := Resolve(source, &snapshotv1alpha1.CheckpointStorageBinding{StoreID: storeIDB, SnapshotStoreName: "gold"})

	require.NoError(t, err)
	assert.Equal(t, "gold", got.Name)
}

func TestResolveReturnsATerminatingStore(t *testing.T) {
	terminating := store("gold", storeIDB, baseTime)
	now := metav1.NewTime(baseTime)
	terminating.DeletionTimestamp = &now

	got, err := Resolve(fakeSource{stores: []*snapshotv1alpha1.SnapshotStore{terminating}},
		&snapshotv1alpha1.CheckpointStorageBinding{StoreID: storeIDB, SnapshotStoreName: "gold"})

	require.NoError(t, err)
	assert.Equal(t, "gold", got.Name)
}

func TestResolveRefusesANamedStoreThatCannotServeTheContent(t *testing.T) {
	source := fakeSource{stores: []*snapshotv1alpha1.SnapshotStore{
		store("moved", storeIDA, baseTime), store("unchecked", "", baseTime),
	}}
	for _, tc := range []struct {
		name     string
		binding  *snapshotv1alpha1.CheckpointStorageBinding
		contains string
	}{
		{"missing", &snapshotv1alpha1.CheckpointStorageBinding{StoreID: storeIDB, SnapshotStoreName: "gone"}, `"gone" does not exist`},
		{"another store ID", &snapshotv1alpha1.CheckpointStorageBinding{StoreID: storeIDB, SnapshotStoreName: "moved"}, "is bound to " + storeIDB},
		{"no store ID", &snapshotv1alpha1.CheckpointStorageBinding{StoreID: storeIDB, SnapshotStoreName: "unchecked"}, "has no store ID"},
		{"no binding", nil, "no store binding"},
		{"empty binding", &snapshotv1alpha1.CheckpointStorageBinding{}, "no store binding"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Resolve(source, tc.binding)
			requireUnavailable(t, err, tc.contains)
		})
	}
}

func TestResolveRefusesWhileTheStoresAreNotRead(t *testing.T) {
	binding := &snapshotv1alpha1.CheckpointStorageBinding{StoreID: storeIDA, SnapshotStoreName: "default"}

	_, err := Resolve(fakeSource{notSynced: true, stores: []*snapshotv1alpha1.SnapshotStore{store("default", storeIDA, baseTime)}}, binding)
	requireUnavailable(t, err, "not read from the cluster")

	_, err = Resolve(nil, binding)
	requireUnavailable(t, err, "not read from the cluster")
}

func TestResolveMatchesContentWithoutAStoreNameByStoreID(t *testing.T) {
	source := fakeSource{stores: []*snapshotv1alpha1.SnapshotStore{
		store("other", storeIDB, baseTime), store("default", storeIDA, baseTime),
	}}

	got, err := Resolve(source, &snapshotv1alpha1.CheckpointStorageBinding{StoreID: storeIDA})

	require.NoError(t, err)
	assert.Equal(t, "default", got.Name)
}

func TestResolveByStoreIDSkipsAStoreRefusedAsADuplicate(t *testing.T) {
	source := fakeSource{stores: []*snapshotv1alpha1.SnapshotStore{
		refusedAsDuplicate(store("copy", storeIDA, baseTime)),
		store("default", storeIDA, baseTime.Add(time.Hour)),
	}}

	got, err := Resolve(source, &snapshotv1alpha1.CheckpointStorageBinding{StoreID: storeIDA})

	require.NoError(t, err)
	assert.Equal(t, "default", got.Name)
}

func TestResolveByStoreIDPrefersTheEarliestStoreThenTheName(t *testing.T) {
	source := fakeSource{stores: []*snapshotv1alpha1.SnapshotStore{
		store("later", storeIDA, baseTime.Add(time.Hour)),
		store("b-same-time", storeIDA, baseTime),
		store("a-same-time", storeIDA, baseTime),
	}}

	got, err := Resolve(source, &snapshotv1alpha1.CheckpointStorageBinding{StoreID: storeIDA})

	require.NoError(t, err)
	assert.Equal(t, "a-same-time", got.Name)
}

func TestResolveByStoreIDRefusesWhenNoStoreHasIt(t *testing.T) {
	source := fakeSource{stores: []*snapshotv1alpha1.SnapshotStore{
		store("other", storeIDB, baseTime), refusedAsDuplicate(store("copy", storeIDA, baseTime)),
	}}

	_, err := Resolve(source, &snapshotv1alpha1.CheckpointStorageBinding{StoreID: storeIDA})

	requireUnavailable(t, err, "no SnapshotStore has store ID "+storeIDA)
}

func TestInformerSourceReadsStoresFromTheInformer(t *testing.T) {
	informer := cache.NewSharedIndexInformer(&cache.ListWatch{}, &unstructured.Unstructured{}, 0, cache.Indexers{})
	for _, s := range []*snapshotv1alpha1.SnapshotStore{store("default", storeIDA, baseTime), store("gold", storeIDB, baseTime)} {
		s.APIVersion = snapshotv1alpha1.GroupVersion.String()
		s.Kind = "SnapshotStore"
		object, err := runtime.DefaultUnstructuredConverter.ToUnstructured(s)
		require.NoError(t, err)
		require.NoError(t, informer.GetIndexer().Add(&unstructured.Unstructured{Object: object}))
	}
	source := InformerSource{Informer: informer}

	assert.False(t, source.Synced(), "an informer that never ran is not synced")
	got, ok := source.Get("gold")
	require.True(t, ok)
	assert.Equal(t, storeIDB, got.Status.StoreID)
	_, ok = source.Get("missing")
	assert.False(t, ok)
	assert.Len(t, source.List(), 2)
	assert.False(t, InformerSource{}.Synced())
}

type lateSource struct {
	fakeSource
	synced *atomic.Bool
}

func (s lateSource) Synced() bool { return s.synced.Load() }

func TestWaitSyncedReturnsWhenTheStoresAreRead(t *testing.T) {
	synced := &atomic.Bool{}
	time.AfterFunc(150*time.Millisecond, func() { synced.Store(true) })

	assert.True(t, WaitSynced(context.Background(), lateSource{synced: synced}, 5*time.Second))
}

func TestWaitSyncedStopsAtTheTimeout(t *testing.T) {
	start := time.Now()

	assert.False(t, WaitSynced(context.Background(), fakeSource{notSynced: true}, 200*time.Millisecond))
	assert.False(t, WaitSynced(context.Background(), nil, 200*time.Millisecond))
	assert.Less(t, time.Since(start), 3*time.Second)
}

func TestWaitSyncedStopsWhenTheContextEnds(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	assert.False(t, WaitSynced(ctx, fakeSource{notSynced: true}, time.Minute))
}
