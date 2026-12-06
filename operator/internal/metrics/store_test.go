// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package metrics

import (
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

func store(name string, ready metav1.ConditionStatus) *snapshotv1alpha1.SnapshotStore {
	return &snapshotv1alpha1.SnapshotStore{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Status: snapshotv1alpha1.SnapshotStoreStatus{Conditions: []metav1.Condition{{
			Type: snapshotv1alpha1.PodSnapshotConditionReady, Status: ready, Reason: "x",
		}}},
	}
}

func content(name, storeName string) *snapshotv1alpha1.PodSnapshotContent {
	content := &snapshotv1alpha1.PodSnapshotContent{ObjectMeta: metav1.ObjectMeta{Name: name}}
	if storeName != "" {
		content.Spec.Storage = &snapshotv1alpha1.CheckpointStorageBinding{StoreID: "id", SnapshotStoreName: storeName}
	}
	return content
}

func TestStoreCollectorReportsReadinessAndBoundContent(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, snapshotv1alpha1.AddToScheme(scheme))
	reader := fake.NewClientBuilder().WithScheme(scheme).WithObjects(
		store("gold", metav1.ConditionTrue), store("silver", metav1.ConditionFalse), store("new", ""),
		content("a", "gold"), content("b", "gold"), content("c", "silver"), content("legacy", ""),
	).Build()
	registry := prometheus.NewPedanticRegistry()
	require.NoError(t, registry.Register(&StoreCollector{Reader: reader}))

	require.NoError(t, testutil.GatherAndCompare(registry, strings.NewReader(`
# HELP snapshot_store_bound_contents Number of PodSnapshotContents bound to the SnapshotStore.
# TYPE snapshot_store_bound_contents gauge
snapshot_store_bound_contents{store="gold"} 2
snapshot_store_bound_contents{store="new"} 0
snapshot_store_bound_contents{store="silver"} 1
# HELP snapshot_store_ready 1 when the SnapshotStore is Ready, 0 when it is not.
# TYPE snapshot_store_ready gauge
snapshot_store_ready{store="gold"} 1
snapshot_store_ready{store="new"} 0
snapshot_store_ready{store="silver"} 0
`)))
}

// Content that carries only a store ID, as content from before the store does,
// counts toward the store with that ID, and not toward a duplicate of it.
func TestStoreCollectorCountsContentThatCarriesOnlyAStoreID(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, snapshotv1alpha1.AddToScheme(scheme))
	original := store("gold", metav1.ConditionTrue)
	original.Status.StoreID = "id-gold"
	duplicate := store("gold-copy", metav1.ConditionFalse)
	duplicate.Status.StoreID = "id-gold"
	duplicate.Status.Conditions[0].Reason = "DuplicateStore"
	byID := &snapshotv1alpha1.PodSnapshotContent{
		ObjectMeta: metav1.ObjectMeta{Name: "by-id"},
		Spec: snapshotv1alpha1.PodSnapshotContentSpec{
			Storage: &snapshotv1alpha1.CheckpointStorageBinding{StoreID: "id-gold"},
		},
	}
	reader := fake.NewClientBuilder().WithScheme(scheme).WithObjects(duplicate, original, byID).Build()
	registry := prometheus.NewPedanticRegistry()
	require.NoError(t, registry.Register(&StoreCollector{Reader: reader}))

	require.NoError(t, testutil.GatherAndCompare(registry, strings.NewReader(`
# HELP snapshot_store_bound_contents Number of PodSnapshotContents bound to the SnapshotStore.
# TYPE snapshot_store_bound_contents gauge
snapshot_store_bound_contents{store="gold"} 1
snapshot_store_bound_contents{store="gold-copy"} 0
`), "snapshot_store_bound_contents"))
}
