// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package metrics exposes what the operator knows about SnapshotStores.
package metrics

import (
	"context"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

const scrapeTimeout = 10 * time.Second

var (
	readyDesc = prometheus.NewDesc("snapshot_store_ready",
		"1 when the SnapshotStore is Ready, 0 when it is not.", []string{"store"}, nil)
	boundContentsDesc = prometheus.NewDesc("snapshot_store_bound_contents",
		"Number of PodSnapshotContents bound to the SnapshotStore.", []string{"store"}, nil)
)

// StoreCollector reads the stores and their content from the cache of the
// operator at each scrape, so the values cannot go stale.
type StoreCollector struct {
	Reader client.Reader
}

func (c *StoreCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- readyDesc
	ch <- boundContentsDesc
}

func (c *StoreCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), scrapeTimeout)
	defer cancel()
	logger := log.FromContext(ctx).WithName("store-metrics")
	stores := &snapshotv1alpha1.SnapshotStoreList{}
	if err := c.Reader.List(ctx, stores); err != nil {
		logger.Error(err, "Unable to list SnapshotStores for the store metrics")
		return
	}
	contents := &snapshotv1alpha1.PodSnapshotContentList{}
	if err := c.Reader.List(ctx, contents); err != nil {
		logger.Error(err, "Unable to list PodSnapshotContents for the store metrics")
		return
	}
	// Content that carries only a store ID belongs to the store with that ID, and to the
	// earlier store when a later one was refused as a duplicate of it, as the protection
	// of a store counts it.
	byID := map[string]string{}
	for i := range stores.Items {
		store := &stores.Items[i]
		id := store.Status.StoreID
		if id == "" {
			continue
		}
		if current, ok := byID[id]; !ok || (isDuplicate(stores.Items, current) && !isDuplicate(stores.Items, store.Name)) {
			byID[id] = store.Name
		}
	}
	bound := map[string]int{}
	for i := range contents.Items {
		binding := contents.Items[i].Spec.Storage
		switch {
		case binding == nil:
		case binding.SnapshotStoreName != "":
			bound[binding.SnapshotStoreName]++
		case byID[binding.StoreID] != "":
			bound[byID[binding.StoreID]]++
		}
	}
	for i := range stores.Items {
		store := &stores.Items[i]
		ready := 0.0
		if cond := meta.FindStatusCondition(store.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionReady); cond != nil &&
			cond.Status == metav1.ConditionTrue {
			ready = 1
		}
		ch <- prometheus.MustNewConstMetric(readyDesc, prometheus.GaugeValue, ready, store.Name)
		ch <- prometheus.MustNewConstMetric(boundContentsDesc, prometheus.GaugeValue, float64(bound[store.Name]), store.Name)
	}
}

// isDuplicate reports whether the store named name was refused as a duplicate of an older one.
func isDuplicate(stores []snapshotv1alpha1.SnapshotStore, name string) bool {
	for i := range stores {
		if stores[i].Name != name {
			continue
		}
		cond := meta.FindStatusCondition(stores[i].Status.Conditions, snapshotv1alpha1.PodSnapshotConditionReady)
		return cond != nil && cond.Reason == duplicateStoreReason
	}
	return false
}

const duplicateStoreReason = "DuplicateStore"
