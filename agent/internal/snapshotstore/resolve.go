// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package snapshotstore finds the SnapshotStore that holds a bound snapshot.
package snapshotstore

import (
	"context"
	"fmt"
	"sort"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/util/wait"

	"github.com/ai-dynamo/snapshot/api/podcontract"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// ReasonStoreUnavailable is recorded when the store of a bound snapshot cannot
// be used on this node.
const ReasonStoreUnavailable = podcontract.RestoreReasonStoreUnavailable

// reasonDuplicateStore is the Ready reason of a store whose location belongs
// to an earlier store.
const reasonDuplicateStore = "DuplicateStore"

// UnavailableError says why the store of a bound snapshot cannot be used.
type UnavailableError struct {
	Message string
}

func (e *UnavailableError) Error() string {
	return ReasonStoreUnavailable + ": " + e.Message
}

func unavailable(format string, args ...any) error {
	return &UnavailableError{Message: fmt.Sprintf(format, args...)}
}

// Source reads the stores of the cluster.
type Source interface {
	// Synced reports whether the stores were read from the cluster.
	Synced() bool
	Get(name string) (*snapshotv1alpha1.SnapshotStore, bool)
	List() []*snapshotv1alpha1.SnapshotStore
}

// WaitSynced waits until the stores are read from the cluster, for at most
// timeout. It reports whether they are read.
func WaitSynced(ctx context.Context, source Source, timeout time.Duration) bool {
	err := wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, timeout, true, func(context.Context) (bool, error) {
		return source != nil && source.Synced(), nil
	})
	return err == nil
}

// Resolve returns the store of a binding. A binding that names a store
// resolves to it. A binding without a name resolves by store ID. The store ID
// of the store must equal the one in the binding. A terminating store still
// resolves, so the content it holds stays usable.
func Resolve(source Source, binding *snapshotv1alpha1.CheckpointStorageBinding) (*snapshotv1alpha1.SnapshotStore, error) {
	if binding == nil || binding.StoreID == "" {
		return nil, unavailable("the content has no store binding")
	}
	if source == nil || !source.Synced() {
		return nil, unavailable("the SnapshotStore objects are not read from the cluster")
	}
	if binding.SnapshotStoreName == "" {
		return resolveByStoreID(source, binding.StoreID)
	}
	store, ok := source.Get(binding.SnapshotStoreName)
	if !ok {
		return nil, unavailable("SnapshotStore %q does not exist", binding.SnapshotStoreName)
	}
	if store.Status.StoreID == "" {
		return nil, unavailable("SnapshotStore %q has no store ID", store.Name)
	}
	if store.Status.StoreID != binding.StoreID {
		return nil, unavailable("SnapshotStore %q has store ID %s, and the content is bound to %s",
			store.Name, store.Status.StoreID, binding.StoreID)
	}
	return store, nil
}

// resolveByStoreID returns the store that serves content bound without a store
// name: the earliest store with the store ID that is not refused as a
// duplicate, ties by name.
func resolveByStoreID(source Source, storeID string) (*snapshotv1alpha1.SnapshotStore, error) {
	var matches []*snapshotv1alpha1.SnapshotStore
	for _, store := range source.List() {
		if store.Status.StoreID != storeID || duplicate(store) {
			continue
		}
		matches = append(matches, store)
	}
	if len(matches) == 0 {
		return nil, unavailable("no SnapshotStore has store ID %s", storeID)
	}
	sort.Slice(matches, func(i, j int) bool {
		a, b := matches[i], matches[j]
		if !a.CreationTimestamp.Equal(&b.CreationTimestamp) {
			return a.CreationTimestamp.Before(&b.CreationTimestamp)
		}
		return a.Name < b.Name
	})
	return matches[0], nil
}

func duplicate(store *snapshotv1alpha1.SnapshotStore) bool {
	cond := meta.FindStatusCondition(store.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionReady)
	return cond != nil && cond.Reason == reasonDuplicateStore
}
