// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package maintenance

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ai-dynamo/snapshot/api/storage/coordination"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// StoreInactiveReason is the Warning Event reason for content whose store
// cannot serve cleanup: the store is gone, or it is not the store that the
// content was bound to.
const StoreInactiveReason = "StoreInactive"

// errStoreInactive means no store can serve the maintenance of a content. The
// content keeps its finalizer until one can.
var errStoreInactive = errors.New("no SnapshotStore serves the content")

// StoreBackendFactory builds the Backend of one SnapshotStore.
type StoreBackendFactory interface {
	BackendFor(ctx context.Context, store *snapshotv1alpha1.SnapshotStore) (Backend, error)
}

// storeBackend is one store with the Backend that reaches its location.
type storeBackend struct {
	Name    string
	StoreID string
	Backend Backend
}

// storeBackends hands out the Backend of a store and keeps it while the store
// keeps its ID. The ID is a digest of the location, so a cached Backend always
// reaches the location that its ID names.
type storeBackends struct {
	reader  client.Reader
	factory StoreBackendFactory

	mu    sync.Mutex
	cache map[string]Backend
}

func newStoreBackends(reader client.Reader, factory StoreBackendFactory) *storeBackends {
	return &storeBackends{reader: reader, factory: factory, cache: map[string]Backend{}}
}

func (s *storeBackends) backend(ctx context.Context, store *snapshotv1alpha1.SnapshotStore) (Backend, error) {
	key := store.Name + "/" + store.Status.StoreID
	s.mu.Lock()
	cached, ok := s.cache[key]
	s.mu.Unlock()
	if ok {
		return cached, nil
	}
	backend, err := s.factory.BackendFor(ctx, store)
	if err != nil {
		return nil, fmt.Errorf("reach SnapshotStore %q: %w", store.Name, err)
	}
	s.mu.Lock()
	s.cache[key] = backend
	s.mu.Unlock()
	return backend, nil
}

// forContent returns the store of a bound content: by name, or by store ID
// for content that records no name. Of several stores with one ID it prefers
// one that is not a DuplicateStore. The second result is nil when the content
// has no binding; the caller then uses the configured store.
func (s *storeBackends) forContent(ctx context.Context, content *snapshotv1alpha1.PodSnapshotContent) (Backend, *snapshotv1alpha1.SnapshotStore, error) {
	binding := content.Spec.Storage
	if binding == nil {
		return nil, nil, nil
	}
	if binding.SnapshotStoreName != "" {
		store := &snapshotv1alpha1.SnapshotStore{}
		if err := s.reader.Get(ctx, client.ObjectKey{Name: binding.SnapshotStoreName}, store); err != nil {
			if client.IgnoreNotFound(err) == nil {
				return nil, nil, fmt.Errorf("%w: store %q does not exist", errStoreInactive, binding.SnapshotStoreName)
			}
			return nil, nil, fmt.Errorf("get SnapshotStore %q: %w", binding.SnapshotStoreName, err)
		}
		if err := coordination.RequireStoreMatch(binding.StoreID, store.Status.StoreID); err != nil {
			return nil, nil, fmt.Errorf("%w: store %q: %w", errStoreInactive, store.Name, err)
		}
		backend, err := s.backend(ctx, store)
		return backend, store, err
	}
	stores := &snapshotv1alpha1.SnapshotStoreList{}
	if err := s.reader.List(ctx, stores); err != nil {
		return nil, nil, fmt.Errorf("list SnapshotStores: %w", err)
	}
	var match *snapshotv1alpha1.SnapshotStore
	for i := range stores.Items {
		candidate := &stores.Items[i]
		if candidate.Status.StoreID != binding.StoreID {
			continue
		}
		if match == nil || (isDuplicateStore(match) && !isDuplicateStore(candidate)) {
			match = candidate
		}
	}
	if match == nil {
		return nil, nil, nil
	}
	backend, err := s.backend(ctx, match)
	return backend, match, err
}

// sweepable returns the stores that a sweep visits: every Ready or terminating
// store. A store with no ID has no location yet and is left out. Content bound
// to another store still resolves by name; see forContent.
func (s *storeBackends) sweepable(ctx context.Context) ([]storeBackend, error) {
	stores := &snapshotv1alpha1.SnapshotStoreList{}
	if err := s.reader.List(ctx, stores); err != nil {
		return nil, fmt.Errorf("list SnapshotStores: %w", err)
	}
	var result []storeBackend
	var errs []error
	for i := range stores.Items {
		store := &stores.Items[i]
		if store.Status.StoreID == "" {
			continue
		}
		if store.DeletionTimestamp.IsZero() && !isReady(store) {
			continue
		}
		backend, err := s.backend(ctx, store)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		result = append(result, storeBackend{Name: store.Name, StoreID: store.Status.StoreID, Backend: backend})
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Name < result[j].Name })
	return result, errors.Join(errs...)
}

func isReady(store *snapshotv1alpha1.SnapshotStore) bool {
	cond := meta.FindStatusCondition(store.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionReady)
	return cond != nil && cond.Status == metav1.ConditionTrue
}

// isDuplicateStore reports whether the operator refused the store because an
// older store describes the same location.
func isDuplicateStore(store *snapshotv1alpha1.SnapshotStore) bool {
	cond := meta.FindStatusCondition(store.Status.Conditions, snapshotv1alpha1.PodSnapshotConditionReady)
	return cond != nil && cond.Reason == duplicateStoreReason
}

const duplicateStoreReason = "DuplicateStore"
