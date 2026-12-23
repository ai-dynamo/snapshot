// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"fmt"

	"github.com/ai-dynamo/snapshot/agent/internal/pagebroker"
	"github.com/ai-dynamo/snapshot/agent/internal/snapshotstore"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// storeAccess resolves bound SnapshotStores for capture and restore.
type storeAccess struct {
	resolveStorage func(context.Context, *snapshotv1alpha1.CheckpointStorageBinding) (*pagebroker.StorageBackend, error)
	// clusterIDFn supplies capture provenance; storage policy stays in snapshotstore.
	clusterIDFn func(context.Context) (string, error)
}

// originRecord returns the `.origin` record of the directory of a content, or
// nil when the agent has no cluster ID source.
func (w storeAccess) originRecord(ctx context.Context, content *snapshotv1alpha1.PodSnapshotContent) ([]byte, error) {
	if w.clusterIDFn == nil {
		return nil, nil
	}
	clusterID, err := w.clusterIDFn(ctx)
	if err != nil {
		return nil, err
	}
	if content.Spec.PodSnapshotRef == nil {
		return nil, fmt.Errorf("PodSnapshotContent %s has no backlink to a PodSnapshot", content.Name)
	}
	return snapshotstore.BuildOrigin(clusterID, content.CreationTimestamp.Time,
		content.Spec.PodSnapshotRef.Namespace, content.Spec.PodSnapshotRef.Name)
}

// captureStore contains the request fields resolved for one capture. Its zero
// value leaves storage to PageBroker for content with no store binding.
type captureStore struct {
	id      string
	backend *pagebroker.StorageBackend
	origin  []byte
}

// forCapture returns the store address and origin record of bound content.
func (w storeAccess) forCapture(ctx context.Context, content *snapshotv1alpha1.PodSnapshotContent) (captureStore, error) {
	binding := content.Spec.Storage
	if binding == nil {
		return captureStore{}, nil
	}

	// Resolve both before the capture can write an artifact to the store.
	var backend *pagebroker.StorageBackend
	var err error
	if w.resolveStorage != nil {
		backend, err = w.resolveStorage(ctx, binding)
	}
	if err != nil {
		return captureStore{}, err
	}
	origin, err := w.originRecord(ctx, content)
	if err != nil {
		return captureStore{}, err
	}
	return captureStore{id: binding.StoreID, backend: backend, origin: origin}, nil
}
