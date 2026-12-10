// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// Package controller implements the node-local control loop inside snapshot-agent.
// It does not own CRDs or replace the operator. Instead it watches pod and work
// order state on the current node and delegates CRIU/CUDA execution to the
// snapshot executor workflows.
package controller

import (
	"context"

	"github.com/ai-dynamo/snapshot/agent/internal/pagebroker"
	"github.com/ai-dynamo/snapshot/agent/internal/snapshotstore"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// storeAccess resolves bound SnapshotStores for capture and restore.
type storeAccess struct {
	resolveStoreFn func(*snapshotv1alpha1.CheckpointStorageBinding) (*snapshotv1alpha1.SnapshotStore, error)
	// clusterIDFn supplies the origin record of a bound capture. Nil sends no record.
	clusterIDFn func(context.Context) (string, error)
	readS3Fn    func(context.Context, *snapshotv1alpha1.S3StoreSpec) (snapshotstore.S3Access, error)
	claims      snapshotstore.Claims
}

// resolveStorage returns the store of a binding as PageBroker addresses it. It
// fails with a StoreUnavailable error when the store cannot be used on this
// node. A PVC store is the directory of the store on its claim. An S3 store is
// its location with the contents of its Secret and CA bundle, read now.
func (w storeAccess) resolveStorage(ctx context.Context, binding *snapshotv1alpha1.CheckpointStorageBinding) (*pagebroker.StorageBackend, error) {
	if w.resolveStoreFn == nil {
		return nil, nil
	}
	store, err := w.resolveStoreFn(binding)
	if err != nil {
		return nil, err
	}
	if s3Spec := store.Spec.S3; s3Spec != nil {
		return w.s3Storage(ctx, s3Spec)
	}
	if store.Spec.PVC == nil {
		return nil, nil
	}
	directory, err := w.claims.StoreDirectory(store.Spec.PVC)
	if err != nil {
		return nil, err
	}
	return &pagebroker.StorageBackend{Kind: &pagebroker.StorageBackend_Filesystem{
		Filesystem: &pagebroker.FilesystemStorage{Directory: &directory},
	}}, nil
}

// s3Storage returns an S3 store as PageBroker addresses it. The credentials
// and the CA bundle go in every request, because PageBroker keeps neither.
func (w storeAccess) s3Storage(ctx context.Context, spec *snapshotv1alpha1.S3StoreSpec) (*pagebroker.StorageBackend, error) {
	var access snapshotstore.S3Access
	if w.readS3Fn != nil {
		var err error
		if access, err = w.readS3Fn(ctx, spec); err != nil {
			return nil, err
		}
	}
	return &pagebroker.StorageBackend{Kind: &pagebroker.StorageBackend_S3{S3: &pagebroker.S3Storage{
		Endpoint:       spec.Endpoint,
		Region:         spec.Region,
		Bucket:         spec.Bucket,
		Prefix:         spec.Prefix,
		Credentials:    access.Credentials,
		Addressing:     spec.Addressing,
		AllowHttp:      spec.AllowHTTP,
		CaBundle:       access.CABundle,
		SettingsDigest: access.SettingsDigest(),
	}}}, nil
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
	backend, err := w.resolveStorage(ctx, binding)
	if err != nil {
		return captureStore{}, err
	}
	origin, err := w.originRecord(ctx, content)
	if err != nil {
		return captureStore{}, err
	}
	return captureStore{id: binding.StoreID, backend: backend, origin: origin}, nil
}
