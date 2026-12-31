// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package snapshotstore

import (
	"context"

	"github.com/ai-dynamo/snapshot/agent/internal/pagebroker"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
)

// S3AccessReader supplies credentials and trust settings for each operation.
type S3AccessReader interface {
	Read(context.Context, *snapshotv1alpha1.S3StoreSpec) (S3Access, error)
}

// Resolver shares store resolution between capture, restore and cache fills.
type Resolver struct {
	Source Source
	Claims Claims
	S3     S3AccessReader
}

// ResolveStorage returns the store of a binding as PageBroker addresses it. It
// fails with a StoreUnavailable error when the store cannot be used on this
// node. A PVC store is the directory of the store on its claim. An S3 store is
// its location with the contents of its Secret and CA bundle, read now.
func (r Resolver) ResolveStorage(ctx context.Context, binding *snapshotv1alpha1.CheckpointStorageBinding) (*pagebroker.StorageBackend, error) {
	store, err := Resolve(r.Source, binding)
	if err != nil {
		return nil, err
	}
	if s3Spec := store.Spec.S3; s3Spec != nil {
		return r.s3Storage(ctx, s3Spec)
	}
	if store.Spec.PVC == nil {
		return nil, nil
	}
	directory, err := r.Claims.StoreDirectory(store.Spec.PVC)
	if err != nil {
		return nil, err
	}
	return &pagebroker.StorageBackend{Kind: &pagebroker.StorageBackend_Filesystem{
		Filesystem: &pagebroker.FilesystemStorage{Directory: &directory},
	}}, nil
}

// s3Storage returns an S3 store as PageBroker addresses it. The credentials
// and the CA bundle go in every request, because PageBroker keeps neither.
func (r Resolver) s3Storage(ctx context.Context, spec *snapshotv1alpha1.S3StoreSpec) (*pagebroker.StorageBackend, error) {
	var access S3Access
	if r.S3 != nil {
		var err error
		if access, err = r.S3.Read(ctx, spec); err != nil {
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

// PublishedArtifact combines a validated identity and opaque handle with the
// backend already resolved for this operation. A handle is never a content UID.
func PublishedArtifact(storeID, handle string, backend *pagebroker.StorageBackend) *pagebroker.PublishedArtifact {
	return &pagebroker.PublishedArtifact{StoreId: storeID, ArtifactHandle: handle, Storage: backend}
}
