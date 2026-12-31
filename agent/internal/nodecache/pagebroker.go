// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package nodecache

import (
	"context"
	"errors"
	"time"

	"github.com/ai-dynamo/snapshot/agent/internal/pagebroker"
	"github.com/ai-dynamo/snapshot/agent/internal/snapshotstore"
	"github.com/ai-dynamo/snapshot/agent/internal/types"
	"github.com/ai-dynamo/snapshot/api/storage"
	"github.com/ai-dynamo/snapshot/api/storage/coordination"
	snapshotv1alpha1 "github.com/ai-dynamo/snapshot/api/v1alpha1"
	"github.com/google/uuid"
)

// PageBroker uses the agent's shared store resolver and the existing socket client.
// Namespace is the release namespace of the default PVC, never the workload's.
type PageBroker struct {
	Client    pagebroker.Client
	Resolver  *snapshotstore.Resolver
	Namespace string
}

var _ Broker = (*PageBroker)(nil)

func (b *PageBroker) StoreReady() bool {
	return b.Resolver != nil && b.Resolver.Source != nil && b.Resolver.Source.Synced()
}
func (b *PageBroker) Clean(ctx context.Context) error {
	return brokerFailure(b.Client.AbortTrackedNodeCacheFills(ctx))
}
func (b *PageBroker) ResetNodeCache(ctx context.Context) error {
	return brokerFailure(b.Client.ResetNodeCache(ctx))
}
func (b *PageBroker) Commit(ctx context.Context, id string) error {
	return brokerFailure(b.Client.Commit(ctx, id))
}
func (b *PageBroker) Abort(ctx context.Context, id string) error {
	return brokerFailure(b.Client.Abort(ctx, id))
}
func (b *PageBroker) Delete(ctx context.Context, contentUID string) error {
	return brokerFailure(b.Client.DeleteNodeCacheCopy(ctx, contentUID))
}

// Inspect reports ownership and size for the local content UID.
func (b *PageBroker) Inspect(ctx context.Context, uid string) (CopyStatus, error) {
	result, err := b.Client.InspectNodeCacheCopy(ctx, uid)
	if err != nil {
		var failure *pagebroker.FailureError
		if errors.As(err, &failure) {
			switch failure.Code() {
			case pagebroker.Failure_ACCESS_DENIED:
				return CopyStatus{}, errInspectionDenied
			case pagebroker.Failure_ARTIFACT_CORRUPT:
				return CopyStatus{}, errCacheInvalidCopy
			}
		}
		return CopyStatus{}, brokerFailure(err)
	}
	switch result.State {
	case pagebroker.NodeCacheCopyState_ABSENT:
		return CopyStatus{State: CopyAbsent}, nil
	case pagebroker.NodeCacheCopyState_MANAGED:
		return CopyStatus{State: CopyPresent, Size: result.SizeBytes}, nil
	case pagebroker.NodeCacheCopyState_UNMANAGED:
		return CopyStatus{State: CopyBlocked}, nil
	case pagebroker.NodeCacheCopyState_DELETION_PENDING:
		return CopyStatus{State: CopyRemoving}, nil
	default:
		return CopyStatus{}, errCacheUnavailable
	}
}

func (b *PageBroker) Stage(ctx context.Context, request FillRequest) (uint64, error) {
	if request.Lifetime <= 0 {
		return 0, context.DeadlineExceeded
	}
	ctx, cancel := context.WithTimeout(ctx, request.Lifetime)
	defer cancel()
	deadline, _ := ctx.Deadline()
	sources, err := b.sources(ctx, request)
	if err != nil {
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
		return 0, brokerFailure(err)
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	remaining := time.Until(deadline)
	if remaining <= 0 {
		return 0, context.DeadlineExceeded
	}
	size, err := b.Client.FillNodeCache(ctx, request.TransactionID, request.ContentUID, sources, request.FreeBytes, remaining)
	return size, brokerFailure(err)
}

func (b *PageBroker) sources(ctx context.Context, request FillRequest) ([]*pagebroker.NodeCacheSource, error) {
	if b.Resolver == nil || len(request.Sources) == 0 {
		return nil, errCacheUnavailable
	}
	if request.Binding == nil {
		return b.legacySources(ctx, request)
	}
	for _, source := range request.Sources {
		if source.ArtifactHandle == "" || coordination.ValidateBinding(request.Binding.StoreID, request.ArtifactUID, source.ContainerName) != nil {
			return nil, errCacheUnavailable
		}
	}
	backend, err := b.Resolver.ResolveStorage(ctx, request.Binding)
	if err != nil {
		return nil, errCacheStorageRead
	}
	sources := make([]*pagebroker.NodeCacheSource, 0, len(request.Sources))
	for _, source := range request.Sources {
		sources = append(sources, &pagebroker.NodeCacheSource{
			ContainerName: source.ContainerName,
			Artifact:      snapshotstore.PublishedArtifact(request.Binding.StoreID, source.ArtifactHandle, backend),
		})
	}
	return sources, nil
}

func (b *PageBroker) legacySources(ctx context.Context, request FillRequest) ([]*pagebroker.NodeCacheSource, error) {
	claims := b.Resolver.Claims
	storeID, err := (storage.PVC{Namespace: b.Namespace, ClaimName: claims.DefaultClaim, BasePath: storage.PVCRoot}).StoreID()
	if err != nil {
		return nil, errCacheLegacy
	}
	directory, err := claims.StoreDirectory(&snapshotv1alpha1.PVCStoreSpec{ClaimName: claims.DefaultClaim})
	if err != nil {
		return nil, errCacheLegacy
	}
	backend := &pagebroker.StorageBackend{Kind: &pagebroker.StorageBackend_Filesystem{Filesystem: &pagebroker.FilesystemStorage{Directory: &directory}}}
	sources := make([]*pagebroker.NodeCacheSource, 0, len(request.Sources))
	for _, source := range request.Sources {
		container := source.ContainerName
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if source.ArtifactHandle != "" || coordination.ValidateBinding(storeID, request.ArtifactUID, container) != nil {
			return nil, errCacheUnavailable
		}
		artifact, err := b.legacyPublication(ctx, &pagebroker.ArtifactTarget{StoreId: storeID, Artifact: &pagebroker.ArtifactIdentity{ArtifactUid: request.ArtifactUID, ContainerName: container}, Storage: backend})
		if err != nil {
			return nil, err
		}
		sources = append(sources, &pagebroker.NodeCacheSource{ContainerName: container, Artifact: artifact})
	}
	return sources, nil
}

func (b *PageBroker) legacyPublication(ctx context.Context, target *pagebroker.ArtifactTarget) (artifact *pagebroker.PublishedArtifact, err error) {
	id := uuid.NewString()
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), cacheBrokerCallTimeout)
		defer cancel()
		if abortErr := b.Client.Abort(cleanup, id); abortErr != nil {
			artifact = nil
			if err == nil {
				err = abortErr
			} else {
				logCacheBackendFailure(ctx, "Node cache metadata cleanup failed", abortErr, "transactionID", id)
			}
		}
	}()
	artifact, directory, err := b.Client.LookupArtifactMetadata(ctx, id, target)
	if err != nil {
		return nil, err
	}
	manifest, err := types.ReadManifest(directory)
	if err != nil || !manifest.Artifact.Matches(target.Artifact.ArtifactUid, target.Artifact.ContainerName) {
		return nil, errCacheStorageRead
	}
	return snapshotstore.PublishedArtifact(artifact.StoreId, artifact.ArtifactHandle, target.Storage), nil
}

// No backend prose reaches status or Events. Unknown transport results remain
// failures, so a lost Delete response cannot release the physical exclusion.
func brokerFailure(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) {
		return context.Canceled
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return context.DeadlineExceeded
	}
	for _, safe := range []error{errCacheLegacy, errCacheStorageRead, errCacheUnavailable} {
		if errors.Is(err, safe) {
			return safe
		}
	}
	var failure *pagebroker.FailureError
	if errors.As(err, &failure) {
		switch failure.Code() {
		case pagebroker.Failure_NODE_CACHE_SIZE_LIMIT:
			return errCacheSizeLimit
		case pagebroker.Failure_INSUFFICIENT_STORAGE:
			return errCacheDiskFull
		case pagebroker.Failure_NODE_CACHE_COPY_IN_USE:
			return errCacheCopyInUse
		case pagebroker.Failure_NODE_CACHE_COPY_EXISTS:
			return errCacheCopyExists
		case pagebroker.Failure_STORAGE_ERROR, pagebroker.Failure_STORE_MISMATCH, pagebroker.Failure_ACCESS_DENIED, pagebroker.Failure_STORAGE_UNAVAILABLE, pagebroker.Failure_ARTIFACT_NOT_FOUND, pagebroker.Failure_ARTIFACT_CORRUPT, pagebroker.Failure_UNSUPPORTED_ARTIFACT:
			return errCacheStorageRead
		}
	}
	return errCacheUnavailable
}
