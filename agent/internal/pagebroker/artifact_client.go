// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package pagebroker

import (
	"context"
	"fmt"
	"math"
	"time"

	"google.golang.org/protobuf/proto"
)

const metadataRequestTimeout = 2 * time.Minute

// PrepareArtifactCheckpoint validates a bound destination before capture. A nil
// engine selects the broker's configured default; it never changes the store.
func (c Client) PrepareArtifactCheckpoint(ctx context.Context, transactionID string, target *ArtifactTarget, engine *IOEngine) (string, error) {
	if err := validateArtifactTarget(target); err != nil {
		return "", err
	}
	response, err := c.request(ctx, transactionID, &Request_PrepareStagedCheckpoint{
		PrepareStagedCheckpoint: &PrepareStagedCheckpointRequest{
			Selector: &PrepareStagedCheckpointRequest_Target{Target: target},
			IoEngine: engine,
		},
	})
	if err != nil {
		return "", err
	}
	return imageDirectory(response.GetStagedCheckpointDirectory().GetImageDirectory())
}

// CommitCheckpoint returns the descriptor of a target-addressed checkpoint,
// which must name the store the checkpoint was prepared for. Retries preserve
// the transaction ID and result. Filesystem-path checkpoints and restore cleanup use
// Commit. A missing result never authorizes another capture attempt.
func (c Client) CommitCheckpoint(ctx context.Context, transactionID, storeID string) (*PublishedArtifact, error) {
	result, err := c.commitWithRetry(ctx, transactionID)
	if err != nil {
		return nil, err
	}
	artifact := result.GetPublishedArtifact()
	if err := validatePublishedArtifact(artifact); err != nil {
		return nil, fmt.Errorf("invalid PageBroker checkpoint Commit result: %w", err)
	}
	if artifact.GetStoreId() != storeID {
		return nil, fmt.Errorf("PageBroker checkpoint Commit result names store %q, want %q", artifact.GetStoreId(), storeID)
	}
	return artifact, nil
}

// StagedArtifactRestore prepares and stages an artifact; a nil engine uses the default.
// Finish consumers and unmount before Commit or Abort releases staging; neither deletes the artifact.
func (c Client) StagedArtifactRestore(ctx context.Context, transactionID string, artifact *PublishedArtifact, engine *IOEngine) (string, error) {
	if err := validatePublishedArtifact(artifact); err != nil {
		return "", err
	}
	response, err := c.request(ctx, transactionID, &Request_StagedRestore{
		StagedRestore: &StagedRestoreRequest{
			Selector: &StagedRestoreRequest_Artifact{Artifact: artifact},
			IoEngine: engine,
		},
	})
	if err != nil {
		return "", err
	}
	return imageDirectory(response.GetStagedRestoreDirectory().GetImageDirectory())
}

// DirectArtifactRestore opens a publication in a filesystem store for direct
// reads; nothing is staged. Commit or Abort releases it; neither deletes the artifact.
func (c Client) DirectArtifactRestore(ctx context.Context, transactionID string, artifact *PublishedArtifact) error {
	if err := validateDirectArtifact(artifact); err != nil {
		return err
	}
	response, err := c.request(ctx, transactionID, directArtifactRestore(artifact))
	if err != nil {
		return err
	}
	return directRestoreReady(response)
}

// PrepareGPUDirectArtifactRestore is DirectArtifactRestore with the broker pidfd
// and CustomStorage execution a GPU restore needs.
func (c Client) PrepareGPUDirectArtifactRestore(ctx context.Context, transactionID string, artifact *PublishedArtifact, gpuContext *GpuContext) (*CustomStorageExecution, error) {
	if err := validateDirectArtifact(artifact); err != nil {
		return nil, err
	}
	response, execution, err := c.prepareGPUExecution(ctx, transactionID, gpuContext, directArtifactRestore(artifact))
	if err != nil {
		return nil, err
	}
	if err := directRestoreReady(response); err != nil {
		execution.Close()
		return nil, err
	}
	return execution, nil
}

func directArtifactRestore(artifact *PublishedArtifact) isRequest_Command {
	return &Request_DirectRestore{DirectRestore: &DirectRestoreRequest{
		Selector: &DirectRestoreRequest_Artifact{Artifact: artifact},
	}}
}

func validateDirectArtifact(artifact *PublishedArtifact) error {
	if err := validatePublishedArtifact(artifact); err != nil {
		return err
	}
	if artifact.GetStorage().GetFilesystem().GetDirectory() == "" {
		return fmt.Errorf("PageBroker direct restore requires a publication in a filesystem store")
	}
	return nil
}

// PrepareGPUArtifactCheckpoint is PrepareArtifactCheckpoint with the broker pidfd
// and CustomStorage execution a GPU capture needs. In a filesystem store the
// capture is direct, so the image never occupies memory-backed staging.
func (c Client) PrepareGPUArtifactCheckpoint(ctx context.Context, transactionID string, target *ArtifactTarget, engine *IOEngine, gpuContext *GpuContext) (string, *CustomStorageExecution, error) {
	if err := validateArtifactTarget(target); err != nil {
		return "", nil, err
	}
	command, imageDirectoryOf := gpuArtifactCheckpoint(target, engine)
	response, execution, err := c.prepareGPUExecution(ctx, transactionID, gpuContext, command)
	if err != nil {
		return "", nil, err
	}
	directory, err := imageDirectory(imageDirectoryOf(response))
	if err != nil {
		execution.Close()
		return "", nil, err
	}
	return directory, execution, nil
}

// gpuArtifactCheckpoint returns the request of a bound GPU capture and the
// reader of the image directory in its response. A filesystem store has a
// directory beside the publication to capture into; an object store stages.
func gpuArtifactCheckpoint(target *ArtifactTarget, engine *IOEngine) (isRequest_Command, func(*Response) string) {
	if IsFilesystemStore(target.GetStorage()) {
		return &Request_PrepareDirectCheckpoint{PrepareDirectCheckpoint: &PrepareDirectCheckpointRequest{
			Selector: &PrepareDirectCheckpointRequest_Target{Target: target},
			IoEngine: engine,
		}}, func(response *Response) string {
			return response.GetDirectCheckpointDirectory().GetImageDirectory()
		}
	}
	return &Request_PrepareStagedCheckpoint{PrepareStagedCheckpoint: &PrepareStagedCheckpointRequest{
		Selector: &PrepareStagedCheckpointRequest_Target{Target: target},
		IoEngine: engine,
	}}, func(response *Response) string {
		return response.GetStagedCheckpointDirectory().GetImageDirectory()
	}
}

// PrepareGPUStagedArtifactRestore is StagedArtifactRestore with the broker pidfd
// and CustomStorage execution a GPU restore needs.
func (c Client) PrepareGPUStagedArtifactRestore(ctx context.Context, transactionID string, artifact *PublishedArtifact, engine *IOEngine, gpuContext *GpuContext) (string, *CustomStorageExecution, error) {
	if err := validatePublishedArtifact(artifact); err != nil {
		return "", nil, err
	}
	response, execution, err := c.prepareGPUExecution(ctx, transactionID, gpuContext, &Request_StagedRestore{
		StagedRestore: &StagedRestoreRequest{
			Selector: &StagedRestoreRequest_Artifact{Artifact: artifact},
			IoEngine: engine,
		},
	})
	if err != nil {
		return "", nil, err
	}
	directory, err := imageDirectory(response.GetStagedRestoreDirectory().GetImageDirectory())
	if err != nil {
		execution.Close()
		return "", nil, err
	}
	return directory, execution, nil
}

// GetArtifactMetadata returns a private shared directory with manifest.yaml only.
// Always Abort, even after a lost reply; use a bounded cleanup context if cancelled.
func (c Client) GetArtifactMetadata(ctx context.Context, transactionID string, artifact *PublishedArtifact) (string, error) {
	if err := validatePublishedArtifact(artifact); err != nil {
		return "", err
	}
	result, err := c.artifactMetadata(
		ctx, transactionID, &GetArtifactMetadataRequest{Selector: &GetArtifactMetadataRequest_Artifact{Artifact: artifact}})
	if err != nil {
		return "", err
	}
	if !samePublication(result.GetArtifact(), artifact) {
		return "", fmt.Errorf("PageBroker metadata names another publication")
	}
	return result.GetManifestDirectory(), nil
}

// samePublication reports whether got names the publication of want. A reply
// never carries an S3 store, so there the store ID and the handle decide.
func samePublication(got, want *PublishedArtifact) bool {
	if want.GetStorage().GetS3() == nil {
		return proto.Equal(got, want)
	}
	return got.GetStoreId() == want.GetStoreId() && got.GetArtifactHandle() == want.GetArtifactHandle()
}

// LookupArtifactMetadata resolves the publication for a target whose descriptor
// was never received, such as after a lost Commit reply, and stages its manifest
// like GetArtifactMetadata. A missing publication is a FailureError with code
// ARTIFACT_NOT_FOUND. It reads only and never completes a publication.
func (c Client) LookupArtifactMetadata(ctx context.Context, transactionID string, target *ArtifactTarget) (*PublishedArtifact, string, error) {
	if err := validateArtifactTarget(target); err != nil {
		return nil, "", err
	}
	result, err := c.artifactMetadata(
		ctx, transactionID, &GetArtifactMetadataRequest{Selector: &GetArtifactMetadataRequest_Target{Target: target}})
	if err != nil {
		return nil, "", err
	}
	if result.GetArtifact().GetStoreId() != target.GetStoreId() {
		return nil, "", fmt.Errorf("PageBroker metadata names another store")
	}
	return result.GetArtifact(), result.GetManifestDirectory(), nil
}

func (c Client) artifactMetadata(ctx context.Context, transactionID string, request *GetArtifactMetadataRequest) (*GetArtifactMetadataComplete, error) {
	ctx, cancel := context.WithTimeout(ctx, metadataRequestTimeout)
	defer cancel()
	response, err := c.request(ctx, transactionID, &Request_GetArtifactMetadata{GetArtifactMetadata: request})
	if err != nil {
		return nil, err
	}
	result := response.GetGetArtifactMetadataComplete()
	if result.GetManifestDirectory() == "" {
		return nil, fmt.Errorf("unexpected PageBroker metadata response")
	}
	if err := validatePublishedArtifact(result.GetArtifact()); err != nil {
		return nil, fmt.Errorf("invalid PageBroker metadata response: %w", err)
	}
	return result, nil
}

// FillNodeCache copies the publications into the node cache and returns their
// total size. Commit publishes the copy and Abort discards it.
func (c Client) FillNodeCache(ctx context.Context, transactionID, contentUID string, sources []*NodeCacheSource, freeBytes uint64, lifetime time.Duration) (uint64, error) {
	if contentUID == "" || len(sources) == 0 {
		return 0, fmt.Errorf("PageBroker node cache fill requires a content UID and sources")
	}
	if lifetime < 0 {
		return 0, fmt.Errorf("PageBroker node cache fill lifetime must be nonnegative")
	}
	// Round up so a positive subsecond lifetime never selects the broker default.
	seconds := lifetime / time.Second
	if lifetime%time.Second != 0 {
		seconds++
	}
	if seconds > math.MaxUint32 {
		return 0, fmt.Errorf("PageBroker node cache fill lifetime exceeds the protocol limit")
	}
	response, err := c.request(ctx, transactionID, &Request_FillNodeCache{
		FillNodeCache: &FillNodeCacheRequest{
			ContentUid:      contentUID,
			Sources:         sources,
			FreeBytes:       freeBytes,
			LifetimeSeconds: uint32(seconds),
		},
	})
	if err != nil {
		return 0, err
	}
	result := response.GetFillNodeCacheComplete()
	if result == nil {
		return 0, fmt.Errorf("unexpected PageBroker node cache fill response")
	}
	return result.GetSizeBytes(), nil
}

// DeleteNodeCacheCopy removes a published node cache copy. A copy in use by a
// restore or fill returns NODE_CACHE_COPY_IN_USE.
func (c Client) DeleteNodeCacheCopy(ctx context.Context, transactionID, contentUID string) error {
	if contentUID == "" {
		return fmt.Errorf("PageBroker node cache delete requires a content UID")
	}
	response, err := c.request(ctx, transactionID, &Request_DeleteNodeCacheCopy{
		DeleteNodeCacheCopy: &DeleteNodeCacheCopyRequest{ContentUid: contentUID},
	})
	if err != nil {
		return err
	}
	if response.GetDeleteNodeCacheCopyComplete() == nil {
		return fmt.Errorf("unexpected PageBroker node cache delete response")
	}
	return nil
}

// CleanNodeCacheFills drains the captured fills and removes only their work.
// Retry on UNAVAILABLE while PageBroker cleans up interrupted fills at startup.
func (c Client) CleanNodeCacheFills(ctx context.Context, transactionID string) error {
	response, err := c.request(ctx, transactionID, &Request_CleanNodeCacheFills{
		CleanNodeCacheFills: &CleanNodeCacheFillsRequest{},
	})
	if err != nil {
		return err
	}
	if response.GetCleanNodeCacheFillsComplete() == nil {
		return fmt.Errorf("unexpected PageBroker node cache clean response")
	}
	return nil
}

func validateArtifactTarget(target *ArtifactTarget) error {
	if target.GetStoreId() == "" || target.GetArtifact().GetArtifactUid() == "" || target.GetArtifact().GetContainerName() == "" {
		return fmt.Errorf("PageBroker artifact target requires store ID, artifact UID and container name")
	}
	return nil
}

func validatePublishedArtifact(artifact *PublishedArtifact) error {
	if artifact.GetStoreId() == "" || artifact.GetArtifactHandle() == "" {
		return fmt.Errorf("PageBroker publication requires store ID and artifact handle")
	}
	return nil
}

// IsFilesystemStore reports whether a store is a directory, which a GPU
// capture can write to directly. An object store is not.
func IsFilesystemStore(storage *StorageBackend) bool {
	return storage.GetFilesystem().GetDirectory() != ""
}
