// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#include "transfer/engine/posix/posix_copy_engine.hpp"

#include <filesystem>
#include <utility>
#include <vector>

#include "transfer/filesystem/filesystem_storage.hpp"

namespace snapshot::pagebroker {
namespace fs = std::filesystem;

namespace {
Path
CanonicalPath(Path path)
{
  return path.empty() ? Path{} : fs::weakly_canonical(std::move(path));
}
}  // namespace

PosixCopyEngine::PosixCopyEngine(Path storage_root, Path node_cache_root)
    : storage_root_(CanonicalPath(std::move(storage_root)))
{
  if (!node_cache_root.empty()) {
    node_cache_root_ = CanonicalPath(std::move(node_cache_root));
    node_cache_artifacts_ = node_cache_root_ / kArtifactsDirectory;
  }
}

const Path&
PosixCopyEngine::RestoreRoot(const StorageBackend& source) const
{
  // Only copies under artifacts/ are sources. The root is the node cache
  // itself, so the storage helpers also reject a symlinked artifacts/.
  if (filesystem_storage::IsWithinRoot(source, node_cache_artifacts_))
    return node_cache_root_;
  if (storage_root_.empty())
    throw std::invalid_argument("source must be within the node cache");
  return storage_root_;
}

IoEngine
PosixCopyEngine::type() const
{
  return IoEngine::POSIX_COPY;
}

PreparedRestore
PosixCopyEngine::PrepareRestore(const StorageBackend& source, Cancellation cancellation,
    const PublishedArtifact*, bool metadata_only, TransferMode mode) const
{
  // A publication in a filesystem store arrives as its directory in source.
  return filesystem_storage::PrepareRestore(source, RestoreRoot(source), mode, cancellation, metadata_only);
}

RestoreAccess
PosixCopyEngine::StageRestore(PreparedRestore preparation, const Path& destination, Cancellation cancellation) const
{
  switch (preparation.mode) {
    case TransferMode::Staged:
      filesystem_storage::StageRestore(preparation.inventory, destination, cancellation);
      break;
    case TransferMode::FullCopy:
      filesystem_storage::CopyPublication(preparation.inventory, destination, cancellation);
      break;
    case TransferMode::Direct:
      cancellation.ThrowIfCancelled();
      break;
  }
  return filesystem_storage::CompleteRestore(std::move(preparation), destination);
}

Path
PosixCopyEngine::PrepareCheckpoint(const StorageBackend& destination, const Path& staging_directory,
    const std::string& transaction_id, TransferMode mode, const PublishedArtifact* artifact, Cancellation cancellation) const
{
  ValidateCheckpointDestination(destination, artifact, cancellation);
  return filesystem_storage::PrepareCheckpoint(destination, storage_root_, staging_directory, transaction_id, mode);
}

void
PosixCopyEngine::ValidateCheckpointDestination(const StorageBackend& destination,
    const PublishedArtifact*, Cancellation cancellation) const
{
  cancellation.ThrowIfCancelled();
  if (storage_root_.empty())
    throw std::invalid_argument("POSIX copy requires filesystem storage");
  filesystem_storage::DestinationPath(destination, storage_root_);
}

CheckpointInventory
PosixCopyEngine::InspectCheckpoint(const Path& source, const StorageBackend&, const PublishedArtifact*,
    Cancellation cancellation) const
{
  return filesystem_storage::BuildCheckpointInventory(source, cancellation);
}

void
PosixCopyEngine::PublishCheckpoint(const Path& source, const StorageBackend& destination, CheckpointInventory inventory,
    CheckpointPublication* publication, Cancellation cancellation, TransferMode mode) const
{
  ValidateCheckpointDestination(destination, publication ? &publication->artifact : nullptr, cancellation);
  if (publication && !fs::is_regular_file(source / kManifestName))
    throw std::invalid_argument("checkpoint requires manifest.yaml");
  // A published handle is never replaced, as in an S3 store. The agent recovers it by its target.
  if (publication && fs::exists(fs::symlink_status(filesystem_storage::DestinationPath(destination, storage_root_))))
    throw TransferError(Failure::TRANSACTION_CONFLICT, "checkpoint is already published; recover using its ID");
  if (publication)
    filesystem_storage::WriteOriginIfAbsent(destination, storage_root_, publication->origin);
  filesystem_storage::PublishCheckpoint(source, destination, storage_root_, inventory, mode, cancellation);
  if (publication)
    publication->published = true;
}

PublishedArtifact
PosixCopyEngine::ResolveArtifactTarget(const ArtifactTarget& target) const
{
  return filesystem_storage::ResolveArtifactTarget(target);
}

void
PosixCopyEngine::ValidateArtifact(const PublishedArtifact& artifact, const StorageBackend&) const
{
  if (storage_root_.empty())
    throw std::invalid_argument("POSIX copy requires filesystem storage");
  filesystem_storage::RequirePublished(filesystem_storage::ArtifactDirectory(artifact), storage_root_);
}
}  // namespace snapshot::pagebroker
