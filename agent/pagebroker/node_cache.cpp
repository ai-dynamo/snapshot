// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#include "node_cache.hpp"

#include <sys/stat.h>

#include <cerrno>
#include <filesystem>
#include <set>
#include <stdexcept>
#include <system_error>
#include <utility>
#include <vector>

#include "transfer/filesystem/filesystem_storage.hpp"

namespace snapshot::pagebroker {
namespace fs = std::filesystem;
namespace {

// Holds fills in progress and temporary entries awaiting cleanup.
constexpr char kNodeCacheFillDirectory[] = ".fill";

bool
NodeCacheDirectoryExists(const Path& directory)
{
  const auto status = fs::symlink_status(directory);
  if (!fs::exists(status))
    return false;
  if (!fs::is_directory(status))
    throw TransferError(Failure::STORAGE_ERROR, "node cache path must be a directory");
  return true;
}

void
EnsureNodeCacheDirectory(const Path& directory)
{
  if (mkdir(directory.c_str(), S_IRWXU) == 0)
    return;
  const int error = errno;
  if (error != EEXIST)
    throw std::system_error(error, std::generic_category(), "create node cache directory");
  if (!NodeCacheDirectoryExists(directory))
    throw TransferError(Failure::STORAGE_ERROR, "node cache directory disappeared during creation");
}

// Prepares every source and returns their total size. Fails with the size
// limit when the total exceeds the room that the request allows.
uintmax_t
PrepareNodeCacheSources(const v1::FillNodeCacheRequest& fill, const TransferEngine& engine,
    const Cancellation& cancellation, std::vector<PreparedRestore>& publications)
{
  uintmax_t size_bytes = 0;
  publications.reserve(fill.sources_size());
  for (const auto& source : fill.sources()) {
    cancellation.ThrowIfCancelled();
    const auto& artifact = source.artifact();
    engine.ValidateArtifact(artifact, artifact.storage());
    // An S3 engine reads the store of the artifact; a filesystem engine reads its directory.
    const auto& storage = artifact.storage();
    auto prepared = engine.PrepareRestore(storage.has_s3() ? storage : filesystem_storage::ArtifactDirectory(artifact),
        cancellation, &artifact, false, TransferMode::FullCopy);
    cancellation.ThrowIfCancelled();
    const auto publication_bytes = prepared.inventory.size_bytes();
    if (publication_bytes > fill.free_bytes() - size_bytes)
      throw TransferError(Failure::NODE_CACHE_SIZE_LIMIT, "node cache size limit exceeded");
    size_bytes += publication_bytes;
    publications.push_back(std::move(prepared));
  }
  return size_bytes;
}

}  // namespace

NodeCache::NodeCache(Path root) : root_(std::move(root)) {}

Path
NodeCache::FillDirectory(const std::string& content_uid, const std::string& transaction_id) const
{
  return root_ / kNodeCacheFillDirectory / (content_uid + "." + transaction_id);
}

Path
NodeCache::CopyDirectory(const std::string& content_uid) const
{
  return root_ / kArtifactsDirectory / content_uid;
}

// Checks the request alone, before a transaction exists.
StorageBackend::KindCase
NodeCache::ValidateFill(const v1::FillNodeCacheRequest& fill)
{
  if (fill.sources().empty())
    throw std::invalid_argument("node cache fill requires at least one source");
  const auto store_kind = fill.sources(0).artifact().storage().kind_case();
  if (store_kind != StorageBackend::kFilesystem && store_kind != StorageBackend::kS3)
    throw std::invalid_argument("node cache fill requires a filesystem or S3 store");
  std::set<std::string> containers;
  for (const auto& source : fill.sources()) {
    filesystem_storage::ValidateArtifactIdentity(fill.content_uid(), source.container_name());
    if (!containers.insert(source.container_name()).second)
      throw std::invalid_argument("node cache fill has duplicate container names");
    if (source.artifact().storage().kind_case() != store_kind)
      throw std::invalid_argument("node cache fill requires sources of the same store kind");
  }
  return store_kind;
}

Failure::Code
NodeCache::FailureCode(const std::exception& error)
{
  const auto* system_error = dynamic_cast<const std::system_error*>(&error);
  if (system_error && system_error->code() == std::errc::no_space_on_device)
    return Failure::INSUFFICIENT_STORAGE;
  // A cleanup, an Abort or a shutdown stopped the fill. The caller can retry it.
  const auto* stopped = dynamic_cast<const CancellationError*>(&error);
  if (stopped && stopped->reason != CancellationError::Reason::DEADLINE_EXCEEDED)
    return Failure::UNAVAILABLE;
  return TransferFailureCode(error);
}

bool
NodeCache::TryAdmitFill(Transaction& transaction)
{
  // Cleanup can wait for this transaction. Admission must never wait for cleanup.
  // The try can also fail with no cleanup running. The caller retries UNAVAILABLE.
  std::shared_lock maintenance_lock(maintenance_mutex_, std::try_to_lock);
  if (!maintenance_lock.owns_lock())
    return false;
  transaction.MarkNodeCacheFill();
  return true;
}

bool
NodeCache::CopyExists(const std::string& content_uid) const
{
  const Path directory = CopyDirectory(content_uid);
  return NodeCacheDirectoryExists(directory.parent_path()) && fs::exists(fs::symlink_status(directory));
}

uintmax_t
NodeCache::StageFill(const v1::FillNodeCacheRequest& fill, const TransferEngine& engine,
    Transaction& transaction, const Path& fill_directory) const
{
  const auto cancellation = transaction.cancellation();

  std::vector<PreparedRestore> publications;
  const auto size_bytes = PrepareNodeCacheSources(fill, engine, cancellation, publications);
  if (filesystem_storage::AvailableBytes(root_) < size_bytes)
    throw TransferError(Failure::INSUFFICIENT_STORAGE, "insufficient node cache disk space");

  cancellation.ThrowIfCancelled();
  EnsureNodeCacheDirectory(fill_directory.parent_path());
  transaction.CreateFillDirectory(fill_directory);
  const Path container_root = fill_directory / kContainersDirectory;
  fs::create_directory(container_root);
  for (int i = 0; i < fill.sources_size(); ++i) {
    cancellation.ThrowIfCancelled();
    engine.StageRestore(std::move(publications[i]), container_root / fill.sources(i).container_name(), cancellation);
  }
  cancellation.ThrowIfCancelled();
  filesystem_storage::SyncFilesystem(fill_directory);
  cancellation.ThrowIfCancelled();

  return size_bytes;
}

void
NodeCache::PublishFill(Transaction& transaction, const NodeCacheFillDescriptor& fill)
{
  EnsureNodeCacheDirectory(fill.final_directory().parent_path());
  transaction.cancellation().ThrowIfCancelled();
  auto publication_lock = readers_->LockForPublication(fill.final_directory().filename().string());
  transaction.cancellation().ThrowIfCancelled();
  transaction.RenameStaging(fill.fill_directory(), fill.final_directory());
}

void
NodeCache::DeleteCopy(const std::string& content_uid)
{
  const Path artifacts_root = root_ / kArtifactsDirectory;
  const Path copy = artifacts_root / content_uid;
  std::shared_lock maintenance_lock(maintenance_mutex_);
  // Validate the parent without following links, even when the copy is absent.
  (void)NodeCacheDirectoryExists(artifacts_root);
  readers_->BeginRemoval(content_uid);
  try {
    // Keep the UID claimed while doing recursive I/O, without holding the
    // reader mutex. A retry can finish a partially removed tree at this path.
    filesystem_storage::RemoveStaging(copy);
  }
  catch (...) {
    readers_->RemovalFailed(content_uid);
    throw;
  }
  readers_->RemovalComplete(content_uid);
}

std::unique_lock<std::shared_mutex>
NodeCache::BlockFillsAndDeletes()
{
  return std::unique_lock(maintenance_mutex_);
}

void
NodeCache::RemoveFillDirectories() const
{
  const Path fill_root = root_ / kNodeCacheFillDirectory;
  if (NodeCacheDirectoryExists(fill_root)) {
    for (const auto& entry : fs::directory_iterator(fill_root))
      filesystem_storage::RemoveStaging(entry.path());
  }
}

std::unique_ptr<NodeCacheReader>
NodeCache::HoldReader(const StorageBackend& source) const
{
  if (root_.empty())
    return {};
  const Path artifacts_root = root_ / kArtifactsDirectory;
  if (!filesystem_storage::IsWithinRoot(source, artifacts_root))
    return {};
  // The first component under the artifacts directory is the content UID.
  const auto relative = Path(source.filesystem().directory()).lexically_relative(artifacts_root);
  return std::make_unique<NodeCacheReader>(readers_, relative.begin()->string());
}

}  // namespace snapshot::pagebroker
