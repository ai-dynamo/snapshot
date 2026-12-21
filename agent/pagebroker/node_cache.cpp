// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#include "node_cache.hpp"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>
#include <filesystem>
#include <iostream>
#include <condition_variable>
#include <memory>
#include <set>
#include <stdexcept>
#include <system_error>
#include <utility>
#include <vector>

#include "file_descriptor.hpp"
#include "transfer/filesystem/filesystem_storage.hpp"

namespace snapshot::pagebroker {
namespace fs = std::filesystem;
namespace {

// Holds fills in progress and temporary entries awaiting cleanup.
constexpr char kNodeCacheFillDirectory[] = ".fill";
constexpr char kNodeCacheDeleteDirectory[] = ".delete";
constexpr char kManagedCopyMarker[] = ".snapshot-managed";
// Retry failed authorized cleanup without rescanning published copies.
constexpr auto kRecoveryRetryInterval = std::chrono::seconds(1);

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

struct FillSource {
  std::unique_ptr<NodeCacheReader> reader;
  PreparedRestore publication;
};

// Prepares every source and returns their total size. Fails with the size
// limit when the total exceeds the room that the request allows.
uintmax_t
PrepareNodeCacheSources(const NodeCache& cache, const v1::FillNodeCacheRequest& fill, const TransferEngine& engine,
    const Cancellation& cancellation, std::vector<FillSource>& sources)
{
  uintmax_t size_bytes = 0;
  sources.reserve(fill.sources_size());
  for (const auto& source : fill.sources()) {
    cancellation.ThrowIfCancelled();
    const auto& artifact = source.artifact();
    const auto& storage = artifact.storage();
    const auto location = storage.has_s3() ? storage : filesystem_storage::ArtifactDirectory(artifact);
    // Hold an overlapping cache copy before validation checks its manifest.
    auto reader = cache.HoldReader(location);
    cancellation.ThrowIfCancelled();
    engine.ValidateArtifact(artifact, storage);
    cancellation.ThrowIfCancelled();
    auto prepared = engine.PrepareRestore(location, cancellation, &artifact, false, TransferMode::FullCopy);
    cancellation.ThrowIfCancelled();
    const auto publication_bytes = prepared.inventory.size_bytes();
    if (publication_bytes > fill.free_bytes() - size_bytes)
      throw TransferError(Failure::NODE_CACHE_SIZE_LIMIT, "node cache size limit exceeded");
    size_bytes += publication_bytes;
    sources.push_back({std::move(reader), std::move(prepared)});
  }
  return size_bytes;
}

}  // namespace

NodeCache::NodeCache(Path root) : root_(std::move(root)) {}

Path
NodeCache::FillDirectory(const std::string& content_uid, const std::string& transaction_id) const
{
  const auto component = content_uid + "." + transaction_id;
  errno = 0;
  const auto limit = pathconf(root_.c_str(), _PC_NAME_MAX);
  if (limit == -1 && errno != 0)
    throw std::system_error(errno, std::generic_category(), "query node cache filename limit");
  if (limit >= 0 && component.size() > static_cast<size_t>(limit))
    throw std::invalid_argument("node cache staging filename is too long");
  return root_ / kNodeCacheFillDirectory / component;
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
  if (recovering_fills_)
    return false;
  transaction.MarkNodeCacheFill();
  return true;
}

uintmax_t
NodeCache::StageFill(const v1::FillNodeCacheRequest& fill, const TransferEngine& engine,
    Transaction& transaction, const Path& fill_directory) const
{
  const auto cancellation = transaction.cancellation();

  std::vector<FillSource> sources;
  const auto size_bytes = PrepareNodeCacheSources(*this, fill, engine, cancellation, sources);
  if (filesystem_storage::AvailableBytes(root_) < size_bytes)
    throw TransferError(Failure::INSUFFICIENT_STORAGE, "insufficient node cache disk space");

  cancellation.ThrowIfCancelled();
  EnsureNodeCacheDirectory(fill_directory.parent_path());
  transaction.CreateFillDirectory(fill_directory);
  const Path container_root = fill_directory / kContainersDirectory;
  fs::create_directory(container_root);
  for (int i = 0; i < fill.sources_size(); ++i) {
    cancellation.ThrowIfCancelled();
    engine.StageRestore(std::move(sources[i].publication), container_root / fill.sources(i).container_name(), cancellation);
  }
  sources.clear();  // Only the destination is needed while syncing the fill.
  cancellation.ThrowIfCancelled();
  // Publish the marker with the copy. After a lost Commit reply or a cache
  // object reset, the agent must distinguish our copies from manual ones.
  FileDescriptor marker(open((fill_directory / kManagedCopyMarker).c_str(),
      O_CREAT | O_EXCL | O_WRONLY | O_CLOEXEC, S_IRUSR));
  if (marker.get() < 0)
    throw std::system_error(errno, std::generic_category(), "mark managed node cache copy");
  filesystem_storage::SyncFilesystem(fill_directory);
  cancellation.ThrowIfCancelled();

  return size_bytes;
}

void
NodeCache::PublishFill(Transaction& transaction, const NodeCacheFillDescriptor& fill)
{
  EnsureNodeCacheDirectory(fill.final_directory.parent_path());
  transaction.cancellation().ThrowIfCancelled();
  const auto uid = fill.final_directory.filename().string();
  {
    NodeCacheReaders::Claim publication(*readers_, uid, NodeCacheReaders::Operation::Publishing);
    if (DeletionPending(uid))
      throw TransferError(Failure::UNAVAILABLE, "node cache removal needs cleanup");
    transaction.cancellation().ThrowIfCancelled();
    transaction.RenameStaging(fill.fill_directory, fill.final_directory);
  }
  // RenameStaging relinquishes the old path. Cleanup now releases only the
  // transaction slot; the published tree is never transaction-owned.
  std::error_code error;
  transaction.CleanupTransfer(error);
  if (error)
    throw std::system_error(error, "release node cache fill reservation");
}

Path
NodeCache::DeleteDirectory(const std::string& uid) const
{
  return root_ / kNodeCacheDeleteDirectory / uid;
}

bool
NodeCache::DeletionPending(const std::string& uid) const
{
  return NodeCacheDirectoryExists(root_ / kNodeCacheDeleteDirectory) && NodeCacheDirectoryExists(DeleteDirectory(uid));
}

void
NodeCache::CheckFillAvailable(const std::string& uid) const
{
  readers_->CheckAvailable(uid);
  if (DeletionPending(uid))
    throw TransferError(Failure::UNAVAILABLE, "node cache removal needs cleanup");
  const Path directory = CopyDirectory(uid);
  if (NodeCacheDirectoryExists(directory.parent_path()) && fs::exists(fs::symlink_status(directory)))
    throw TransferError(Failure::TRANSACTION_CONFLICT, "node cache copy already exists");
}

void
NodeCache::DeleteCopy(const std::string& content_uid)
{
  if (!IsSafePathComponent(content_uid))
    throw std::invalid_argument("invalid node cache content UID");
  std::shared_lock maintenance_lock(maintenance_mutex_);
  NodeCacheReaders::Claim removal(*readers_, content_uid, NodeCacheReaders::Operation::Removing);
  const auto copy = CopyDirectory(content_uid);
  const auto detached = DeleteDirectory(content_uid);
  const bool published = NodeCacheDirectoryExists(copy.parent_path()) && NodeCacheDirectoryExists(copy);
  const bool pending = DeletionPending(content_uid);
  if (!published && !pending)
    return;
  if (published && pending)
    throw TransferError(Failure::STORAGE_ERROR, "published and detached node cache copies conflict");
  if (published) {
    EnsureNodeCacheDirectory(detached.parent_path());
    filesystem_storage::RenameWithoutOverwrite(copy, detached);
  }
  try {
    filesystem_storage::RemoveStaging(detached);
  } catch (...) {
    try { QueueDetached(content_uid); } catch (...) {}
    throw;
  }
}

// Recovery never renames a published copy. The detached path is the durable
// evidence of authorization across process restarts, not node power loss.
void
NodeCache::RemoveDetached(const std::string& uid)
{
  if (!IsSafePathComponent(uid))
    throw TransferError(Failure::STORAGE_ERROR, "unsafe node cache cleanup entry");
  std::shared_lock maintenance_lock(maintenance_mutex_);
  // An explicit delete can finish before this retry. Leave a replacement's
  // readers alone, and recheck under the claim before removing anything.
  if (!DeletionPending(uid))
    return;
  NodeCacheReaders::Claim removal(*readers_, uid, NodeCacheReaders::Operation::Removing);
  if (DeletionPending(uid))
    filesystem_storage::RemoveStaging(DeleteDirectory(uid));
}

void
NodeCache::QueueDetached(const std::string& uid)
{
  if (!managed_)
    return;
  std::lock_guard lock(recovery_mutex_);
  pending_deletions_.insert(uid);
  recovery_ready_.notify_one();
}

void
NodeCache::StartRecovery()
{
  if (!enabled())
    throw std::invalid_argument("managed node cache requires a cache root");
  managed_ = true;
  recovering_fills_ = true;
  recovery_worker_ = std::jthread([this](std::stop_token stop) { Recover(stop); });
}

void
NodeCache::RecoverFills()
{
  try {
    const auto lock = BlockFillsAndDeletes();
    RemoveFillDirectories();
    recovering_fills_ = false;
  } catch (const std::exception& error) {
    std::cerr << "PageBroker: node cache fill recovery: " << error.what() << '\n';
  }
}

bool
NodeCache::DiscoverDetachedCopies()
{
  try {
    const auto parent = root_ / kNodeCacheDeleteDirectory;
    if (NodeCacheDirectoryExists(parent))
      for (const auto& entry : fs::directory_iterator(parent))
        QueueDetached(entry.path().filename().string());
    return true;
  } catch (const std::exception& error) {
    std::cerr << "PageBroker: node cache recovery: " << error.what() << '\n';
    return false;
  }
}

void
NodeCache::Recover(std::stop_token stop)
{
  // Retry startup paths and failed explicit deletions. Never scan published copies or
  // interpret a new selection decision. Shutdown interrupts retry delays.
  bool listed = false;
  while (!stop.stop_requested()) {
    if (recovering_fills_)
      RecoverFills();
    if (!listed)
      listed = DiscoverDetachedCopies();
    std::set<std::string> pending;
    {
      std::unique_lock lock(recovery_mutex_);
      if (!recovering_fills_ && listed && pending_deletions_.empty())
        recovery_ready_.wait(lock, stop, [this] { return !pending_deletions_.empty(); });
      pending.swap(pending_deletions_);
    }
    bool failed = false;
    for (const auto& uid : pending) {
      if (stop.stop_requested())
        return;
      try {
        RemoveDetached(uid);
      } catch (const std::exception& error) {
        std::cerr << "PageBroker: node cache recovery: " << error.what() << '\n';
        QueueDetached(uid);
        failed = true;
      }
    }
    if (recovering_fills_ || !listed || failed) {
      std::unique_lock lock(recovery_mutex_);
      recovery_ready_.wait_for(lock, stop, kRecoveryRetryInterval, [] { return false; });
    }
  }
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
    for (const auto& entry : fs::directory_iterator(fill_root)) {
      if (!IsSafePathComponent(entry.path().filename().string()))
        throw TransferError(Failure::STORAGE_ERROR, "unsafe node cache fill entry");
      if (NodeCacheDirectoryExists(entry.path()))
        filesystem_storage::RemoveStaging(entry.path());
    }
  }
}

std::unique_ptr<NodeCacheReader>
NodeCache::HoldReader(const StorageBackend& source) const
{
  if (root_.empty() || !source.has_filesystem())
    return {};
  const Path artifacts_root = root_ / kArtifactsDirectory;
  const Path source_path = Path(source.filesystem().directory()).lexically_normal();
  const auto cache_relative = root_.lexically_relative(source_path);
  if (source_path == artifacts_root || source_path == root_ / kNodeCacheFillDirectory ||
      source_path == root_ / kNodeCacheDeleteDirectory || (!cache_relative.empty() && *cache_relative.begin() != ".."))
    throw TransferError(Failure::ACCESS_DENIED, "source spans node cache work or multiple copies");
  if (filesystem_storage::IsWithinRoot(source, root_ / kNodeCacheFillDirectory) ||
      filesystem_storage::IsWithinRoot(source, root_ / kNodeCacheDeleteDirectory))
    throw TransferError(Failure::ACCESS_DENIED, "private node cache work directory");
  if (!filesystem_storage::IsWithinRoot(source, artifacts_root))
    return {};
  // The first component under the artifacts directory is the content UID.
  const auto relative = Path(source.filesystem().directory()).lexically_relative(artifacts_root);
  const auto uid = relative.begin()->string();
  auto reader = std::make_unique<NodeCacheReader>(readers_, uid);
  if (DeletionPending(uid))
    throw TransferError(Failure::UNAVAILABLE, "node cache removal needs cleanup");
  return reader;
}

}  // namespace snapshot::pagebroker
