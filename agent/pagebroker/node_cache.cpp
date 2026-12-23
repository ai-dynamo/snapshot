// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#include "node_cache.hpp"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>
#include <chrono>
#include <filesystem>
#include <iostream>
#include <memory>
#include <set>
#include <stdexcept>
#include <system_error>
#include <unordered_map>
#include <utility>
#include <vector>

#include "file_descriptor.hpp"
#include "transaction.hpp"
#include "transfer/filesystem/filesystem_storage.hpp"

namespace snapshot::pagebroker {
namespace fs = std::filesystem;

// Restore transactions keep this state alive until they release their readers.
struct NodeCacheAccessState {
  struct Entry {
    unsigned readers = 0;
    bool changing = false;
  };

  std::mutex mutex;
  std::unordered_map<std::string, Entry> copies;
};

namespace {
using Operation = NodeCacheCopyAccess::Operation;

// Holds fills in progress and temporary entries awaiting cleanup.
constexpr char kNodeCacheFillDirectory[] = ".fill";
constexpr char kNodeCacheDeleteDirectory[] = ".delete";
constexpr char kManagedCopyMarker[] = ".snapshot-managed";
// A slash distinguishes the startup steps from individual content UIDs.
constexpr char kFillSweep[] = "startup/fills";
constexpr char kDeletionScan[] = "startup/deletions";
// Wait between failed cleanup attempts so a persistent error cannot
// make the worker retry in a tight loop.
constexpr auto kRecoveryRetryInterval = std::chrono::seconds(1);

void
CheckCopyNotChanging(const NodeCacheAccessState::Entry& copy)
{
  if (copy.changing)
    throw TransferError(Failure::UNAVAILABLE, "node cache copy change is in progress");
}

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
  std::unique_ptr<NodeCacheCopyAccess> reader;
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
    auto reader = cache.AcquireReadAccess(location);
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

NodeCacheCopyAccess::NodeCacheCopyAccess(
    std::shared_ptr<NodeCacheAccessState> state, std::string content_uid, Operation operation)
    : state_(std::move(state)), content_uid_(std::move(content_uid)), operation_(operation)
{
  std::lock_guard lock(state_->mutex);
  auto& copy = state_->copies[content_uid_];
  CheckCopyNotChanging(copy);
  if (operation_ == Operation::Remove && copy.readers > 0)
    throw TransferError(Failure::NODE_CACHE_COPY_IN_USE, "a restore or fill is using the node cache copy");

  if (operation_ == Operation::Read)
    ++copy.readers;
  else
    copy.changing = true;
}

NodeCacheCopyAccess::~NodeCacheCopyAccess()
{
  std::lock_guard lock(state_->mutex);
  const auto entry = state_->copies.find(content_uid_);
  auto& copy = entry->second;
  if (operation_ == Operation::Read)
    --copy.readers;
  else
    copy.changing = false;
  if (copy.readers == 0 && !copy.changing)
    state_->copies.erase(entry);
}

NodeCache::NodeCache(Path root) : root_(std::move(root)), access_state_(std::make_shared<NodeCacheAccessState>()) {}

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
  if (RecoveringFills())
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
    NodeCacheCopyAccess publication(access_state_, uid, Operation::Publish);
    CheckNoDetachedCopy(uid);
    transaction.cancellation().ThrowIfCancelled();
    transaction.RenameStaging(fill.fill_directory, fill.final_directory);
  }
  // RenameStaging cleared the staging path. Cleanup only releases any S3
  // slot and cannot remove the published copy.
  std::error_code ignored;
  transaction.CleanupTransfer(ignored);
}

Path
NodeCache::DetachedCopyPath(const std::string& uid) const
{
  return root_ / kNodeCacheDeleteDirectory / uid;
}

bool
NodeCache::HasDetachedCopy(const std::string& uid) const
{
  return NodeCacheDirectoryExists(root_ / kNodeCacheDeleteDirectory) && NodeCacheDirectoryExists(DetachedCopyPath(uid));
}

void
NodeCache::CheckNoDetachedCopy(const std::string& uid) const
{
  if (HasDetachedCopy(uid))
    throw TransferError(Failure::UNAVAILABLE, "node cache removal needs cleanup");
}

void
NodeCache::CheckFillAvailable(const std::string& uid) const
{
  {
    std::lock_guard lock(access_state_->mutex);
    const auto entry = access_state_->copies.find(uid);
    if (entry != access_state_->copies.end())
      CheckCopyNotChanging(entry->second);
  }
  CheckNoDetachedCopy(uid);
  const Path directory = CopyDirectory(uid);
  if (NodeCacheDirectoryExists(directory.parent_path()) && fs::exists(fs::symlink_status(directory)))
    throw TransferError(Failure::TRANSACTION_CONFLICT, "node cache copy already exists");
}

void
NodeCache::DeleteCopy(const std::string& content_uid)
{
  if (!IsSafePathComponent(content_uid))
    throw std::invalid_argument("invalid node cache content UID");
  NodeCacheCopyAccess removal(access_state_, content_uid, Operation::Remove);
  const auto copy = CopyDirectory(content_uid);
  const auto detached = DetachedCopyPath(content_uid);
  const bool published = NodeCacheDirectoryExists(copy.parent_path()) && NodeCacheDirectoryExists(copy);
  const bool pending = HasDetachedCopy(content_uid);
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
    try {
      QueueDetached(content_uid);
    } catch (...) {
      // Preserve the removal error. Another delete or managed startup can retry from disk.
    }
    throw;
  }
}

// After a process restart, only a detached path authorizes recovery to remove a copy.
void
NodeCache::RemoveDetached(const std::string& uid)
{
  if (!IsSafePathComponent(uid))
    throw TransferError(Failure::STORAGE_ERROR, "unsafe node cache cleanup entry");
  // An explicit delete may have finished. Skip its replacement and
  // recheck the detached path after acquiring removal access.
  if (!HasDetachedCopy(uid))
    return;
  NodeCacheCopyAccess removal(access_state_, uid, Operation::Remove);
  if (HasDetachedCopy(uid))
    filesystem_storage::RemoveStaging(DetachedCopyPath(uid));
}

void
NodeCache::QueueDetached(const std::string& uid)
{
  if (!managed_)
    return;
  std::lock_guard lock(recovery_mutex_);
  detached_uids_.insert(uid);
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
NodeCache::ReportRecoveryFailure(const std::string& step, const std::exception& error)
{
  const auto [entry, inserted] = reported_failures_.try_emplace(step, error.what());
  if (!inserted) {
    if (entry->second == error.what())
      return;
    entry->second = error.what();
  }
  if (step == kFillSweep) {
    std::cerr << "PageBroker: node cache fill recovery: " << error.what() << '\n';
  } else {
    std::cerr << "PageBroker: node cache recovery: ";
    if (step != kDeletionScan)
      std::cerr << step << ": ";
    std::cerr << error.what() << '\n';
  }
}

void
NodeCache::ClearRecoveryFailure(const std::string& step)
{
  reported_failures_.erase(step);
}

void
NodeCache::RecoverFills()
{
  try {
    RemoveFillDirectories();
    recovering_fills_ = false;
    ClearRecoveryFailure(kFillSweep);
  } catch (const std::exception& error) {
    ReportRecoveryFailure(kFillSweep, error);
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
    ClearRecoveryFailure(kDeletionScan);
    return true;
  } catch (const std::exception& error) {
    ReportRecoveryFailure(kDeletionScan, error);
    return false;
  }
}

// Retry startup cleanup and pending removals independently.
// Only the startup fill sweep blocks new fills across the cache.
void
NodeCache::Recover(std::stop_token stop)
{
  bool listed = false;
  while (!stop.stop_requested()) {
    if (RecoveringFills())
      RecoverFills();
    if (!listed)
      listed = DiscoverDetachedCopies();

    const bool startup_pending = RecoveringFills() || !listed;
    const auto pending = TakeDetachedCopies(stop, startup_pending);
    const bool removal_failed = RemoveDetachedCopies(stop, pending);
    if (startup_pending || removal_failed)
      WaitForRecoveryRetry(stop);
  }
}

std::set<std::string>
NodeCache::TakeDetachedCopies(std::stop_token stop, bool startup_pending)
{
  std::set<std::string> pending;
  std::unique_lock lock(recovery_mutex_);
  if (!startup_pending)
    recovery_ready_.wait(lock, stop, [this] { return !detached_uids_.empty(); });
  pending.swap(detached_uids_);
  return pending;
}

bool
NodeCache::RemoveDetachedCopies(std::stop_token stop, const std::set<std::string>& pending)
{
  bool failed = false;
  for (const auto& uid : pending) {
    if (stop.stop_requested())
      break;
    try {
      RemoveDetached(uid);
      ClearRecoveryFailure(uid);
    } catch (const std::exception& error) {
      ReportRecoveryFailure(uid, error);
      QueueDetached(uid);
      failed = true;
    }
  }
  return failed;
}

void
NodeCache::WaitForRecoveryRetry(std::stop_token stop)
{
  // Failed UIDs are already queued. Waking on a nonempty queue would retry immediately.
  std::unique_lock lock(recovery_mutex_);
  recovery_ready_.wait_for(lock, stop, kRecoveryRetryInterval, [] { return false; });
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

std::unique_ptr<NodeCacheCopyAccess>
NodeCache::AcquireReadAccess(const StorageBackend& source) const
{
  if (root_.empty() || !source.has_filesystem())
    return {};
  const Path artifacts_root = root_ / kArtifactsDirectory;
  const Path source_path = Path(source.filesystem().directory()).lexically_normal();
  // Walk from the source to the cache. A path without a leading ".." stays inside the source.
  const auto cache_relative = root_.lexically_relative(source_path);
  const bool contains_cache = !cache_relative.empty() && *cache_relative.begin() != "..";
  const bool is_artifacts_root = source_path == artifacts_root;
  const auto is_private_work = [&](const Path& directory) {
    return source_path == directory || filesystem_storage::IsWithinRoot(source, directory);
  };
  if (contains_cache || is_artifacts_root || is_private_work(root_ / kNodeCacheFillDirectory) ||
      is_private_work(root_ / kNodeCacheDeleteDirectory))
    throw TransferError(Failure::ACCESS_DENIED, "source spans node cache work or multiple copies");
  if (!filesystem_storage::IsWithinRoot(source, artifacts_root))
    return {};
  // The first component under the artifacts directory is the content UID.
  const auto relative = Path(source.filesystem().directory()).lexically_relative(artifacts_root);
  const auto uid = relative.begin()->string();
  auto reader = std::make_unique<NodeCacheCopyAccess>(access_state_, uid, Operation::Read);
  CheckNoDetachedCopy(uid);
  return reader;
}

}  // namespace snapshot::pagebroker
