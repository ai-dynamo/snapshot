// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#include "node_cache.hpp"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>
#include <filesystem>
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

constexpr char kNodeCacheFillDirectory[] = ".fill";
constexpr char kManagedCopyMarker[] = ".snapshot-managed";

// Leave 1 GiB free at admission. Other writers may still use it during the copy.
constexpr uintmax_t kCacheHeadroomBytes = 1ULL << 30;

// One source of a fill: where it goes and what to copy.
struct PreparedFillSource {
  std::string container_name;
  PreparedRestore publication;
};

struct PreparedFill {
  uintmax_t size_bytes = 0;
  std::vector<PreparedFillSource> sources;
};

// Validates each source and lists all its files. Refuses with the policy
// limit when the total exceeds the room that the request allows.
PreparedFill
PrepareNodeCacheSources(const v1::FillNodeCacheRequest& fill, const TransferEngine& engine,
    const Cancellation& cancellation)
{
  PreparedFill prepared;
  prepared.sources.reserve(fill.sources_size());
  for (const auto& source : fill.sources()) {
    cancellation.ThrowIfCancelled();
    const auto& artifact = source.artifact();
    engine.ValidateArtifact(artifact, artifact.storage());
    // An S3 engine reads the store of the artifact; a filesystem engine reads its directory.
    const auto& storage = artifact.storage();
    auto publication = engine.PrepareRestore(storage.has_s3() ? storage : filesystem_storage::ArtifactDirectory(artifact),
        cancellation, &artifact, InventoryScope::FullPublication, TransferMode::Staged);
    cancellation.ThrowIfCancelled();
    const auto publication_bytes = publication.inventory.size_bytes();
    if (publication_bytes > fill.free_bytes() - prepared.size_bytes)
      throw TransferError(Failure::NODE_CACHE_SIZE_LIMIT, "node cache size limit exceeded");
    prepared.size_bytes += publication_bytes;
    prepared.sources.push_back({source.container_name(), std::move(publication)});
  }
  return prepared;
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

bool
NodeCache::CopyExists(const std::string& content_uid) const
{
  const Path directory = CopyDirectory(content_uid);
  const auto status = fs::symlink_status(directory.parent_path());
  if (fs::exists(status) && !fs::is_directory(status))
    throw TransferError(Failure::STORAGE_ERROR, "node cache artifacts path must be a directory");
  return fs::exists(fs::symlink_status(directory));
}

uintmax_t
NodeCache::StageFill(const v1::FillNodeCacheRequest& fill, const TransferEngine& engine,
    Transaction& transaction, const Path& fill_directory) const
{
  const auto cancellation = transaction.cancellation();

  auto prepared = PrepareNodeCacheSources(fill, engine, cancellation);
  const auto free = filesystem_storage::AvailableBytes(root_);
  const auto usable = free > kCacheHeadroomBytes ? free - kCacheHeadroomBytes : 0;
  if (prepared.size_bytes > usable)
    throw TransferError(Failure::INSUFFICIENT_STORAGE, "insufficient node cache disk space");

  cancellation.ThrowIfCancelled();
  if (transaction.OwnsAnyDirectory())
    throw std::logic_error("transaction already owns a directory");
  filesystem_storage::EnsureDirectory(fill_directory.parent_path(), fs::perms::owner_all);
  cancellation.ThrowIfCancelled();
  // Prepare the path before mkdir so taking ownership cannot allocate.
  Path owned_directory = fill_directory;
  filesystem_storage::CreateDirectoryExclusive(owned_directory, fs::perms::owner_all);
  transaction.OwnDirectory(std::move(owned_directory));
  cancellation.ThrowIfCancelled();
  const Path container_root = fill_directory / kContainersDirectory;
  fs::create_directory(container_root);
  for (auto& source : prepared.sources) {
    cancellation.ThrowIfCancelled();
    engine.StageRestore(std::move(source.publication), container_root / source.container_name, cancellation);
  }
  cancellation.ThrowIfCancelled();
  // Publish the marker with the copy. After a lost Commit reply or a cache
  // object reset, the agent must distinguish our copies from manual ones.
  FileDescriptor marker(open((fill_directory / kManagedCopyMarker).c_str(),
      O_CREAT | O_EXCL | O_WRONLY | O_CLOEXEC, S_IRUSR));
  if (marker.get() < 0)
    throw std::system_error(errno, std::generic_category(), "mark managed node cache copy");
  filesystem_storage::SyncFilesystem(fill_directory);
  cancellation.ThrowIfCancelled();

  return prepared.size_bytes;
}

void
NodeCache::PublishFill(Transaction& transaction, const NodeCacheFillDescriptor& fill)
{
  filesystem_storage::EnsureDirectory(fill.final_directory.parent_path(), fs::perms::owner_all);
  transaction.cancellation().ThrowIfCancelled();
  transaction.RenameStaging(fill.fill_directory, fill.final_directory);
}
}  // namespace snapshot::pagebroker
