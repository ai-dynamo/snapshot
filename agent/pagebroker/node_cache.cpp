// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#include "node_cache.hpp"

#include <dirent.h>
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <chrono>
#include <filesystem>
#include <iostream>
#include <limits>
#include <memory>
#include <set>
#include <stdexcept>
#include <string_view>
#include <system_error>
#include <unordered_map>
#include <utility>
#include <vector>

#include "file_descriptor.hpp"
#include "transaction.hpp"
#include "transfer/filesystem/filesystem_storage.hpp"
#include "utils/file_io.hpp"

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

// Leave 1 GiB free at admission. Other writers may still use it during the copy.
constexpr uintmax_t kCacheHeadroomBytes = 1ULL << 30;

// One source of a fill: where it goes and what to copy.
struct PreparedFillSource {
  std::string container_name;
  std::unique_ptr<NodeCacheCopyAccess> reader;
  PreparedRestore publication;
};

struct PreparedFill {
  uintmax_t size_bytes = 0;
  std::vector<PreparedFillSource> sources;
};

// Validates each source and lists all its files. Refuses with the policy
// limit when the total exceeds the room that the request allows.
PreparedFill
PrepareNodeCacheSources(const NodeCache& cache, const v1::FillNodeCacheRequest& fill, const TransferEngine& engine,
    const Cancellation& cancellation)
{
  PreparedFill result;
  result.sources.reserve(fill.sources_size());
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
    auto prepared = engine.PrepareRestore(location, cancellation, &artifact, InventoryScope::FullPublication, TransferMode::Staged);
    cancellation.ThrowIfCancelled();
    const auto publication_bytes = prepared.inventory.size_bytes();
    if (publication_bytes > fill.free_bytes() - result.size_bytes)
      throw TransferError(Failure::NODE_CACHE_SIZE_LIMIT, "node cache size limit exceeded");
    result.size_bytes += publication_bytes;
    result.sources.push_back({source.container_name(), std::move(reader), std::move(prepared)});
  }
  return result;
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

  auto prepared = PrepareNodeCacheSources(*this, fill, engine, cancellation);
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
  prepared.sources.clear();  // Only the destination is needed while syncing the fill.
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
  const auto uid = fill.final_directory.filename().string();
  NodeCacheCopyAccess publication(access_state_, uid, Operation::Publish);
  CheckNoDetachedCopy(uid);
  transaction.cancellation().ThrowIfCancelled();
  transaction.RenameStaging(fill.fill_directory, fill.final_directory);
}

namespace {
using Inspection = v1::InspectNodeCacheCopyComplete;
using CheckCancelled = std::function<void()>;
constexpr int kDirectoryFlags = O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC;
constexpr int kManifestSeals = F_SEAL_WRITE | F_SEAL_GROW | F_SEAL_SHRINK | F_SEAL_SEAL;

struct InvalidLayout {};

Inspection
InspectionResult(Inspection::State state)
{
  Inspection result;
  result.set_state(state);
  return result;
}

int
Checked(int value)
{
  if (value < 0)
    throw std::system_error(errno, std::generic_category(), "inspect node cache");
  return value;
}

FileDescriptor
OpenChild(int parent, const char* name)
{
  return FileDescriptor(Checked(openat(parent, name, kDirectoryFlags)));
}

struct stat
StatEntry(int parent, const char* name)
{
  struct stat info {};
  Checked(fstatat(parent, name, &info, AT_SYMLINK_NOFOLLOW));
  return info;
}

// Keep every lookup relative to the directory we opened without following links.
template <typename Visit>
void
VisitEntries(int parent, const CheckCancelled& check, Visit visit)
{
  const int fd = Checked(openat(parent, ".", kDirectoryFlags));
  DIR* stream = fdopendir(fd);
  if (!stream) {
    const int error = errno;
    close(fd);
    throw std::system_error(error, std::generic_category(), "open node cache directory");
  }
  auto close_stream = [](DIR* dir) { closedir(dir); };
  std::unique_ptr<DIR, decltype(close_stream)> directory(stream, close_stream);
  for (;;) {
    check();
    errno = 0;
    const auto* entry = readdir(stream);
    if (!entry) {
      if (errno)
        throw std::system_error(errno, std::generic_category(), "list node cache directory");
      return;
    }
    const std::string_view name(entry->d_name);
    if (name != "." && name != "..")
      visit(entry->d_name, StatEntry(parent, entry->d_name));
  }
}

void
CountFileBytes(int parent, const CheckCancelled& check, uint64_t& total)
{
  VisitEntries(parent, check, [&](const char* name, const struct stat& info) {
    if (S_ISDIR(info.st_mode)) {
      CountFileBytes(OpenChild(parent, name).get(), check, total);
      return;
    }
    if (!S_ISREG(info.st_mode) || info.st_size < 0 ||
        static_cast<uint64_t>(info.st_size) > std::numeric_limits<int64_t>::max() - total)
      throw InvalidLayout{};
    total += info.st_size;
  });
}

// A manifest can fill a whole control frame. Send only its length on the wire.
uint64_t
AppendManifest(int container, int output, const CheckCancelled& check)
{
  check();
  FileDescriptor file(Checked(openat(container, kManifestName, O_RDONLY | O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC)));
  struct stat info {};
  Checked(fstat(file.get(), &info));
  if (!S_ISREG(info.st_mode) || info.st_size <= 0)
    throw InvalidLayout{};
  std::array<char, 64 * 1024> buffer;
  for (off_t remaining = info.st_size; remaining > 0;) {
    check();
    const auto count = read(file.get(), buffer.data(), std::min<off_t>(remaining, buffer.size()));
    if (count < 0 && errno == EINTR)
      continue;
    if (count <= 0)
      throw std::system_error(count ? errno : EIO, std::generic_category(), "read node cache manifest");
    errno = 0;
    if (!utils::WriteAll(output, std::string_view(buffer.data(), static_cast<size_t>(count))))
      throw std::system_error(errno ? errno : EIO, std::generic_category(), "copy node cache manifest");
    remaining -= count;
  }
  return info.st_size;
}

Inspection
InspectContainers(int root, const std::string& uid, FileDescriptor& manifests, const CheckCancelled& check)
{
  const auto containers = OpenChild(root, kContainersDirectory);
  std::vector<std::string> names;
  VisitEntries(containers.get(), check, [&](const char* name, const struct stat& info) {
    if (!S_ISDIR(info.st_mode))
      throw InvalidLayout{};
    try {
      filesystem_storage::ValidateArtifactIdentity(uid, name);
    } catch (const std::invalid_argument&) {
      throw InvalidLayout{};
    }
    names.emplace_back(name);
  });
  if (names.empty())
    throw InvalidLayout{};
  std::sort(names.begin(), names.end());
  FileDescriptor file(Checked(memfd_create("snapshot-manifests", MFD_CLOEXEC | MFD_ALLOW_SEALING)));
  auto result = InspectionResult(Inspection::MANAGED);
  uint64_t total = 0;
  for (const auto& name : names) {
    check();
    const auto container = OpenChild(containers.get(), name.c_str());
    CountFileBytes(container.get(), check, total);
    auto* manifest = result.add_manifests();
    manifest->set_container_name(name);
    manifest->set_length(AppendManifest(container.get(), file.get(), check));
  }
  Checked(fcntl(file.get(), F_ADD_SEALS, kManifestSeals));
  check();
  result.set_size_bytes(total);
  manifests = std::move(file);
  return result;
}
}  // namespace

v1::InspectNodeCacheCopyComplete
NodeCache::InspectCopy(const v1::InspectNodeCacheCopyRequest& request, FileDescriptor& manifests,
    const CheckCancelled& check)
{
  const auto& uid = request.content_uid();
  const auto& name = request.container_name();
  if (!enabled() || !IsSafePathComponent(uid) || (!name.empty() && !request.presence_only()))
    throw std::invalid_argument("invalid node cache inspection");
  if (!name.empty())
    filesystem_storage::ValidateArtifactIdentity(uid, name);

  std::unique_lock slot(inspection_slot_, std::try_to_lock);
  if (!slot || RecoveringFills())
    throw TransferError(Failure::UNAVAILABLE, "node cache inspection busy");
  NodeCacheCopyAccess reader(access_state_, uid, Operation::Read);
  check();
  try {
    const bool removing = HasDetachedCopy(uid);
    check();
    if (removing)
      return InspectionResult(Inspection::REMOVING);
    FileDescriptor root(open(root_.c_str(), kDirectoryFlags));
    if (root.get() < 0 && errno == ENOENT)
      throw TransferError(Failure::STORAGE_ERROR, "node cache root unavailable");
    Checked(root.get());
    const auto artifacts = OpenChild(root.get(), kArtifactsDirectory);
    const auto copy = OpenChild(artifacts.get(), uid.c_str());
    if (request.presence_only()) {
      if (!name.empty()) {
        const auto containers = OpenChild(copy.get(), kContainersDirectory);
        OpenChild(containers.get(), name.c_str());
      }
      check();
      return InspectionResult(Inspection::PRESENT);
    }

    // An absent child is an incomplete layout unless the copy itself vanished.
    try {
      bool marked = false;
      VisitEntries(copy.get(), check, [&](std::string_view entry, const struct stat& info) {
        if (entry == kManagedCopyMarker && S_ISREG(info.st_mode) && info.st_size == 0)
          marked = true;
        else if (entry != kContainersDirectory || !S_ISDIR(info.st_mode))
          throw InvalidLayout{};
      });
      if (!marked)
        return InspectionResult(Inspection::UNMANAGED);
      return InspectContainers(copy.get(), uid, manifests, check);
    } catch (const std::system_error& error) {
      if (error.code() != std::errc::no_such_file_or_directory)
        throw;
      StatEntry(artifacts.get(), uid.c_str());
      return InspectionResult(Inspection::UNMANAGED);
    }
  } catch (const InvalidLayout&) {
    return InspectionResult(Inspection::UNMANAGED);
  } catch (const std::system_error& error) {
    if (error.code() == std::errc::no_such_file_or_directory) {
      check();
      return InspectionResult(Inspection::ABSENT);
    }
    if (!request.presence_only() && (error.code() == std::errc::not_a_directory ||
        error.code() == std::errc::too_many_symbolic_link_levels))
      return InspectionResult(Inspection::UNMANAGED);
    if (error.code() == std::errc::permission_denied || error.code() == std::errc::operation_not_permitted)
      throw TransferError(Failure::ACCESS_DENIED, "node cache inspection denied");
    throw TransferError(Failure::STORAGE_ERROR, "node cache inspection failed");
  }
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
    throw TransferError(Failure::NODE_CACHE_COPY_EXISTS, "node cache copy already exists");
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
    filesystem_storage::EnsureDirectory(detached.parent_path(), fs::perms::owner_all);
    filesystem_storage::RenameWithoutOverwrite(copy, detached);
  }
  try {
    filesystem_storage::RemoveStaging(detached);
  } catch (...) {
    RequestCleanup();
    throw;
  }
}

// After a process restart, only a detached path authorizes recovery to remove a copy.
void
NodeCache::RemoveDetached(const std::string& uid)
{
  if (!IsSafePathComponent(uid))
    throw TransferError(Failure::STORAGE_ERROR, "unsafe node cache cleanup entry");
  // An explicit delete may have finished. Check before taking access and again afterward.
  if (!HasDetachedCopy(uid))
    return;
  NodeCacheCopyAccess removal(access_state_, uid, Operation::Remove);
  if (HasDetachedCopy(uid))
    filesystem_storage::RemoveStaging(DetachedCopyPath(uid));
}

void
NodeCache::RequestCleanup()
{
  if (!managed_)
    return;
  std::lock_guard lock(recovery_mutex_);
  cleanup_requested_ = true;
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

// A failed deletion leaves its directory in .delete until a later pass succeeds.
bool
NodeCache::CleanupDeletedCopies(std::stop_token stop, bool retrying)
{
  bool success = true;
  try {
    const auto parent = root_ / kNodeCacheDeleteDirectory;
    if (!NodeCacheDirectoryExists(parent))
      return true;
    // Advance before removing the current directory. New failures request another scan.
    fs::directory_iterator entry(parent);
    while (entry != fs::directory_iterator{} && !stop.stop_requested()) {
      const auto uid = entry->path().filename().string();
      ++entry;
      try {
        RemoveDetached(uid);
      } catch (const std::exception& error) {
        if (!retrying && success)
          std::cerr << "PageBroker: node cache recovery: " << uid << ": " << error.what() << '\n';
        success = false;
      }
    }
  } catch (const std::exception& error) {
    if (!retrying && success)
      std::cerr << "PageBroker: node cache recovery: " << error.what() << '\n';
    return false;
  }
  return success;
}

void
NodeCache::Recover(std::stop_token stop)
{
  bool fill_failed = false;
  bool deletion_failed = false;
  bool scan_deletions = true;
  while (!stop.stop_requested()) {
    // Only the startup fill sweep blocks new fills across the cache.
    if (RecoveringFills()) {
      try {
        RemoveFillDirectories();
        recovering_fills_ = false;
      } catch (const std::exception& error) {
        if (!fill_failed)
          std::cerr << "PageBroker: node cache fill recovery: " << error.what() << '\n';
        fill_failed = true;
      }
    }
    if (scan_deletions)
      deletion_failed = !CleanupDeletedCopies(stop, deletion_failed);

    // A request during a scan stays pending until the next pass.
    std::unique_lock lock(recovery_mutex_);
    if (RecoveringFills() || deletion_failed)
      recovery_ready_.wait_for(lock, stop, kRecoveryRetryInterval, [] { return false; });
    else
      recovery_ready_.wait(lock, stop, [this] { return cleanup_requested_; });
    scan_deletions = deletion_failed || cleanup_requested_;
    cleanup_requested_ = false;
  }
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
