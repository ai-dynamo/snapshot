// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#include "node_cache.hpp"

#include <dirent.h>
#include <fcntl.h>
#include <limits.h>
#include <mntent.h>
#include <sys/statvfs.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>
#include <filesystem>
#include <iostream>
#include <limits>
#include <memory>
#include <set>
#include <stdexcept>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

#include "file_descriptor.hpp"
#include "transaction.hpp"
#include "transfer/filesystem/filesystem_storage.hpp"

namespace snapshot::pagebroker {
namespace fs = std::filesystem;

namespace {
// Holds fills in progress and temporary entries awaiting cleanup.
constexpr char kNodeCacheFillDirectory[] = ".fill";
constexpr char kNodeCacheDeleteDirectory[] = ".delete";
constexpr char kNodeCacheResetDirectory[] = ".reset";
constexpr const char* kPrivateDirectories[] = {
    kNodeCacheFillDirectory, kNodeCacheDeleteDirectory, kNodeCacheResetDirectory};
constexpr char kMountTable[] = "/proc/self/mounts";
constexpr char kManagedCopyMarker[] = ".snapshot-managed";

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

bool
ContainsPath(const Path& parent, const Path& path)
{
  const auto relative = path.lexically_relative(parent);
  return !relative.empty() && *relative.begin() != "..";
}

bool
Overlaps(const Path& root, const Path& other)
{
  return !other.empty() && (ContainsPath(root, other) || ContainsPath(other, root));
}

}  // namespace

// Read-only deployments may share paths. Only a dedicated tree permits bulk deletion.
NodeCache::NodeCache(const Path& root, const Path& store, const Path& staging)
    : root_(filesystem_storage::CanonicalPath(root)),
      dedicated_(root_.is_absolute() && root_ != root_.root_path() && root_ == root &&
          !Overlaps(root_, staging) && !Overlaps(root_, filesystem_storage::CanonicalPath(store)))
{
}

Path
NodeCache::FillDirectory(const std::string& artifact_uid, const std::string& transaction_id) const
{
  const auto component = artifact_uid + "." + transaction_id;
  errno = 0;
  const auto limit = pathconf(root_.c_str(), _PC_NAME_MAX);
  if (limit == -1 && errno != 0)
    throw std::system_error(errno, std::generic_category(), "query node cache filename limit");
  if (limit >= 0 && component.size() > static_cast<size_t>(limit))
    throw std::invalid_argument("node cache staging filename is too long");
  return root_ / kNodeCacheFillDirectory / component;
}

Path
NodeCache::CopyDirectory(const std::string& artifact_uid) const
{
  return root_ / kArtifactsDirectory / artifact_uid;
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
    filesystem_storage::ValidateArtifactIdentity(fill.artifact_uid(), source.container_name());
    if (!containers.insert(source.container_name()).second)
      throw std::invalid_argument("node cache fill has duplicate container names");
    if (source.artifact().storage().kind_case() != store_kind)
      throw std::invalid_argument("node cache fill requires sources of the same store kind");
  }
  return store_kind;
}

void
NodeCache::StageFill(PreparedFill prepared, const TransferEngine& engine,
    Transaction& transaction, const Path& fill_directory) const
{
  const auto cancellation = transaction.cancellation();
  cancellation.ThrowIfCancelled();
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
    source.publication.sync_files = true;
    engine.StageRestore(std::move(source.publication), container_root / source.container_name, cancellation);
    source.reader.reset();
  }
  cancellation.ThrowIfCancelled();
  // Publish the marker with the copy. After a lost Commit reply or a cache
  // object reset, the agent must distinguish our copies from manual ones.
  FileDescriptor marker(open((fill_directory / kManagedCopyMarker).c_str(),
      O_CREAT | O_EXCL | O_WRONLY | O_CLOEXEC, S_IRUSR));
  if (marker.get() < 0)
    throw std::system_error(errno, std::generic_category(), "mark managed node cache copy");
  cancellation.ThrowIfCancelled();
}

void
NodeCache::PublishFill(Transaction& transaction, const NodeCacheFillDescriptor& fill)
{
  const auto final_directory = CopyDirectory(fill.artifact_uid);
  filesystem_storage::EnsureDirectory(final_directory.parent_path(), fs::perms::owner_all);
  transaction.cancellation().ThrowIfCancelled();
  CheckNoDetachedCopy(fill.artifact_uid);
  transaction.cancellation().ThrowIfCancelled();
  transaction.RenameStaging(fill.fill_directory, final_directory);
}

namespace {
using Inspection = v1::InspectNodeCacheCopyComplete;
using CheckCancelled = std::function<void()>;
constexpr int kDirectoryFlags = O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC;
struct InvalidLayout {};

Inspection
InspectionResult(v1::NodeCacheCopyState state)
{
  Inspection result;
  result.set_state(state);
  return result;
}

int
Checked(int value, const char* operation)
{
  if (value < 0) {
    const int error = errno;
    throw std::system_error(error, std::generic_category(), operation);
  }
  return value;
}

FileDescriptor
OpenChild(int parent, const char* name)
{
  return FileDescriptor(Checked(openat(parent, name, kDirectoryFlags), "open node cache child"));
}

struct stat
StatEntry(int parent, const char* name)
{
  struct stat info {};
  Checked(fstatat(parent, name, &info, AT_SYMLINK_NOFOLLOW), "stat node cache entry");
  return info;
}

// Keep every lookup relative to the directory we opened without following links.
template <typename Visit>
void
VisitEntries(int parent, const CheckCancelled& check, Visit visit)
{
  const int fd = Checked(openat(parent, ".", kDirectoryFlags), "open node cache directory");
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

uint64_t
InspectContainers(int root, const std::string& uid, const CheckCancelled& check)
{
  const auto containers = OpenChild(root, kContainersDirectory);
  uint64_t total = 0;
  bool found = false;
  VisitEntries(containers.get(), check, [&](const char* name, const struct stat& info) {
    if (!S_ISDIR(info.st_mode))
      throw InvalidLayout{};
    try {
      filesystem_storage::ValidateArtifactIdentity(uid, name);
    } catch (const std::invalid_argument&) {
      throw InvalidLayout{};
    }
    found = true;
    CountFileBytes(OpenChild(containers.get(), name).get(), check, total);
  });
  if (!found)
    throw InvalidLayout{};
  check();
  return total;
}

FileDescriptor
OpenCacheRoot(const Path& root)
{
  const int fd = open(root.c_str(), kDirectoryFlags);
  if (fd < 0 && errno == ENOENT)
    throw TransferError(Failure::STORAGE_ERROR, "node cache root unavailable");
  return FileDescriptor(Checked(fd, "open node cache root"));
}

struct PublishedCopy {
  PublishedCopy(const Path& root, const std::string& uid)
      : artifacts(OpenChild(OpenCacheRoot(root).get(), kArtifactsDirectory)),
        directory(OpenChild(artifacts.get(), uid.c_str())) {}

  FileDescriptor artifacts;
  FileDescriptor directory;
};

Inspection
InspectPublishedCopy(const Path& root, const std::string& uid, const CheckCancelled& check)
{
  const PublishedCopy copy(root, uid);
  bool marked = false;
  try {
    // An unexpected entry can appear before the ownership marker.
    bool invalid_layout = false;
    VisitEntries(copy.directory.get(), check, [&](std::string_view entry, const struct stat& info) {
      if (entry == kManagedCopyMarker && S_ISREG(info.st_mode) && info.st_size == 0)
        marked = true;
      else if (entry != kContainersDirectory || !S_ISDIR(info.st_mode))
        invalid_layout = true;
    });
    if (!marked)
      return InspectionResult(v1::UNMANAGED);
    if (invalid_layout)
      throw InvalidLayout{};
    auto result = InspectionResult(v1::MANAGED);
    result.set_size_bytes(InspectContainers(copy.directory.get(), uid, check));
    return result;
  } catch (const std::system_error& error) {
    if (error.code() == std::errc::no_such_file_or_directory) {
      // If the copy itself vanished, let InspectCopy report ABSENT.
      StatEntry(copy.artifacts.get(), uid.c_str());
    } else if (error.code() != std::errc::not_a_directory && error.code() != std::errc::too_many_symbolic_link_levels) {
      throw;
    }
    if (marked)
      throw InvalidLayout{};
    return InspectionResult(v1::UNMANAGED);
  }
}

[[noreturn]] void
ReportInspectionFailure(const std::system_error& error)
{
  std::cerr << "PageBroker: " << error.what() << '\n';
  if (error.code() == std::errc::permission_denied || error.code() == std::errc::operation_not_permitted)
    throw TransferError(Failure::ACCESS_DENIED, "node cache inspection denied");
  throw TransferError(Failure::STORAGE_ERROR, "node cache inspection failed");
}
}  // namespace

v1::NodeCacheCopyState
NodeCache::ProbeCopy(const std::string& uid, const std::string& name)
{
  if (!enabled() || !IsSafePathComponent(uid))
    throw std::invalid_argument("invalid node cache probe");
  if (!name.empty())
    filesystem_storage::ValidateArtifactIdentity(uid, name);

  try {
    if (HasDetachedCopy(uid))
      return v1::DELETION_PENDING;
    const PublishedCopy copy(root_, uid);
    if (!name.empty()) {
      const auto containers = OpenChild(copy.directory.get(), kContainersDirectory);
      OpenChild(containers.get(), name.c_str());
    }
    return v1::PRESENT;
  } catch (const std::system_error& error) {
    if (error.code() == std::errc::no_such_file_or_directory)
      return v1::ABSENT;
    ReportInspectionFailure(error);
  }
}

v1::InspectNodeCacheCopyComplete
NodeCache::InspectCopy(const std::string& uid, const CheckCancelled& check)
{
  if (!enabled() || !IsSafePathComponent(uid))
    throw std::invalid_argument("invalid node cache inspection");
  check();
  try {
    if (HasDetachedCopy(uid))
      return InspectionResult(v1::DELETION_PENDING);
    check();
    return InspectPublishedCopy(root_, uid, check);
  } catch (const InvalidLayout&) {
    throw TransferError(Failure::ARTIFACT_CORRUPT, "invalid managed node cache copy layout");
  } catch (const std::system_error& error) {
    if (error.code() == std::errc::no_such_file_or_directory) {
      check();
      return InspectionResult(v1::ABSENT);
    }
    if (error.code() == std::errc::not_a_directory || error.code() == std::errc::too_many_symbolic_link_levels)
      return InspectionResult(v1::UNMANAGED);
    ReportInspectionFailure(error);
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
  CheckNoDetachedCopy(uid);
  const Path directory = CopyDirectory(uid);
  if (NodeCacheDirectoryExists(directory.parent_path()) && fs::exists(fs::symlink_status(directory)))
    throw TransferError(Failure::NODE_CACHE_COPY_EXISTS, "node cache copy already exists");
}

void
NodeCache::DeleteCopy(const std::string& artifact_uid)
{
  if (!IsSafePathComponent(artifact_uid))
    throw std::invalid_argument("invalid node cache artifact UID");
  const auto copy = CopyDirectory(artifact_uid);
  const auto detached = DetachedCopyPath(artifact_uid);
  const bool published = NodeCacheDirectoryExists(copy.parent_path()) && NodeCacheDirectoryExists(copy);
  const bool pending = HasDetachedCopy(artifact_uid);
  if (!published && !pending)
    return;
  if (published && pending)
    throw TransferError(Failure::STORAGE_ERROR, "published and detached node cache copies conflict");
  if (published) {
    filesystem_storage::EnsureDirectory(detached.parent_path(), fs::perms::owner_all);
    filesystem_storage::RenameWithoutOverwrite(copy, detached);
  }
  filesystem_storage::RemoveStaging(detached);
}

namespace {
// The mount itself can be a volume. A nested bind mount could expose store
// files to recursive removal, even on the same filesystem.
void
CheckCacheMounts(const Path& root)
{
  std::unique_ptr<FILE, decltype(&endmntent)> mounts(setmntent(kMountTable, "r"), endmntent);
  if (!mounts)
    throw std::system_error(errno, std::generic_category(), "open mount table");
  struct mntent mount {};
  // Allow for escaped path characters in the mount table.
  constexpr size_t kMountEntryBytes = 4 * PATH_MAX;
  char buffer[kMountEntryBytes];
  while (getmntent_r(mounts.get(), &mount, buffer, sizeof(buffer))) {
    const Path target(mount.mnt_dir);
    if (target != root && ContainsPath(root, target))
      throw TransferError(Failure::STORAGE_ERROR, "nested mount in node cache");
  }
  if (!feof(mounts.get()) || ferror(mounts.get()))
    throw TransferError(Failure::STORAGE_ERROR, "read mount table for node cache");
}

enum class Cleanup { Startup, Reset };

// Startup can leave failed work for a later retry. Reset must clear all
// private work before detaching the published copies.
void
ClearPrivateDirectories(const Path& root, Cleanup cleanup)
{
  struct statvfs info {};
  if (statvfs(root.c_str(), &info) < 0)
    throw std::system_error(errno, std::generic_category(), "check node cache mount");
  if (info.f_flag & ST_RDONLY) {
    if (cleanup == Cleanup::Startup)
      return;
    throw TransferError(Failure::STORAGE_ERROR, "node cache is read-only");
  }
  CheckCacheMounts(root);
  for (const auto* name : kPrivateDirectories) {
    const auto directory = root / name;
    try {
      if (NodeCacheDirectoryExists(directory))
        filesystem_storage::RemoveStaging(directory);
    } catch (const std::exception& error) {
      if (cleanup == Cleanup::Reset)
        throw;
      std::cerr << "PageBroker: clear node cache directory " << directory << ": " << error.what() << '\n';
    }
  }
}
}  // namespace

void
NodeCache::Reset() const
{
  if (!dedicated_ || !NodeCacheDirectoryExists(root_))
    throw std::invalid_argument("a dedicated node cache root is required");
  ClearPrivateDirectories(root_, Cleanup::Reset);
  const auto published = root_ / kArtifactsDirectory;
  if (NodeCacheDirectoryExists(published)) {
    const auto detached = root_ / kNodeCacheResetDirectory;
    filesystem_storage::RenameWithoutOverwrite(published, detached);
    filesystem_storage::RemoveStaging(detached);
  }
}

void
NodeCache::CleanupOnStartup() const
{
  if (!dedicated_)
    return;
  try {
    ClearPrivateDirectories(root_, Cleanup::Startup);
  } catch (const std::exception& error) {
    std::cerr << "PageBroker: check node cache mount " << root_ << ": " << error.what() << '\n';
  }
}

std::string
NodeCache::CopyUidOf(const StorageBackend& source) const
{
  if (root_.empty() || !source.has_filesystem())
    return {};
  const Path artifacts_root = root_ / kArtifactsDirectory;
  const Path source_path = Path(source.filesystem().directory()).lexically_normal();
  const bool contains_cache = ContainsPath(source_path, root_);
  const bool is_artifacts_root = source_path == artifacts_root;
  const auto is_private_work = [&](const Path& directory) {
    return source_path == directory || filesystem_storage::IsWithinRoot(source, directory);
  };
  if (contains_cache || is_artifacts_root || is_private_work(root_ / kNodeCacheFillDirectory) ||
      is_private_work(root_ / kNodeCacheDeleteDirectory) || is_private_work(root_ / kNodeCacheResetDirectory))
    throw TransferError(Failure::ACCESS_DENIED, "source spans node cache work or multiple copies");
  if (!filesystem_storage::IsWithinRoot(source, artifacts_root))
    return {};
  const auto relative = source_path.lexically_relative(artifacts_root);
  return relative.begin()->string();
}

}  // namespace snapshot::pagebroker
