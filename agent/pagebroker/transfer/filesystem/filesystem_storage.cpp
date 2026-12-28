// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#include "filesystem_storage.hpp"

#include <fcntl.h>
#include <sys/sendfile.h>
#include <sys/stat.h>
#include <sys/statvfs.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstddef>
#include <cstdio>
#include <filesystem>
#include <random>
#include <stdexcept>
#include <string>
#include <system_error>
#include <utility>
#include <vector>

#include <nlohmann/json.hpp>

#include "transfer/engine/transfer_engine.hpp"
#include "gpu/storage_manifest.hpp"
#include "utils/file_io.hpp"

namespace snapshot::pagebroker::filesystem_storage {
namespace fs = std::filesystem;
namespace {
constexpr std::size_t kMaxArtifactUidBytes = 256;
constexpr std::size_t kMaxContainerNameBytes = 63;
// Bytes that one sendfile call copies before the next cancellation check. A
// cancelled copy stops after at most one chunk; a larger chunk needs fewer calls.
constexpr std::size_t kSendfileChunkBytes = 64 * 1024 * 1024;

// Creates a file that does not exist and syncs its bytes. Returns false when
// the name exists. A failed write removes the partial file.
bool
CreateFileExclusive(int directory, const char* name, const std::string& bytes)
{
  FileDescriptor file(openat(directory, name, O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC, 0644));
  if (file.get() < 0) {
    if (errno == EEXIST)
      return false;
    throw std::system_error(errno, std::generic_category(), "create origin file");
  }
  errno = 0;
  if (!utils::WriteAll(file.get(), bytes) || fsync(file.get()) != 0) {
    const int error = errno == 0 ? EIO : errno;
    unlinkat(directory, name, 0);
    throw std::system_error(error, std::generic_category(), "write origin file");
  }
  return true;
}

bool
IsPathWithinStorageRoot(const Path& path, const Path& relative)
{
  if (!path.is_absolute() || path.lexically_normal() != path)
    return false;
  return IsSafeRelativePath(relative);
}

void
ValidateSourceRoot(const Path& source)
{
  if (source.empty() || source.native().find('\0') != std::string::npos)
    throw std::invalid_argument("checkpoint source must be a directory path");
  // Check before any canonicalization, including a root with a trailing slash.
  Path prefix;
  for (const auto& component : fs::absolute(source)) {
    prefix /= component;
    if (fs::is_symlink(fs::symlink_status(prefix)))
      throw std::invalid_argument("checkpoint source contains a symlink");
  }
  if (!fs::is_directory(fs::symlink_status(source)))
    throw std::invalid_argument("checkpoint source must be a directory");
}

Path
StoragePath(const StorageBackend& storage, const Path& storage_root, const char* label)
{
  if (!storage.has_filesystem() || storage.filesystem().directory().empty())
    throw std::invalid_argument(std::string("filesystem ") + label + " is required");
  const Path path(storage.filesystem().directory());
  const Path relative = path.lexically_relative(storage_root);
  if (!IsPathWithinStorageRoot(path, relative))
    throw std::invalid_argument(std::string(label) + " must be within storage root");

  Path component = storage_root;
  for (const auto& part : relative) {
    component /= part;
    if (fs::is_symlink(component))
      throw std::invalid_argument(std::string(label) + " contains symlink");
  }
  return path;
}

Path
PartialPath(const Path& destination)
{
  Path partial = destination;
  partial += ".pagebroker-partial";
  return partial;
}

void
CheckPublicationConflict(const Path& destination)
{
  // The partial belongs to another publisher, including when it is a dangling link.
  if (fs::exists(fs::symlink_status(PartialPath(destination))))
    throw TransferError(Failure::TRANSACTION_CONFLICT, "checkpoint destination conflicts");
}

Path
PreviousPath(const Path& destination)
{
  Path previous = destination;
  previous += ".pagebroker-previous";
  return previous;
}

class RestorePreviousOnFailure {
 public:
  RestorePreviousOnFailure(const Path& previous, const Path& published) : previous_(previous), published_(published) {}

  ~RestorePreviousOnFailure()
  {
    if (!cancelled_) {
      std::error_code error;
      fs::rename(previous_, published_, error);
    }
  }

  void Cancel() { cancelled_ = true; }

 private:
  const Path& previous_;
  const Path& published_;
  bool cancelled_ = false;
};

void
ReplaceDirectory(const Path& from, const Path& to)
{
  if (!fs::exists(to)) {
    fs::rename(from, to);
    return;
  }
  const Path previous = PreviousPath(to);
  fs::rename(to, previous);
  RestorePreviousOnFailure restore_previous(previous, to);
  fs::rename(from, to);
  restore_previous.Cancel();
  std::error_code cleanup_error;
  fs::remove_all(previous, cleanup_error);
}
}  // namespace

Path
CanonicalPath(const Path& path)
{
  return path.empty() ? Path{} : fs::weakly_canonical(path);
}

// A failed query is a storage error, not a full disk.
uintmax_t
AvailableBytes(const Path& filesystem)
{
  struct statvfs stat {};
  if (statvfs(filesystem.c_str(), &stat) != 0)
    throw std::system_error(errno, std::generic_category(), "query filesystem disk space");
  return uintmax_t(stat.f_bavail) * stat.f_frsize;
}

void
ValidateArtifactIdentity(std::string_view uid, std::string_view container)
{
  if (uid.empty() || uid.size() > kMaxArtifactUidBytes || uid == "." || uid == ".." ||
      uid.find_first_of("/\\") != uid.npos)
    throw std::invalid_argument("invalid artifact UID");
  try {
    (void)nlohmann::json(std::string(uid)).dump(); // Validate UTF-8 before decoding below.
  }
  catch (const nlohmann::json::type_error&) {
    throw std::invalid_argument("invalid artifact UID");
  }
  // Match the Go identity contract's Unicode whitespace and control exclusions.
  for (std::size_t i = 0; i < uid.size();) {
    auto code = static_cast<unsigned char>(uid[i++]);
    unsigned point = code;
    if (code >= 0xc0) {
      const unsigned continuation = code < 0xe0 ? 1 : code < 0xf0 ? 2 : 3;
      point = code & (0x7f >> (continuation + 1));
      for (unsigned n = 0; n < continuation; ++n)
        point = (point << 6) | (static_cast<unsigned char>(uid[i++]) & 0x3f);
    }
    if (point <= 0x20 || (point >= 0x7f && point <= 0xa0) || point == 0x1680 ||
        (point >= 0x2000 && point <= 0x200a) || point == 0x2028 || point == 0x2029 ||
        point == 0x202f || point == 0x205f || point == 0x3000)
      throw std::invalid_argument("invalid artifact UID");
  }
  auto alnum = [](char c) { return (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9'); };
  if (container.empty() || container.size() > kMaxContainerNameBytes ||
      !alnum(container.front()) || !alnum(container.back()) ||
      !std::all_of(container.begin(), container.end(), [&](char c) { return alnum(c) || c == '-'; }))
    throw std::invalid_argument("invalid artifact container name");
}

bool
IsWithinRoot(const StorageBackend& storage, const Path& root)
{
  if (root.empty() || !storage.has_filesystem())
    return false;
  const Path path(storage.filesystem().directory());
  return IsPathWithinStorageRoot(path, path.lexically_relative(root));
}

Path
SourcePath(const StorageBackend& source, const Path& storage_root)
{
  const Path path = StoragePath(source, storage_root, "source");
  if (!fs::is_directory(path))
    throw std::invalid_argument("source must be a storage directory");
  return path;
}

PublishedArtifact
ResolveArtifactTarget(const ArtifactTarget& target)
{
  const auto& identity = target.artifact();
  if (target.store_id().empty())
    throw std::invalid_argument("artifact target requires a store ID");
  ValidateArtifactIdentity(identity.artifact_uid(), identity.container_name());
  PublishedArtifact artifact;
  artifact.set_store_id(target.store_id());
  artifact.set_artifact_handle(std::string(kArtifactsDirectory) + "/" + identity.artifact_uid() + "/" +
      kContainersDirectory + "/" + identity.container_name());
  *artifact.mutable_storage() = target.storage();
  return artifact;
}

StorageBackend
ArtifactDirectory(const PublishedArtifact& artifact)
{
  if (artifact.store_id().empty())
    throw std::invalid_argument("artifact requires a store ID and a handle");
  const Path handle(artifact.artifact_handle());
  std::vector<std::string> components;
  for (const auto& component : handle)
    components.push_back(component.string());
  if (!IsSafeRelativePath(handle) || components.size() != 4 || components[0] != kArtifactsDirectory ||
      components[2] != kContainersDirectory)
    throw std::invalid_argument("artifact handle does not name a publication in a filesystem store");
  ValidateArtifactIdentity(components[1], components[3]);
  const Path store(artifact.storage().filesystem().directory());
  if (!store.is_absolute())
    throw std::invalid_argument("filesystem store requires an absolute directory");
  StorageBackend directory;
  directory.mutable_filesystem()->set_directory((store / handle).string());
  return directory;
}

void
RequirePublished(const StorageBackend& directory, const Path& storage_root)
{
  const Path path = StoragePath(directory, storage_root, "publication");
  std::error_code error;
  // The link itself is examined, so a dangling link is an entry and not absence.
  const auto status = fs::symlink_status(path / kManifestName, error);
  if (status.type() == fs::file_type::not_found)
    throw TransferError(Failure::ARTIFACT_NOT_FOUND, "publication not found");
  if (error)
    throw TransferError(Failure::STORAGE_ERROR, ("cannot read the manifest of the publication: " + error.message()).c_str());
  if (!fs::is_regular_file(status))
    throw TransferError(Failure::STORAGE_ERROR, "the manifest of the publication is not a regular file");
}

Path
DestinationPath(const StorageBackend& destination, const Path& storage_root)
{
  return StoragePath(destination, storage_root, "destination");
}

void
WriteOriginIfAbsent(const StorageBackend& destination, const Path& storage_root, const std::string& origin)
{
  if (origin.empty())
    return;
  const Path published = DestinationPath(destination, storage_root);
  const Path containers = published.parent_path();
  const Path directory = containers.parent_path();
  if (published.filename().empty() || containers.filename() != kContainersDirectory ||
      directory.filename().empty() || directory.parent_path().filename() != kArtifactsDirectory)
    throw std::invalid_argument("origin destination must name a publication in an artifact directory");
  fs::create_directories(directory);
  const FileDescriptor descriptor(open(directory.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW));
  if (descriptor.get() < 0)
    throw std::system_error(errno, std::generic_category(), "open artifact directory");
  const int fd = descriptor.get();

  struct stat existing {};
  if (fstatat(fd, kOriginName, &existing, AT_SYMLINK_NOFOLLOW) == 0) {
    // Cleanup reads only a regular file, so any other entry would block it.
    if (!S_ISREG(existing.st_mode))
      throw TransferError(Failure::STORAGE_ERROR, "the origin record of the artifact directory is not a regular file");
    return;
  }
  if (errno != ENOENT)
    throw std::system_error(errno, std::generic_category(), "check origin file");

  // Write a private name first and rename it, so no reader sees a partial record.
  // The agent and the operator derive the same bytes for one content UID, so a
  // writer that replaces the record of another leaves its content unchanged.
  std::random_device entropy;
  const std::string temporary = std::string(kOriginName) + "." + std::to_string(entropy()) + std::to_string(entropy());
  if (!CreateFileExclusive(fd, temporary.c_str(), origin))
    throw std::system_error(EEXIST, std::generic_category(), "create origin file");
  if (renameat(fd, temporary.c_str(), fd, kOriginName) != 0) {
    const int error = errno;
    unlinkat(fd, temporary.c_str(), 0);
    throw std::system_error(error, std::generic_category(), "publish origin file");
  }
}

namespace {
// The caller decides whether an existing entry is acceptable.
bool
CreateDirectory(const Path& directory, fs::perms permissions)
{
  if (mkdir(directory.c_str(), static_cast<mode_t>(permissions)) == 0)
    return true;
  const int error = errno;
  if (error == EEXIST)
    return false;
  throw std::system_error(error, std::generic_category(), "create directory");
}
}  // namespace

void
EnsureDirectory(const Path& directory, fs::perms permissions)
{
  if (!CreateDirectory(directory, permissions) && !fs::is_directory(fs::symlink_status(directory)))
    throw TransferError(Failure::STORAGE_ERROR, "expected a directory");
}

void
CreateDirectoryExclusive(const Path& directory, fs::perms permissions)
{
  if (!CreateDirectory(directory, permissions))
    throw TransferError(Failure::TRANSACTION_CONFLICT, "transaction directory already exists");
}

void
RemoveStaging(const Path& directory)
{
  // Restore directory access before cleanup, including after a restart.
  // Only chmod directories; files may have hard-linked aliases.
  const auto options = fs::perm_options::replace | fs::perm_options::nofollow;
  if (fs::is_directory(fs::symlink_status(directory))) {
    fs::permissions(directory, fs::perms::owner_all, options);
    for (const auto& entry : fs::recursive_directory_iterator(directory)) {
      if (fs::is_directory(entry.symlink_status()))
        fs::permissions(entry.path(), fs::perms::owner_all, options);
    }
  }
  fs::remove_all(directory);
}

void
SyncFilesystem(const Path& directory)
{
  const auto descriptor = OpenDirectory(directory);
  if (syncfs(descriptor.get()) != 0)
    throw std::system_error(errno, std::generic_category(), "sync publication filesystem");
}

void
RenameWithoutOverwrite(const Path& from, const Path& to)
{
  if (renameat2(AT_FDCWD, from.c_str(), AT_FDCWD, to.c_str(), RENAME_NOREPLACE) == 0)
    return;
  const int error = errno;
  if (error == EEXIST)
    throw TransferError(Failure::TRANSACTION_CONFLICT, "publication destination already exists");
  throw std::system_error(error, std::generic_category(), "rename publication");
}

namespace {
fs::perms
CheckCopySource(const CheckpointFile& file, int descriptor)
{
  struct stat status {};
  if (fstat(descriptor, &status) != 0)
    throw std::system_error(errno, std::generic_category(), "stat publication source");
  if (!S_ISREG(status.st_mode) || status.st_size < 0 || static_cast<uintmax_t>(status.st_size) != file.size_bytes)
    throw TransferError(Failure::ARTIFACT_CORRUPT, "publication source does not match its inventoried size");
  return static_cast<fs::perms>(status.st_mode) & fs::perms::mask;
}

void
CopyAndVerifyFile(const CheckpointFile& file, const Path& destination, const Cancellation& cancellation)
{
  const FileDescriptor source_fd(open(file.source_locator.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK));
  if (source_fd.get() < 0)
    throw std::system_error(errno, std::generic_category(), "open publication file");
  const auto source_permissions = CheckCopySource(file, source_fd.get());
  cancellation.ThrowIfCancelled();
  const FileDescriptor destination_fd(open(destination.c_str(), O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0600));
  if (destination_fd.get() < 0)
    throw std::system_error(errno, std::generic_category(), "create publication file");

  uintmax_t remaining = file.size_bytes;
  while (remaining > 0) {
    cancellation.ThrowIfCancelled();
    const auto chunk = static_cast<size_t>(std::min(remaining, uintmax_t{kSendfileChunkBytes}));
    const auto count = sendfile(destination_fd.get(), source_fd.get(), nullptr, chunk);
    if (count < 0) {
      if (errno == EINTR)
        continue;
      throw std::system_error(errno, std::generic_category(), "copy publication file");
    }
    if (count == 0)
      throw TransferError(Failure::ARTIFACT_CORRUPT, "publication source ended before its inventoried size");
    remaining -= static_cast<uintmax_t>(count);
  }
  // Also check empty files and changes made while copying. Never publish a
  // source that grew after admission or a short local copy.
  CheckCopySource(file, source_fd.get());
  struct stat status {};
  if (fstat(destination_fd.get(), &status) != 0)
    throw std::system_error(errno, std::generic_category(), "stat publication copy");
  if (status.st_size < 0 || static_cast<uintmax_t>(status.st_size) != file.size_bytes)
    throw TransferError(Failure::STORAGE_ERROR, "publication copy does not match its inventoried size");
  cancellation.ThrowIfCancelled();
  const auto permissions = file.permissions == fs::perms::unknown ? source_permissions : file.permissions;
  if (fchmod(destination_fd.get(), static_cast<mode_t>(permissions)) != 0)
    throw std::system_error(errno, std::generic_category(), "set publication file permissions");
}
}  // namespace

void
StageRestore(const CheckpointInventory& inventory, const Path& destination, Cancellation cancellation)
{
  cancellation.ThrowIfCancelled();
  for (const auto& directory : inventory.directories) {
    if (!IsSafeRelativePath(directory.relative_path))
      throw std::invalid_argument("invalid restore directory");
  }
  for (const auto& file : inventory.files) {
    if (!IsSafeRelativePath(file.relative_path))
      throw std::invalid_argument("invalid restore file");
  }
  fs::create_directory(destination);
  for (const auto& directory : inventory.directories) {
    cancellation.ThrowIfCancelled();
    fs::create_directory(destination / directory.relative_path);
  }
  for (const auto& file : inventory.files) {
    cancellation.ThrowIfCancelled();
    CopyAndVerifyFile(file, destination / file.relative_path, cancellation);
  }
  // Apply directory modes only after all children have been populated.
  for (auto directory = inventory.directories.rbegin(); directory != inventory.directories.rend(); ++directory) {
    cancellation.ThrowIfCancelled();
    if (directory->permissions != fs::perms::unknown)
      fs::permissions(destination / directory->relative_path, directory->permissions);
  }
  cancellation.ThrowIfCancelled();
  if (inventory.root_permissions != fs::perms::unknown)
    fs::permissions(destination, inventory.root_permissions);
  cancellation.ThrowIfCancelled();
}

namespace {
CheckpointInventory
BuildInventory(const Path& source, Cancellation cancellation, std::size_t limit, bool cpu_restore)
{
  cancellation.ThrowIfCancelled();
  ValidateSourceRoot(source);
  CheckpointInventory inventory;
  inventory.root_permissions = fs::symlink_status(source).permissions();
  for (auto it = fs::recursive_directory_iterator(source); it != fs::recursive_directory_iterator(); ++it) {
    const auto& entry = *it;
    cancellation.ThrowIfCancelled();
    if (inventory.files.size() + inventory.directories.size() >= limit)
      throw std::invalid_argument("checkpoint exceeds entry limit");
    const auto status = entry.symlink_status();
    if (fs::is_symlink(status))
      throw std::invalid_argument("checkpoint contains symlink");
    // The GPU engine reads its payload separately from CPU restore staging.
    if (cpu_restore && entry.path() == source / gpu::kDataDirectory) {
      it.disable_recursion_pending();
      continue;
    }

    const Path relative = entry.path().lexically_relative(source);
    if (!IsSafeRelativePath(relative))
      throw std::runtime_error("checkpoint contains invalid path");
    if (fs::is_directory(status)) {
      inventory.directories.push_back(CheckpointDirectory{relative, status.permissions()});
      continue;
    }
    if (!fs::is_regular_file(status))
      throw std::runtime_error("checkpoint contains unsupported file type");

    inventory.files.push_back(
        CheckpointFile{entry.path().string(), relative, entry.file_size(), status.permissions()});
  }
  // Lexicographic path ordering is deterministic and puts parents first.
  std::sort(inventory.directories.begin(), inventory.directories.end(), [](const auto& a, const auto& b) {
    return a.relative_path < b.relative_path;
  });
  std::sort(inventory.files.begin(), inventory.files.end(), [](const auto& a, const auto& b) {
    return a.relative_path < b.relative_path;
  });
  return inventory;
}
}  // namespace

namespace {
// The inventory of a metadata read: the manifest alone, with no walk of the tree.
CheckpointInventory
BuildManifestInventory(const Path& source)
{
  ValidateSourceRoot(source);
  const Path manifest = source / kManifestName;
  const auto status = fs::symlink_status(manifest);
  if (!fs::exists(status))
    throw TransferError(Failure::ARTIFACT_NOT_FOUND, "publication has no manifest.yaml");
  if (!fs::is_regular_file(status))
    throw TransferError(Failure::STORAGE_ERROR, "the manifest of the publication is not a regular file");
  CheckpointInventory inventory;
  inventory.root_permissions = fs::symlink_status(source).permissions();
  inventory.files.push_back(CheckpointFile{manifest.string(), kManifestName, fs::file_size(manifest), status.permissions()});
  return inventory;
}
}  // namespace

CheckpointInventory
BuildCheckpointInventory(const Path& source, Cancellation cancellation, std::size_t limit)
{
  return BuildInventory(source, cancellation, limit, false);
}

CheckpointInventory
BuildCpuRestoreInventory(const Path& source, Cancellation cancellation)
{
  return BuildInventory(source, cancellation, std::numeric_limits<std::size_t>::max(), true);
}

FileDescriptor
OpenDirectory(const Path& directory)
{
  FileDescriptor descriptor(open(directory.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW));
  if (descriptor.get() < 0)
    throw std::system_error(errno, std::generic_category(), "open artifact directory");
  return descriptor;
}

PreparedRestore
PrepareRestore(const StorageBackend& source, const Path& storage_root, TransferMode mode, Cancellation cancellation,
    InventoryScope scope)
{
  cancellation.ThrowIfCancelled();
  PreparedRestore prepared;
  prepared.mode = mode;
  prepared.local_source = SourcePath(source, storage_root);
  prepared.source = OpenDirectory(prepared.local_source);
  if (mode == TransferMode::Direct)
    return prepared;
  switch (scope) {
    case InventoryScope::Manifest:
      prepared.inventory = BuildManifestInventory(prepared.local_source);
      break;
    case InventoryScope::Restore:
      prepared.inventory = BuildCpuRestoreInventory(prepared.local_source, cancellation);
      break;
    case InventoryScope::FullPublication:
      prepared.inventory = BuildCheckpointInventory(prepared.local_source, cancellation);
      break;
  }
  return prepared;
}

RestoreAccess
CompleteRestore(PreparedRestore preparation, const Path& destination)
{
  if (preparation.mode == TransferMode::Direct)
    return {std::move(preparation.local_source), {}, std::move(preparation.source)};
  if (preparation.source.get() < 0)
    preparation.source = OpenDirectory(destination);
  return {destination, destination, std::move(preparation.source)};
}

Path
PrepareCheckpoint(const StorageBackend& destination, const Path& storage_root,
    const Path& staging_directory, const std::string& transaction_id, TransferMode mode)
{
  const Path published = DestinationPath(destination, storage_root);
  if (mode == TransferMode::Staged)
    return staging_directory;
  if (!IsSafePathComponent(transaction_id))
    throw std::invalid_argument("invalid transaction path component");
  return Path(published.string() + ".pagebroker-tx-" + transaction_id);
}

void
PublishCheckpoint(const Path& source, const StorageBackend& destination, const Path& storage_root,
    const CheckpointInventory& inventory, TransferMode mode, Cancellation cancellation)
{
  cancellation.ThrowIfCancelled();
  const Path published = DestinationPath(destination, storage_root);
  CheckPublicationConflict(published);
  if (mode == TransferMode::Direct) {
    // Direct output is beside its destination, so publication preserves file inodes.
    ReplaceDirectory(source, published);
    return;
  }
  const Path partial = PartialPath(published);
  fs::create_directories(published.parent_path());
  if (!fs::create_directory(partial))
    throw TransferError(Failure::TRANSACTION_CONFLICT, "checkpoint destination conflicts");
  try {
    StageRestore(inventory, partial, cancellation);
    cancellation.ThrowIfCancelled();
    ReplaceDirectory(partial, published);
  }
  catch (...) {
    try {
      RemoveStaging(partial);
    } catch (...) {
      // Cleanup must not replace the original publication failure.
    }
    throw;
  }
}
}  // namespace snapshot::pagebroker::filesystem_storage
