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
#include <limits>
#include <string_view>
#include <system_error>
#include <vector>

#include "transfer/filesystem/filesystem_storage.hpp"

namespace snapshot::pagebroker {
namespace {
using Inspection = v1::InspectNodeCacheCopyComplete;
using CheckCancelled = std::function<void()>;
constexpr int kDirectoryFlags = O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC;
constexpr int kManifestSeals = F_SEAL_WRITE | F_SEAL_GROW | F_SEAL_SHRINK | F_SEAL_SEAL;

struct InvalidLayout {};

Inspection
Result(Inspection::State state)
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
Entry(int parent, const char* name)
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
      visit(entry->d_name, Entry(parent, entry->d_name));
  }
}

void
CountFiles(int parent, const CheckCancelled& check, uint64_t& total)
{
  VisitEntries(parent, check, [&](const char* name, const struct stat& info) {
    if (S_ISDIR(info.st_mode)) {
      CountFiles(OpenChild(parent, name).get(), check, total);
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
    for (ssize_t offset = 0; offset < count;) {
      const auto written = write(output, buffer.data() + offset, count - offset);
      if (written < 0 && errno == EINTR)
        continue;
      if (written <= 0)
        throw std::system_error(written ? errno : EIO, std::generic_category(), "copy node cache manifest");
      offset += written;
    }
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
  auto result = Result(Inspection::MANAGED);
  uint64_t total = 0;
  for (const auto& name : names) {
    check();
    const auto container = OpenChild(containers.get(), name.c_str());
    CountFiles(container.get(), check, total);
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
  NodeCacheCopyAccess reader(access_state_, uid, NodeCacheCopyAccess::Operation::Read);
  check();
  try {
    const bool removing = HasDetachedCopy(uid);
    check();
    if (removing)
      return Result(Inspection::REMOVING);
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
      return Result(Inspection::PRESENT);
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
        return Result(Inspection::UNMANAGED);
      return InspectContainers(copy.get(), uid, manifests, check);
    } catch (const std::system_error& error) {
      if (error.code() != std::errc::no_such_file_or_directory)
        throw;
      Entry(artifacts.get(), uid.c_str());
      return Result(Inspection::UNMANAGED);
    }
  } catch (const InvalidLayout&) {
    return Result(Inspection::UNMANAGED);
  } catch (const std::system_error& error) {
    if (error.code() == std::errc::no_such_file_or_directory) {
      check();
      return Result(Inspection::ABSENT);
    }
    if (!request.presence_only() && (error.code() == std::errc::not_a_directory ||
        error.code() == std::errc::too_many_symbolic_link_levels))
      return Result(Inspection::UNMANAGED);
    if (error.code() == std::errc::permission_denied || error.code() == std::errc::operation_not_permitted)
      throw TransferError(Failure::ACCESS_DENIED, "node cache inspection denied");
    throw TransferError(Failure::STORAGE_ERROR, "node cache inspection failed");
  }
}
}  // namespace snapshot::pagebroker
