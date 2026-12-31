// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#include "tests/broker_transfer_fixture.hpp"

#include <sys/stat.h>
#include <sys/statvfs.h>
#include <cerrno>
#include <optional>

#include <functional>
#include <utility>

namespace {
// Interrupt transaction directory creation without changing production code. Each
// worker owns its hook; unrelated filesystem operations remain unchanged.
thread_local std::function<void(const char*)> mkdir_hook;
thread_local std::function<void(snapshot::pagebroker::test::CacheIo, const snapshot::pagebroker::Path&)> cache_io_hook;
thread_local std::function<void(const snapshot::pagebroker::Path&)> remove_staging_hook;
std::mutex process_remove_mutex;
std::function<void(const snapshot::pagebroker::Path&)> process_remove_hook;
thread_local std::function<int(int)> fsync_hook;
struct StatvfsOverride {
  snapshot::pagebroker::Path path;
  uintmax_t available;
  int error;
  unsigned long flags;
};
thread_local std::optional<StatvfsOverride> statvfs_override;
}  // namespace

extern "C" int __real_mkdir(const char*, mode_t);
extern "C" int __wrap_mkdir(const char* path, mode_t mode)
{
  const int result = __real_mkdir(path, mode);
  if (result == 0 && mkdir_hook)
    mkdir_hook(path);
  return result;
}

extern "C" int __real_statvfs(const char*, struct statvfs*);
extern "C" int __wrap_statvfs(const char* path, struct statvfs* result)
{
  if (!statvfs_override || statvfs_override->path != path)
    return __real_statvfs(path, result);
  if (statvfs_override->error) {
    errno = statvfs_override->error;
    return -1;
  }
  *result = {};
  result->f_flag = statvfs_override->flags;
  result->f_frsize = 1;
  result->f_bavail = statvfs_override->available;
  return 0;
}

// Symbol read from broker.o with nm; only the unit test binary wraps this call.
extern "C" void __real__ZN8snapshot10pagebroker18filesystem_storage13RemoveStagingERKNSt10filesystem7__cxx114pathE(
    const snapshot::pagebroker::Path&);
extern "C" void __wrap__ZN8snapshot10pagebroker18filesystem_storage13RemoveStagingERKNSt10filesystem7__cxx114pathE(
    const snapshot::pagebroker::Path& path)
{
  if (remove_staging_hook) {
    remove_staging_hook(path);
  } else {
    std::function<void(const snapshot::pagebroker::Path&)> hook;
    {
      std::lock_guard lock(process_remove_mutex);
      hook = process_remove_hook;
    }
    if (hook)
      hook(path);
  }
  __real__ZN8snapshot10pagebroker18filesystem_storage13RemoveStagingERKNSt10filesystem7__cxx114pathE(path);
}

extern "C" int __real_renameat2(int, const char*, int, const char*, unsigned);
extern "C" int __wrap_renameat2(int from_fd, const char* from, int to_fd, const char* to, unsigned flags)
{
  if (cache_io_hook)
    cache_io_hook(snapshot::pagebroker::test::CacheIo::Rename, to);
  return __real_renameat2(from_fd, from, to_fd, to, flags);
}
extern "C" int __real_fsync(int);
extern "C" int __wrap_fsync(int fd)
{
  if (cache_io_hook)
    cache_io_hook(snapshot::pagebroker::test::CacheIo::Sync, {});
  if (fsync_hook) {
    if (const int error = fsync_hook(fd)) {
      errno = error;
      return -1;
    }
  }
  return __real_fsync(fd);
}
extern "C" std::filesystem::file_status __real__ZNSt10filesystem14symlink_statusERKNS_7__cxx114pathE(const snapshot::pagebroker::Path&);
extern "C" std::filesystem::file_status __wrap__ZNSt10filesystem14symlink_statusERKNS_7__cxx114pathE(const snapshot::pagebroker::Path& path)
{
  if (cache_io_hook)
    cache_io_hook(snapshot::pagebroker::test::CacheIo::Status, path);
  return __real__ZNSt10filesystem14symlink_statusERKNS_7__cxx114pathE(path);
}

namespace snapshot::pagebroker::test {
ScopedCacheIoHook::ScopedCacheIoHook(std::function<void(CacheIo, const Path&)> hook)
{
  cache_io_hook = std::move(hook);
}
ScopedCacheIoHook::~ScopedCacheIoHook() { cache_io_hook = {}; }

ScopedFsyncHook::ScopedFsyncHook(std::function<int(int)> hook) { fsync_hook = std::move(hook); }
ScopedFsyncHook::~ScopedFsyncHook() { fsync_hook = {}; }

ScopedStatvfsHook::ScopedStatvfsHook(Path path, uintmax_t available, int error, unsigned long flags)
{
  statvfs_override = StatvfsOverride{std::move(path), available, error, flags};
}
ScopedStatvfsHook::~ScopedStatvfsHook() { statvfs_override.reset(); }

ScopedRemoveStagingHook::ScopedRemoveStagingHook(std::function<void(const Path&)> hook)
{
  remove_staging_hook = std::move(hook);
}
ScopedRemoveStagingHook::~ScopedRemoveStagingHook() { remove_staging_hook = {}; }

ScopedProcessRemoveStagingHook::ScopedProcessRemoveStagingHook(std::function<void(const Path&)> hook)
{
  std::lock_guard lock(process_remove_mutex);
  process_remove_hook = std::move(hook);
}
ScopedProcessRemoveStagingHook::~ScopedProcessRemoveStagingHook()
{
  std::lock_guard lock(process_remove_mutex);
  process_remove_hook = {};
}

ScopedMkdirHook::ScopedMkdirHook(std::function<void(const char*)> hook)
{
  mkdir_hook = std::move(hook);
}

ScopedMkdirHook::~ScopedMkdirHook()
{
  mkdir_hook = {};
}
}  // namespace snapshot::pagebroker::test
