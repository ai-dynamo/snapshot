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
thread_local std::function<int(int)> fsync_hook;
struct StatvfsOverride {
  snapshot::pagebroker::Path path;
  uintmax_t available;
  int error;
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

extern "C" int __real_fsync(int);
extern "C" int __wrap_fsync(int fd)
{
  if (fsync_hook) {
    if (const int error = fsync_hook(fd)) {
      errno = error;
      return -1;
    }
  }
  return __real_fsync(fd);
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
  result->f_frsize = 1;
  result->f_bavail = statvfs_override->available;
  return 0;
}

namespace snapshot::pagebroker::test {
ScopedFsyncHook::ScopedFsyncHook(std::function<int(int)> hook) { fsync_hook = std::move(hook); }
ScopedFsyncHook::~ScopedFsyncHook() { fsync_hook = {}; }

ScopedStatvfsHook::ScopedStatvfsHook(Path path, uintmax_t available, int error)
{
  statvfs_override = StatvfsOverride{std::move(path), available, error};
}
ScopedStatvfsHook::~ScopedStatvfsHook() { statvfs_override.reset(); }

ScopedMkdirHook::ScopedMkdirHook(std::function<void(const char*)> hook)
{
  mkdir_hook = std::move(hook);
}

ScopedMkdirHook::~ScopedMkdirHook()
{
  mkdir_hook = {};
}
}  // namespace snapshot::pagebroker::test
