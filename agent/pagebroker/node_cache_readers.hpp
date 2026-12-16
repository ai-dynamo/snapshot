// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <utility>

#include "transfer/engine/transfer_engine.hpp"

namespace snapshot::pagebroker {
// Coordinates readers, removal and publication by content UID. Failed removal
// blocks new readers and publication until another Delete finishes cleanup.
class NodeCacheReaders {
 public:
  void AcquireReader(const std::string& uid)
  {
    std::lock_guard lock(mutex_);
    auto& entry = entries_[uid];
    if (entry.removal != Removal::None)
      throw TransferError(Failure::UNAVAILABLE, "node cache copy removal has not finished");
    ++entry.readers;
  }

  void ReleaseReader(const std::string& uid) noexcept
  {
    std::lock_guard lock(mutex_);
    const auto entry = entries_.find(uid);
    if (--entry->second.readers == 0 && entry->second.removal == Removal::None)
      entries_.erase(entry);
  }

  void BeginRemoval(const std::string& uid)
  {
    std::lock_guard lock(mutex_);
    auto& entry = entries_[uid];
    if (entry.readers > 0)
      throw TransferError(Failure::NODE_CACHE_COPY_IN_USE, "a restore is using the node cache copy");
    if (entry.removal == Removal::Active)
      throw TransferError(Failure::UNAVAILABLE, "node cache copy removal is in progress");
    entry.removal = Removal::Active;
  }

  // The caller owns the active removal claim. Neither transition allocates.
  void RemovalFailed(const std::string& uid) noexcept
  {
    std::lock_guard lock(mutex_);
    entries_.find(uid)->second.removal = Removal::Retryable;
  }

  void RemovalComplete(const std::string& uid) noexcept
  {
    std::lock_guard lock(mutex_);
    entries_.erase(uid);
  }

  [[nodiscard]] std::unique_lock<std::mutex> LockForPublication(const std::string& uid)
  {
    std::unique_lock lock(mutex_);
    const auto entry = entries_.find(uid);
    if (entry != entries_.end() && entry->second.removal != Removal::None)
      throw TransferError(Failure::UNAVAILABLE, "node cache copy removal has not finished");
    return lock;
  }

 private:
  enum class Removal { None, Active, Retryable };
  struct Entry {
    unsigned readers = 0;
    Removal removal = Removal::None;
  };
  std::mutex mutex_;
  std::unordered_map<std::string, Entry> entries_;
};

// Counts one reader of a copy for as long as the object lives.
class NodeCacheReader {
 public:
  NodeCacheReader(std::shared_ptr<NodeCacheReaders> readers, std::string content_uid)
      : readers_(std::move(readers)), content_uid_(std::move(content_uid))
  {
    readers_->AcquireReader(content_uid_);
  }

  ~NodeCacheReader()
  {
    readers_->ReleaseReader(content_uid_);
  }

  NodeCacheReader(const NodeCacheReader&) = delete;
  NodeCacheReader& operator=(const NodeCacheReader&) = delete;

 private:
  std::shared_ptr<NodeCacheReaders> readers_;
  std::string content_uid_;
};
}  // namespace snapshot::pagebroker
