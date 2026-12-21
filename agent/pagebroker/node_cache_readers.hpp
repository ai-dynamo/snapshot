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
    if (entry.operation != Operation::Idle)
      throw TransferError(Failure::UNAVAILABLE, "node cache copy change is in progress");
    ++entry.readers;
  }

  void ReleaseReader(const std::string& uid) noexcept
  {
    std::lock_guard lock(mutex_);
    const auto entry = entries_.find(uid);
    if (--entry->second.readers == 0 && entry->second.operation == Operation::Idle)
      entries_.erase(entry);
  }

  enum class Operation { Idle, Publishing, Removing };

  // Owns one UID claim. The UID is copied before the registry is changed.
  class Claim {
   public:
    Claim(NodeCacheReaders& owner, std::string uid, Operation operation)
        : owner_(owner), uid_(std::move(uid))
    {
      std::lock_guard lock(owner_.mutex_);
      const auto found = owner_.entries_.find(uid_);
      if (found != owner_.entries_.end()) {
        if (found->second.operation != Operation::Idle)
          throw TransferError(Failure::UNAVAILABLE, "node cache copy change is in progress");
        if (operation == Operation::Removing && found->second.readers > 0)
          throw TransferError(Failure::NODE_CACHE_COPY_IN_USE, "a restore or fill is using the node cache copy");
      }
      owner_.entries_[uid_].operation = operation;
    }
    ~Claim()
    {
      std::lock_guard lock(owner_.mutex_);
      const auto entry = owner_.entries_.find(uid_);
      entry->second.operation = Operation::Idle;
      if (entry->second.readers == 0)
        owner_.entries_.erase(entry);
    }
    Claim(const Claim&) = delete;
    Claim& operator=(const Claim&) = delete;

   private:
    NodeCacheReaders& owner_;
    const std::string uid_;
  };

  void CheckAvailable(const std::string& uid)
  {
    std::lock_guard lock(mutex_);
    const auto entry = entries_.find(uid);
    if (entry != entries_.end() && entry->second.operation != Operation::Idle)
      throw TransferError(Failure::UNAVAILABLE, "node cache copy change is in progress");
  }

 private:
  struct Entry {
    unsigned readers = 0;
    Operation operation = Operation::Idle;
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
