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
// Claims protect each copy while it changes. After a failed removal,
// the detached directory keeps the copy unavailable until cleanup succeeds.
class NodeCacheCopyClaims {
 public:
  enum class Operation { Idle, Publishing, Removing };

 private:
  struct Entry {
    unsigned readers = 0;
    Operation operation = Operation::Idle;
  };

  static void CheckIdle(const Entry& entry)
  {
    if (entry.operation != Operation::Idle)
      throw TransferError(Failure::UNAVAILABLE, "node cache copy change is in progress");
  }

 public:
  // Owns one UID claim. The UID is copied before the registry is changed.
  class Claim {
   public:
    Claim(NodeCacheCopyClaims& owner, std::string uid, Operation operation)
        : owner_(owner), uid_(std::move(uid))
    {
      std::lock_guard lock(owner_.mutex_);
      const auto found = owner_.entries_.find(uid_);
      if (found != owner_.entries_.end()) {
        CheckIdle(found->second);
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
    NodeCacheCopyClaims& owner_;
    const std::string uid_;
  };

  void AcquireReader(const std::string& uid)
  {
    std::lock_guard lock(mutex_);
    auto& entry = entries_[uid];
    CheckIdle(entry);
    ++entry.readers;
  }

  void ReleaseReader(const std::string& uid) noexcept
  {
    std::lock_guard lock(mutex_);
    const auto entry = entries_.find(uid);
    if (--entry->second.readers == 0 && entry->second.operation == Operation::Idle)
      entries_.erase(entry);
  }

  void CheckAvailable(const std::string& uid)
  {
    std::lock_guard lock(mutex_);
    const auto entry = entries_.find(uid);
    if (entry != entries_.end())
      CheckIdle(entry->second);
  }

 private:
  std::mutex mutex_;
  std::unordered_map<std::string, Entry> entries_;
};

// Counts one reader of a copy for as long as the object lives.
class NodeCacheReader {
 public:
  NodeCacheReader(std::shared_ptr<NodeCacheCopyClaims> claims, std::string content_uid)
      : claims_(std::move(claims)), content_uid_(std::move(content_uid))
  {
    claims_->AcquireReader(content_uid_);
  }

  ~NodeCacheReader()
  {
    claims_->ReleaseReader(content_uid_);
  }

  NodeCacheReader(const NodeCacheReader&) = delete;
  NodeCacheReader& operator=(const NodeCacheReader&) = delete;

 private:
  std::shared_ptr<NodeCacheCopyClaims> claims_;
  std::string content_uid_;
};
}  // namespace snapshot::pagebroker
