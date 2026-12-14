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
struct NodeCacheReaders {
  enum class Removal { None, Active, Retryable };
  struct Entry {
    unsigned readers = 0;
    Removal removal = Removal::None;
  };
  std::mutex mutex;
  std::unordered_map<std::string, Entry> entries;
};

// Counts one reader of a copy for as long as the object lives.
class NodeCacheReader {
 public:
  NodeCacheReader(std::shared_ptr<NodeCacheReaders> readers, std::string content_uid)
      : readers_(std::move(readers)), content_uid_(std::move(content_uid))
  {
    std::lock_guard lock(readers_->mutex);
    auto& entry = readers_->entries[content_uid_];
    if (entry.removal != NodeCacheReaders::Removal::None)
      throw TransferError(Failure::UNAVAILABLE, "node cache copy removal has not finished");
    ++entry.readers;
  }

  ~NodeCacheReader()
  {
    std::lock_guard lock(readers_->mutex);
    const auto entry = readers_->entries.find(content_uid_);
    if (--entry->second.readers == 0 && entry->second.removal == NodeCacheReaders::Removal::None)
      readers_->entries.erase(entry);
  }

  NodeCacheReader(const NodeCacheReader&) = delete;
  NodeCacheReader& operator=(const NodeCacheReader&) = delete;

 private:
  std::shared_ptr<NodeCacheReaders> readers_;
  std::string content_uid_;
};
}  // namespace snapshot::pagebroker
