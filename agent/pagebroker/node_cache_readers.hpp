// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <utility>

namespace snapshot::pagebroker {
// Counts the restores that read each node cache copy, by content UID. A delete
// checks the count and detaches the copy under the mutex that a new reader takes.
struct NodeCacheReaders {
  std::mutex mutex;
  std::unordered_map<std::string, unsigned> counts;
};

// Counts one reader of a copy for as long as the object lives.
class NodeCacheReader {
 public:
  NodeCacheReader(std::shared_ptr<NodeCacheReaders> readers, std::string content_uid)
      : readers_(std::move(readers)), content_uid_(std::move(content_uid))
  {
    std::lock_guard lock(readers_->mutex);
    ++readers_->counts[content_uid_];
  }

  ~NodeCacheReader()
  {
    std::lock_guard lock(readers_->mutex);
    const auto entry = readers_->counts.find(content_uid_);
    if (--entry->second == 0)
      readers_->counts.erase(entry);
  }

  NodeCacheReader(const NodeCacheReader&) = delete;
  NodeCacheReader& operator=(const NodeCacheReader&) = delete;

 private:
  std::shared_ptr<NodeCacheReaders> readers_;
  std::string content_uid_;
};
}  // namespace snapshot::pagebroker
