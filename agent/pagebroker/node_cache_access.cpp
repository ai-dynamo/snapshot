// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#include "node_cache_access.hpp"

#include <mutex>
#include <unordered_map>
#include <utility>

#include "transfer/engine/transfer_engine.hpp"

namespace snapshot::pagebroker {
// Restore transactions keep this state alive until they release their readers.
struct NodeCacheAccessState {
  struct Entry {
    unsigned readers = 0;
    bool changing = false;
  };

  std::mutex mutex;
  std::unordered_map<std::string, Entry> copies;
};

NodeCacheCopyAccess::NodeCacheCopyAccess(
    std::shared_ptr<NodeCacheAccessState> state, std::string artifact_uid, Operation operation)
    : state_(std::move(state)), artifact_uid_(std::move(artifact_uid)), operation_(operation)
{
  std::lock_guard lock(state_->mutex);
  auto& copy = state_->copies[artifact_uid_];
  if (copy.changing)
    throw TransferError(Failure::UNAVAILABLE, "node cache copy change is in progress");
  if (operation_ == Operation::Remove && copy.readers > 0)
    throw TransferError(Failure::NODE_CACHE_COPY_IN_USE, "a restore or fill is using the node cache copy");

  if (operation_ == Operation::Read)
    ++copy.readers;
  else
    copy.changing = true;
}

NodeCacheCopyAccess::~NodeCacheCopyAccess()
{
  std::lock_guard lock(state_->mutex);
  const auto entry = state_->copies.find(artifact_uid_);
  auto& copy = entry->second;
  if (operation_ == Operation::Read)
    --copy.readers;
  else
    copy.changing = false;
  if (copy.readers == 0 && !copy.changing)
    state_->copies.erase(entry);
}

NodeCacheAccess::NodeCacheAccess() : state_(std::make_shared<NodeCacheAccessState>()) {}

std::unique_ptr<NodeCacheCopyAccess>
NodeCacheAccess::AcquireRead(const std::string& uid) const
{
  return std::make_unique<NodeCacheCopyAccess>(state_, uid, NodeCacheCopyAccess::Operation::Read);
}

NodeCacheCopyAccess
NodeCacheAccess::AcquirePublish(const std::string& uid) const
{
  return {state_, uid, NodeCacheCopyAccess::Operation::Publish};
}

NodeCacheCopyAccess
NodeCacheAccess::AcquireRemove(const std::string& uid) const
{
  return {state_, uid, NodeCacheCopyAccess::Operation::Remove};
}
}  // namespace snapshot::pagebroker
