// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#include "s3_store_cache.hpp"

#include <algorithm>
#include <cstddef>

#include "transfer/engine/transfer_engine.hpp"

namespace snapshot::pagebroker {
namespace {
constexpr std::size_t kMaxStoreBackends = 64;
constexpr auto kStoreBackendIdleTime = std::chrono::minutes{15};

bool
SameStore(const S3Config& lhs, const S3Config& rhs)
{
  return lhs.store_id == rhs.store_id && lhs.bucket == rhs.bucket &&
         lhs.prefix == rhs.prefix && lhs.transfer.connection == rhs.transfer.connection;
}
}  // namespace

std::shared_ptr<const S3StorageBackend>
S3StoreCache::Acquire(const S3Config& config, Clock::time_point now)
{
  // Retire entries under the lock and destroy their clients after unlocking.
  std::list<Entry> retired;
  std::lock_guard lock(mutex_);
  for (auto entry = entries_.begin(); entry != entries_.end();) {
    const auto current = entry++;
    if (current->backend.use_count() == 1 && now - current->last_used > kStoreBackendIdleTime)
      retired.splice(retired.end(), entries_, current);
  }
  const auto match = std::find_if(entries_.begin(), entries_.end(),
      [&](const Entry& entry) { return SameStore(config, entry.backend->config()); });
  if (match != entries_.end()) {
    // Concurrent calls may acquire the lock out of timestamp order.
    match->last_used = std::max(match->last_used, now);
    return match->backend;
  }

  auto oldest_idle = entries_.end();
  if (entries_.size() == kMaxStoreBackends) {
    for (auto entry = entries_.begin(); entry != entries_.end(); ++entry) {
      if (entry->backend.use_count() == 1 &&
          (oldest_idle == entries_.end() || entry->last_used < oldest_idle->last_used))
        oldest_idle = entry;
    }
    if (oldest_idle == entries_.end())
      throw TransferError(Failure::STORAGE_UNAVAILABLE, "too many S3 store backends are in use");
  }
  const auto& entry = entries_.emplace_back(Entry{std::make_shared<const S3StorageBackend>(config), now});
  if (oldest_idle != entries_.end())
    retired.splice(retired.end(), entries_, oldest_idle);
  return entry.backend;
}
}  // namespace snapshot::pagebroker
