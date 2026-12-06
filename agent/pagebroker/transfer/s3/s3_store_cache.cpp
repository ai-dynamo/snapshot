// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#include "transfer/s3/s3_store_cache.hpp"

#include <utility>

namespace snapshot::pagebroker {
// The location fields are part of the key so that a reused digest never selects another location.
S3StoreCache::Key
S3StoreCache::KeyOf(const std::string& store_id, const S3Storage& storage)
{
  return {store_id, storage.addressing().empty() ? kVirtualAddressing : storage.addressing(),
      storage.settings_digest(), storage.endpoint(), storage.region(), storage.bucket(), storage.prefix()};
}

struct S3StoreCache::Entry {
  Entry(const S3TransferOptions& defaults, const std::string& store_id, const S3Storage& storage)
      : backend(RequestS3Config(defaults, store_id, storage))
  {
  }
  S3StorageBackend backend;
  // Guarded by the cache mutex.
  Clock::time_point last_used;
};

S3StoreCache::S3StoreCache(S3TransferOptions defaults, std::size_t max_entries)
    : defaults_(std::move(defaults)), max_entries_(max_entries)
{
}

std::shared_ptr<S3StorageBackend>
S3StoreCache::Backend(const std::string& store_id, const S3Storage& storage, Clock::time_point now)
{
  const auto build = [&] { return std::make_shared<Entry>(defaults_, store_id, storage); };
  const auto share = [](const std::shared_ptr<Entry>& entry) {
    return std::shared_ptr<S3StorageBackend>(entry, &entry->backend);
  };
  if (storage.settings_digest().empty())
    return share(build());

  const auto key = KeyOf(store_id, storage);
  // Declared before the lock, so the entries end after the mutex is released.
  Evicted evicted;
  std::lock_guard lock(mutex_);
  const bool room = Evict(now, !entries_.contains(key), evicted);
  if (const auto found = entries_.find(key); found != entries_.end()) {
    found->second->last_used = now;
    return share(found->second);
  }
  auto entry = build();
  entry->last_used = now;
  if (room)
    entries_.emplace(key, entry);
  return share(entry);
}

bool
S3StoreCache::Evict(Clock::time_point now, bool make_room, Evicted& evicted)
{
  auto oldest = entries_.end();
  for (auto entry = entries_.begin(); entry != entries_.end();) {
    // A count of one means that only the cache holds the entry. Callers copy the
    // pointer under the cache mutex, so the count cannot rise during this scan.
    const bool held = entry->second.use_count() != 1;
    if (!held && now - entry->second->last_used >= kS3StoreCacheIdleLifetime) {
      evicted.push_back(std::move(entry->second));
      entry = entries_.erase(entry);
      continue;
    }
    if (!held && (oldest == entries_.end() || entry->second->last_used < oldest->second->last_used))
      oldest = entry;
    ++entry;
  }
  if (!make_room || entries_.size() < max_entries_)
    return true;
  if (oldest == entries_.end())
    return false;
  evicted.push_back(std::move(oldest->second));
  entries_.erase(oldest);
  return true;
}

std::size_t
S3StoreCache::Size() const
{
  std::lock_guard lock(mutex_);
  return entries_.size();
}
}  // namespace snapshot::pagebroker
