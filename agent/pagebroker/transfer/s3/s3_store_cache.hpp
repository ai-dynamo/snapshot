// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <array>
#include <chrono>
#include <cstddef>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "pagebroker_types.hpp"
#include "s3_config.hpp"
#include "transfer/s3/s3_storage_backend.hpp"

namespace snapshot::pagebroker {
inline constexpr std::size_t kMaxS3StoreCacheEntries = 64;
inline constexpr std::chrono::minutes kS3StoreCacheIdleLifetime{15};

// Builds the S3 backend of the store that a request names and reuses it between
// requests. An empty settings_digest builds a backend for one request only.
// Every backend trusts the CA bundle of the process.
class S3StoreCache {
 public:
  using Clock = std::chrono::steady_clock;

  // Limits and timeouts of every backend come from defaults.
  explicit S3StoreCache(S3TransferOptions defaults, std::size_t max_entries = kMaxS3StoreCacheEntries);
  S3StoreCache(const S3StoreCache&) = delete;
  S3StoreCache& operator=(const S3StoreCache&) = delete;

  // Returns the backend for the store. The backend and its client live until
  // the last holder releases the pointer.
  std::shared_ptr<S3StorageBackend> Backend(const std::string& store_id, const S3Storage& storage,
      Clock::time_point now = Clock::now());

  // Counts the cached entries.
  std::size_t Size() const;

 private:
  struct Entry;
  // Entries that left the cache. The end of an entry closes a client, so the
  // caller destroys them after it releases the mutex.
  using Evicted = std::vector<std::shared_ptr<Entry>>;

  // Store ID, addressing, settings digest, endpoint, region, bucket and prefix.
  using Key = std::array<std::string, 7>;
  static Key KeyOf(const std::string& store_id, const S3Storage& storage);

  // Moves the unheld entries that have been idle for the idle lifetime to evicted.
  // With make_room, also moves the least recently used unheld entry when the cache
  // is full. False when a caller holds every entry of a full cache.
  bool Evict(Clock::time_point now, bool make_room, Evicted& evicted);

  const S3TransferOptions defaults_;
  const std::size_t max_entries_;
  mutable std::mutex mutex_;
  std::map<Key, std::shared_ptr<Entry>> entries_;
};
}  // namespace snapshot::pagebroker
