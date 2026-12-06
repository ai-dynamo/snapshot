// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <chrono>
#include <list>
#include <memory>
#include <mutex>

#include "s3_storage_backend.hpp"

namespace snapshot::pagebroker {
// Shares one backend across requests with the same store settings, including credentials.
class S3StoreCache {
 public:
  using Clock = std::chrono::steady_clock;

  // Returns or creates the backend. Throws TransferError(STORAGE_UNAVAILABLE)
  // when the cache is full and every backend is in use.
  std::shared_ptr<const S3StorageBackend> Acquire(const S3Config& config, Clock::time_point now = Clock::now());

 private:
  struct Entry {
    std::shared_ptr<const S3StorageBackend> backend;
    Clock::time_point last_used;
  };

  std::mutex mutex_;
  std::list<Entry> entries_;
};
}  // namespace snapshot::pagebroker
