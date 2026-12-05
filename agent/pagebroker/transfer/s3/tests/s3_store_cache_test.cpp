// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#include "transfer/s3/s3_store_cache.hpp"

#include <gtest/gtest.h>

#include <array>
#include <barrier>
#include <chrono>
#include <future>
#include <memory>
#include <string>
#include <vector>

#include "transfer/engine/transfer_engine.hpp"

namespace snapshot::pagebroker {
namespace {
using namespace std::chrono_literals;
using Backend = std::shared_ptr<const S3StorageBackend>;

constexpr S3StoreCache::Clock::time_point kStart{};
constexpr unsigned kCapacity = 64;

S3Config
Config(unsigned store = 0)
{
  S3Config config;
  config.store_id = "test-store-" + std::to_string(store);
  config.bucket = "test-bucket";
  config.prefix = "checkpoints";
  config.transfer.connection.region = "test-region";
  config.transfer.connection.endpoint = "https://test.example.invalid";
  return config;
}

TEST(S3StoreCacheTest, ReusesTheBackendForIdenticalSettings)
{
  S3StoreCache cache;
  const auto backend = cache.Acquire(Config(), kStart);
  EXPECT_TRUE(cache.Acquire(Config(), kStart + 1min) == backend);
}

TEST(S3StoreCacheTest, SeparatesBackendsWhenCredentialsChange)
{
  S3StoreCache cache;
  auto config = Config();
  config.transfer.connection.access_key_id = "fake-access";
  config.transfer.connection.secret_access_key = "fake-secret";
  const auto original = cache.Acquire(config, kStart);
  config.transfer.connection.session_token = "fake-rotated-token";
  const auto rotated = cache.Acquire(config, kStart + 1min);

  EXPECT_TRUE(original != rotated);
  EXPECT_TRUE(cache.Acquire(config, kStart + 2min) == rotated);
}

TEST(S3StoreCacheTest, ExpiresIdleBackendsAfterFifteenMinutes)
{
  S3StoreCache cache;
  const std::weak_ptr<const S3StorageBackend> idle = cache.Acquire(Config(), kStart);

  (void)cache.Acquire(Config(1), kStart + 15min);
  EXPECT_FALSE(idle.expired());
  (void)cache.Acquire(Config(1), kStart + 15min + 1s);
  EXPECT_TRUE(idle.expired());
}

TEST(S3StoreCacheTest, RetainsAnExpiredBackendWhileItIsInUse)
{
  S3StoreCache cache;
  auto backend = cache.Acquire(Config(), kStart);
  (void)cache.Acquire(Config(1), kStart + 16min);
  EXPECT_TRUE(cache.Acquire(Config(), kStart + 16min) == backend);
  const std::weak_ptr<const S3StorageBackend> idle = backend;
  backend.reset();

  (void)cache.Acquire(Config(1), kStart + 32min);
  EXPECT_TRUE(idle.expired());
}

TEST(S3StoreCacheTest, EvictsTheLeastRecentlyUsedIdleBackendWhenFull)
{
  S3StoreCache cache;
  std::array<std::weak_ptr<const S3StorageBackend>, kCapacity> backends;
  for (unsigned i = 0; i < kCapacity; ++i)
    backends[i] = cache.Acquire(Config(i), kStart + std::chrono::seconds(i));
  const auto in_use = backends[1].lock();
  ASSERT_TRUE(in_use);
  (void)cache.Acquire(Config(), kStart + 64s);

  (void)cache.Acquire(Config(kCapacity), kStart + 65s);
  for (unsigned i = 0; i < kCapacity; ++i)
    EXPECT_EQ(backends[i].expired(), i == 2) << "store " << i;
}

TEST(S3StoreCacheTest, RejectsANewStoreWhenEveryBackendIsInUse)
{
  S3StoreCache cache;
  std::vector<Backend> in_use;
  for (unsigned i = 0; i < kCapacity; ++i)
    in_use.push_back(cache.Acquire(Config(i), kStart));
  EXPECT_TRUE(cache.Acquire(Config(), kStart + 1min) == in_use.front());
  try {
    (void)cache.Acquire(Config(kCapacity), kStart + 1min);
    ADD_FAILURE() << "expected a full cache to reject another store";
  }
  catch (const TransferError& error) {
    EXPECT_EQ(error.code, Failure::STORAGE_UNAVAILABLE);
  }
  in_use.pop_back();
  EXPECT_NO_THROW(cache.Acquire(Config(kCapacity), kStart + 2min));
}

TEST(S3StoreCacheTest, ConcurrentAcquisitionsShareOneBackend)
{
  S3StoreCache cache;
  const auto config = Config();
  constexpr unsigned kAcquirers = 8;
  std::barrier start(kAcquirers);
  std::array<std::future<Backend>, kAcquirers> acquisitions;
  for (auto& acquisition : acquisitions) {
    acquisition = std::async(std::launch::async, [&] {
      start.arrive_and_wait();
      return cache.Acquire(config, kStart);
    });
  }
  const auto backend = acquisitions.front().get();
  for (unsigned i = 1; i < acquisitions.size(); ++i)
    EXPECT_TRUE(acquisitions[i].get() == backend);
}
}  // namespace
}  // namespace snapshot::pagebroker
