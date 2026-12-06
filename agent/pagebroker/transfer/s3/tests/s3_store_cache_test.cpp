// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#include "transfer/s3/s3_store_cache.hpp"

#include <gtest/gtest.h>

#include <array>
#include <barrier>
#include <chrono>
#include <future>
#include <memory>
#include <stdexcept>
#include <string>

namespace snapshot::pagebroker {
namespace {
using std::chrono::minutes;

S3Storage
Storage(const std::string& digest = "digest-1")
{
  S3Storage storage;
  storage.set_endpoint("https://s3.example.invalid");
  storage.set_region("us-east-1");
  storage.set_bucket("test-bucket");
  storage.set_prefix("snapshots");
  storage.set_settings_digest(digest);
  return storage;
}

class S3StoreCacheTest : public ::testing::Test {
 protected:
  S3StoreCache::Clock::time_point now_ = S3StoreCache::Clock::time_point{} + std::chrono::hours(1);
};

TEST_F(S3StoreCacheTest, ReusesTheBackendOfAnEqualKey)
{
  S3StoreCache cache({});
  const auto first = cache.Backend("store-1", Storage(), now_);
  const auto second = cache.Backend("store-1", Storage(), now_);
  EXPECT_EQ(first, second);
  EXPECT_EQ(cache.Size(), 1u);
}

TEST_F(S3StoreCacheTest, BuildsAnotherBackendWhenAnyKeyFieldDiffers)
{
  S3StoreCache cache({});
  const auto base = cache.Backend("store-1", Storage(), now_);
  EXPECT_NE(base, cache.Backend("store-1", Storage("digest-2"), now_));
  EXPECT_NE(base, cache.Backend("store-2", Storage(), now_));
  auto path = Storage();
  path.set_addressing("path");
  EXPECT_NE(base, cache.Backend("store-1", path, now_));
  auto http = Storage();
  http.set_allow_http(true);
  // The scheme is part of the endpoint, so the flag alone selects no other backend.
  EXPECT_EQ(base, cache.Backend("store-1", http, now_));
  http.set_endpoint("http://s3.example.invalid");
  EXPECT_NE(base, cache.Backend("store-1", http, now_));
  EXPECT_EQ(cache.Size(), 5u);
}

TEST_F(S3StoreCacheTest, AnEmptyDigestBuildsABackendForOneRequest)
{
  S3StoreCache cache({});
  const auto first = cache.Backend("store-1", Storage(""), now_);
  const auto second = cache.Backend("store-1", Storage(""), now_);
  EXPECT_NE(first, second);
  EXPECT_EQ(cache.Size(), 0u);
}

TEST_F(S3StoreCacheTest, DropsAnEntryThatStaysIdle)
{
  S3StoreCache cache({});
  cache.Backend("store-1", Storage(), now_);
  now_ += minutes(14);
  cache.Backend("store-2", Storage(), now_);
  EXPECT_EQ(cache.Size(), 2u);
  now_ += minutes(2);
  cache.Backend("store-3", Storage(), now_);
  // The first entry is idle for 16 minutes; the second for 2.
  EXPECT_EQ(cache.Size(), 2u);
  now_ += minutes(15);
  cache.Backend("store-3", Storage(), now_);
  EXPECT_EQ(cache.Size(), 1u);
}

TEST_F(S3StoreCacheTest, AnEntryThatIsUsedStaysCached)
{
  S3StoreCache cache({});
  const std::weak_ptr<S3StorageBackend> first = cache.Backend("store-1", Storage(), now_);
  for (int i = 0; i < 4; ++i) {
    now_ += minutes(10);
    cache.Backend("store-1", Storage(), now_);
  }
  EXPECT_FALSE(first.expired());
}

TEST_F(S3StoreCacheTest, HoldsAtMostTheConfiguredNumberOfEntries)
{
  S3StoreCache cache({}, 2);
  for (const auto* store : {"store-1", "store-2", "store-3", "store-4"}) {
    cache.Backend(store, Storage(), now_);
    now_ += std::chrono::seconds(1);
    EXPECT_LE(cache.Size(), 2u);
  }
  EXPECT_EQ(cache.Size(), 2u);
}

TEST_F(S3StoreCacheTest, EvictsTheLeastRecentlyUsedEntryFirst)
{
  S3StoreCache cache({}, 2);
  const std::weak_ptr<S3StorageBackend> first = cache.Backend("store-1", Storage(), now_);
  now_ += std::chrono::seconds(1);
  const std::weak_ptr<S3StorageBackend> second = cache.Backend("store-2", Storage(), now_);
  now_ += std::chrono::seconds(1);
  cache.Backend("store-1", Storage(), now_);
  now_ += std::chrono::seconds(1);
  cache.Backend("store-3", Storage(), now_);
  EXPECT_FALSE(first.expired());
  EXPECT_TRUE(second.expired());
}

TEST_F(S3StoreCacheTest, NeverDropsAnEntryThatACallerHolds)
{
  S3StoreCache cache({}, 1);
  const auto held = cache.Backend("store-1", Storage(), now_);
  now_ += minutes(30);
  // The idle limit and the entry limit both apply, and the held entry stays.
  const auto other = cache.Backend("store-2", Storage(), now_);
  EXPECT_EQ(cache.Size(), 1u);
  EXPECT_EQ(cache.Backend("store-1", Storage(), now_), held);
  EXPECT_NE(cache.Backend("store-2", Storage(), now_), other);
  EXPECT_EQ(cache.Size(), 1u);
}

TEST_F(S3StoreCacheTest, ParsesCredentialsAndLeavesEmptyOnesToTheDefaultChain)
{
  S3StoreCache cache({});
  auto storage = Storage();
  storage.set_credentials("[default]\naws_access_key_id=fake-key\naws_secret_access_key=fake-secret\n");
  const auto explicit_credentials = cache.Backend("store-1", storage, now_);
  EXPECT_EQ(explicit_credentials->config().transfer.connection.access_key_id, "fake-key");
  EXPECT_EQ(explicit_credentials->config().transfer.connection.secret_access_key, "fake-secret");
  EXPECT_TRUE(cache.Backend("store-2", Storage(), now_)->config().transfer.connection.UsesDefaultCredentialChain());
}

TEST_F(S3StoreCacheTest, TakesLimitsFromTheDefaultsAndLocationFromTheRequest)
{
  S3TransferOptions defaults;
  defaults.upload_limits.active_files = 1;
  defaults.restore_timeout = std::chrono::minutes(3);
  S3StoreCache cache(defaults);
  const auto backend = cache.Backend("store-1", Storage(), now_);
  EXPECT_EQ(backend->config().store_id, "store-1");
  EXPECT_EQ(backend->config().bucket, "test-bucket");
  EXPECT_EQ(backend->config().prefix, "snapshots");
  EXPECT_EQ(backend->config().transfer.upload_limits.active_files, 1u);
  EXPECT_EQ(backend->config().transfer.restore_timeout, std::chrono::minutes(3));
}

TEST_F(S3StoreCacheTest, RejectsInvalidStorageWithoutCachingIt)
{
  S3StoreCache cache({});
  auto http = Storage();
  http.set_endpoint("http://s3.example.invalid");
  EXPECT_THROW(cache.Backend("store-1", http, now_), std::invalid_argument);
  auto addressing = Storage();
  addressing.set_addressing("subdomain");
  EXPECT_THROW(cache.Backend("store-1", addressing, now_), std::invalid_argument);
  auto credentials = Storage();
  credentials.set_credentials("not credentials");
  EXPECT_THROW(cache.Backend("store-1", credentials, now_), std::invalid_argument);
  auto bucket = Storage();
  bucket.set_bucket("");
  EXPECT_THROW(cache.Backend("store-1", bucket, now_), std::invalid_argument);
  EXPECT_EQ(cache.Size(), 0u);
  http.set_allow_http(true);
  EXPECT_NO_THROW(cache.Backend("store-1", http, now_));
}

TEST_F(S3StoreCacheTest, ConcurrentRequestsForOneStoreShareOneBackend)
{
  S3StoreCache cache({});
  constexpr unsigned kRequests = 8;
  std::barrier start(kRequests);
  std::array<std::future<std::shared_ptr<S3StorageBackend>>, kRequests> requests;
  for (auto& request : requests) {
    request = std::async(std::launch::async, [&] {
      start.arrive_and_wait();
      return cache.Backend("store-1", Storage(), now_);
    });
  }
  const auto backend = requests.front().get();
  for (unsigned i = 1; i < requests.size(); ++i)
    EXPECT_EQ(requests[i].get(), backend);
  EXPECT_EQ(cache.Size(), 1u);
}
}  // namespace
}  // namespace snapshot::pagebroker
