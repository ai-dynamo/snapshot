// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#include "daemon.hpp"

#include <gtest/gtest.h>

#include <vector>

namespace {
std::optional<DaemonOptions>
Parse(std::initializer_list<const char*> flags)
{
  std::vector<std::string_view> args{"/socket", "/staging", "/storage"};
  args.insert(args.end(), flags.begin(), flags.end());
  try {
    return ParseDaemonOptions(args);
  } catch (const std::invalid_argument&) {
    return std::nullopt;
  }
}

TEST(DaemonOptionsTest, AcceptsExistingAndIndependentConfigurationInputs)
{
  auto options = Parse({"--max-concurrent-requests", "16"});
  ASSERT_TRUE(options);
  EXPECT_EQ(options->max_concurrent_requests, 16);
  EXPECT_TRUE(options->storage_config.empty());
  EXPECT_TRUE(options->model_streamer_config.empty());
  EXPECT_TRUE(Parse({"--max-concurrent-requests", "16", "--storage-config", "s3.json"}));
  EXPECT_TRUE(Parse({"--max-concurrent-requests", "16", "--model-streamer-config", "streamer.json"}));
  for (bool storage_first : {false, true}) {
    const char* first = storage_first ? "--storage-config" : "--model-streamer-config";
    const char* second = storage_first ? "--model-streamer-config" : "--storage-config";
    options = Parse({first, "first.json", "--max-concurrent-requests", "16", second, "second.json"});
    ASSERT_TRUE(options);
    EXPECT_EQ(options->storage_config, storage_first ? "first.json" : "second.json");
    EXPECT_EQ(options->model_streamer_config, storage_first ? "second.json" : "first.json");
  }
}

TEST(DaemonOptionsTest, RejectsMissingDuplicateAndInvalidArguments)
{
  EXPECT_TRUE(Parse({})); // Upstream defaults to sixteen request handlers.
  EXPECT_TRUE(Parse({"--storage-config", "s3.json"}));
  for (const auto* value : {"", "0", "-1", "1x", "18446744073709551616"})
    EXPECT_FALSE(Parse({"--max-concurrent-requests", value}));
  EXPECT_FALSE(Parse({"--max-concurrent-requests", "16", "--storage-config"}));
  EXPECT_FALSE(Parse({"--max-concurrent-requests", "16", "--model-streamer-config", ""}));
  EXPECT_FALSE(Parse({"--max-concurrent-requests", "16", "--unknown", "value"}));
  EXPECT_FALSE(Parse({"--restore-preparation-slots", "3"}));
  EXPECT_FALSE(Parse({"--max-concurrent-requests", "16", "--max-concurrent-requests", "17"}));
  EXPECT_FALSE(Parse({"--max-concurrent-requests", "16", "--storage-config", "a", "--storage-config", "b"}));
  EXPECT_FALSE(Parse({"--max-concurrent-requests", "16", "--model-streamer-config", "a", "--model-streamer-config", "b"}));
}

TEST(DaemonOptionsTest, ManagementRequiresExplicitModeAndCacheRoot)
{
  EXPECT_FALSE(Parse({"--manage-node-cache", "on"}));
  EXPECT_FALSE(Parse({"--manage-node-cache", "yes", "--node-cache-root", "/cache"}));
  const auto manual = Parse({"--node-cache-root", "/cache"});
  ASSERT_TRUE(manual);
  EXPECT_FALSE(manual->manage_node_cache);
  const auto managed = Parse({"--manage-node-cache", "on", "--node-cache-root", "/cache"});
  ASSERT_TRUE(managed);
  EXPECT_TRUE(managed->manage_node_cache);
}

TEST(DaemonOptionsTest, CacheManagementAndCustomStorageUseIndependentSwitches)
{
  EXPECT_FALSE(Parse({"--custom-storage-engine", "yes"}));
  for (const bool managed : {false, true}) {
    const auto options = Parse({"--node-cache-root", "/cache", "--manage-node-cache", managed ? "on" : "off",
        "--custom-storage-engine", managed ? "off" : "on"});
    ASSERT_TRUE(options);
    EXPECT_EQ(options->manage_node_cache, managed);
    EXPECT_EQ(options->enable_gpu, !managed);
  }
}

TEST(DaemonOptionsTest, NodeCacheRootIsOptionalAndAbsolute)
{
  auto options = Parse({});
  ASSERT_TRUE(options);
  EXPECT_TRUE(options->node_cache_root.empty());
  options = Parse({"--node-cache-root", "/node-cache", "--storage-config", "s3.json"});
  ASSERT_TRUE(options);
  EXPECT_EQ(options->node_cache_root, "/node-cache");
  for (const auto* value : {"", "node-cache", "./node-cache", "/node-cache/../etc"})
    EXPECT_FALSE(Parse({"--node-cache-root", value})) << value;
  EXPECT_FALSE(Parse({"--node-cache-root", "/a", "--node-cache-root", "/b"}));
}

TEST(DaemonOptionsTest, FilesystemStoreRootIsOptionalAndAbsolute)
{
  auto options = Parse({});
  ASSERT_TRUE(options);
  EXPECT_TRUE(options->filesystem_store_root.empty());
  options = Parse({"--filesystem-store-root", "/checkpoints/.claims", "--storage-config", "s3.json"});
  ASSERT_TRUE(options);
  EXPECT_EQ(options->filesystem_store_root, "/checkpoints/.claims");
  for (const auto* value : {"", "claims", "./claims", "/checkpoints/../etc"})
    EXPECT_FALSE(Parse({"--filesystem-store-root", value})) << value;
  EXPECT_FALSE(Parse({"--filesystem-store-root", "/a", "--filesystem-store-root", "/b"}));
}
}  // namespace
