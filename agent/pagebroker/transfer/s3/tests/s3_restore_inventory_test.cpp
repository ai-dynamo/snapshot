// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#include "transfer/s3/s3_storage_backend.hpp"

#include <gtest/gtest.h>
#include <nlohmann/json.hpp>

#include <chrono>
#include <cstddef>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

#include "transfer/engine/transfer_engine.hpp"

namespace snapshot::pagebroker {
namespace {
// Every S3Client call is intercepted. The preparation tests fail on any call
// other than the index read; the publication tests record the calls in order.
std::optional<std::string> index_bytes;
Cancellation* cancel_after_read = nullptr;
std::size_t index_reads = 0;
bool publishing = false;
std::vector<std::string> calls;
bool origin_exists = false;
bool origin_put_fails = false;
bool peer_writes_origin = false;

constexpr char kOriginKey[] = "artifacts/containers/.origin";
constexpr char kIndexKey[] = "artifacts/containers/containers/main/index.json";

class S3RestoreInventoryTest : public ::testing::Test {
 protected:
  void SetUp() override
  {
    index = {{"format", "snapshot.s3-checkpoint/v1"}, {"rootMode", 448},
             {"directories", nlohmann::json::array()},
             {"files", {{{"path", "empty"}, {"mode", 384}, {"size", 0}},
                        {{"path", "manifest.yaml"}, {"mode", 384}, {"size", 11}}}}};
    index_reads = 0;
    cancel_after_read = nullptr;
    publishing = origin_exists = origin_put_fails = peer_writes_origin = false;
    calls.clear();
    config.store_id = "test-store";
    config.bucket = "test-bucket";
    config.transfer.connection.endpoint = "http://127.0.0.1:1";
    config.transfer.connection.region = "us-east-1";
    config.transfer.connection.access_key_id = "fake-access-key";
    config.transfer.connection.secret_access_key = "fake-secret-key";
    artifact.set_store_id(config.store_id);
    artifact.set_artifact_handle("artifacts/content/containers/main");
  }

  PreparedRestore Prepare(InventoryScope scope = InventoryScope::Restore,
      Cancellation cancellation = Cancellation(Cancellation::Clock::now() + std::chrono::seconds(5)))
  {
    index_bytes = index.dump();
    return S3StorageBackend(config).PrepareRestore(artifact, scope, TransferMode::Staged, cancellation);
  }

  // Publishes a checkpoint of one file. The content UID equals the name of the
  // containers directory, which the key of the origin record must not confuse.
  void Publish(const std::string& origin, const std::string& pending_index = {})
  {
    publishing = true;
    index_bytes.reset();
    CheckpointInventory inventory;
    inventory.root_permissions = std::filesystem::perms::owner_all;
    inventory.files.push_back({"", "manifest.yaml", 11, std::filesystem::perms::owner_read});
    CheckpointPublication publication;
    publication.artifact = artifact;
    publication.artifact.set_artifact_handle("artifacts/containers/containers/main");
    publication.pending_index = pending_index;
    publication.origin = origin;
    S3StorageBackend(config).PublishCheckpoint("/unused", std::move(inventory), publication,
        Cancellation(Cancellation::Clock::now() + std::chrono::seconds(5)));
  }

  static std::vector<std::string> Calls(std::initializer_list<std::string> expected) { return expected; }

  nlohmann::json index;
  S3Config config;
  PublishedArtifact artifact;
};

TEST_F(S3RestoreInventoryTest, PreparesFromTheIndexWithoutReadingPayloadObjects)
{
  const auto prepared = Prepare();
  EXPECT_EQ(index_reads, 1u);
  ASSERT_EQ(prepared.inventory.files.size(), 2u);
  EXPECT_EQ(prepared.inventory.files[0].size_bytes, 0u);
  EXPECT_EQ(prepared.inventory.files[1].size_bytes, 11u);
  EXPECT_EQ(prepared.inventory.files[1].source_locator,
            "s3://test-bucket/artifacts/content/containers/main/data/manifest.yaml");
}

TEST_F(S3RestoreInventoryTest, CacheFillUsesTheCompleteIndexWithoutReadingPayloads)
{
  const auto prepared = Prepare(InventoryScope::FullPublication);
  EXPECT_EQ(index_reads, 1u);
  ASSERT_EQ(prepared.inventory.files.size(), 2u);
  EXPECT_EQ(prepared.inventory.files[0].relative_path, "empty");
  EXPECT_EQ(prepared.inventory.files[1].relative_path, "manifest.yaml");
}

TEST_F(S3RestoreInventoryTest, SelectsOnlyTheManifestForMetadata)
{
  const auto prepared = Prepare(InventoryScope::Manifest);
  EXPECT_EQ(index_reads, 1u);
  ASSERT_EQ(prepared.inventory.files.size(), 1u);
  EXPECT_EQ(prepared.inventory.files.front().relative_path, "manifest.yaml");
}

TEST_F(S3RestoreInventoryTest, StillRejectsInvalidIndexSizes)
{
  index["files"][0]["size"] = -1;
  EXPECT_THROW(Prepare(), CheckpointError);
}

TEST_F(S3RestoreInventoryTest, StillRejectsOversizedFullObjectKeys)
{
  config.prefix = std::string(384, 'p');
  artifact.set_artifact_handle("artifacts/" + std::string(256, 'a') + "/containers/" + std::string(63, 'c'));
  index["files"][0]["path"] = std::string(300, 'a');
  EXPECT_THROW(Prepare(), std::invalid_argument);
}

TEST_F(S3RestoreInventoryTest, ObservesCancellationAfterReadingTheIndex)
{
  Cancellation cancellation;
  cancel_after_read = &cancellation;
  EXPECT_THROW(Prepare(InventoryScope::Restore, cancellation), CancellationError);
  cancel_after_read = nullptr;
}

TEST_F(S3RestoreInventoryTest, WritesTheOriginRecordBeforeThePayload)
{
  Publish("origin");
  EXPECT_EQ(calls, Calls({std::string("head ") + kIndexKey, std::string("head ") + kOriginKey,
                          std::string("put ") + kOriginKey, "upload", std::string("put ") + kIndexKey}));
}

TEST_F(S3RestoreInventoryTest, WritesNoOriginRecordWhenTheRecordIsEmpty)
{
  Publish("");
  EXPECT_EQ(calls, Calls({std::string("head ") + kIndexKey, "upload", std::string("put ") + kIndexKey}));
}

TEST_F(S3RestoreInventoryTest, KeepsAnExistingOriginRecord)
{
  origin_exists = true;
  Publish("origin");
  EXPECT_EQ(calls, Calls({std::string("head ") + kIndexKey, std::string("head ") + kOriginKey, "upload",
                          std::string("put ") + kIndexKey}));
}

TEST_F(S3RestoreInventoryTest, KeepsTheOriginRecordOfAConcurrentWriter)
{
  origin_put_fails = peer_writes_origin = true;
  Publish("origin");
  EXPECT_EQ(calls.back(), std::string("put ") + kIndexKey);
}

TEST_F(S3RestoreInventoryTest, UploadsNothingWhenTheOriginWriteFails)
{
  origin_put_fails = true;
  EXPECT_THROW(Publish("origin"), S3Error);
  EXPECT_EQ(calls.back(), std::string("head ") + kOriginKey);
}

TEST_F(S3RestoreInventoryTest, FailsAnIndexRetryWhenTheOriginRecordIsGone)
{
  EXPECT_THROW(Publish("origin", "saved index"), CheckpointError);
  EXPECT_EQ(calls, Calls({std::string("head ") + kOriginKey}));
  calls.clear();
  origin_exists = true;
  Publish("origin", "saved index");
  EXPECT_EQ(calls, Calls({std::string("head ") + kOriginKey, std::string("put ") + kIndexKey}));
}
}  // namespace

// GNU ld's method wrapper receives the implicit this pointer first.
extern "C" std::optional<std::string>
__wrap__ZN8snapshot10pagebroker8S3Client3GetB5cxx11ERKNS0_16S3ObjectLocationEmNS0_12CancellationE(
    S3Client*, const S3ObjectLocation& object, std::size_t max_bytes, Cancellation)
{
  EXPECT_EQ(object.key.substr(object.key.rfind('/') + 1), "index.json");
  EXPECT_EQ(max_bytes, kMaxIndexBytes);
  ++index_reads;
  if (cancel_after_read)
    cancel_after_read->Cancel();
  return index_bytes;
}

extern "C" std::optional<std::uint64_t>
__wrap__ZN8snapshot10pagebroker8S3Client4HeadERKNS0_16S3ObjectLocationENS0_12CancellationE(
    S3Client*, const S3ObjectLocation& object, Cancellation)
{
  EXPECT_TRUE(publishing);
  calls.push_back("head " + object.key);
  if (object.key == kOriginKey && origin_exists)
    return 1;
  return std::nullopt;
}

extern "C" void
__wrap__ZN8snapshot10pagebroker8S3Client3PutERKNS0_16S3ObjectLocationERKNSt7__cxx1112basic_stringIcSt11char_traitsIcESaIcEEEmNS0_12CancellationE(
    S3Client*, const S3ObjectLocation& object, const std::string&, std::size_t, Cancellation)
{
  EXPECT_TRUE(publishing);
  calls.push_back("put " + object.key);
  if (object.key != kOriginKey)
    return;
  origin_exists = !origin_put_fails || peer_writes_origin;
  if (origin_put_fails)
    throw S3Error();
}

extern "C" void
__wrap__ZN8snapshot10pagebroker8S3Client11UploadFilesERKNSt10filesystem7__cxx114pathERKNS0_16S3ObjectLocationERKSt6vectorINS0_12S3UploadFileESaISB_EENS0_12CancellationE(
    S3Client*, const std::filesystem::path&, const S3ObjectLocation&, const std::vector<S3UploadFile>&, Cancellation)
{
  EXPECT_TRUE(publishing);
  calls.push_back("upload");
}
}  // namespace snapshot::pagebroker
