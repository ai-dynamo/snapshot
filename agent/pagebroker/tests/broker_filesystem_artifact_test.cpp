// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#include "tests/broker_transfer_fixture.hpp"

#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <string>

namespace snapshot::pagebroker {
namespace {
constexpr char kStoreId[] = "store-v1-0000000000000000000000000000000000000000000000000000000000000001";
constexpr char kHandle[] = "artifacts/content-uid/containers/main";

S3Config ObjectStoreConfig()
{
  S3Config config;
  config.store_id = "test-store";
  config.bucket = "test-bucket";
  config.transfer.connection.region = "us-east-1";
  config.transfer.connection.endpoint = "https://unused.invalid";
  if (const auto* ca = std::getenv(kAwsCaBundleEnv))
    config.transfer.connection.ca_file = ca;
  return config;
}
}  // namespace

class BrokerFilesystemArtifactTest : public BrokerTransferTest {
 protected:
  // The store is a directory below the storage root, as a claim with a subPath is.
  Path Store() const { return storage_ / "claim/prod"; }

  ArtifactTarget Target(const std::string& container = "main", const std::string& origin = "") const
  {
    ArtifactTarget target;
    target.set_store_id(kStoreId);
    target.mutable_artifact()->set_artifact_uid("content-uid");
    target.mutable_artifact()->set_container_name(container);
    target.set_origin(origin);
    target.mutable_storage()->mutable_filesystem()->set_directory(Store().string());
    return target;
  }

  PublishedArtifact Artifact() const
  {
    PublishedArtifact artifact;
    artifact.set_store_id(kStoreId);
    artifact.set_artifact_handle(kHandle);
    artifact.mutable_storage()->mutable_filesystem()->set_directory(Store().string());
    return artifact;
  }

  // Publishes a checkpoint with a manifest and one image file.
  PublishedArtifact Publish(Broker& broker, const std::string& transaction, const std::string& container = "main",
      const std::string& origin = "")
  {
    auto request = RequestFor(transaction);
    *request.mutable_prepare_staged_checkpoint()->mutable_target() = Target(container, origin);
    const auto prepared = broker.HandleRequest(request);
    EXPECT_TRUE(prepared.has_staged_checkpoint_directory()) << prepared.DebugString();
    // With no staging directory the files below would land in the working directory.
    if (!prepared.has_staged_checkpoint_directory())
      return {};
    const Path output(prepared.staged_checkpoint_directory().image_directory());
    std::ofstream(output / "manifest.yaml") << "manifest";
    std::ofstream(output / "pages.img") << "pages";
    request.mutable_commit();
    const auto committed = broker.HandleRequest(request);
    EXPECT_TRUE(committed.has_commit_complete()) << committed.DebugString();
    return committed.commit_complete().published_artifact();
  }
};

TEST_F(BrokerFilesystemArtifactTest, CheckpointPublishesIntoTheStoreAndReturnsItsDescriptor)
{
  Broker broker(staging_, storage_);

  const auto artifact = Publish(broker, "save");

  EXPECT_EQ(artifact.store_id(), kStoreId);
  EXPECT_EQ(artifact.artifact_handle(), kHandle);
  EXPECT_EQ(artifact.storage().filesystem().directory(), Store().string());
  EXPECT_TRUE(fs::is_regular_file(Store() / kHandle / "manifest.yaml"));
  EXPECT_TRUE(fs::is_regular_file(Store() / kHandle / "pages.img"));
}

TEST_F(BrokerFilesystemArtifactTest, CommitIsRepeatableWithTheSameDescriptor)
{
  Broker broker(staging_, storage_);
  auto request = RequestFor("save");
  *request.mutable_prepare_staged_checkpoint()->mutable_target() = Target();
  const Path output(broker.HandleRequest(request).staged_checkpoint_directory().image_directory());
  std::ofstream(output / "manifest.yaml") << "manifest";
  request.mutable_commit();

  const auto first = broker.HandleRequest(request);
  const auto second = broker.HandleRequest(request);

  ASSERT_TRUE(first.has_commit_complete()) << first.DebugString();
  ASSERT_TRUE(second.has_commit_complete()) << second.DebugString();
  EXPECT_EQ(second.commit_complete().published_artifact().artifact_handle(), kHandle);
}

TEST_F(BrokerFilesystemArtifactTest, StagedRestoreCopiesThePublication)
{
  Broker broker(staging_, storage_);
  const auto artifact = Publish(broker, "save");
  auto request = RequestFor("load");
  *request.mutable_staged_restore()->mutable_artifact() = artifact;

  const auto restored = broker.HandleRequest(request);

  ASSERT_TRUE(restored.has_staged_restore_directory()) << restored.DebugString();
  const Path image(restored.staged_restore_directory().image_directory());
  EXPECT_NE(image, Store() / kHandle);
  EXPECT_TRUE(fs::is_regular_file(image / "manifest.yaml"));
  EXPECT_TRUE(fs::is_regular_file(image / "pages.img"));
}

TEST_F(BrokerFilesystemArtifactTest, DirectRestoreOpensThePublicationAndCopiesNothing)
{
  Broker broker(staging_, storage_);
  const auto artifact = Publish(broker, "save");
  auto request = RequestFor("load");
  *request.mutable_direct_restore()->mutable_artifact() = artifact;

  const auto restored = broker.HandleRequest(request);

  ASSERT_TRUE(restored.has_direct_restore_ready()) << restored.DebugString();
  EXPECT_FALSE(fs::exists(staging_ / "restore/load"));
  request.mutable_commit();
  EXPECT_TRUE(broker.HandleRequest(request).has_commit_complete());
  EXPECT_TRUE(fs::is_regular_file(Store() / kHandle / "pages.img"));
}

TEST_F(BrokerFilesystemArtifactTest, DirectRestoreRefusesAPublicationWithoutAFilesystemStore)
{
  Broker broker(staging_, storage_);
  auto artifact = Artifact();
  artifact.clear_storage();
  auto request = RequestFor("load");
  *request.mutable_direct_restore()->mutable_artifact() = artifact;

  EXPECT_EQ(broker.HandleRequest(request).failure().code(), Failure::INVALID_REQUEST);
}

TEST_F(BrokerFilesystemArtifactTest, DirectRestoreOfAMissingPublicationIsNotFound)
{
  Broker broker(staging_, storage_);
  auto request = RequestFor("load");
  *request.mutable_direct_restore()->mutable_artifact() = Artifact();

  EXPECT_EQ(broker.HandleRequest(request).failure().code(), Failure::ARTIFACT_NOT_FOUND);
}

TEST_F(BrokerFilesystemArtifactTest, MetadataStagesOnlyTheManifestAndEchoesTheDescriptor)
{
  Broker broker(staging_, storage_);
  const auto artifact = Publish(broker, "save");
  for (const bool by_target : {false, true}) {
    SCOPED_TRACE(by_target);
    auto request = RequestFor(by_target ? "lookup" : "metadata");
    if (by_target)
      *request.mutable_get_artifact_metadata()->mutable_target() = Target();
    else
      *request.mutable_get_artifact_metadata()->mutable_artifact() = artifact;

    const auto response = broker.HandleRequest(request);

    ASSERT_TRUE(response.has_get_artifact_metadata_complete()) << response.DebugString();
    const auto& complete = response.get_artifact_metadata_complete();
    EXPECT_EQ(complete.artifact().SerializeAsString(), artifact.SerializeAsString());
    const Path manifest(complete.manifest_directory());
    EXPECT_TRUE(fs::is_regular_file(manifest / "manifest.yaml"));
    EXPECT_FALSE(fs::exists(manifest / "pages.img"));
  }
}

TEST_F(BrokerFilesystemArtifactTest, MetadataReadsTheManifestWithoutAWalkOfThePublication)
{
  Broker broker(staging_, storage_);
  const auto artifact = Publish(broker, "save");
  // A walk of the tree refuses a symbolic link. A metadata read does not look at it.
  fs::create_symlink("pages.img", Store() / kHandle / "link");

  auto metadata = RequestFor("metadata");
  *metadata.mutable_get_artifact_metadata()->mutable_artifact() = artifact;
  EXPECT_TRUE(broker.HandleRequest(metadata).has_get_artifact_metadata_complete());

  auto restore = RequestFor("load");
  *restore.mutable_staged_restore()->mutable_artifact() = artifact;
  EXPECT_TRUE(broker.HandleRequest(restore).has_failure());
}

TEST_F(BrokerFilesystemArtifactTest, CommitDoesNotReplaceAPublishedHandle)
{
  Broker broker(staging_, storage_);
  Publish(broker, "save");

  auto request = RequestFor("again");
  *request.mutable_prepare_staged_checkpoint()->mutable_target() = Target();
  const auto prepared = broker.HandleRequest(request);
  ASSERT_TRUE(prepared.has_staged_checkpoint_directory()) << prepared.DebugString();
  std::ofstream(Path(prepared.staged_checkpoint_directory().image_directory()) / "manifest.yaml") << "other";
  request.mutable_commit();

  EXPECT_EQ(broker.HandleRequest(request).failure().code(), Failure::TRANSACTION_CONFLICT);
  std::ifstream published(Store() / kHandle / "manifest.yaml");
  const std::string content((std::istreambuf_iterator<char>(published)), std::istreambuf_iterator<char>());
  EXPECT_EQ(content, "manifest");
  EXPECT_TRUE(fs::is_regular_file(Store() / kHandle / "pages.img"));
}

TEST_F(BrokerFilesystemArtifactTest, DirectCheckpointCapturesBesideThePublicationAndCommitRenamesIt)
{
  Broker broker(staging_, storage_);
  auto request = RequestFor("save");
  *request.mutable_prepare_direct_checkpoint()->mutable_target() = Target("main", "record-1");
  const auto prepared = broker.HandleRequest(request);
  ASSERT_TRUE(prepared.has_direct_checkpoint_directory()) << prepared.DebugString();
  const Path output(prepared.direct_checkpoint_directory().image_directory());
  // The capture is in the store, beside its publication, and not in staging.
  EXPECT_EQ(output.parent_path(), Store() / "artifacts/content-uid/containers");
  EXPECT_NE(output, Store() / kHandle);
  std::ofstream(output / "manifest.yaml") << "manifest";
  std::ofstream(output / "pages.img") << "pages";
  request.mutable_commit();

  const auto committed = broker.HandleRequest(request);

  ASSERT_TRUE(committed.has_commit_complete()) << committed.DebugString();
  EXPECT_EQ(committed.commit_complete().published_artifact().store_id(), kStoreId);
  EXPECT_EQ(committed.commit_complete().published_artifact().artifact_handle(), kHandle);
  EXPECT_TRUE(fs::is_regular_file(Store() / kHandle / "manifest.yaml"));
  EXPECT_TRUE(fs::is_regular_file(Store() / kHandle / "pages.img"));
  EXPECT_TRUE(fs::is_regular_file(Store() / "artifacts/content-uid/.origin"));
  EXPECT_FALSE(fs::exists(output));
}

TEST_F(BrokerFilesystemArtifactTest, AbortOfADirectCheckpointRemovesItsDirectoryFromTheStore)
{
  Broker broker(staging_, storage_);
  auto request = RequestFor("save");
  *request.mutable_prepare_direct_checkpoint()->mutable_target() = Target();
  const auto prepared = broker.HandleRequest(request);
  ASSERT_TRUE(prepared.has_direct_checkpoint_directory()) << prepared.DebugString();
  const Path output(prepared.direct_checkpoint_directory().image_directory());
  std::ofstream(output / "pages.img") << "pages";
  request.mutable_abort();

  ASSERT_TRUE(broker.HandleRequest(request).has_abort_complete());

  EXPECT_FALSE(fs::exists(output));
  EXPECT_FALSE(fs::exists(Store() / kHandle));
}

TEST_F(BrokerFilesystemArtifactTest, DirectCheckpointRefusesATargetWithoutAFilesystemStore)
{
  Broker broker(staging_, storage_);
  auto request = RequestFor("save");
  auto target = Target();
  target.clear_storage();
  *request.mutable_prepare_direct_checkpoint()->mutable_target() = target;

  EXPECT_EQ(broker.HandleRequest(request).failure().code(), Failure::INVALID_REQUEST);
  EXPECT_FALSE(fs::exists(Store() / "artifacts"));
}

TEST_F(BrokerFilesystemArtifactTest, MissingPublicationIsNotFound)
{
  Broker broker(staging_, storage_);
  fs::create_directories(Store() / kHandle);

  auto metadata = RequestFor("lookup");
  *metadata.mutable_get_artifact_metadata()->mutable_target() = Target();
  EXPECT_EQ(broker.HandleRequest(metadata).failure().code(), Failure::ARTIFACT_NOT_FOUND);

  auto restore = RequestFor("load");
  *restore.mutable_staged_restore()->mutable_artifact() = Artifact();
  EXPECT_EQ(broker.HandleRequest(restore).failure().code(), Failure::ARTIFACT_NOT_FOUND);
}

TEST_F(BrokerFilesystemArtifactTest, AManifestThatCannotBeReadIsAStorageErrorAndNotAbsence)
{
  Broker broker(staging_, storage_);
  fs::create_directories(Store() / kHandle);
  // A symbolic link that points to itself cannot be resolved, and it is not a missing file.
  fs::create_symlink("manifest.yaml", Store() / kHandle / "manifest.yaml");

  auto metadata = RequestFor("lookup");
  *metadata.mutable_get_artifact_metadata()->mutable_target() = Target();
  EXPECT_EQ(broker.HandleRequest(metadata).failure().code(), Failure::STORAGE_ERROR);

  auto restore = RequestFor("load");
  *restore.mutable_staged_restore()->mutable_artifact() = Artifact();
  EXPECT_EQ(broker.HandleRequest(restore).failure().code(), Failure::STORAGE_ERROR);

  // A link to a missing file is an entry too, although it cannot be followed.
  fs::remove(Store() / kHandle / "manifest.yaml");
  fs::create_symlink("missing", Store() / kHandle / "manifest.yaml");
  auto dangling = RequestFor("lookup-dangling");
  *dangling.mutable_get_artifact_metadata()->mutable_target() = Target();
  EXPECT_EQ(broker.HandleRequest(dangling).failure().code(), Failure::STORAGE_ERROR);
  auto dangling_restore = RequestFor("load-dangling");
  *dangling_restore.mutable_staged_restore()->mutable_artifact() = Artifact();
  EXPECT_EQ(broker.HandleRequest(dangling_restore).failure().code(), Failure::STORAGE_ERROR);

  // A manifest that is a directory exists, so it is not absence either.
  fs::remove(Store() / kHandle / "manifest.yaml");
  fs::create_directory(Store() / kHandle / "manifest.yaml");
  auto second_metadata = RequestFor("lookup-directory");
  *second_metadata.mutable_get_artifact_metadata()->mutable_target() = Target();
  EXPECT_EQ(broker.HandleRequest(second_metadata).failure().code(), Failure::STORAGE_ERROR);
}

TEST_F(BrokerFilesystemArtifactTest, RefusesAPublicationOutsideTheStorageRootBeforeLookingForIt)
{
  Broker broker(staging_, storage_);
  const Path outside = staging_ / "elsewhere";
  fs::create_directories(outside / kHandle);
  std::ofstream(outside / kHandle / "manifest.yaml") << "manifest";
  auto target = Target();
  target.mutable_storage()->mutable_filesystem()->set_directory(outside.string());
  auto artifact = Artifact();
  artifact.mutable_storage()->mutable_filesystem()->set_directory(outside.string());

  // The answer is the same with and without a manifest.
  for (const bool published : {true, false}) {
    SCOPED_TRACE(published);
    if (!published)
      fs::remove(outside / kHandle / "manifest.yaml");
    auto metadata = RequestFor("lookup");
    *metadata.mutable_get_artifact_metadata()->mutable_target() = target;
    EXPECT_EQ(broker.HandleRequest(metadata).failure().code(), Failure::INVALID_REQUEST);

    auto restore = RequestFor("load");
    *restore.mutable_staged_restore()->mutable_artifact() = artifact;
    EXPECT_EQ(broker.HandleRequest(restore).failure().code(), Failure::INVALID_REQUEST);
  }
}

TEST_F(BrokerFilesystemArtifactTest, CommitRefusesACheckpointWithoutAManifest)
{
  Broker broker(staging_, storage_);
  auto request = RequestFor("save");
  *request.mutable_prepare_staged_checkpoint()->mutable_target() = Target();
  const auto prepared = broker.HandleRequest(request);
  ASSERT_TRUE(prepared.has_staged_checkpoint_directory()) << prepared.DebugString();
  std::ofstream(Path(prepared.staged_checkpoint_directory().image_directory()) / "pages.img") << "pages";

  request.mutable_commit();
  const auto committed = broker.HandleRequest(request);

  EXPECT_TRUE(committed.has_failure()) << committed.DebugString();
  EXPECT_FALSE(fs::exists(Store() / kHandle));
}

TEST_F(BrokerFilesystemArtifactTest, RejectsADescriptorThatDoesNotNameAPublication)
{
  Broker broker(staging_, storage_);
  for (const std::string handle : {"", "artifacts/content-uid", "artifacts/../containers/main",
           "other/content-uid/containers/main", "/artifacts/content-uid/containers/main",
           "artifacts/content-uid/containers/main/extra", "artifacts/content uid/containers/main",
           "artifacts/content-uid/containers/Main"}) {
    SCOPED_TRACE(handle);
    auto artifact = Artifact();
    artifact.set_artifact_handle(handle);
    auto request = RequestFor("load");
    *request.mutable_staged_restore()->mutable_artifact() = artifact;
    EXPECT_EQ(broker.HandleRequest(request).failure().code(), Failure::INVALID_REQUEST);
  }
}

TEST_F(BrokerFilesystemArtifactTest, RejectsATargetWithoutASafeIdentity)
{
  Broker broker(staging_, storage_);
  for (const auto& [uid, container] : std::vector<std::pair<std::string, std::string>>{
           {"", "main"}, {"content-uid", ""}, {"../escape", "main"}, {"content-uid", "a/b"},
           {"content uid", "main"}, {std::string(257, 'u'), "main"}, {"content-uid", "Main"},
           {"content-uid", std::string(64, 'c')}}) {
    SCOPED_TRACE(uid + ":" + container);
    auto target = Target();
    target.mutable_artifact()->set_artifact_uid(uid);
    target.mutable_artifact()->set_container_name(container);
    auto request = RequestFor("save");
    *request.mutable_prepare_staged_checkpoint()->mutable_target() = target;
    EXPECT_EQ(broker.HandleRequest(request).failure().code(), Failure::INVALID_REQUEST);
  }
  auto target = Target();
  target.clear_store_id();
  auto request = RequestFor("save");
  *request.mutable_prepare_staged_checkpoint()->mutable_target() = target;
  EXPECT_EQ(broker.HandleRequest(request).failure().code(), Failure::INVALID_REQUEST);
}

TEST_F(BrokerFilesystemArtifactTest, RefusesAStoreOutsideTheStorageRoot)
{
  Broker broker(staging_, storage_);
  auto target = Target();
  target.mutable_storage()->mutable_filesystem()->set_directory((staging_ / "elsewhere").string());
  auto request = RequestFor("save");
  *request.mutable_prepare_staged_checkpoint()->mutable_target() = target;

  const auto response = broker.HandleRequest(request);

  EXPECT_TRUE(response.has_failure()) << response.DebugString();
  EXPECT_FALSE(fs::exists(staging_ / "elsewhere"));
}

TEST_F(BrokerFilesystemArtifactTest, ObjectStoreBrokerServesAStoreBelowItsFilesystemStoreRoot)
{
  Broker broker(staging_, {}, nullptr, ObjectStoreConfig(), kDefaultTransactionLifetime, {}, {}, storage_);

  const auto artifact = Publish(broker, "save");
  auto request = RequestFor("load");
  *request.mutable_staged_restore()->mutable_artifact() = artifact;
  const auto restored = broker.HandleRequest(request);

  EXPECT_TRUE(fs::is_regular_file(Store() / kHandle / "manifest.yaml"));
  EXPECT_FALSE(restored.has_failure()) << restored.DebugString();
}

TEST_F(BrokerFilesystemArtifactTest, ObjectStoreBrokerRefusesAFilesystemStoreWithoutARoot)
{
  Broker broker(staging_, storage_, nullptr, ObjectStoreConfig());
  auto request = RequestFor("save");
  *request.mutable_prepare_staged_checkpoint()->mutable_target() = Target();

  const auto response = broker.HandleRequest(request);

  EXPECT_TRUE(response.has_failure()) << response.DebugString();
  EXPECT_FALSE(fs::exists(Store()));
}

TEST_F(BrokerFilesystemArtifactTest, RefusesAnEngineOtherThanPosixCopy)
{
  Broker broker(staging_, storage_);
  auto request = RequestFor("save");
  *request.mutable_prepare_staged_checkpoint()->mutable_target() = Target();
  request.mutable_prepare_staged_checkpoint()->mutable_io_engine()->mutable_model_streamer();

  EXPECT_EQ(broker.HandleRequest(request).failure().code(), Failure::INVALID_REQUEST);
}

TEST_F(BrokerFilesystemArtifactTest, CommitLeavesTheOriginRecordAndALaterContainerKeepsIt)
{
  Broker broker(staging_, storage_);
  const auto origin = Store() / "artifacts/content-uid/.origin";

  Publish(broker, "first", "main", "record-1");
  ASSERT_TRUE(fs::is_regular_file(origin));
  std::string text;
  std::ifstream(origin) >> text;
  EXPECT_EQ(text, "record-1");

  // A second container of the artifact leaves the first record in place.
  Publish(broker, "second", "sidecar", "record-2");
  std::ifstream(origin) >> text;
  EXPECT_EQ(text, "record-1");
  EXPECT_TRUE(fs::is_regular_file(Store() / "artifacts/content-uid/containers/sidecar/manifest.yaml"));
}

TEST_F(BrokerFilesystemArtifactTest, WritesNoOriginFileForAnEmptyRecord)
{
  Broker broker(staging_, storage_);
  Publish(broker, "save");
  EXPECT_FALSE(fs::exists(Store() / "artifacts/content-uid/.origin"));
  EXPECT_TRUE(fs::is_regular_file(Store() / kHandle / "manifest.yaml"));
}

TEST_F(BrokerFilesystemArtifactTest, RefusesAnOriginRecordThatIsTooLarge)
{
  Broker broker(staging_, storage_);
  auto request = RequestFor("save");
  *request.mutable_prepare_staged_checkpoint()->mutable_target() = Target("main", std::string(64 * 1024 + 1, 'x'));
  const auto response = broker.HandleRequest(request);
  ASSERT_TRUE(response.has_failure()) << response.DebugString();
  EXPECT_EQ(response.failure().code(), Failure::INVALID_REQUEST);
  EXPECT_FALSE(fs::exists(Store() / "artifacts"));
}
}  // namespace snapshot::pagebroker
