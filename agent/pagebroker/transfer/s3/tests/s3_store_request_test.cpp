// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#include "transfer/s3/s3_store_request.hpp"

#include <gtest/gtest.h>

#include <chrono>
#include <stdexcept>
#include <string>
#include <string_view>

namespace snapshot::pagebroker {
namespace {
constexpr char kStoreId[] = "request-store";
constexpr char kFakeCredentials[] =
    "[default]\naws_access_key_id=fake-access\naws_secret_access_key=fake-secret\naws_session_token=fake-session\n";

class S3StoreRequestTest : public ::testing::Test {
 protected:
  void SetUp() override
  {
    defaults_.store_id = "startup-store";
    defaults_.bucket = "startup-bucket";
    defaults_.prefix = "startup-prefix";
    auto& connection = defaults_.transfer.connection;
    connection.endpoint = "https://startup.example.invalid";
    connection.region = "startup-region";
    connection.use_virtual_addressing = false;
    connection.ca_file = "/test-only/startup-ca.pem";
    connection.access_key_id = "fake-startup-access";
    connection.secret_access_key = "fake-startup-secret";
    connection.session_token = "fake-startup-session";
    defaults_.transfer.upload_limits.active_files = 2;
    defaults_.transfer.restore_timeout = std::chrono::seconds(19);
    defaults_.transaction_lifetime = std::chrono::seconds(31);
    defaults_.staging_bytes = 5000;
    defaults_.active_transactions = 3;

    storage_.set_endpoint("https://request.example.invalid");
    storage_.set_region("request-region");
    storage_.set_bucket("request-bucket");
    storage_.set_prefix("checkpoints/source");
  }

  S3Config MakeConfig() const { return MakeStoreConfig(defaults_, kStoreId, storage_); }

  S3Config defaults_;
  S3Storage storage_;
};

TEST_F(S3StoreRequestTest, RequiresAValidStoreId)
{
  EXPECT_EQ(MakeConfig().store_id, kStoreId);
  for (const auto& id : {std::string{}, std::string(257, 'x'), std::string("store\nname")})
    EXPECT_THROW(MakeStoreConfig(defaults_, id, storage_), std::invalid_argument);
}

TEST_F(S3StoreRequestTest, RequiresAnEndpointAndARegion)
{
  const auto config = MakeConfig();
  EXPECT_EQ(config.transfer.connection.endpoint, storage_.endpoint());
  EXPECT_EQ(config.transfer.connection.region, storage_.region());

  storage_.clear_region();
  EXPECT_THROW(MakeConfig(), std::invalid_argument);
  storage_.set_region("request-region");
  storage_.clear_endpoint();
  EXPECT_THROW(MakeConfig(), std::invalid_argument);
}

TEST_F(S3StoreRequestTest, RequiresHttpsOrExplicitlyAllowedHttp)
{
  EXPECT_NO_THROW(MakeConfig());
  storage_.set_endpoint("http://request.example.invalid");
  EXPECT_THROW(MakeConfig(), std::invalid_argument);
  storage_.set_allow_http(true);
  EXPECT_NO_THROW(MakeConfig());
  storage_.set_endpoint("ftp://request.example.invalid");
  EXPECT_THROW(MakeConfig(), std::invalid_argument);
}

TEST_F(S3StoreRequestTest, DefaultsToVirtualAddressingAndAcceptsPathAddressing)
{
  EXPECT_TRUE(MakeConfig().transfer.connection.use_virtual_addressing);
  storage_.set_addressing("virtual");
  EXPECT_TRUE(MakeConfig().transfer.connection.use_virtual_addressing);
  storage_.set_addressing("path");
  EXPECT_FALSE(MakeConfig().transfer.connection.use_virtual_addressing);
  storage_.set_addressing("auto");
  EXPECT_THROW(MakeConfig(), std::invalid_argument);
}

TEST_F(S3StoreRequestTest, ValidatesBucketAndPrefix)
{
  const auto config = MakeConfig();
  EXPECT_EQ(config.bucket, storage_.bucket());
  EXPECT_EQ(config.prefix, storage_.prefix());
  storage_.clear_prefix();
  EXPECT_TRUE(MakeConfig().prefix.empty());
  storage_.set_prefix("../checkpoints");
  EXPECT_THROW(MakeConfig(), std::invalid_argument);
  storage_.clear_prefix();
  storage_.set_bucket("bucket/with-slash");
  EXPECT_THROW(MakeConfig(), std::invalid_argument);
}

TEST_F(S3StoreRequestTest, UsesTheRequestCredentialsOrClearsStartupKeys)
{
  const auto default_chain = MakeConfig().transfer.connection;
  EXPECT_TRUE(default_chain.access_key_id.empty());
  EXPECT_TRUE(default_chain.secret_access_key.empty());
  EXPECT_TRUE(default_chain.session_token.empty());

  storage_.set_credentials(kFakeCredentials);
  const auto explicit_credentials = MakeConfig().transfer.connection;
  // Compare with booleans so a failure cannot print a credential.
  EXPECT_TRUE(explicit_credentials.access_key_id == "fake-access");
  EXPECT_TRUE(explicit_credentials.secret_access_key == "fake-secret");
  EXPECT_TRUE(explicit_credentials.session_token == "fake-session");
}

TEST_F(S3StoreRequestTest, CredentialErrorsExcludeTheSuppliedSecret)
{
  constexpr char kFakeSecret[] = "fake-sensitive-value";
  storage_.set_credentials(std::string("[default]\naws_secret_access_key=") + kFakeSecret);
  try {
    (void)MakeConfig();
    FAIL() << "expected invalid credentials to be refused";
  }
  catch (const std::invalid_argument& error) {
    EXPECT_TRUE(std::string_view(error.what()).find(kFakeSecret) == std::string_view::npos);
  }
}

TEST_F(S3StoreRequestTest, AcceptsValidCaBundleAndKeepsSharedPath)
{
  EXPECT_NO_THROW(MakeConfig());
  storage_.set_ca_bundle("-----BEGIN CERTIFICATE-----\nQUJD\n-----END CERTIFICATE-----\n");
  EXPECT_EQ(MakeConfig().transfer.connection.ca_file, defaults_.transfer.connection.ca_file);
}

TEST_F(S3StoreRequestTest, RefusesInvalidCaBundle)
{
  storage_.set_ca_bundle("invalid bundle");
  EXPECT_THROW(MakeConfig(), std::invalid_argument);
}

TEST_F(S3StoreRequestTest, RetainsAndValidatesStartupLimits)
{
  const auto config = MakeConfig();
  EXPECT_EQ(config.transfer.connection.ca_file, defaults_.transfer.connection.ca_file);
  EXPECT_EQ(config.transfer.upload_limits, defaults_.transfer.upload_limits);
  EXPECT_EQ(config.transfer.restore_timeout, defaults_.transfer.restore_timeout);
  EXPECT_EQ(config.transaction_lifetime, defaults_.transaction_lifetime);
  EXPECT_EQ(config.staging_bytes, defaults_.staging_bytes);
  EXPECT_EQ(config.active_transactions, defaults_.active_transactions);
  defaults_.transfer.restore_timeout = std::chrono::milliseconds::zero();
  EXPECT_THROW(MakeConfig(), std::invalid_argument);
}

TEST(S3ArtifactDescriptorTest, ReturnsOnlyTheStoreIdAndHandle)
{
  PublishedArtifact artifact;
  artifact.set_store_id(kStoreId);
  artifact.set_artifact_handle("artifacts/checkpoint/containers/main");
  artifact.mutable_storage()->mutable_s3()->set_credentials(kFakeCredentials);
  artifact.GetReflection()->MutableUnknownFields(&artifact)->AddLengthDelimited(99, "future field");

  const auto descriptor = ArtifactDescriptor(artifact);
  EXPECT_EQ(descriptor.store_id(), artifact.store_id());
  EXPECT_EQ(descriptor.artifact_handle(), artifact.artifact_handle());
  EXPECT_FALSE(descriptor.has_storage());
  EXPECT_TRUE(descriptor.GetReflection()->GetUnknownFields(descriptor).empty());
  EXPECT_TRUE(artifact.has_storage());
}

TEST(S3ArtifactDescriptorTest, RetainsTheFilesystemStore)
{
  PublishedArtifact artifact;
  artifact.set_store_id(kStoreId);
  artifact.set_artifact_handle("artifacts/checkpoint/containers/main");
  artifact.mutable_storage()->mutable_filesystem()->set_directory("/checkpoints");

  const auto descriptor = ArtifactDescriptor(artifact);
  EXPECT_EQ(descriptor.store_id(), artifact.store_id());
  EXPECT_EQ(descriptor.artifact_handle(), artifact.artifact_handle());
  ASSERT_TRUE(descriptor.storage().has_filesystem());
  EXPECT_EQ(descriptor.storage().filesystem().directory(), "/checkpoints");
}
}  // namespace
}  // namespace snapshot::pagebroker
