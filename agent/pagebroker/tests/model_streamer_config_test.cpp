// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#include "model_streamer_config.hpp"
#include "s3_config.hpp"
#include "daemon.hpp"

#include <gtest/gtest.h>

#include <cstdlib>
#include <fstream>
#include <map>

#include "tests/credential_environment.hpp"
#include "tests/temporary_directory.hpp"
#include "transfer/engine/model_streamer/model_streamer_transfer_engine.hpp"

namespace snapshot::pagebroker::model_streamer::settings {
namespace {
class ModelStreamerConfigTest : public ::testing::Test {
 protected:
  void SetUp() override
  {
    for (const auto* suffix : {"FS_STRATEGY", "FS_QUEUE_DEPTH", "FS_CHUNK_BYTESIZE", "FS_MAX_ENGINES",
        "CHUNK_BYTESIZE", "PROCESS_GROUP_SIZE", "OBJ_CONCURRENCY", "CONCURRENCY", "S3_TARGET_GBPS",
        "S3_MAX_CONNECTIONS", "S3_MAX_INFLIGHT_MIB", "S3_MAX_RETRIES", "S3_TIMEOUT", "S3_REQUEST_TIMEOUT_MS",
        "S3_LOW_SPEED_LIMIT", "LOG_LEVEL", "LOG_TO_STDERR", "S3_USE_VIRTUAL_ADDRESSING"})
      SaveAndClear(std::string("RUNAI_STREAMER_") + suffix);
  }
  void TearDown() override
  {
    for (const auto& [name, value] : previous_) {
      if (value)
        setenv(name.c_str(), value->c_str(), 1);
      else
        unsetenv(name.c_str());
    }
  }
  void SaveAndClear(const std::string& name)
  {
    const auto* value = std::getenv(name.c_str());
    previous_[name] = value ? std::optional<std::string>(value) : std::nullopt;
    unsetenv(name.c_str());
  }
  test::CredentialEnvironment credentials_;
  std::map<std::string, std::optional<std::string>> previous_;
};

TEST_F(ModelStreamerConfigTest, OmissionUsesLibraryAndPageBrokerDefaults)
{
  auto options = ResolveOptions(ParseConfig("{}"));
  EXPECT_TRUE(options.NativeEnvironment().empty());
  S3Config storage;
  options = ResolveOptions({}, &storage);
  const auto env = options.NativeEnvironment();
  EXPECT_EQ(env.at("RUNAI_STREAMER_S3_MAX_RETRIES"), "3");
  EXPECT_EQ(env.at("RUNAI_STREAMER_S3_TIMEOUT"), "0");
  EXPECT_EQ(env.at("RUNAI_STREAMER_S3_REQUEST_TIMEOUT_MS"), "60000");
  EXPECT_EQ(env.at("RUNAI_STREAMER_S3_MAX_INFLIGHT_MIB"), "512");
  EXPECT_EQ(env.at("RUNAI_STREAMER_CHUNK_BYTESIZE"), "16777216");
  EXPECT_EQ(env.at("RUNAI_STREAMER_S3_MAX_CONNECTIONS"), "4");
  EXPECT_FALSE(env.contains("RUNAI_STREAMER_FS_QUEUE_DEPTH"));
}

TEST_F(ModelStreamerConfigTest, AFileWithOnlyLimitsSetsTheReaderDefaults)
{
  const auto limits = ParseS3Config(R"({"limits":{"uploadPartBytes":8388608,"requestSeconds":30}})");
  const auto env = ResolveOptions({}, &limits).NativeEnvironment();
  EXPECT_EQ(env.at("RUNAI_STREAMER_S3_MAX_RETRIES"), "3");
  EXPECT_EQ(env.at("RUNAI_STREAMER_S3_REQUEST_TIMEOUT_MS"), "30000");
  EXPECT_EQ(env.at("RUNAI_STREAMER_CHUNK_BYTESIZE"), "8388608");
}

TEST_F(ModelStreamerConfigTest, UploadTuningDoesNotChangeReaderMemoryOrConnections)
{
  S3Config storage;
  storage.transfer.upload_limits.buffer_budget = 2ULL * 1024 * 1024 * 1024;
  storage.transfer.upload_limits.active_files = 4;
  const auto options = ResolveOptions({}, &storage);
  EXPECT_EQ(options.s3_max_inflight_mib, 512);
  EXPECT_EQ(options.s3_max_connections, 4);
}

TEST_F(ModelStreamerConfigTest, ResolvesJsonBeforeEnvironmentBeforeUploadFallback)
{
  setenv("RUNAI_STREAMER_S3_MAX_CONNECTIONS", "invalid-but-overridden", 1);
  setenv("RUNAI_STREAMER_S3_MAX_INFLIGHT_MIB", "32", 1);
  setenv("RUNAI_STREAMER_S3_MAX_RETRIES", "0", 1);
  setenv("RUNAI_STREAMER_CONCURRENCY", "6", 1);
  setenv("RUNAI_STREAMER_OBJ_CONCURRENCY", "3", 1);
  S3Config storage;
  auto options = ResolveOptions(ParseConfig(R"({
    "s3Reader":{"maxConnections":8},"logging":{"toStderr":false}
  })"), &storage);
  EXPECT_EQ(options.s3_max_connections, 8);
  EXPECT_EQ(options.s3_max_inflight_mib, 32);
  EXPECT_EQ(options.s3_max_retries, 0);
  EXPECT_EQ(options.s3_concurrency, 3);
  EXPECT_EQ(storage.transfer.upload_limits.active_files, 2U);
  EXPECT_EQ(storage.transfer.upload_limits.buffer_budget, 1024ULL * 1024 * 1024);
  EXPECT_EQ(std::string(std::getenv("RUNAI_STREAMER_S3_MAX_CONNECTIONS")), "invalid-but-overridden");
  ConfigureEnvironment(options, &storage);
  EXPECT_NO_THROW(options.ValidateEnvironment());
  EXPECT_STREQ(std::getenv("RUNAI_STREAMER_S3_MAX_CONNECTIONS"), "8");
  EXPECT_STREQ(std::getenv("RUNAI_STREAMER_LOG_TO_STDERR"), "0");
  EXPECT_STREQ(std::getenv("AWS_CA_BUNDLE"), "");
}

TEST_F(ModelStreamerConfigTest, LegacyConcurrencySuppliesS3Pool)
{
  setenv("RUNAI_STREAMER_CONCURRENCY", "4", 1);
  const auto options = ResolveOptions({});
  EXPECT_EQ(options.s3_concurrency, 4);
}

TEST_F(ModelStreamerConfigTest, AppliesAllNativeSettingsAndSharedConnection)
{
  const auto options = ParseConfig(R"({
    "readChunkBytes":8388608,"processGroupSize":2,
    "s3Reader":{"concurrency":2,"targetGbps":10,"maxConnections":8,"maxInflightMiB":64,
                "maxRetries":0,"retryWindowSeconds":0,"lowSpeedTimeoutMs":2000,"lowSpeedBytesPerSecond":1024},
    "logging":{"level":"DEBUG","toStderr":true}
  })");
  S3Config storage;
  storage.transfer.connection.use_virtual_addressing = false;
  storage.transfer.connection.ca_file = "/test/ca.pem";
  ConfigureEnvironment(options, &storage);
  const std::map<std::string, std::string> expected{
      {"CHUNK_BYTESIZE", "8388608"},
      {"PROCESS_GROUP_SIZE", "2"}, {"OBJ_CONCURRENCY", "2"}, {"S3_TARGET_GBPS", "10"},
      {"S3_MAX_CONNECTIONS", "8"}, {"S3_MAX_INFLIGHT_MIB", "64"}, {"S3_MAX_RETRIES", "0"},
      {"S3_TIMEOUT", "0"}, {"S3_REQUEST_TIMEOUT_MS", "2000"}, {"S3_LOW_SPEED_LIMIT", "1024"},
      {"LOG_LEVEL", "DEBUG"}, {"LOG_TO_STDERR", "1"}};
  for (const auto& [suffix, value] : expected)
    EXPECT_STREQ(std::getenv(("RUNAI_STREAMER_" + suffix).c_str()), value.c_str()) << suffix;
  // The addressing mode goes to each native session, not to the environment.
  EXPECT_EQ(std::getenv("RUNAI_STREAMER_S3_USE_VIRTUAL_ADDRESSING"), nullptr);
  EXPECT_STREQ(std::getenv("AWS_CA_BUNDLE"), "/test/ca.pem");
  EXPECT_STREQ(std::getenv("AWS_EC2_METADATA_DISABLED"), "true");
  EXPECT_NO_THROW(options.ValidateEnvironment());
  setenv("RUNAI_STREAMER_OBJ_CONCURRENCY", "7", 1);
  EXPECT_THROW(options.ValidateEnvironment(), std::invalid_argument);
}

TEST_F(ModelStreamerConfigTest, DefaultCredentialChainKeepsOnlyWorkloadIdentityForTheNativeReader)
{
  setenv("AWS_ACCESS_KEY_ID", "fake-ambient-key", 1);
  setenv("AWS_SECRET_ACCESS_KEY", "fake-ambient-secret", 1);
  setenv("AWS_SESSION_TOKEN", "fake-ambient-token", 1);
  setenv("AWS_PROFILE", "other", 1);
  setenv("AWS_ENDPOINT_URL_STS", "https://sts.example.test", 1);
  setenv("AWS_ROLE_ARN", "arn:aws:iam::000000000000:role/fake-role", 1);
  setenv("AWS_WEB_IDENTITY_TOKEN_FILE", "/var/run/fake/web-identity-token", 1);
  S3Config storage;
  storage.transfer.connection.region = "us-west-2";
  ConfigureEnvironment(Options{}, &storage);
  for (const auto* name : {"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_PROFILE",
                           "AWS_ENDPOINT_URL_STS"})
    EXPECT_EQ(std::getenv(name), nullptr) << name;
  EXPECT_STREQ(std::getenv("AWS_CONFIG_FILE"), "/dev/null");
  EXPECT_STREQ(std::getenv("AWS_SHARED_CREDENTIALS_FILE"), "/dev/null");
  EXPECT_STREQ(std::getenv("AWS_ROLE_ARN"), "arn:aws:iam::000000000000:role/fake-role");
  EXPECT_STREQ(std::getenv("AWS_WEB_IDENTITY_TOKEN_FILE"), "/var/run/fake/web-identity-token");
  EXPECT_STREQ(std::getenv("AWS_DEFAULT_REGION"), "us-west-2");
  EXPECT_STREQ(std::getenv("AWS_REGION"), "us-west-2");

  unsetenv("AWS_DEFAULT_REGION");
  setenv("AWS_REGION", "eu-central-1", 1);
  ConfigureEnvironment(Options{}, &storage);
  EXPECT_STREQ(std::getenv("AWS_DEFAULT_REGION"), "eu-central-1");

  setenv("AWS_DEFAULT_REGION", "ap-south-1", 1);
  ConfigureEnvironment(Options{}, &storage);
  EXPECT_STREQ(std::getenv("AWS_DEFAULT_REGION"), "eu-central-1");

  unsetenv("AWS_REGION");
  setenv("AWS_DEFAULT_REGION", "ap-south-1", 1);
  ConfigureEnvironment(Options{}, &storage);
  EXPECT_STREQ(std::getenv("AWS_DEFAULT_REGION"), "ap-south-1");
}

TEST_F(ModelStreamerConfigTest, WithoutAStartupStoreTheDefaultChainIgnoresAmbientCredentials)
{
  setenv("AWS_ACCESS_KEY_ID", "fake-ambient-key", 1);
  setenv("AWS_SECRET_ACCESS_KEY", "fake-ambient-secret", 1);
  setenv("AWS_PROFILE", "other", 1);
  setenv("AWS_ROLE_ARN", "arn:aws:iam::000000000000:role/fake-role", 1);
  setenv("AWS_WEB_IDENTITY_TOKEN_FILE", "/var/run/fake/web-identity-token", 1);
  setenv("AWS_DEFAULT_REGION", "eu-central-1", 1);
  ConfigureEnvironment(Options{}, nullptr);
  // The configured token exchange region stays for a request with no credentials.
  EXPECT_STREQ(std::getenv("AWS_DEFAULT_REGION"), "eu-central-1");
  EXPECT_STREQ(std::getenv("AWS_REGION"), "eu-central-1");
  for (const auto* name : {"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_PROFILE"})
    EXPECT_EQ(std::getenv(name), nullptr) << name;
  EXPECT_STREQ(std::getenv("AWS_CONFIG_FILE"), "/dev/null");
  EXPECT_STREQ(std::getenv("AWS_SHARED_CREDENTIALS_FILE"), "/dev/null");
  EXPECT_STREQ(std::getenv("AWS_EC2_METADATA_DISABLED"), "true");
  EXPECT_STREQ(std::getenv("AWS_ROLE_ARN"), "arn:aws:iam::000000000000:role/fake-role");
  EXPECT_STREQ(std::getenv("AWS_WEB_IDENTITY_TOKEN_FILE"), "/var/run/fake/web-identity-token");
}

TEST_F(ModelStreamerConfigTest, WithoutAStartupStoreTheConfiguredCaBundleIsKept)
{
  SaveAndClear("AWS_CA_BUNDLE");
  setenv("AWS_CA_BUNDLE", "/etc/snapshot/ca/ca.crt", 1);
  ConfigureEnvironment(Options{}, nullptr);
  EXPECT_STREQ(std::getenv("AWS_CA_BUNDLE"), "/etc/snapshot/ca/ca.crt");

  unsetenv("AWS_CA_BUNDLE");
  ConfigureEnvironment(Options{}, nullptr);
  EXPECT_EQ(std::getenv("AWS_CA_BUNDLE"), nullptr) << "no bundle keeps the system roots";
}

TEST_F(ModelStreamerConfigTest, StaticCredentialsStillIsolateTheAmbientEnvironment)
{
  setenv("AWS_ACCESS_KEY_ID", "fake-ambient-key", 1);
  setenv("AWS_SECRET_ACCESS_KEY", "fake-ambient-secret", 1);
  setenv("AWS_PROFILE", "other", 1);
  setenv("AWS_SHARED_CREDENTIALS_FILE", "/mounted/credentials", 1);
  setenv("AWS_ROLE_ARN", "arn:aws:iam::000000000000:role/fake-role", 1);
  setenv("AWS_REGION", "eu-central-1", 1);
  S3Config storage;
  storage.transfer.connection.region = "us-west-2";
  storage.transfer.connection.access_key_id = "fake-key";
  storage.transfer.connection.secret_access_key = "fake-secret";
  ConfigureEnvironment(Options{}, &storage);
  // A request for another store with no credentials uses the default chain in this process.
  for (const auto* name : {"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_PROFILE"})
    EXPECT_EQ(std::getenv(name), nullptr) << name;
  EXPECT_STREQ(std::getenv("AWS_SHARED_CREDENTIALS_FILE"), "/dev/null");
  EXPECT_STREQ(std::getenv("AWS_CONFIG_FILE"), "/dev/null");
  EXPECT_STREQ(std::getenv("AWS_EC2_METADATA_DISABLED"), "true");
  EXPECT_STREQ(std::getenv("AWS_ROLE_ARN"), "arn:aws:iam::000000000000:role/fake-role");
  // The configured token exchange region stays. The region of the static store is not used for it.
  EXPECT_STREQ(std::getenv("AWS_DEFAULT_REGION"), "eu-central-1");
  EXPECT_STREQ(std::getenv("AWS_REGION"), "eu-central-1");
  unsetenv("AWS_REGION");
  unsetenv("AWS_DEFAULT_REGION");
  ConfigureEnvironment(Options{}, &storage);
  EXPECT_EQ(std::getenv("AWS_DEFAULT_REGION"), nullptr);
}

TEST_F(ModelStreamerConfigTest, RestoreBatchBudgetIsLocalAndPreservedDuringResolution)
{
  EXPECT_FALSE(ParseConfig("{}").restore_batch_bytes);
  const auto options = ResolveOptions(ParseConfig(R"({"restoreBatchBytes":200000000000})"));
  EXPECT_EQ(options.restore_batch_bytes, 200'000'000'000ULL);
  EXPECT_TRUE(options.NativeEnvironment().empty());
  EXPECT_NO_THROW(options.ValidateEnvironment());
  auto invalid = options;
  invalid.restore_batch_bytes = 0;
  EXPECT_THROW(invalid.Validate(), std::invalid_argument);
}

TEST_F(ModelStreamerConfigTest, RestorePreparationSlotsAreLocalAndBounded)
{
  EXPECT_FALSE(ParseConfig("{}").restore_preparation_slots);
  for (unsigned slots : {1U, 2U, 3U, 4U, 5U, 20U}) {
    const auto options = ResolveOptions(ParseConfig("{\"restorePreparationSlots\":" + std::to_string(slots) + "}"));
    EXPECT_EQ(options.restore_preparation_slots, slots);
    EXPECT_TRUE(options.NativeEnvironment().empty());
    EXPECT_NO_THROW(options.ValidateEnvironment());
  }
  for (unsigned slots : {0U, 21U}) {
    Options invalid;
    invalid.restore_preparation_slots = slots;
    EXPECT_THROW(invalid.Validate(), std::invalid_argument);
  }
}

TEST_F(ModelStreamerConfigTest, RestorePreallocationIsLocalAndOptional)
{
  EXPECT_FALSE(ParseConfig("{}").restore_preallocate);
  for (const bool value : {false, true}) {
    const auto options = ResolveOptions(ParseConfig(std::string(R"({"restorePreallocate":)") +
                                                    (value ? "true" : "false") + "}"));
    EXPECT_EQ(options.restore_preallocate, value);
    EXPECT_TRUE(options.NativeEnvironment().empty());
    EXPECT_NO_THROW(options.ValidateEnvironment());
  }
  EXPECT_THROW(ParseConfig(R"({"restorePreallocate":1})"), std::invalid_argument);
  EXPECT_THROW(ParseConfig(R"({"restorePreallocate":"false"})"), std::invalid_argument);
}

TEST_F(ModelStreamerConfigTest, RejectsMalformedConfigurationWithoutEchoingValues)
{
  for (const auto* text : {
      "[]", "null", "{", R"({"unknown-secret":"do-not-print"})", R"({"readChunkBytes":1,"readChunkBytes":2})",
      R"({"restoreBatchBytes":0})", R"({"restoreBatchBytes":-1})", R"({"restoreBatchBytes":1.5})",
      R"({"restoreBatchBytes":"64GB"})", R"({"restoreBatchBytes":null})", R"({"restoreBatchBytes":true})",
      R"({"restoreBatchBytes":18446744073709551616})", R"({"restoreBatchBytes":1,"restoreBatchBytes":2})",
      R"({"restorePreparationSlots":0})", R"({"restorePreparationSlots":21})", R"({"restorePreparationSlots":-1})",
      R"({"restorePreparationSlots":2.0})", R"({"restorePreparationSlots":"do-not-print"})",
      R"({"restorePreparationSlots":true})", R"({"restorePreparationSlots":null})",
      R"({"restorePreparationSlots":18446744073709551616})",
      R"({"restorePreparationSlots":1,"restorePreparationSlots":2})",
      R"({"filesystem":{}})", R"({"filesystem":{"strategies":["sync_buffered"]}})",
      R"({"s3Reader":{"concurrency":-1}})", R"({"s3Reader":{"concurrency":1.0}})",
      R"({"s3Reader":{"concurrency":"2"}})", R"({"s3Reader":{"concurrency":1025}})",
      R"({"s3Reader":{"maxConnections":18446744073709551616}})",
      R"({"logging":{"level":"do-not-print"}})", R"({"logging":{"toStderr":1}})"}) {
    SCOPED_TRACE(text);
    try {
      ParseConfig(text);
      FAIL() << "accepted invalid configuration";
    }
    catch (const std::invalid_argument& error) {
      EXPECT_EQ(std::string(error.what()).find("do-not-print"), std::string::npos);
    }
  }
  EXPECT_THROW(ParseConfig(std::string(65537, ' ')), std::invalid_argument);
}

TEST_F(ModelStreamerConfigTest, InvalidEnvironmentFailsBeforeAnySettingsAreApplied)
{
  S3Config storage;
  for (const char* value : {"bad", "", "-1", "+1", " 1", "1x", "1.0", "18446744073709551616"}) {
    SCOPED_TRACE(value);
    setenv("RUNAI_STREAMER_S3_MAX_CONNECTIONS", value, 1);
    EXPECT_THROW(ResolveOptions({}, &storage), std::invalid_argument);
    EXPECT_EQ(std::getenv("RUNAI_STREAMER_S3_MAX_RETRIES"), nullptr);
    EXPECT_EQ(std::getenv("AWS_CA_BUNDLE"), nullptr);
  }
}

TEST_F(ModelStreamerConfigTest, DaemonRejectsRelativeCaBeforeApplyingSettings)
{
  setenv("AWS_CA_BUNDLE", "relative/ca.pem", 1);
  test::TemporaryDirectory root;
  const auto credentials = root.path() / "credentials";
  std::ofstream(credentials) << "[default]\naws_access_key_id=fake-key\naws_secret_access_key=fake-secret\n";
  setenv("AWS_SHARED_CREDENTIALS_FILE", credentials.c_str(), 1);
  DaemonOptions options;
  options.enable_gpu = false;
  // If CA validation regresses, the long socket path still prevents a server loop.
  options.socket_path = root.path() / std::string(120, 's');
  options.staging_directory = root.path() / "staging";
  options.storage_root = root.path() / "storage";
  options.storage_config = root.path() / "s3.json";
  std::ofstream(options.storage_config) << R"({"storeId":"test-store","endpoint":"https://s3.example.test",
      "region":"us-east-1","bucket":"checkpoint-bucket"})";
  EXPECT_EQ(RunDaemon(options), ExitCode::INVALID_ARGUMENTS);
  EXPECT_EQ(std::getenv("RUNAI_STREAMER_S3_MAX_RETRIES"), nullptr);
  EXPECT_STREQ(std::getenv("AWS_CA_BUNDLE"), "relative/ca.pem");
  EXPECT_FALSE(std::filesystem::exists(options.staging_directory));
  EXPECT_FALSE(std::filesystem::exists(options.socket_path));
}

TEST_F(ModelStreamerConfigTest, DoesNotInterpretOrOverwriteFilesystemEnvironment)
{
  setenv("RUNAI_STREAMER_FS_STRATEGY", "unused-by-pagebroker", 1);
  setenv("RUNAI_STREAMER_FS_QUEUE_DEPTH", "unused-by-pagebroker", 1);
  const auto options = ResolveOptions({});
  EXPECT_TRUE(options.NativeEnvironment().empty());
  ConfigureEnvironment(options);
  EXPECT_STREQ(std::getenv("RUNAI_STREAMER_FS_STRATEGY"), "unused-by-pagebroker");
  EXPECT_STREQ(std::getenv("RUNAI_STREAMER_FS_QUEUE_DEPTH"), "unused-by-pagebroker");
}

TEST_F(ModelStreamerConfigTest, ReadsBoundedFiles)
{
  test::TemporaryDirectory root;
  const auto path = root.path() / "streamer.json";
  EXPECT_THROW(ReadConfig(path), std::invalid_argument);
  std::ofstream(path) << R"({"s3Reader":{"concurrency":2}})";
  EXPECT_EQ(ReadConfig(path).s3_concurrency, 2);
  std::string text = R"({"s3Reader":{"concurrency":2}})";
  text.resize(65536, ' ');
  std::ofstream(path) << text;
  EXPECT_EQ(ReadConfig(path).s3_concurrency, 2);
  std::ofstream(path) << text << ' ';
  EXPECT_THROW(ReadConfig(path), std::invalid_argument);
  EXPECT_THROW(ReadConfig(root.path()), std::invalid_argument);
}
}  // namespace
}  // namespace snapshot::pagebroker::model_streamer::settings
