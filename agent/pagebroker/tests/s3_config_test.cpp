// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#include "s3_config.hpp"

#include <gtest/gtest.h>
#include <fstream>
#include <cstdlib>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "daemon.hpp"
#include "pagebroker_types.hpp"
#include "transfer/engine/transfer_engine.hpp"

#include "tests/temporary_directory.hpp"
#include <nlohmann/json.hpp>

namespace snapshot::pagebroker {
namespace {
using Json = nlohmann::json;
const char* kConfig = R"({"storeId":"test-store","endpoint":"https://s3.example.test","region":"us-east-1","bucket":"checkpoint-bucket","prefix":"snapshots"})";

class S3CredentialsTest : public ::testing::Test {
 protected:
  void SetUp() override
  {
    for (const auto* name : {"AWS_SHARED_CREDENTIALS_FILE", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY",
                            "AWS_SESSION_TOKEN", "AWS_PROFILE", "AWS_CA_BUNDLE", "RUNAI_STREAMER_LOG_LEVEL"}) {
      const auto* value = std::getenv(name);
      saved_.push_back({name, value ? std::optional<std::string>(value) : std::nullopt});
      unsetenv(name);
    }
    setenv("AWS_SHARED_CREDENTIALS_FILE", file_.c_str(), 1);
  }
  void TearDown() override
  {
    for (const auto& [name, value] : saved_) {
      if (value) setenv(name.c_str(), value->c_str(), 1);
      else unsetenv(name.c_str());
    }
  }
  void Write(const std::string& text) { std::ofstream(file_, std::ios::binary) << text; }
  S3Connection Load() { return LoadS3Credentials(ParseS3Config(kConfig).transfer.connection); }
  test::TemporaryDirectory root_;
  std::filesystem::path file_ = root_.path() / "credentials";
  std::vector<std::pair<std::string, std::optional<std::string>>> saved_;
};

TEST_F(S3CredentialsTest, ReadsDefaultProfileWithoutMixingCredentialSources)
{
  Write("# comment\r\n[other]\r\naws_access_key_id=other\r\n; comment\r\n[default]\r\n"
        " aws_access_key_id = file-key \r\naws_secret_access_key = fake-secret=with=padding\r\n"
        "aws_session_token = fake-token==\r\n");
  setenv("AWS_ACCESS_KEY_ID", "environment-key", 1);
  setenv("AWS_SECRET_ACCESS_KEY", "environment-secret", 1);
  setenv("AWS_SESSION_TOKEN", "environment-token", 1);
  setenv("AWS_PROFILE", "other", 1);
  const auto connection = Load();
  EXPECT_EQ(connection.access_key_id, "file-key");
  EXPECT_EQ(connection.secret_access_key, "fake-secret=with=padding");
  EXPECT_EQ(connection.session_token, "fake-token==");
  EXPECT_EQ(connection.region, "us-east-1");
  Write("[default]\naws_access_key_id=replacement\naws_secret_access_key=fake-secret\n");
  EXPECT_EQ(connection.access_key_id, "file-key"); // The running client retains its snapshot.
  EXPECT_EQ(Load().access_key_id, "replacement");
  EXPECT_TRUE(Load().session_token.empty());
}

TEST_F(S3CredentialsTest, ReadsSecretProjectionSymlink)
{
  Write("[default]\naws_access_key_id=fake-key\naws_secret_access_key=fake-secret\n");
  const auto link = root_.path() / "mounted-secret";
  std::filesystem::create_symlink(file_, link);
  setenv("AWS_SHARED_CREDENTIALS_FILE", link.c_str(), 1);
  EXPECT_EQ(Load().access_key_id, "fake-key");
}

TEST_F(S3CredentialsTest, RejectsMissingMalformedAndOversizedCredentialsWithoutFallback)
{
  setenv("AWS_ACCESS_KEY_ID", "environment-key", 1);
  setenv("AWS_SECRET_ACCESS_KEY", "environment-secret", 1);
  EXPECT_THROW(Load(), std::invalid_argument); // Missing file.
  for (const std::string& text : {std::string(), std::string("[other]\naws_access_key_id=fake\naws_secret_access_key=fake\n"),
       std::string("[default]\naws_access_key_id=fake\n"), std::string("[default]\nprivate-secret-value\n"),
       std::string("[default]\naws_access_key_id=a\naws_access_key_id=b\naws_secret_access_key=fake\n"),
       std::string("[default]\naws_access_key_id=fake\naws_secret_access_key=\n"), std::string(65537, 'x'),
       std::string(1, '\0')}) {
    Write(text);
    try { (void)Load(); FAIL() << "invalid credentials accepted"; }
    catch (const std::invalid_argument& error) { EXPECT_EQ(std::string(error.what()).find("private-secret-value"), std::string::npos); }
  }
  setenv("AWS_SHARED_CREDENTIALS_FILE", root_.path().c_str(), 1);
  EXPECT_THROW(Load(), std::invalid_argument);
}

TEST_F(S3CredentialsTest, SelectsDefaultCredentialChainWithoutCredentialsFile)
{
  setenv("AWS_ACCESS_KEY_ID", "environment-key", 1);
  setenv("AWS_SECRET_ACCESS_KEY", "environment-secret", 1);
  setenv("AWS_SESSION_TOKEN", "environment-token", 1);
  unsetenv("AWS_SHARED_CREDENTIALS_FILE");
  auto connection = Load();
  EXPECT_TRUE(connection.UsesDefaultCredentialChain());
  EXPECT_TRUE(connection.secret_access_key.empty());
  EXPECT_TRUE(connection.session_token.empty());
  setenv("AWS_SHARED_CREDENTIALS_FILE", "", 1);
  EXPECT_TRUE(Load().UsesDefaultCredentialChain());
  auto stale = ParseS3Config(kConfig).transfer.connection;
  stale.access_key_id = "stale-key";
  stale.secret_access_key = "stale-secret";
  EXPECT_TRUE(LoadS3Credentials(stale).UsesDefaultCredentialChain());
  setenv("AWS_CA_BUNDLE", "/mounted/ca.pem", 1);
  EXPECT_EQ(Load().ca_file, "/mounted/ca.pem");
}

TEST_F(S3CredentialsTest, PreservesCaValidationAndBoundedRead)
{
  std::string text = "[default]\naws_access_key_id=fake-key\naws_secret_access_key=fake-secret\n#";
  text.resize(65536, 'x');
  Write(text);
  EXPECT_NO_THROW(Load());
  setenv("AWS_CA_BUNDLE", "relative/ca.pem", 1);
  EXPECT_THROW(Load(), std::invalid_argument);
  setenv("AWS_CA_BUNDLE", "/mounted/ca.pem", 1);
  EXPECT_EQ(Load().ca_file, "/mounted/ca.pem");
  auto explicit_ca = ParseS3Config(kConfig).transfer.connection;
  explicit_ca.ca_file = "/configured/ca.pem";
  EXPECT_EQ(LoadS3Credentials(explicit_ca).ca_file, "/configured/ca.pem");
}

TEST_F(S3CredentialsTest, DaemonRejectsCredentialsBeforeApplyingNativeSettings)
{
  Write("[default]\naws_access_key_id=private-secret-value\n");
  const auto config = root_.path() / "storage.json";
  const auto streamer = root_.path() / "streamer.json";
  std::ofstream(config) << kConfig;
  std::ofstream(streamer) << R"({"logging":{"level":"ERROR"}})";
  DaemonOptions options;
  options.socket_path = root_.path() / std::string(120, 's');
  options.enable_gpu = false;
  options.staging_directory = root_.path() / "staging";
  options.storage_config = config;
  options.model_streamer_config = streamer;
  EXPECT_EQ(RunDaemon(options), ExitCode::INVALID_ARGUMENTS);
  EXPECT_FALSE(std::filesystem::exists(options.socket_path));
  EXPECT_FALSE(std::filesystem::exists(options.staging_directory));
  EXPECT_EQ(std::getenv("RUNAI_STREAMER_LOG_LEVEL"), nullptr);
}

TEST(S3ConfigTest, ReadsBoundedFiles)
{
  test::TemporaryDirectory root;
  const auto path = root.path() / "s3.json";
  EXPECT_THROW(ReadS3Config(path), std::invalid_argument);
  std::ofstream(path) << kConfig;
  EXPECT_EQ(ReadS3Config(path).bucket, "checkpoint-bucket");
  std::string text = kConfig;
  text.resize(65536, ' ');
  std::ofstream(path) << text;
  EXPECT_EQ(ReadS3Config(path).bucket, "checkpoint-bucket");
  std::ofstream(path) << text << ' ';
  EXPECT_THROW(ReadS3Config(path), std::invalid_argument);
  EXPECT_THROW(ReadS3Config(root.path()), std::invalid_argument);
}

TEST(S3ConfigTest, HasFiniteDefaultsAndNoCredentialValues)
{
  const auto config = ParseS3Config(kConfig);
  EXPECT_EQ(config.prefix, "snapshots");
  EXPECT_EQ(config.transaction_lifetime, std::chrono::hours(2));
  EXPECT_EQ(config.transfer.restore_timeout, std::chrono::minutes(20));
  EXPECT_EQ(config.transfer.upload_limits.part_size, 64ULL * 1024 * 1024);
  EXPECT_EQ(config.transfer.upload_limits.buffer_budget, 1024ULL * 1024 * 1024);
  EXPECT_TRUE(config.transfer.connection.access_key_id.empty());
}

TEST(S3ConfigTest, OptionalLimitsPreserveDefaults)
{
  const auto defaults = ParseS3Config(kConfig);
  for (const auto& limits : {Json::object(), Json{{"activeTransactions", 4}}}) {
    auto value = Json::parse(kConfig);
    value["limits"] = limits;
    const auto config = ParseS3Config(value.dump());
    EXPECT_EQ(config.transaction_lifetime, defaults.transaction_lifetime);
    EXPECT_EQ(config.transfer.upload_limits, defaults.transfer.upload_limits);
    EXPECT_EQ(config.transfer.restore_timeout, defaults.transfer.restore_timeout);
    EXPECT_EQ(config.staging_bytes, defaults.staging_bytes);
  }
}

TEST(S3ConfigTest, AFileWithOnlyLimitsDefinesNoStore)
{
  const auto config = ParseS3Config(R"({"limits":{"stagingBytes":4096,"activeTransactions":3,"uploadActiveFiles":1,"uploadRequestRetries":7}})");
  EXPECT_TRUE(config.store_id.empty());
  EXPECT_TRUE(config.bucket.empty());
  EXPECT_EQ(config.staging_bytes, 4096u);
  EXPECT_EQ(config.active_transactions, 3u);
  EXPECT_EQ(config.transfer.upload_limits.active_files, 1u);
  EXPECT_EQ(config.transfer.upload_limits.request_retries, 7u);
  EXPECT_TRUE(ParseS3Config(R"({"limits":{}})").store_id.empty());
  // An empty file is a store file with its fields missing, not a limits file.
  EXPECT_THROW(ParseS3Config("{}"), std::invalid_argument);
  // One store field makes the file a store, which then needs all its fields.
  EXPECT_THROW(ParseS3Config(R"({"limits":{},"bucket":"checkpoint-bucket"})"), std::invalid_argument);
  EXPECT_THROW(ParseS3Config(R"({"limits":{},"allowHttp":true})"), std::invalid_argument);
  EXPECT_THROW(ParseS3Config(R"({"limits":{"unknown":1}})"), std::invalid_argument);
}

TEST(S3ConfigTest, ReportsFieldsWithoutSuppliedValues)
{
  auto expect_error = [](const std::string& text, const char* field) {
    try {
      ParseS3Config(text);
      FAIL() << "accepted invalid configuration";
    }
    catch (const std::invalid_argument& error) {
      EXPECT_NE(std::string(error.what()).find(field), std::string::npos);
      EXPECT_EQ(std::string(error.what()).find("private-value"), std::string::npos);
    }
  };
  expect_error("{\"private-value\": invalid}", "JSON");
  for (const auto* field : {"storeId", "endpoint", "region", "bucket"}) {
    auto value = Json::parse(kConfig);
    value.erase(field);
    expect_error(value.dump(), field);
    value[field] = {"private-value"};
    expect_error(value.dump(), field);
  }
  for (const auto* field : {"prefix", "addressing", "caFile", "allowHttp"}) {
    auto value = Json::parse(kConfig);
    value[field] = {"private-value"};
    expect_error(value.dump(), field);
  }
  auto value = Json::parse(kConfig);
  value["limits"] = {{"requestSeconds", "private-value"}};
  expect_error(value.dump(), "requestSeconds");
  value["limits"] = {{"requestSeconds", 61}};
  expect_error(value.dump(), "requestSeconds");
  value["private-value"] = true;
  expect_error(value.dump(), "unknown S3 configuration field");
}

TEST(S3ConfigTest, CapsRestoreSubmissionsWithoutExtendingShorterTransactions)
{
  auto value = Json::parse(kConfig);
  for (const auto seconds : {120, 1200, 7200}) {
    SCOPED_TRACE(seconds);
    value["limits"] = {{"transactionSeconds", seconds}};
    const auto config = ParseS3Config(value.dump());
    EXPECT_EQ(config.transaction_lifetime, std::chrono::seconds(seconds));
    EXPECT_EQ(config.transfer.restore_timeout, std::chrono::seconds(seconds < 1200 ? seconds : 1200));
  }
}

TEST(S3ConfigTest, ConfiguresRcloneRetriesAndConnectionTimeoutIndependently)
{
  auto value = Json::parse(kConfig);
  value["limits"] = {{"requestSeconds", 2}};
  auto config = ParseS3Config(value.dump());
  EXPECT_EQ(config.transfer.upload_limits.connect_timeout, std::chrono::seconds(2));
  EXPECT_EQ(config.transfer.upload_limits.request_retries, 3);
  value["limits"]["uploadRequestRetries"] = 0;
  value["limits"]["uploadConnectSeconds"] = 1;
  config = ParseS3Config(value.dump());
  EXPECT_EQ(config.transfer.upload_limits.connect_timeout, std::chrono::seconds(1));
  EXPECT_EQ(config.transfer.upload_limits.request_timeout, std::chrono::seconds(2));
  EXPECT_EQ(config.transfer.upload_limits.request_retries, 0);
  EXPECT_EQ(config.transfer.restore_timeout, std::chrono::minutes(20));
  for (const auto* field : {"uploadRequestRetries", "uploadConnectSeconds"}) {
    auto invalid = value;
    invalid["limits"][field] = -1;
    EXPECT_THROW(ParseS3Config(invalid.dump()), std::invalid_argument);
    invalid["limits"][field] = 11;
    EXPECT_THROW(ParseS3Config(invalid.dump()), std::invalid_argument);
  }
  value["limits"]["uploadConnectSeconds"] = 0;
  EXPECT_THROW(ParseS3Config(value.dump()), std::invalid_argument);
}

TEST(S3ConfigTest, BoundsAggregateRcloneBuffersAndRejectsObsoleteSettings)
{
  auto value = Json::parse(kConfig);
  value["limits"] = {{"uploadPartBytes", 8 * 1024 * 1024},
                     {"uploadBufferBytes", 27 * 1024 * 1024}, {"uploadActiveFiles", 3}};
  const auto config = ParseS3Config(value.dump());
  EXPECT_EQ(config.transfer.upload_limits.buffer_budget, 27U * 1024 * 1024);
  EXPECT_EQ(config.transfer.upload_limits.active_files, 3U);
  value["limits"]["uploadBufferBytes"] = 27 * 1024 * 1024 - 1;
  EXPECT_THROW(ParseS3Config(value.dump()), std::invalid_argument);
  value["limits"] = {{"uploadPartBytes", 8 * 1024 * 1024},
                     {"uploadBufferBytes", 9 * 1024 * 1024}, {"uploadActiveFiles", 1}};
  EXPECT_NO_THROW(ParseS3Config(value.dump()));
  for (const auto* field : {"uploadTargetGbps", "uploadWorkers"}) {
    value["limits"] = {{field, 4}};
    EXPECT_THROW(ParseS3Config(value.dump()), std::invalid_argument);
  }
  value["limits"] = {{"uploadPartBytes", 5 * 1024 * 1024}};
  EXPECT_THROW(ParseS3Config(value.dump()), std::invalid_argument);
}

TEST(S3ConfigTest, ValidatesConnectionFieldsBeforeOptionalSettings)
{
  for (const auto* field : {"region", "endpoint"}) {
    auto value = Json::parse(kConfig);
    value[field] = "";
    // Missing required connection settings must be rejected before interpreting
    // an optional field whose type is itself invalid.
    value["allowHttp"] = "invalid-boolean";
    EXPECT_THROW(ParseS3Config(value.dump()), std::invalid_argument);
  }
  auto value = Json::parse(kConfig);
  value["allowHttp"] = "invalid-boolean";
  EXPECT_THROW(ParseS3Config(value.dump()), std::invalid_argument);
  value = Json::parse(kConfig);
  value["caFile"] = "relative/ca.pem";
  EXPECT_THROW(ParseS3Config(value.dump()), std::invalid_argument);
  value["caFile"] = "/absolute/ca.pem";
  EXPECT_NO_THROW(ParseS3Config(value.dump()));
}

TEST(S3ConfigTest, RejectsAmbiguousAndUnboundedConfiguration)
{
  auto value = Json::parse(kConfig);
  value["limits"] = {{"transactionSeconds", 0}};
  EXPECT_THROW(ParseS3Config(value.dump()), std::invalid_argument);
  value["limits"] = {{"stagingBytes", -1}};
  EXPECT_THROW(ParseS3Config(value.dump()), std::invalid_argument);
  value["limits"] = {{"uploadBufferBytes", 1}};
  EXPECT_THROW(ParseS3Config(value.dump()), std::invalid_argument);
  value = Json::parse(kConfig);
  value["credentials"] = {{"file", "/ignored"}};
  EXPECT_THROW(ParseS3Config(value.dump()), std::invalid_argument);
  std::string duplicate = kConfig;
  duplicate.insert(1, "\"region\":\"other\",");
  EXPECT_THROW(ParseS3Config(duplicate), std::invalid_argument);
  for (const auto* prefix : {"/absolute", "a/../b", "a//b", "a\\b", "a\nb"}) {
    value = Json::parse(kConfig);
    value["prefix"] = prefix;
    EXPECT_THROW(ParseS3Config(value.dump()), std::invalid_argument);
  }
  value = Json::parse(kConfig);
  value["endpoint"] = "http://localhost:9000";
  EXPECT_THROW(ParseS3Config(value.dump()), std::invalid_argument);
  value["allowHttp"] = true;
  EXPECT_NO_THROW(ParseS3Config(value.dump()));
  EXPECT_THROW(ParseS3Config(std::string(65537, 'x')), std::invalid_argument);
}

S3Storage
RequestStorage()
{
  S3Storage storage;
  storage.set_endpoint("https://s3.example.test");
  storage.set_region("us-east-1");
  storage.set_bucket("checkpoint-bucket");
  storage.set_prefix("snapshots");
  return storage;
}

TEST(RequestS3ConfigTest, BuildsTheStoreFromTheRequestAndTheDefaultLimits)
{
  S3TransferOptions defaults;
  defaults.upload_limits.request_retries = 7;
  defaults.restore_timeout = std::chrono::minutes(5);
  defaults.connection.access_key_id = "startup-key";
  defaults.connection.secret_access_key = "startup-secret";
  auto storage = RequestStorage();
  storage.set_addressing("path");
  const auto config = RequestS3Config(defaults, "store-1", storage);
  EXPECT_EQ(config.store_id, "store-1");
  EXPECT_EQ(config.bucket, "checkpoint-bucket");
  EXPECT_EQ(config.prefix, "snapshots");
  EXPECT_EQ(config.transfer.connection.endpoint, "https://s3.example.test");
  EXPECT_EQ(config.transfer.connection.region, "us-east-1");
  EXPECT_FALSE(config.transfer.connection.use_virtual_addressing);
  EXPECT_EQ(config.transfer.upload_limits.request_retries, 7u);
  EXPECT_EQ(config.transfer.restore_timeout, std::chrono::minutes(5));
  // Credentials come from the request only, never from the defaults.
  EXPECT_TRUE(config.transfer.connection.UsesDefaultCredentialChain());
}

TEST(RequestS3ConfigTest, ParsesTheCredentialsOfTheRequest)
{
  auto storage = RequestStorage();
  storage.set_credentials("[default]\naws_access_key_id=fake-key\naws_secret_access_key=fake-secret\naws_session_token=fake-token\n");
  const auto connection = RequestS3Config({}, "store-1", storage).transfer.connection;
  EXPECT_EQ(connection.access_key_id, "fake-key");
  EXPECT_EQ(connection.secret_access_key, "fake-secret");
  EXPECT_EQ(connection.session_token, "fake-token");
  EXPECT_TRUE(connection.use_virtual_addressing);
  storage.set_credentials("[default]\naws_access_key_id=fake-key\n");
  EXPECT_THROW(RequestS3Config({}, "store-1", storage), std::invalid_argument);
}

TEST(RequestS3ConfigTest, WebIdentityWithoutARegionOnPageBrokerRefusesAStoreWithNoCredentials)
{
  const char* names[] = {"AWS_WEB_IDENTITY_TOKEN_FILE", "AWS_REGION", "AWS_DEFAULT_REGION"};
  std::vector<std::optional<std::string>> saved;
  for (const auto* name : names) {
    const auto* value = std::getenv(name);
    saved.push_back(value ? std::optional<std::string>(value) : std::nullopt);
    unsetenv(name);
  }
  auto storage = RequestStorage();
  EXPECT_NO_THROW(RequestS3Config({}, "store-1", storage));
  setenv("AWS_WEB_IDENTITY_TOKEN_FILE", "/test-only/token", 1);
  // The store has a region, but the native reader cannot use it for the token exchange.
  EXPECT_THROW(RequestS3Config({}, "store-1", storage), std::invalid_argument);
  for (const auto* region : {"AWS_REGION", "AWS_DEFAULT_REGION"}) {
    setenv(region, "eu-west-1", 1);
    EXPECT_NO_THROW(RequestS3Config({}, "store-1", storage));
    unsetenv(region);
  }
  storage.set_credentials("[default]\naws_access_key_id=fake-key\naws_secret_access_key=fake-secret\n");
  EXPECT_NO_THROW(RequestS3Config({}, "store-1", storage));
  for (std::size_t i = 0; i < saved.size(); ++i) {
    if (saved[i]) setenv(names[i], saved[i]->c_str(), 1);
    else unsetenv(names[i]);
  }
}

TEST(RequestS3ConfigTest, RefusesAnIncompleteOrUnsafeStore)
{
  auto storage = RequestStorage();
  EXPECT_THROW(RequestS3Config({}, "", storage), std::invalid_argument);
  storage.set_addressing("subdomain");
  EXPECT_THROW(RequestS3Config({}, "store-1", storage), std::invalid_argument);
  storage = RequestStorage();
  storage.set_endpoint("");
  EXPECT_THROW(RequestS3Config({}, "store-1", storage), std::invalid_argument);
  storage = RequestStorage();
  storage.set_region("");
  EXPECT_THROW(RequestS3Config({}, "store-1", storage), std::invalid_argument);
  storage = RequestStorage();
  storage.set_prefix("../other");
  EXPECT_THROW(RequestS3Config({}, "store-1", storage), std::invalid_argument);
  storage = RequestStorage();
  storage.set_bucket("");
  EXPECT_THROW(RequestS3Config({}, "store-1", storage), std::invalid_argument);
}

TEST(RequestS3ConfigTest, ACredentialsErrorExcludesTheSuppliedSecret)
{
  constexpr char kFakeSecret[] = "fake-sensitive-value";
  auto storage = RequestStorage();
  storage.set_credentials(std::string("[default]\naws_secret_access_key=") + kFakeSecret);
  try {
    (void)RequestS3Config({}, "store-1", storage);
    FAIL() << "invalid credentials accepted";
  }
  catch (const std::invalid_argument& error) {
    EXPECT_EQ(std::string_view(error.what()).find(kFakeSecret), std::string_view::npos);
  }
}

TEST(RequestS3ConfigTest, AnHttpEndpointNeedsAllowHttp)
{
  auto storage = RequestStorage();
  storage.set_endpoint("http://localhost:9000");
  EXPECT_THROW(RequestS3Config({}, "store-1", storage), std::invalid_argument);
  storage.set_allow_http(true);
  EXPECT_NO_THROW(RequestS3Config({}, "store-1", storage));
}

class RequestS3ConfigEnvironmentTest : public S3CredentialsTest {};

TEST_F(RequestS3ConfigEnvironmentTest, ARequestStoreTrustsTheStartupCaBundle)
{
  EXPECT_TRUE(RequestS3Config({}, "store-1", RequestStorage()).transfer.connection.ca_file.empty());
  setenv("AWS_CA_BUNDLE", "/mounted/ca.pem", 1);
  auto storage = RequestStorage();
  storage.set_ca_bundle("fake CA bundle");
  EXPECT_EQ(RequestS3Config({}, "store-1", storage).transfer.connection.ca_file, "/mounted/ca.pem");
  setenv("AWS_CA_BUNDLE", "relative/ca.pem", 1);
  EXPECT_THROW(RequestS3Config({}, "store-1", storage), std::invalid_argument);
}
}  // namespace
}  // namespace snapshot::pagebroker
