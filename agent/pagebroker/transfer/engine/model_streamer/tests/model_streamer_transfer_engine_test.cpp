// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#include "transfer/engine/model_streamer/model_streamer_transfer_engine.hpp"

#include <gtest/gtest.h>
#include <string_view>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <future>
#include <iterator>
#include <map>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include <streamer/streamer.h>
#include "broker.hpp"
#include "tests/request_builder.hpp"
#include "tests/temporary_directory.hpp"
#include "transfer/gpu_extent_source.hpp"

namespace fs = std::filesystem;
using namespace snapshot::pagebroker;

namespace {
struct FakeResponse {
  RunaiFileStreamerSubmissionId submission_id;
  unsigned file_index;
  unsigned range_index;
  int submission_done;
};

struct FakeStreamer {
  bool fail_responses;
  bool stall_responses;
  std::vector<FakeResponse> responses = {};
  std::size_t next_response = 0;
  void* stalled_destination = nullptr;
};

std::atomic<unsigned> starts = 0;
std::atomic<unsigned> ends = 0;
std::atomic<RunaiFileStreamerSubmissionId> next_submission_id = 0;
std::atomic<bool> hold_responses = false;
bool expect_serial_starts = true;
bool fail_first_session = true;
bool timeout_first_session = false;
fs::path fake_s3_root;
std::optional<std::string> request_index;
thread_local bool gpu_available = false;
std::atomic<unsigned> gpu_payload_requests = 0;
int credential_status = 0;
unsigned credential_calls = 0;
std::mutex native_mutex;
std::condition_variable native_changed;
bool hold_end = false;
bool end_entered = false;
constexpr char kEndpointKey[] = "endpoint";
std::map<std::string, std::string> configured;
std::vector<std::string> configured_endpoints;

class ScopedEnvironment {
 public:
  ScopedEnvironment(const char* name, const char* value) : name_(name)
  {
    if (const auto* previous = std::getenv(name))
      previous_ = previous;
    if (value)
      setenv(name, value, 1);
    else
      unsetenv(name);
  }
  ~ScopedEnvironment()
  {
    if (previous_)
      setenv(name_, previous_->c_str(), 1);
    else
      unsetenv(name_);
  }

 private:
  const char* name_;
  std::optional<std::string> previous_;
};

class ModelStreamerTransferEngineTest : public ::testing::Test {
 protected:
  void SetUp() override
  {
    starts = ends = next_submission_id = 0;
    hold_responses = false;
    expect_serial_starts = true;
    fail_first_session = true;
    timeout_first_session = false;
    credential_status = credential_calls = 0;
    configured.clear();
    configured_endpoints.clear();
    fake_s3_root.clear();
    request_index.reset();
    gpu_available = false;
    gpu_payload_requests = 0;
    hold_end = end_entered = false;
    options_.connection.region = "test-region";
    options_.connection.endpoint = "http://s3.example.invalid";
    options_.connection.access_key_id = "fake-access-key";
    options_.connection.secret_access_key = "fake-secret-key";
    options_.connection.session_token = "fake-session-token";
    options_.connection.use_virtual_addressing = false;
    options_.upload_limits.part_size = 8 * 1024 * 1024;
    options_.upload_limits.active_files = 1;
    options_.restore_timeout = std::chrono::milliseconds(50);
  }

  S3Config Config() const
  {
    S3Config config;
    config.transfer = options_;
    config.store_id = "test-store";
    config.bucket = "local-test-bucket";
    return config;
  }

  PreparedRestore Prepared() const
  {
    PreparedRestore result;
    result.inventory.files.push_back({"s3://local-test-bucket/data", "data", 9});
    result.s3_connection = std::make_shared<const S3Connection>(options_.connection);
    return result;
  }

  ScopedEnvironment ca_{"AWS_CA_BUNDLE", nullptr};
  test::TemporaryDirectory root_;
  S3TransferOptions options_;
};

}  // namespace

extern "C" int
runai_file_streamer_start(void** streamer)
{
  // Recovery may retain the old coordinator, but its native session must end
  // before a replacement starts.
  if (expect_serial_starts) {
    EXPECT_EQ(starts.load(), ends.load());
  }
  const unsigned generation = ++starts;
  *streamer = new FakeStreamer{fail_first_session && generation == 1, timeout_first_session && generation == 1};
  return 0;
}

extern "C" int
runai_file_streamer_set_credentials(void* value, const char** keys, const char** values, unsigned count)
{
  EXPECT_NE(value, nullptr);
  EXPECT_TRUE(static_cast<FakeStreamer*>(value)->responses.empty());
  std::lock_guard lock(native_mutex);
  ++credential_calls;
  configured.clear();
  for (unsigned i = 0; i < count; ++i)
    configured.emplace(keys[i], values[i]);
  const auto endpoint = configured.find(kEndpointKey);
  configured_endpoints.push_back(endpoint == configured.end() ? std::string{} : endpoint->second);
  return credential_status;
}

extern "C" void
runai_file_streamer_end(void* streamer)
{
  std::unique_lock lock(native_mutex);
  if (hold_end) {
    end_entered = true;
    native_changed.notify_all();
    EXPECT_TRUE(native_changed.wait_for(lock, std::chrono::seconds(5), [] { return !hold_end; }));
    // Native access remains legal until runai_file_streamer_end returns.
    if (auto* destination = static_cast<FakeStreamer*>(streamer)->stalled_destination)
      *static_cast<char*>(destination) = 'x';
  }
  ++ends;
  delete static_cast<FakeStreamer*>(streamer);
}

extern "C" int
runai_file_streamer_request(
    void* value,
    RunaiFileStreamerSubmissionId* out_submission_id,
    unsigned num_files,
    const char** paths,
    unsigned* num_ranges,
    std::size_t* range_offsets,
    std::size_t* range_sizes,
    void** range_destinations,
    RunaiFileStreamerDevice device)
{
  EXPECT_EQ(device.type, RUNAI_FILE_STREAMER_DEVICE_CPU);
  EXPECT_EQ(device.id, 0);
  auto& streamer = *static_cast<FakeStreamer*>(value);
  RunaiFileStreamerSubmissionId submission_id;
  {
    std::lock_guard lock(native_mutex);
    submission_id = ++next_submission_id;
    native_changed.notify_all();
  }
  *out_submission_id = submission_id;
  if (streamer.stall_responses) {
    streamer.stalled_destination = range_destinations[0];
    return 0;
  }
  if (streamer.fail_responses) {
    streamer.responses.push_back(FakeResponse{submission_id + 1, 0, 0, 1});
    return 0;
  }

  std::size_t total_ranges = 0;
  for (unsigned file = 0; file < num_files; ++file)
    total_ranges += num_ranges[file];

  std::size_t range = 0;
  for (unsigned file = 0; file < num_files; ++file) {
    const std::string path(paths[file]);
    const std::string prefix = "s3://local-test-bucket/";
    if (!path.starts_with(prefix))
      return 1;
    if (path.ends_with("/gpu/12/device-0000.bin"))
      ++gpu_payload_requests;
    std::ifstream source(fake_s3_root / path.substr(prefix.size()), std::ios::binary);
    if (!source)
      return 1;
    for (unsigned file_range = 0; file_range < num_ranges[file]; ++file_range, ++range) {
      source.seekg(static_cast<std::streamoff>(range_offsets[range]));
      source.read(static_cast<char*>(range_destinations[range]), static_cast<std::streamsize>(range_sizes[range]));
      if (source.gcount() != static_cast<std::streamsize>(range_sizes[range]))
        return 1;
      streamer.responses.push_back(
          FakeResponse{submission_id, file, file_range, range + 1 == total_ranges});
    }
  }
  return 0;
}

extern "C" int
runai_file_streamer_response(
    void* value,
    RunaiFileStreamerSubmissionId* out_submission_id,
    unsigned* file_index,
    unsigned* range_index,
    int* submission_done,
    unsigned)
{
  auto& streamer = *static_cast<FakeStreamer*>(value);
  if (hold_responses.load())
    return RUNAI_FILE_STREAMER_RESPONSE_TIMED_OUT;
  if (streamer.next_response == streamer.responses.size())
    return RUNAI_FILE_STREAMER_RESPONSE_TIMED_OUT;

  const auto& response = streamer.responses[streamer.next_response++];
  *out_submission_id = response.submission_id;
  *file_index = response.file_index;
  *range_index = response.range_index;
  *submission_done = response.submission_done;
  return 0;
}

extern "C" const char*
runai_file_streamer_response_str(int response_code)
{
  return response_code == RUNAI_FILE_STREAMER_RESPONSE_TIMED_OUT ? "timed out" : "fake Model Streamer error";
}


TEST_F(ModelStreamerTransferEngineTest, ReplacesTerminallyFailedRestoreSession)
{
  starts = 0;
  ends = 0;
  next_submission_id = 0;
  fail_first_session = true;

  const fs::path root = root_.path();
  const fs::path storage = root / "storage";
  const fs::path source = storage / "source";
  fs::create_directories(source);
  std::ofstream(source / "data") << "recovered";

  fake_s3_root = source;
  const auto prepare = [this] { return Prepared(); };
  {
    ModelStreamerTransferEngine engine(Config());
    EXPECT_THROW(engine.StageRestore(prepare(), root / "first"), std::runtime_error);
    EXPECT_EQ(starts, 1);
    EXPECT_EQ(ends, 1);

    ASSERT_NO_THROW(engine.StageRestore(prepare(), root / "second"));
    std::ifstream restored(root / "second" / "data");
    ASSERT_TRUE(restored);
    EXPECT_EQ(std::string(std::istreambuf_iterator<char>(restored), std::istreambuf_iterator<char>()), "recovered");
    EXPECT_EQ(starts, 2);
    // No restore runs, so the coordinator and its session are gone.
    EXPECT_EQ(ends, 2);
    EXPECT_NO_THROW(engine.StageRestore(prepare(), root / "third"));
    EXPECT_EQ(starts, 3);
    EXPECT_EQ(ends, 3);
  }
  EXPECT_EQ(ends, 3);
}

TEST_F(ModelStreamerTransferEngineTest, OverlappingRestoresShareOneSessionThatEndsWithTheLast)
{
  fail_first_session = false;
  fake_s3_root = root_.path();
  std::ofstream(root_.path() / "data") << "123456789";
  // Longer than the responses are held.
  options_.restore_timeout = std::chrono::seconds(10);
  ModelStreamerTransferEngine engine(Config());
  // Building the engine starts no session.
  EXPECT_EQ(starts, 0U);

  hold_responses = true;
  auto first = std::async(std::launch::async, [&] { return engine.StageRestore(Prepared(), root_.path() / "first"); });
  auto second = std::async(std::launch::async, [&] { return engine.StageRestore(Prepared(), root_.path() / "second"); });
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (next_submission_id != 2 && std::chrono::steady_clock::now() < deadline)
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  // Both restores are inside the library on one session.
  EXPECT_EQ(next_submission_id, 2U);
  EXPECT_EQ(starts, 1U);
  EXPECT_EQ(ends, 0U);
  hold_responses = false;
  EXPECT_NO_THROW(first.get());
  EXPECT_NO_THROW(second.get());
  // The session ended once, when the last of the two returned.
  EXPECT_EQ(starts, 1U);
  EXPECT_EQ(ends, 1U);

  // A later restore gets a new coordinator and session, which end with it.
  EXPECT_NO_THROW(engine.StageRestore(Prepared(), root_.path() / "third"));
  EXPECT_EQ(starts, 2U);
  EXPECT_EQ(ends, 2U);
}

TEST_F(ModelStreamerTransferEngineTest, ConfiguredStoreRequiresArtifactForStorageOperations)
{
  S3Config config;
  config.transfer = options_;
  config.store_id = "test-store";
  config.bucket = "local-test-bucket";
  ModelStreamerTransferEngine implementation(config);
  const TransferEngine& engine = implementation;
  const auto source = root_.path() / "source";
  fs::create_directory(source);
  StorageBackend storage;
  storage.mutable_filesystem()->set_directory(source.string());
  EXPECT_THROW(engine.PrepareRestore(storage).inventory.size_bytes(), std::invalid_argument);
  EXPECT_THROW(engine.PrepareCheckpoint(storage, root_.path() / "unused", "checkpoint"), std::invalid_argument);
  EXPECT_THROW(engine.PublishCheckpoint(source, storage, {}), std::invalid_argument);
  EXPECT_FALSE(fs::exists(root_.path() / "staged"));
  EXPECT_EQ(starts, 0);
}

TEST_F(ModelStreamerTransferEngineTest, S3RestoreReturnsOwnedLocalAccess)
{
  fail_first_session = false;
  fake_s3_root = root_.path();
  std::ofstream(root_.path() / "payload") << "GPU";
  S3Config config;
  config.transfer = options_;
  config.store_id = "test-store";
  config.bucket = "local-test-bucket";
  ModelStreamerTransferEngine engine(config);
  PreparedRestore prepared;
  prepared.inventory.files.push_back({"s3://local-test-bucket/payload", "payload", 3});
  prepared.s3_connection = std::make_shared<const S3Connection>(config.transfer.connection);
  const auto destination = root_.path() / "restored";
  const auto access = engine.StageRestore(std::move(prepared), destination);
  EXPECT_EQ(access.image_directory, destination);
  EXPECT_EQ(access.staging_directory, destination);
  struct stat local{}, retained{};
  ASSERT_EQ(stat(destination.c_str(), &local), 0);
  ASSERT_EQ(fstat(access.source.get(), &retained), 0);
  EXPECT_EQ(local.st_ino, retained.st_ino);
  EXPECT_TRUE(fs::exists(destination / "payload"));
}

TEST_F(ModelStreamerTransferEngineTest, StagesConcurrentRestoresOnTheirOwnStoreConnections)
{
  constexpr char kFirstEndpoint[] = "https://first.example.invalid";
  constexpr char kSecondEndpoint[] = "https://second.example.invalid";
  expect_serial_starts = false;
  fail_first_session = false;
  hold_responses = true;
  fake_s3_root = root_.path();
  std::ofstream(root_.path() / "data") << "123456789";
  options_.restore_timeout = std::chrono::seconds(10);
  ModelStreamerTransferEngine engine(Config());
  const auto first_destination = root_.path() / "first";
  const auto second_destination = root_.path() / "second";
  const auto stage = [&](const char* endpoint, const Path& destination) {
    auto connection = options_.connection;
    connection.endpoint = endpoint;
    auto preparation = Prepared();
    preparation.s3_connection = std::make_shared<const S3Connection>(std::move(connection));
    return engine.StageRestore(std::move(preparation), destination);
  };

  auto first = std::async(std::launch::async, stage, kFirstEndpoint, first_destination);
  auto second = std::async(std::launch::async, stage, kSecondEndpoint, second_destination);
  {
    std::unique_lock lock(native_mutex);
    EXPECT_TRUE(native_changed.wait_for(lock, std::chrono::seconds(5), [] { return next_submission_id >= 2; }));
    EXPECT_EQ(starts, 2U);
    EXPECT_EQ(ends, 0U);
  }
  hold_responses = false;

  EXPECT_NO_THROW(first.get());
  EXPECT_NO_THROW(second.get());
  // Both coordinators went when the last restore returned.
  EXPECT_EQ(ends, 2U);
  std::sort(configured_endpoints.begin(), configured_endpoints.end());
  EXPECT_EQ(configured_endpoints, (std::vector<std::string>{kFirstEndpoint, kSecondEndpoint}));
  for (const auto& destination : {first_destination, second_destination}) {
    std::ifstream restored(destination / "data");
    EXPECT_EQ(std::string(std::istreambuf_iterator<char>(restored), std::istreambuf_iterator<char>()), "123456789");
  }
}

TEST_F(ModelStreamerTransferEngineTest, ConfiguredBatchBudgetSurvivesCoordinatorReplacement)
{
  fake_s3_root = root_.path();
  std::ofstream(root_.path() / "data") << "123456789";
  std::ofstream(root_.path() / "other") << "x";
  const auto tuning = model_streamer::settings::ParseConfig(R"({"restoreBatchBytes":9})");
  ModelStreamerTransferEngine engine(Config(), tuning);
  EXPECT_THROW(engine.StageRestore(Prepared(), root_.path() / "failed"), TransferError);
  const auto before = next_submission_id.load();
  auto prepared = Prepared();
  prepared.inventory.files.push_back({"s3://local-test-bucket/other", "other", 1});
  EXPECT_NO_THROW(engine.StageRestore(std::move(prepared), root_.path() / "replaced"));
  EXPECT_EQ(next_submission_id.load() - before, 2U);
  EXPECT_EQ(starts, 2U);
}

TEST_F(ModelStreamerTransferEngineTest, ConfiguredPreparationCapacitySurvivesCoordinatorReplacement)
{
  fake_s3_root = root_.path();
  std::ofstream(root_.path() / "data") << "123456789";
  options_.restore_timeout = std::chrono::seconds(10);
  const auto tuning = model_streamer::settings::ParseConfig(
      R"({"restoreBatchBytes":9,"restorePreparationSlots":3})");
  ModelStreamerTransferEngine engine(Config(), tuning);
  EXPECT_THROW(engine.StageRestore(Prepared(), root_.path() / "failed"), TransferError);
  hold_responses = true;
  const auto destination = root_.path() / "replaced";
  auto restored = std::async(std::launch::async, [&] {
    auto prepared = Prepared();
    prepared.inventory.files.clear();
    for (unsigned i = 0; i < 4; ++i)
      prepared.inventory.files.push_back({"s3://local-test-bucket/data", std::to_string(i), 9});
    return engine.StageRestore(std::move(prepared), destination);
  });
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (!fs::exists(destination / "2") && std::chrono::steady_clock::now() < deadline)
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  EXPECT_TRUE(fs::exists(destination / "2"));
  EXPECT_FALSE(fs::exists(destination / "3"));
  EXPECT_EQ(restored.wait_for(std::chrono::milliseconds(0)), std::future_status::timeout);
  hold_responses = false;
  EXPECT_NO_THROW(restored.get());
  EXPECT_TRUE(fs::exists(destination / "3"));
  EXPECT_EQ(starts, 2U);
}

TEST_F(ModelStreamerTransferEngineTest, S3DirectModeIsRejectedThroughGenericInterface)
{
  S3Config config;
  config.transfer = options_;
  config.store_id = "test-store";
  config.bucket = "local-test-bucket";
  ModelStreamerTransferEngine implementation(config);
  const TransferEngine& engine = implementation;
  ArtifactTarget target;
  target.set_store_id(config.store_id);
  target.mutable_artifact()->set_artifact_uid("direct");
  target.mutable_artifact()->set_container_name("main");
  const auto artifact = engine.ResolveArtifactTarget(target);
  EXPECT_THROW(engine.PrepareRestore({}, {}, &artifact, InventoryScope::Restore, TransferMode::Direct), TransferError);
  EXPECT_THROW(engine.PrepareCheckpoint({}, root_.path() / "unused", "direct", TransferMode::Direct, &artifact), TransferError);
  EXPECT_FALSE(fs::exists(root_.path() / "unused"));
  EXPECT_EQ(starts, 0u);
}

TEST_F(ModelStreamerTransferEngineTest, ConfiguredStoreDistinguishesCancellationFromDeadline)
{
  S3Config config;
  config.transfer = options_;
  config.store_id = "test-store";
  config.bucket = "local-test-bucket";
  ModelStreamerTransferEngine engine(config);
  Cancellation cancelled;
  cancelled.Cancel();
  for (const bool expired : {false, true}) {
    SCOPED_TRACE(expired);
    const Cancellation cancellation = expired ? cancelled.WithDeadline(Cancellation::Clock::now()) : cancelled;
    try {
      engine.StageRestore({}, root_.path() / "staged", cancellation);
      FAIL() << "interrupted restore succeeded";
    } catch (const TransferError& error) {
      EXPECT_EQ(error.code, expired ? Failure::TRANSACTION_EXPIRED : Failure::INTERNAL_ERROR);
    }
    EXPECT_FALSE(fs::exists(root_.path() / "staged"));
  }
  EXPECT_EQ(starts, 0);
}

TEST_F(ModelStreamerTransferEngineTest, S3RecoveryPreservesConnectionAndTimeout)
{
  const auto source = root_.path() / "source";
  fs::create_directory(source);
  std::ofstream(source / "data") << "recovered";
  fake_s3_root = source;
  ModelStreamerTransferEngine engine(Config());
  // Prepared for the configured connection, before the options change.
  const auto connection = std::make_shared<const S3Connection>(options_.connection);
  const auto prepare = [&] {
    auto prepared = Prepared();
    prepared.s3_connection = connection;
    return prepared;
  };
  options_.connection.region = "changed-after-construction";
  EXPECT_THROW(engine.StageRestore(prepare(), root_.path() / "failed"), std::runtime_error);
  const auto original = configured;
  EXPECT_EQ(original.at("region"), "test-region");
  EXPECT_EQ(original.at("endpoint"), options_.connection.endpoint);
  EXPECT_EQ(original.at("access_key_id"), options_.connection.access_key_id);
  EXPECT_EQ(original.at("secret_access_key"), options_.connection.secret_access_key);
  EXPECT_EQ(original.at("session_token"), options_.connection.session_token);

  // Make the replacement generation stall. It must use the configured short
  // timeout, rather than the reader's default two-hour deadline.
  timeout_first_session = true;
  fail_first_session = false;
  ASSERT_EQ(starts.load(), ends.load());
  starts = ends = 0;
  const auto begin = std::chrono::steady_clock::now();
  EXPECT_THROW(engine.StageRestore(prepare(), root_.path() / "timed-out"), std::runtime_error);
  EXPECT_LT(std::chrono::steady_clock::now() - begin, std::chrono::seconds(2));
  EXPECT_EQ(configured, original);
  timeout_first_session = false;
  EXPECT_NO_THROW(engine.StageRestore(prepare(), root_.path() / "recovered"));
  EXPECT_EQ(configured, original);
  EXPECT_EQ(credential_calls, 3);
  EXPECT_EQ(fs::file_size(root_.path() / "recovered/data"), 9);
}

TEST_F(ModelStreamerTransferEngineTest, RejectsUnappliedProcessSettingsBeforeNativeStartup)
{
  ScopedEnvironment concurrency("RUNAI_STREAMER_OBJ_CONCURRENCY", "2");
  model_streamer::settings::Options tuning;
  tuning.s3_concurrency = 3;
  EXPECT_THROW(ModelStreamerTransferEngine(Config(), tuning), std::invalid_argument);
  EXPECT_EQ(starts, 0);
}

TEST_F(ModelStreamerTransferEngineTest, AddressingModeDoesNotDependOnTheProcessEnvironment)
{
  for (const auto* value : {static_cast<const char*>(nullptr), "1", "0", "invalid"}) {
    ScopedEnvironment addressing("RUNAI_STREAMER_S3_USE_VIRTUAL_ADDRESSING", value);
    for (const bool use_virtual_addressing : {false, true}) {
      options_.connection.use_virtual_addressing = use_virtual_addressing;
      EXPECT_NO_THROW(ModelStreamerTransferEngine{Config()});
    }
  }
  EXPECT_EQ(starts, 0);
}

TEST_F(ModelStreamerTransferEngineTest, RejectsConflictingS3SettingsAndInvalidTimeouts)
{
  options_.connection.ca_file = "/test-only/ca.pem";
  EXPECT_THROW(ModelStreamerTransferEngine{Config()}, std::invalid_argument);
  ScopedEnvironment matching_ca("AWS_CA_BUNDLE", "/test-only/ca.pem");
  EXPECT_NO_THROW(ModelStreamerTransferEngine{Config()});
  for (const auto timeout : {std::chrono::milliseconds(0), std::chrono::milliseconds(-1),
                            std::chrono::milliseconds::max()}) {
    options_.restore_timeout = timeout;
    EXPECT_THROW(ModelStreamerTransferEngine{Config()}, std::invalid_argument);
  }
  EXPECT_EQ(starts, 0);
}

TEST_F(ModelStreamerTransferEngineTest, RejectsMalformedS3DestinationsAtConstruction)
{
  S3Config config;
  config.transfer = options_;
  config.store_id = "test-store";
  config.bucket = "local-test-bucket";
  for (const auto& prefix : {std::string("bad\nkey"), std::string("bad\0key", 7), std::string(1024, 'x')}) {
    config.prefix = prefix;
    EXPECT_THROW(ModelStreamerTransferEngine{config}, std::invalid_argument);
  }
  EXPECT_EQ(starts, 0);
}

TEST_F(ModelStreamerTransferEngineTest, RejectsInvalidUtf8FilenameAsInvalidRequest)
{
  const auto config = Config();
  ModelStreamerTransferEngine engine(config);
  PublishedArtifact artifact;
  artifact.set_store_id(config.store_id);
  artifact.set_artifact_handle("artifacts/content-1/containers/main");
  engine.ValidateArtifact(artifact);
  std::ofstream(root_.path() / "manifest.yaml") << "version: 1\n";
  const auto invalid = root_.path() / "invalid-\xff";
  std::ofstream(invalid) << "payload";
  ASSERT_TRUE(fs::is_regular_file(invalid));
  try {
    engine.InspectCheckpoint(root_.path(), {}, &artifact);
    FAIL() << "invalid UTF-8 filename accepted";
  }
  catch (const TransferError& error) {
    EXPECT_EQ(error.code, Failure::INVALID_REQUEST);
  }
  EXPECT_EQ(starts, 0u);
}

TEST_F(ModelStreamerTransferEngineTest, ConfiguresOnceForReusedNativeSession)
{
  fail_first_session = false;
  credential_status = 0;
  credential_calls = 0;
  test::TemporaryDirectory root;
  ModelStreamerSessionOptions options;
  options.region = "test-region";
  options.endpoint = "http://s3.example.invalid";
  options.access_key_id = "fake-access-key";
  options.secret_access_key = "fake-secret-key";
  options.session_token = "fake-session-token";
  ModelStreamerRestore restore(options);
  // Options are owned by the session, independent of the caller's storage.
  options.region = "changed";
  CheckpointInventory inventory;
  const auto source = root.path() / "source";
  std::ofstream(source) << "data";
  fake_s3_root = root.path();
  inventory.files.push_back({"s3://local-test-bucket/source", "data", 4});
  restore.Stage(inventory, root.path() / "first");
  restore.Stage(inventory, root.path() / "second");
  EXPECT_EQ(credential_calls, 1);
  EXPECT_EQ(starts, 1U);
  EXPECT_EQ(ends, 0U);
  EXPECT_EQ(configured.size(), 5);
  EXPECT_EQ(configured.at("region"), "test-region");
  EXPECT_EQ(configured.at(kEndpointKey), options.endpoint);
  EXPECT_EQ(configured.at("access_key_id"), options.access_key_id);
  EXPECT_EQ(configured.at("secret_access_key"), options.secret_access_key);
  EXPECT_EQ(configured.at("session_token"), options.session_token);
}

TEST_F(ModelStreamerTransferEngineTest, PreservesProviderChainWithConnectionOnlyOptions)
{
  fail_first_session = false;
  credential_calls = 0;
  test::TemporaryDirectory root;
  ModelStreamerSessionOptions options;
  options.region = "test-region";
  CheckpointInventory inventory;
  const auto source = root.path() / "source";
  std::ofstream(source) << "data";
  fake_s3_root = root.path();
  inventory.files.push_back({"s3://local-test-bucket/source", "data", 4});
  {
    ModelStreamerRestore restore(options);
    restore.Stage(inventory, root.path() / "first");
    EXPECT_EQ(credential_calls, 1);
    EXPECT_EQ(configured.size(), 1);
    EXPECT_TRUE(configured.contains("region"));
  }  // Stage may return before teardown; destroy this coordinator before starting another.
  credential_calls = 0;
  ModelStreamerRestore defaults;
  defaults.Stage(inventory, root.path() / "default");
  EXPECT_EQ(credential_calls, 0);
}

TEST_F(ModelStreamerTransferEngineTest, StopsSessionWhenConfigurationFails)
{
  fail_first_session = false;
  credential_status = 1;
  starts = 0;
  ends = 0;
  test::TemporaryDirectory root;
  ModelStreamerSessionOptions options;
  options.region = "test-region";
  CheckpointInventory inventory;
  const auto source = root.path() / "source";
  std::ofstream(source) << "data";
  fake_s3_root = root.path();
  inventory.files.push_back({"s3://local-test-bucket/source", "data", 4});
  {
    ModelStreamerRestore restore(options);
    EXPECT_THROW(restore.Stage(inventory, root.path() / "failed"), std::runtime_error);
    EXPECT_EQ(starts, 1);
    EXPECT_EQ(ends, 1);
    EXPECT_TRUE(restore.Failed());
    credential_status = 0;
    ModelStreamerRestore replacement(options);
    EXPECT_NO_THROW(replacement.Stage(inventory, root.path() / "retry"));
    EXPECT_EQ(starts, 2);
  }
  EXPECT_EQ(ends, 2);
}

TEST_F(ModelStreamerTransferEngineTest, RejectsIncompleteCredentialsAndEmbeddedNul)
{
  ModelStreamerSessionOptions options;
  options.access_key_id = "fake-access-key";
  EXPECT_THROW({ ModelStreamerRestore restore(options); }, std::invalid_argument);
  options.access_key_id.clear();
  options.secret_access_key = "fake-secret-key";
  EXPECT_THROW({ ModelStreamerRestore restore(options); }, std::invalid_argument);
  options.secret_access_key.clear();
  options.session_token = "fake-session-token";
  EXPECT_THROW({ ModelStreamerRestore restore(options); }, std::invalid_argument);
  options.session_token.clear();
  options.endpoint = std::string("http://host\0suffix", 18);
  EXPECT_THROW({ ModelStreamerRestore restore(options); }, std::invalid_argument);
}

TEST_F(ModelStreamerTransferEngineTest, CancelledRestoreDrainsBeforeEngineReplacesCoordinator)
{
  fail_first_session = false;
  timeout_first_session = true;
  hold_end = true;
  fake_s3_root = root_.path();
  std::ofstream(root_.path() / "source") << "a";
  CheckpointInventory inventory;
  inventory.files.push_back({"s3://local-test-bucket/source", "data", 1, fs::perms::owner_read});
  inventory.files.push_back({"s3://local-test-bucket/source", "next", 1, fs::perms::owner_read});
  options_.restore_timeout = std::chrono::hours(1);
  ModelStreamerTransferEngine engine(Config(), model_streamer::settings::ParseConfig(R"({"restoreBatchBytes":1})"));
  const auto prepare = [&] {
    PreparedRestore prepared;
    prepared.inventory = inventory;
    prepared.s3_connection = std::make_shared<const S3Connection>(options_.connection);
    return prepared;
  };
  Cancellation cancellation;
  auto stage = std::async(std::launch::async, [&] {
    engine.StageRestore(prepare(), root_.path() / "cancelled",
        cancellation.WithDeadline(Cancellation::Clock::now() + std::chrono::seconds(5)));
  });
  {
    std::unique_lock lock(native_mutex);
    EXPECT_TRUE(native_changed.wait_for(lock, std::chrono::seconds(2), [] { return next_submission_id != 0; }));
  }
  cancellation.Cancel();
  {
    std::unique_lock lock(native_mutex);
    EXPECT_TRUE(native_changed.wait_for(lock, std::chrono::seconds(2), [] { return end_entered; }));
  }
  EXPECT_EQ(stage.wait_for(std::chrono::milliseconds(50)), std::future_status::timeout);
  EXPECT_THROW(engine.StageRestore(prepare(), root_.path() / "during-teardown"), std::runtime_error);
  EXPECT_EQ(starts, 1U);
  EXPECT_EQ(ends, 0U);
  {
    std::lock_guard lock(native_mutex);
    hold_end = false;
    native_changed.notify_all();
  }
  try {
    stage.get();
    FAIL() << "cancelled restore succeeded";
  } catch (const TransferError& error) {
    EXPECT_EQ(error.code, Failure::INTERNAL_ERROR);
  }
  EXPECT_EQ(ends, 1U);
  char byte = 0;
  std::ifstream(root_.path() / "cancelled/data").get(byte);
  EXPECT_EQ(byte, 'x');  // Teardown could still write before the cancelled caller returned.
  EXPECT_NO_THROW(engine.StageRestore(prepare(), root_.path() / "recovered"));
  EXPECT_EQ(starts, 2U);
  std::ifstream(root_.path() / "recovered/data").get(byte);
  EXPECT_EQ(byte, 'a');
}

TEST_F(ModelStreamerTransferEngineTest, PassesTheAddressingModeOfTheStore)
{
  fail_first_session = false;
  fake_s3_root = root_.path() / "store";
  fs::create_directory(fake_s3_root);
  std::ofstream(fake_s3_root / "data") << "addressed";
  for (const bool use_virtual_addressing : {false, true}) {
    options_.connection.use_virtual_addressing = use_virtual_addressing;
    ModelStreamerTransferEngine engine(Config());
    const auto destination = root_.path() / (use_virtual_addressing ? "virtual" : "path");
    EXPECT_NO_THROW(engine.StageRestore(Prepared(), destination));
    std::ifstream restored(destination / "data");
    EXPECT_EQ(std::string(std::istreambuf_iterator<char>(restored), std::istreambuf_iterator<char>()), "addressed");
    EXPECT_EQ(configured.at("use_virtual_addressing"), use_virtual_addressing ? "1" : "0");
  }
}

namespace {
ArtifactTarget
RequestTarget(const std::string& store_id)
{
  ArtifactTarget target;
  target.set_store_id(store_id);
  target.mutable_artifact()->set_artifact_uid("content-1");
  target.mutable_artifact()->set_container_name("main");
  auto* storage = target.mutable_storage()->mutable_s3();
  storage->set_endpoint("https://s3.example.invalid");
  storage->set_region("us-east-1");
  storage->set_bucket("local-test-bucket");
  storage->set_addressing("path");
  storage->set_credentials("[default]\naws_access_key_id=request-key\naws_secret_access_key=request-secret\n");
  return target;
}

}  // namespace

TEST_F(ModelStreamerTransferEngineTest, ServesTheStoreOfARequestWithoutAStartupStore)
{
  ModelStreamerTransferEngine engine(options_);
  const auto target = RequestTarget("request-store");
  const auto artifact = engine.ResolveArtifactTarget(target);
  EXPECT_EQ(artifact.store_id(), "request-store");
  EXPECT_EQ(artifact.artifact_handle(), "artifacts/content-1/containers/main");
  EXPECT_FALSE(artifact.has_storage());
  EXPECT_EQ(artifact.SerializeAsString().find("request-secret"), std::string::npos);

  auto described = artifact;
  EXPECT_NO_THROW(engine.ValidateArtifact(described, target.storage()));
  described.set_artifact_handle("invalid");
  EXPECT_THROW(engine.ValidateArtifact(described, target.storage()), std::invalid_argument);
  EXPECT_EQ(starts, 0);
}

TEST_F(ModelStreamerTransferEngineTest, ChecksACaptureAgainstTheStoreThatTheRequestNames)
{
  ModelStreamerTransferEngine engine(options_);
  auto target = RequestTarget("request-store");
  const auto artifact = engine.ResolveArtifactTarget(target);
  std::ofstream(root_.path() / "manifest.yaml") << "version: 1\n";
  std::ofstream(root_.path() / std::string(200, 'f')) << "payload";

  EXPECT_EQ(engine.InspectCheckpoint(root_.path(), target.storage(), &artifact).files.size(), 2u);
  // No startup store, so a capture needs the store of its request.
  EXPECT_THROW(engine.InspectCheckpoint(root_.path(), {}, &artifact), TransferError);

  // The prefix of the store counts toward the key length, as it does at upload.
  target.set_store_id("prefixed-store");
  target.mutable_storage()->mutable_s3()->set_prefix(std::string(800, 'p'));
  EXPECT_THROW(engine.InspectCheckpoint(root_.path(), target.storage(), &artifact), TransferError);
  EXPECT_EQ(starts, 0);
}

TEST_F(ModelStreamerTransferEngineTest, ValidatesAResolvedTargetInTheStoreThatTheRequestNames)
{
  ModelStreamerTransferEngine without_startup(options_);
  const auto target = RequestTarget("request-store");
  auto artifact = without_startup.ResolveArtifactTarget(target);
  EXPECT_THROW(without_startup.ValidateArtifact(artifact), std::invalid_argument);
  EXPECT_NO_THROW(without_startup.ValidateArtifact(artifact, target.storage()));

  ModelStreamerTransferEngine with_startup(Config());
  const auto other = RequestTarget("another-store");
  artifact = with_startup.ResolveArtifactTarget(other);
  EXPECT_NO_THROW(with_startup.ValidateArtifact(artifact, other.storage()));
}

TEST_F(ModelStreamerTransferEngineTest, RefusesARequestWithoutStorageWhenThereIsNoStartupStore)
{
  ModelStreamerTransferEngine engine(options_);
  auto target = RequestTarget("request-store");
  target.clear_storage();
  EXPECT_THROW(engine.ResolveArtifactTarget(target), std::invalid_argument);
  PublishedArtifact artifact;
  artifact.set_store_id("request-store");
  artifact.set_artifact_handle("artifacts/content-1/containers/main");
  EXPECT_THROW(engine.ValidateArtifact(artifact), std::invalid_argument);
}

TEST_F(ModelStreamerTransferEngineTest, KeepsTheStoreCheckForRequestsWithoutStorage)
{
  ModelStreamerTransferEngine engine(Config());
  auto target = RequestTarget("test-store");
  target.clear_storage();
  EXPECT_EQ(engine.ResolveArtifactTarget(target).store_id(), "test-store");
  target.set_store_id("another-store");
  try {
    engine.ResolveArtifactTarget(target);
    FAIL() << "foreign target accepted without storage";
  } catch (const TransferError& error) {
    EXPECT_EQ(error.code, Failure::STORE_MISMATCH);
  }
  // A request that names its storage selects that store.
  EXPECT_EQ(engine.ResolveArtifactTarget(RequestTarget("another-store")).store_id(), "another-store");
}

// Every request for a store is checked in full.
TEST_F(ModelStreamerTransferEngineTest, ChecksEveryRequestForAStore)
{
  ModelStreamerTransferEngine engine(options_);
  auto target = RequestTarget("request-store");
  target.mutable_storage()->mutable_s3()->set_endpoint("http://s3.example.invalid");
  target.mutable_storage()->mutable_s3()->set_allow_http(true);
  EXPECT_NO_THROW(engine.ResolveArtifactTarget(target));
  // The same store without allowHttp is refused, also after an accepted request.
  target.mutable_storage()->mutable_s3()->set_allow_http(false);
  EXPECT_THROW(engine.ResolveArtifactTarget(target), std::invalid_argument);
}

TEST_F(ModelStreamerTransferEngineTest, RestoresWithTheConnectionOfThePreparedStore)
{
  fail_first_session = false;
  fake_s3_root = root_.path();
  std::ofstream(root_.path() / "data") << "123456789";
  ModelStreamerTransferEngine engine(options_);
  auto prepared = Prepared();
  auto connection = std::make_shared<S3Connection>();
  connection->region = "request-region";
  connection->endpoint = "https://s3.example.invalid";
  connection->access_key_id = "request-key";
  connection->secret_access_key = "request-secret";
  prepared.s3_connection = connection;
  EXPECT_NO_THROW(engine.StageRestore(std::move(prepared), root_.path() / "restored"));
  EXPECT_EQ(configured.at("region"), "request-region");
  EXPECT_EQ(configured.at("access_key_id"), "request-key");
  EXPECT_EQ(starts, 1);
}

namespace {
// The checkpoint index that the store of the request returns.
constexpr char kGpuIndex[] = R"({"format":"snapshot.s3-checkpoint/v1","rootMode":448,
    "directories":[{"path":"gpu","mode":448},{"path":"gpu/12","mode":448}],
    "files":[{"path":"gpu/12/device-0000.bin","mode":384,"size":7},
             {"path":"gpu/12/manifest.txt","mode":384,"size":8},
             {"path":"manifest.yaml","mode":384,"size":8}]})";
constexpr char kRequestIndex[] =
    R"({"format":"snapshot.s3-checkpoint/v1","rootMode":448,"directories":[],)"
    R"("files":[{"path":"data","mode":384,"size":9},{"path":"manifest.yaml","mode":384,"size":8}]})";
}  // namespace

// GNU ld's method wrapper receives the implicit this pointer first.
extern "C" std::optional<std::string>
__wrap__ZN8snapshot10pagebroker8S3Client3GetB5cxx11ERKNS0_16S3ObjectLocationEmNS0_12CancellationE(
    S3Client*, const S3ObjectLocation& object, std::size_t, Cancellation)
{
  EXPECT_EQ(object.key, "artifacts/content-1/containers/main/index.json");
  return request_index ? *request_index : kRequestIndex;
}

// The restore that the engine prepares for a request reads with the connection
// of that request, not with the settings that the engine started with.
TEST_F(ModelStreamerTransferEngineTest, RestoresAPreparedRequestWithTheConnectionOfItsStore)
{
  fail_first_session = false;
  fake_s3_root = root_.path();
  const auto payload = root_.path() / "artifacts/content-1/containers/main/data";
  fs::create_directories(payload);
  std::ofstream(payload / "data") << "requested";
  std::ofstream(payload / "manifest.yaml") << "manifest";
  ModelStreamerTransferEngine engine(options_);
  const auto target = RequestTarget("request-store");
  const auto artifact = engine.ResolveArtifactTarget(target);

  auto prepared = engine.PrepareRestore(target.storage(), {}, &artifact, InventoryScope::Restore, TransferMode::Staged);
  EXPECT_NO_THROW(engine.StageRestore(std::move(prepared), root_.path() / "restored"));
  EXPECT_EQ(configured.at("region"), "us-east-1");
  EXPECT_EQ(configured.at("access_key_id"), "request-key");
  EXPECT_EQ(configured.at("secret_access_key"), "request-secret");
  std::ifstream restored(root_.path() / "restored" / "data");
  EXPECT_EQ(std::string(std::istreambuf_iterator<char>(restored), std::istreambuf_iterator<char>()), "requested");
  EXPECT_EQ(starts, 1);
}

TEST_F(ModelStreamerTransferEngineTest, RefusesARestoreThatTheEngineDidNotPrepare)
{
  ModelStreamerTransferEngine engine(Config());
  EXPECT_THROW(engine.StageRestore({}, root_.path() / "restored"), TransferError);
  EXPECT_EQ(starts, 0);
}

TEST_F(ModelStreamerTransferEngineTest, IndexedGpuSourceKeepsMetadataLocalAndReusesStagingSession)
{
  fail_first_session = false;
  fake_s3_root = root_.path() / "store";
  fs::create_directory(fake_s3_root);
  std::ofstream(fake_s3_root / "data") << "123456789";
  std::ofstream(fake_s3_root / "manifest") << "manifest";
  std::ofstream(fake_s3_root / "opaque-payload") << "0123456";
  ModelStreamerTransferEngine engine(options_);
  auto prepared = Prepared();
  prepared.inventory.directories = {{"gpu"}, {"gpu/12"}};
  prepared.inventory.files.push_back({"s3://local-test-bucket/manifest", "manifest.yaml", 8});
  prepared.inventory.files.push_back({"s3://local-test-bucket/manifest", "gpu/12/manifest.txt", 8});
  prepared.gpu_extents.push_back({"s3://local-test-bucket/opaque-payload", "gpu/12/device-0000.bin", 7});
  const auto destination = root_.path() / "staged";
  auto access = engine.StageRestore(std::move(prepared), destination);
  ASSERT_NE(access.gpu_source, nullptr);
  EXPECT_TRUE(fs::exists(destination / "data"));
  EXPECT_TRUE(fs::exists(destination / "manifest.yaml"));
  EXPECT_TRUE(fs::exists(destination / "gpu/12/manifest.txt"));
  EXPECT_FALSE(fs::exists(destination / "gpu/12/device-0000.bin"));
  EXPECT_EQ(access.gpu_source->Size("gpu/12/device-0000.bin"), std::optional<size_t>{7});
  EXPECT_EQ(access.gpu_source->Size("gpu/13/device-0000.bin"), std::nullopt);
  EXPECT_THROW(access.gpu_source->Open("gpu/13/device-0000.bin"), TransferError);
  for (int attempt = 0; attempt < 2; ++attempt) {
    auto reader = access.gpu_source->Open("gpu/12/device-0000.bin");
    char bytes[] = "!!!!!";
    auto read = reader->Read(bytes + 1, 2, 3, {});
    EXPECT_NO_THROW(read->Wait());
    EXPECT_EQ(std::string(bytes, 5), "!234!");
    EXPECT_EQ(starts, 1u);
    EXPECT_EQ(ends, 0u);
  }
  access.gpu_source.reset();
  EXPECT_EQ(ends, 1u);
  EXPECT_TRUE(fs::exists(destination / "data")); // Session release does not wait for directory cleanup.
}

TEST_F(ModelStreamerTransferEngineTest, IndexedSourceRejectsDuplicateGpuEntries)
{
  ModelStreamerTransferEngine engine(options_);
  auto prepared = Prepared();
  prepared.gpu_extents = {{"s3://local-test-bucket/data", "gpu/12/device-0000.bin", 9},
                         {"s3://local-test-bucket/data", "gpu/12/device-0000.bin", 9}};
  EXPECT_THROW(engine.StageRestore(std::move(prepared), root_.path() / "duplicate"), TransferError);
  EXPECT_EQ(starts, 0u);
}

TEST_F(ModelStreamerTransferEngineTest, IndexedSourceMapsMissingAndShortObjectsWithoutLeakingLocator)
{
  fail_first_session = false;
  fake_s3_root = root_.path();
  std::ofstream(fake_s3_root / "data") << "123456789";
  for (const bool truncated : {false, true}) {
    SCOPED_TRACE(truncated ? "short object" : "missing object");
    if (truncated) std::ofstream(fake_s3_root / "missing-secret-object") << "ab";
    ModelStreamerTransferEngine engine(options_);
    auto prepared = Prepared();
    prepared.gpu_extents = {{"s3://local-test-bucket/missing-secret-object", "gpu/12/device-0000.bin", 9}};
    auto access = engine.StageRestore(std::move(prepared), root_.path() / (truncated ? "staged-short" : "staged-missing"));
    auto reader = access.gpu_source->Open("gpu/12/device-0000.bin");
    char bytes[4]{};
    try {
      auto read = reader->Read(bytes, 0, sizeof(bytes), {});
      read->Wait();
      FAIL() << "missing or short S3 object succeeded";
    } catch (const TransferError& error) {
      EXPECT_EQ(error.code, Failure::STORAGE_ERROR);
      EXPECT_EQ(std::string(error.what()).find("missing-secret-object"), std::string::npos);
    }
    std::ofstream(fake_s3_root / "missing-secret-object") << "recovered";
    auto next = access.gpu_source->Open("gpu/12/device-0000.bin");
    next->Read(bytes, 1, sizeof(bytes), {})->Wait();
    EXPECT_EQ(std::string(bytes, sizeof(bytes)), "ecov");
  }
}

TEST_F(ModelStreamerTransferEngineTest, GenericPreparationKeepsGpuPayload)
{
  request_index = kGpuIndex;
  ModelStreamerTransferEngine engine(options_);
  const auto target = RequestTarget("request-store");
  const auto artifact = engine.ResolveArtifactTarget(target);
  auto prepared = engine.PrepareRestore(target.storage(), {}, &artifact);
  EXPECT_EQ(prepared.inventory.files.size(), 3u);
  EXPECT_EQ(prepared.inventory.size_bytes(), 23u);
  EXPECT_TRUE(prepared.gpu_extents.empty());
  EXPECT_TRUE(std::any_of(prepared.inventory.files.begin(), prepared.inventory.files.end(), [](const auto& file) {
    return file.relative_path == "gpu/12/device-0000.bin" && file.size_bytes == 7;
  }));
}

TEST_F(ModelStreamerTransferEngineTest, SeparatesOnlyIndexedGpuPayloadsForFullRestores)
{
  request_index = kGpuIndex;
  ModelStreamerTransferEngine engine(options_);
  const auto target = RequestTarget("request-store");
  const auto artifact = engine.ResolveArtifactTarget(target);
  auto prepare = [&](InventoryScope scope = InventoryScope::GpuRestore) {
    return engine.PrepareRestore(target.storage(), {}, &artifact, scope);
  };
  auto prepared = prepare();
  EXPECT_EQ(prepared.inventory.size_bytes(), 16u);
  ASSERT_EQ(prepared.inventory.files.size(), 2u);
  EXPECT_EQ(prepared.inventory.files[0].relative_path, "gpu/12/manifest.txt");
  EXPECT_EQ(prepared.inventory.files[1].relative_path, "manifest.yaml");
  EXPECT_EQ(prepared.inventory.directories.size(), 2u);
  ASSERT_EQ(prepared.gpu_extents.size(), 1u);
  const auto& extent = prepared.gpu_extents.front();
  EXPECT_EQ(extent.size_bytes, 7u);
  EXPECT_EQ(extent.relative_path, "gpu/12/device-0000.bin");
  EXPECT_EQ(extent.source_locator, "s3://local-test-bucket/artifacts/content-1/containers/main/data/gpu/12/device-0000.bin");

  auto metadata = prepare(InventoryScope::Manifest);
  EXPECT_TRUE(metadata.gpu_extents.empty());
  ASSERT_EQ(metadata.inventory.files.size(), 1u);
  EXPECT_EQ(metadata.inventory.files.front().relative_path, "manifest.yaml");

  EXPECT_THROW(engine.PrepareRestore(target.storage(), {}, &artifact,
      InventoryScope::GpuRestore, TransferMode::Direct), TransferError);

  // The GPU consumer accepts signed positive PIDs. Lookalikes above INT_MAX
  // must remain local and count against staging even when streaming is allowed.
  request_index = R"({"format":"snapshot.s3-checkpoint/v1","rootMode":448,
      "directories":[{"path":"gpu","mode":448},{"path":"gpu/12","mode":448},
                     {"path":"gpu/2147483648","mode":448},{"path":"gpu/4294967295","mode":448}],
      "files":[{"path":"gpu/12/device-0000.bin","mode":384,"size":7},
               {"path":"gpu/2147483648/device-0000.bin","mode":384,"size":5},
               {"path":"gpu/4294967295/device-0000.bin","mode":384,"size":6},
               {"path":"manifest.yaml","mode":384,"size":8}]})";
  auto lookalikes = prepare();
  EXPECT_EQ(lookalikes.inventory.size_bytes(), 19u);
  ASSERT_EQ(lookalikes.inventory.files.size(), 3u);
  EXPECT_EQ(lookalikes.inventory.files[0].relative_path, "gpu/2147483648/device-0000.bin");
  EXPECT_EQ(lookalikes.inventory.files[1].relative_path, "gpu/4294967295/device-0000.bin");
  ASSERT_EQ(lookalikes.gpu_extents.size(), 1u);
  EXPECT_EQ(lookalikes.gpu_extents.front().relative_path, "gpu/12/device-0000.bin");

  // The payload alone reaches the index limit. Keeping just the
  // manifest must not hide that the complete publication is oversized.
  request_index = R"({"format":"snapshot.s3-checkpoint/v1","rootMode":448,
      "directories":[{"path":"gpu","mode":448},{"path":"gpu/12","mode":448}],
      "files":[{"path":"gpu/12/device-0000.bin","mode":384,"size":1099511627776},
               {"path":"manifest.yaml","mode":384,"size":8}]})";
  try {
    (void)prepare();
    FAIL() << "oversized publication accepted despite a small local subset";
  } catch (const TransferError& error) {
    EXPECT_EQ(error.code, Failure::ARTIFACT_CORRUPT);
  }

  request_index = kRequestIndex;
  auto cpu = prepare();
  EXPECT_TRUE(cpu.gpu_extents.empty());
  EXPECT_EQ(cpu.inventory.size_bytes(), 17u);
}

extern "C" bool __wrap__ZNK8snapshot10pagebroker3gpu9GpuEngine9AvailableEv(const gpu::GpuEngine*)
{
  return gpu_available;
}

namespace {
class GpuStagingTest : public ModelStreamerTransferEngineTest {
 protected:
  void SetUp() override
  {
    ModelStreamerTransferEngineTest::SetUp();
    fail_first_session = false;
    gpu_available = true;
    options_.restore_timeout = std::chrono::seconds(5);
    fake_s3_root = root_.path() / "store";
    const auto payload = fake_s3_root / "artifacts/content-1/containers/main/data";
    fs::create_directories(payload / "gpu/12");
    std::ofstream(payload / "data") << "requested";
    std::ofstream(payload / "manifest.yaml") << "manifest";
    std::ofstream(payload / "gpu/12/manifest.txt") << "metadata";
    std::ofstream(payload / "gpu/12/device-0000.bin") << "payload";
    request_index = R"({"format":"snapshot.s3-checkpoint/v1","rootMode":448,
      "directories":[{"path":"gpu","mode":448},{"path":"gpu/12","mode":448}],
      "files":[{"path":"data","mode":384,"size":9},
               {"path":"gpu/12/device-0000.bin","mode":384,"size":7},
               {"path":"gpu/12/manifest.txt","mode":384,"size":8},
               {"path":"manifest.yaml","mode":384,"size":8}]})";
  }

  void TearDown() override { gpu_available = false; }

  Request Restore(const std::string& id, bool named = false)
  {
    Request request;
    request.set_request_id("stage-" + id);
    request.set_transaction_id(id);
    request.set_request_broker_pidfd(true);
    auto* stage = request.mutable_staged_restore();
    auto* artifact = stage->mutable_artifact();
    artifact->set_store_id("test-store");
    artifact->set_artifact_handle("artifacts/content-1/containers/main");
    if (named)
      *artifact->mutable_storage() = RequestTarget("test-store").storage();
    return request;
  }

  void Abort(Broker& broker, const std::string& id)
  {
    Request request;
    request.set_request_id("abort-" + id);
    request.set_transaction_id(id);
    request.mutable_abort();
    EXPECT_TRUE(broker.HandleRequest(request).has_abort_complete());
  }
};
}  // namespace

TEST_F(GpuStagingTest, StreamsStagedGpuArtifactsByDefault)
{
  struct Case {
    const char* name;
    bool pidfd, available, streamed;
  };
  for (const auto& test : {
      Case{"cpu", false, true, false},
      Case{"unavailable", true, false, false},
      Case{"stream", true, true, true}}) {
    SCOPED_TRACE(test.name);
    gpu_available = test.available;
    Broker broker(root_.path() / "stage", {}, std::make_shared<gpu::GpuEngine>(), Config());
    auto request = Restore(test.name);
    request.set_request_broker_pidfd(test.pidfd);
    const auto before = gpu_payload_requests.load();
    const auto response = broker.HandleRequest(request);
    ASSERT_TRUE(response.has_staged_restore_directory()) << response.DebugString();
    const Path directory = response.staged_restore_directory().image_directory();
    EXPECT_EQ(std::ifstream(directory / "data").get(), 'r');
    EXPECT_EQ(std::ifstream(directory / "manifest.yaml").get(), 'm');
    EXPECT_EQ(std::ifstream(directory / "gpu/12/manifest.txt").get(), 'm');
    EXPECT_EQ(fs::exists(directory / "gpu/12/device-0000.bin"), !test.streamed);
    EXPECT_EQ(gpu_payload_requests - before, test.streamed ? 0u : 1u);
    Abort(broker, test.name);
    EXPECT_FALSE(fs::exists(directory));
  }
}

TEST_F(GpuStagingTest, CpuOnlyPublicationStagesWithoutRetainingAGpuSource)
{
  request_index = kRequestIndex;
  ModelStreamerTransferEngine engine(options_);
  const auto target = RequestTarget("request-store");
  const auto artifact = engine.ResolveArtifactTarget(target);
  auto prepared = engine.PrepareRestore(target.storage(), {}, &artifact, InventoryScope::GpuRestore);
  EXPECT_EQ(prepared.inventory.size_bytes(), 17u);
  EXPECT_TRUE(prepared.gpu_extents.empty());
  const auto access = engine.StageRestore(std::move(prepared), root_.path() / "cpu");
  EXPECT_FALSE(access.gpu_source);
  EXPECT_EQ(std::ifstream(access.image_directory / "data").get(), 'r');
  EXPECT_EQ(ends, 1u);
}

TEST_F(GpuStagingTest, ReservesOnlyLocalBytesForDefaultAndNamedStores)
{
  // The CPU file and both manifests occupy 25 bytes. The full index describes 32.
  for (bool named : {false, true}) {
    for (unsigned limit : {24, 25, 31}) {
      SCOPED_TRACE(::testing::Message() << "named=" << named << " limit=" << limit);
      auto config = Config();
      if (named)
        config.store_id.clear();
      config.staging_bytes = limit;
      config.active_transactions = 2;
      Broker broker(root_.path() / "stage", root_.path(), std::make_shared<gpu::GpuEngine>(),
                    config, kDefaultTransactionLifetime, {}, {}, {}, 2);
      auto full = Restore("full", named);
      full.set_request_broker_pidfd(false);
      EXPECT_EQ(broker.HandleRequest(full).failure().code(), Failure::INSUFFICIENT_STORAGE);
      const auto result = broker.HandleRequest(Restore("first", named));
      if (limit < 25) {
        EXPECT_EQ(result.failure().code(), Failure::INSUFFICIENT_STORAGE);
        continue;
      }
      ASSERT_TRUE(result.has_staged_restore_directory()) << result.DebugString();
      EXPECT_EQ(broker.HandleRequest(Restore("second", named)).failure().code(), Failure::INSUFFICIENT_STORAGE);
      Abort(broker, "first");
      EXPECT_TRUE(broker.HandleRequest(Restore("retry", named)).has_staged_restore_directory());
      Abort(broker, "retry");
    }
  }
}

TEST_F(GpuStagingTest, FilesystemRestoresKeepLocalGpuPayloads)
{
  const Path store = root_.path() / "filesystem";
  const Path publication = store / "artifacts/content-1/containers/main";
  fs::create_directories(publication / "gpu/12");
  std::ofstream(publication / "manifest.yaml") << "manifest";
  std::ofstream(publication / "gpu/12/device-0000.bin") << "payload";
  Broker broker(root_.path() / "stage", store, std::make_shared<gpu::GpuEngine>());
  for (bool legacy : {false, true}) {
    const std::string id = legacy ? "legacy" : "artifact";
    auto request = Restore(id);
    auto* stage = request.mutable_staged_restore();
    if (legacy) {
      test::Configure(stage->mutable_source(), stage->mutable_io_engine(), publication);
    } else {
      stage->mutable_artifact()->mutable_storage()->mutable_filesystem()->set_directory(store.string());
    }
    const auto result = broker.HandleRequest(request);
    ASSERT_TRUE(result.has_staged_restore_directory()) << result.DebugString();
    const Path directory = result.staged_restore_directory().image_directory();
    // POSIX stages CPU data and borrows the publication for GPU reads.
    EXPECT_EQ(std::ifstream(directory / "manifest.yaml").get(), 'm');
    EXPECT_FALSE(fs::exists(directory / "gpu/12/device-0000.bin"));
    EXPECT_EQ(std::ifstream(publication / "gpu/12/device-0000.bin").get(), 'p');
    Abort(broker, id);
  }
  auto direct = Restore("direct");
  auto* input = direct.mutable_direct_restore();
  test::Configure(input->mutable_source(), input->mutable_io_engine(), publication);
  EXPECT_TRUE(broker.HandleRequest(direct).has_direct_restore_ready());
  Abort(broker, "direct");
  EXPECT_TRUE(fs::exists(publication / "gpu/12/device-0000.bin"));
  EXPECT_EQ(starts, 0u);
}

TEST_F(GpuStagingTest, ReleasesSessionOnFailedStageExpiryAndAbort)
{
  Broker broker(root_.path() / "stage", {}, std::make_shared<gpu::GpuEngine>(), Config());
  fail_first_session = true;
  EXPECT_TRUE(broker.HandleRequest(Restore("broken")).has_failure());
  EXPECT_EQ(starts, 1u);
  EXPECT_EQ(ends, 1u);
  const auto staged = broker.HandleRequest(Restore("expired"));
  ASSERT_TRUE(staged.has_staged_restore_directory()) << staged.DebugString();
  EXPECT_EQ(ends, 1u);
  broker.ReapExpiredTransactions(std::chrono::steady_clock::now() + std::chrono::hours(3));
  EXPECT_FALSE(fs::exists(staged.staged_restore_directory().image_directory()));
  EXPECT_EQ(ends, 2u);
  ASSERT_TRUE(broker.HandleRequest(Restore("aborted")).has_staged_restore_directory());
  Abort(broker, "aborted");
  EXPECT_EQ(ends, 3u);
}

TEST_F(GpuStagingTest, NoGpuEngineStagesAllPayloadsAndMetadataOnlyReadsTheManifest)
{
  Broker broker(root_.path() / "stage", {}, nullptr, Config());
  const auto result = broker.HandleRequest(Restore("all"));
  ASSERT_TRUE(result.has_staged_restore_directory()) << result.DebugString();
  EXPECT_EQ(gpu_payload_requests, 1u);
  Abort(broker, "all");

  auto metadata = Restore("meta");
  auto artifact = metadata.staged_restore().artifact();
  metadata.mutable_get_artifact_metadata()->mutable_artifact()->Swap(&artifact);
  const auto response = broker.HandleRequest(metadata);
  ASSERT_TRUE(response.has_get_artifact_metadata_complete()) << response.DebugString();
  const Path directory = response.get_artifact_metadata_complete().manifest_directory();
  EXPECT_TRUE(fs::exists(directory / "manifest.yaml"));
  EXPECT_FALSE(fs::exists(directory / "data"));
  EXPECT_FALSE(fs::exists(directory / "gpu/12/device-0000.bin"));
  EXPECT_EQ(gpu_payload_requests, 1u);
  Abort(broker, "meta");
}

TEST_F(ModelStreamerTransferEngineTest, StagedGpuReadersReplaceCoordinatorAfterPeerCancellation)
{
  using namespace std::chrono_literals;
  fail_first_session = false;
  fake_s3_root = root_.path() / "store";
  fs::create_directory(fake_s3_root);
  std::ofstream(fake_s3_root / "data") << "123456789";
  options_.restore_timeout = 10s;
  ModelStreamerTransferEngine engine(options_);
  auto prepared = Prepared();
  prepared.gpu_extents.push_back({"s3://local-test-bucket/data", "gpu/12/device-0000.bin", 9});
  auto access = engine.StageRestore(std::move(prepared), root_.path() / "staged");
  ASSERT_NE(access.gpu_source, nullptr);
  auto old_reader = access.gpu_source->Open("gpu/12/device-0000.bin");
  hold_responses = true;
  char old_destination = '!';
  Cancellation active;
  auto pending = old_reader->Read(&old_destination, 0, 1, active);
  auto wait = std::async(std::launch::async, [&] { pending->Wait(); });
  Cancellation peer;
  {
    std::lock_guard lock(native_mutex);
    hold_end = true;
  }
  auto other = std::async(std::launch::async, [&] {
    engine.StageRestore(Prepared(), root_.path() / "peer", peer);
  });
  {
    std::unique_lock lock(native_mutex);
    EXPECT_TRUE(native_changed.wait_for(lock, 5s, [] { return next_submission_id == 3; }));
    peer.Cancel();
    EXPECT_TRUE(native_changed.wait_for(lock, 5s, [] { return end_entered; }));
    EXPECT_EQ(wait.wait_for(0ms), std::future_status::timeout);
    hold_end = false;
    native_changed.notify_all();
  }
  EXPECT_THROW(other.get(), TransferError);
  EXPECT_THROW(wait.get(), TransferError);
  EXPECT_FALSE(active.IsCancelled());
  EXPECT_EQ(ends, 1u);
  hold_responses = false;

  // Retain the old reader while two new readers share the replacement.
  auto read = [&] {
    auto reader = access.gpu_source->Open("gpu/12/device-0000.bin");
    char data[] = "!!!!!";
    reader->Read(data + 1, 2, 3, {})->Wait();
    return std::string(data);
  };
  auto concurrent = std::async(std::launch::async, read);
  EXPECT_EQ(read(), "!345!");
  EXPECT_EQ(concurrent.get(), "!345!");
  EXPECT_EQ(starts, 2u);
  pending.reset();
  old_reader.reset();
  access.gpu_source.reset();
  EXPECT_EQ(ends, 2u);
}
