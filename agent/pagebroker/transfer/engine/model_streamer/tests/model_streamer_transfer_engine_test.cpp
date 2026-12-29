// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#include "transfer/engine/model_streamer/model_streamer_transfer_engine.hpp"

#include <gtest/gtest.h>
#include <string_view>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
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
#include "tests/file_contents.hpp"
#include "tests/temporary_directory.hpp"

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
bool disk_full = false;
thread_local unsigned sync_calls = 0;
thread_local unsigned fail_sync_at = 0;
bool cancel_index_with_s3_error = false;
fs::path fake_s3_root;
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
    disk_full = false;
    sync_calls = fail_sync_at = 0;
    cancel_index_with_s3_error = false;
    credential_status = credential_calls = 0;
    configured.clear();
    configured_endpoints.clear();
    fake_s3_root.clear();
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
    } catch (const CancellationError& error) {
      EXPECT_EQ(error.reason, expired ? CancellationError::Reason::DEADLINE_EXCEEDED : CancellationError::Reason::CANCELLED);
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
  } catch (const CancellationError& error) {
    EXPECT_EQ(error.reason, CancellationError::Reason::CANCELLED);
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
constexpr char kRequestIndex[] =
    R"({"format":"snapshot.s3-checkpoint/v1","rootMode":448,"directories":[],)"
    R"("files":[{"path":"data","mode":384,"size":9},{"path":"manifest.yaml","mode":384,"size":8}]})";
}  // namespace

// GNU ld's method wrapper receives the implicit this pointer first.
extern "C" std::optional<std::string>
__wrap__ZN8snapshot10pagebroker8S3Client3GetB5cxx11ERKNS0_16S3ObjectLocationEmNS0_12CancellationE(
    S3Client*, const S3ObjectLocation& object, std::size_t, Cancellation cancellation)
{
  EXPECT_EQ(object.key, "artifacts/content-1/containers/main/index.json");
  if (cancel_index_with_s3_error) {
    cancellation.Cancel();
    throw S3Error{};
  }
  cancellation.ThrowIfCancelled();
  return kRequestIndex;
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

  auto prepared = engine.PrepareRestore(target.storage(), {}, &artifact, InventoryScope::Restore);
  EXPECT_NO_THROW(engine.StageRestore(std::move(prepared), root_.path() / "restored"));
  EXPECT_EQ(configured.at("region"), "us-east-1");
  EXPECT_EQ(configured.at("access_key_id"), "request-key");
  EXPECT_EQ(configured.at("secret_access_key"), "request-secret");
  std::ifstream restored(root_.path() / "restored" / "data");
  EXPECT_EQ(std::string(std::istreambuf_iterator<char>(restored), std::istreambuf_iterator<char>()), "requested");
  EXPECT_EQ(starts, 1);
}

extern "C" int __real_posix_fallocate(int descriptor, off_t offset, off_t length);
extern "C" int __wrap_posix_fallocate(int descriptor, off_t offset, off_t length)
{
  if (disk_full)
    return ENOSPC;
  return __real_posix_fallocate(descriptor, offset, length);
}

extern "C" int __real_msync(void*, size_t, int);
extern "C" int __wrap_msync(void* address, size_t length, int flags)
{
  EXPECT_EQ(flags, MS_SYNC);
  if (++sync_calls == fail_sync_at) {
    errno = ENOSPC;
    return -1;
  }
  return __real_msync(address, length, flags);
}

TEST_F(ModelStreamerTransferEngineTest, MappingSyncFailurePreservesDiskFullAndAllowsTheNextRestore)
{
  fail_first_session = false;
  fake_s3_root = root_.path();
  std::ofstream(fake_s3_root / "data") << "requested";
  std::ofstream(fake_s3_root / "manifest.yaml") << "manifest";
  ModelStreamerTransferEngine engine(Config());
  auto prepared = Prepared();
  prepared.inventory.files.push_back({"s3://local-test-bucket/manifest.yaml", "manifest.yaml", 8});
  prepared.sync_files = true;
  fail_sync_at = 2;
  try {
    engine.StageRestore(std::move(prepared), root_.path() / "cache");
    FAIL() << "staged a copy despite a failed mapping sync";
  }
  catch (const std::system_error& error) {
    EXPECT_EQ(error.code(), std::errc::no_space_on_device);
  }
  EXPECT_EQ(sync_calls, 2u);
  ASSERT_NO_THROW(engine.StageRestore(Prepared(), root_.path() / "restored"));
  EXPECT_EQ(sync_calls, 2u);
  EXPECT_EQ(test::Contents(root_.path() / "restored/data"), "requested");
}

TEST_F(ModelStreamerTransferEngineTest, NodeCacheFillReportsDiskFullBeforeStartingNativeWrites)
{
  disk_full = true;
  model_streamer::settings::Options settings;
  settings.restore_preallocate = true;
  ModelStreamerTransferEngine engine(options_, settings);
  const auto target = RequestTarget("request-store");
  const auto artifact = engine.ResolveArtifactTarget(target);
  auto prepared = engine.PrepareRestore(target.storage(), {}, &artifact, InventoryScope::FullPublication);

  try {
    engine.StageRestore(std::move(prepared), root_.path() / "cache");
    FAIL() << "node cache fill accepted a destination without backing storage";
  }
  catch (const std::system_error& error) {
    EXPECT_EQ(error.code(), std::errc::no_space_on_device);
  }
  EXPECT_EQ(starts, 0);
}

TEST_F(ModelStreamerTransferEngineTest, NodeCacheFillHonorsDisabledPreallocation)
{
  disk_full = true;  // Any call to posix_fallocate would fail.
  fail_first_session = false;
  fake_s3_root = root_.path();
  const auto payload = root_.path() / "artifacts/content-1/containers/main/data";
  fs::create_directories(payload);
  std::ofstream(payload / "data") << "requested";
  std::ofstream(payload / "manifest.yaml") << "manifest";
  model_streamer::settings::Options settings;
  settings.restore_preallocate = false;
  ModelStreamerTransferEngine engine(options_, settings);
  const auto target = RequestTarget("request-store");
  const auto artifact = engine.ResolveArtifactTarget(target);
  auto prepared = engine.PrepareRestore(target.storage(), {}, &artifact, InventoryScope::FullPublication);
  ASSERT_NO_THROW(engine.StageRestore(std::move(prepared), root_.path() / "cache"));
  EXPECT_EQ(fs::file_size(root_.path() / "cache/data"), 9u);
  std::ifstream staged(root_.path() / "cache/data");
  EXPECT_EQ(std::string(std::istreambuf_iterator<char>(staged), std::istreambuf_iterator<char>()), "requested");
}

TEST_F(ModelStreamerTransferEngineTest, RefusesARestoreThatTheEngineDidNotPrepare)
{
  ModelStreamerTransferEngine engine(Config());
  EXPECT_THROW(engine.StageRestore({}, root_.path() / "restored"), TransferError);
  EXPECT_EQ(starts, 0);
}

namespace snapshot::pagebroker {
TEST_F(ModelStreamerTransferEngineTest, CacheFillPreservesCancellationInPreparationAndStaging)
{
  for (const bool preparation : {true, false}) {
    SCOPED_TRACE(preparation ? "prepare" : "stage");
    for (const bool expired : {false, true}) {
      SCOPED_TRACE(expired ? "deadline" : "cancelled");
      ModelStreamerTransferEngine engine(options_);
      const auto target = RequestTarget("request-store");
      const auto artifact = engine.ResolveArtifactTarget(target);
      auto prepared = engine.PrepareRestore(target.storage(), {}, &artifact, InventoryScope::FullPublication);
      Cancellation cancellation;
      if (!expired)
        cancellation.Cancel();
      else
        cancellation = cancellation.WithDeadline(Cancellation::Clock::now());
      try {
        if (preparation)
          engine.PrepareRestore(target.storage(), cancellation, &artifact, InventoryScope::FullPublication);
        else
          engine.StageRestore(std::move(prepared), root_.path() / "interrupted", cancellation);
        FAIL() << "interrupted full copy succeeded";
      }
      catch (const CancellationError& error) {
        EXPECT_EQ(error.reason, expired ? CancellationError::Reason::DEADLINE_EXCEEDED : CancellationError::Reason::CANCELLED);
      }
      catch (const std::exception& error) {
        ADD_FAILURE() << "full copy lost its cancellation type: " << error.what();
      }
      EXPECT_FALSE(fs::exists(root_.path() / "interrupted"));
      EXPECT_EQ(starts, 0u);
    }
  }
}

TEST_F(ModelStreamerTransferEngineTest, CacheFillPreservesCancellationWhenTheIndexReadFails)
{
  ModelStreamerTransferEngine engine(options_);
  const auto target = RequestTarget("request-store");
  const auto artifact = engine.ResolveArtifactTarget(target);
  cancel_index_with_s3_error = true;
  try {
    engine.PrepareRestore(target.storage(), {}, &artifact, InventoryScope::FullPublication);
    FAIL() << "cancelled full copy preparation succeeded";
  }
  catch (const CancellationError& error) {
    EXPECT_EQ(error.reason, CancellationError::Reason::CANCELLED);
  }
  catch (const std::exception& error) {
    ADD_FAILURE() << "S3 error lost the cancellation reason: " << error.what();
  }
  EXPECT_EQ(starts, 0u);
}
}
