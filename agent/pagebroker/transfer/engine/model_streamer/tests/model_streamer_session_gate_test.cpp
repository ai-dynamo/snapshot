// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#include "transfer/engine/model_streamer/model_streamer_restore.hpp"

#include <gtest/gtest.h>

#include <chrono>
#include <condition_variable>
#include <deque>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <vector>

#include <streamer/streamer.h>

#include "tests/temporary_directory.hpp"

using namespace snapshot::pagebroker;
using namespace std::chrono_literals;

namespace {
// A fake native library with the property the gate exists for: ending one
// session stops every other session of the process, and a session that starts
// while a stopped one is still open is stopped too.
struct FakeSession {
  struct Response {
    RunaiFileStreamerSubmissionId id;
    unsigned file;
    int done;
    std::string store;
  };
  bool stopped = false;
  std::deque<Response> responses;
  std::size_t unfinished = 0;
};

struct FakeLibrary {
  std::mutex mutex;
  std::condition_variable changed;
  std::set<FakeSession*> open;
  std::set<std::string> held;     // stores whose responses are not delivered
  std::set<std::string> failing;  // stores whose responses report a storage error
  std::map<std::string, unsigned> submitted;
  std::map<std::string, unsigned> submitted_at_first_end;
  std::vector<std::map<std::string, std::string>> credentials;
  RunaiFileStreamerSubmissionId next_id = 0;
  unsigned starts = 0;
  unsigned ends = 0;
  unsigned requests_on_stopped_session = 0;
  unsigned ends_with_work_in_another_session = 0;
} fake;

// "s3://<store>/object" -> "<store>"
std::string
StoreOf(const char* path)
{
  const std::string text(path);
  const auto begin = text.find("//") + 2;
  return text.substr(begin, text.find('/', begin) - begin);
}
}  // namespace

extern "C" int runai_file_streamer_start(void** value)
{
  std::lock_guard lock(fake.mutex);
  auto* session = new FakeSession;
  for (const auto* other : fake.open)
    session->stopped = session->stopped || other->stopped;
  fake.open.insert(session);
  ++fake.starts;
  *value = session;
  fake.changed.notify_all();
  return RUNAI_FILE_STREAMER_RESPONSE_SUCCESS;
}

extern "C" int runai_file_streamer_set_credentials(void*, const char** keys, const char** values, unsigned count)
{
  std::lock_guard lock(fake.mutex);
  auto& call = fake.credentials.emplace_back();
  for (unsigned i = 0; i < count; ++i)
    call[keys[i]] = values[i];
  return RUNAI_FILE_STREAMER_RESPONSE_SUCCESS;
}

extern "C" int runai_file_streamer_set_fs_strategy(void*, const char*)
{
  return RUNAI_FILE_STREAMER_RESPONSE_SUCCESS;
}

extern "C" void runai_file_streamer_end(void* value)
{
  auto* session = static_cast<FakeSession*>(value);
  {
    std::lock_guard lock(fake.mutex);
    if (fake.ends == 0)
      fake.submitted_at_first_end = fake.submitted;
    fake.open.erase(session);
    for (auto* other : fake.open) {
      other->stopped = true;
      if (other->unfinished != 0)
        ++fake.ends_with_work_in_another_session;
    }
    ++fake.ends;
    fake.changed.notify_all();
  }
  delete session;
}

extern "C" int runai_file_streamer_request(
    void* value, RunaiFileStreamerSubmissionId* id, unsigned files, const char** paths, unsigned*, std::size_t*,
    std::size_t*, void** destinations, RunaiFileStreamerDevice)
{
  auto& session = *static_cast<FakeSession*>(value);
  std::lock_guard lock(fake.mutex);
  if (session.stopped)
    ++fake.requests_on_stopped_session;
  *id = ++fake.next_id;
  const auto store = StoreOf(paths[0]);
  ++fake.submitted[store];
  ++session.unfinished;
  for (unsigned file = 0; file < files; ++file) {
    *static_cast<char*>(destinations[file]) = 'd';
    session.responses.push_back({*id, file, file + 1 == files ? 1 : 0, store});
  }
  fake.changed.notify_all();
  return RUNAI_FILE_STREAMER_RESPONSE_SUCCESS;
}

extern "C" int runai_file_streamer_response(
    void* value, RunaiFileStreamerSubmissionId* id, unsigned* file, unsigned* range, int* done, unsigned)
{
  auto& session = *static_cast<FakeSession*>(value);
  std::unique_lock lock(fake.mutex);
  if (session.responses.empty() || fake.held.contains(session.responses.front().store)) {
    fake.changed.wait_for(lock, 1ms);
    return RUNAI_FILE_STREAMER_RESPONSE_TIMED_OUT;
  }
  const auto response = session.responses.front();
  session.responses.pop_front();
  *id = response.id;
  *file = response.file;
  *range = 0;
  *done = response.done;
  if (response.done)
    --session.unfinished;
  fake.changed.notify_all();
  return fake.failing.contains(response.store) ? RUNAI_FILE_STREAMER_RESPONSE_FILE_ACCESS_ERROR
                                               : RUNAI_FILE_STREAMER_RESPONSE_SUCCESS;
}

extern "C" const char* runai_file_streamer_response_str(int) { return "injected native status"; }

namespace {
class ModelStreamerSessionGateTest : public ::testing::Test {
 protected:
  void SetUp() override
  {
    std::lock_guard lock(fake.mutex);
    ASSERT_TRUE(fake.open.empty());
    fake.held.clear();
    fake.failing.clear();
    fake.submitted.clear();
    fake.submitted_at_first_end.clear();
    fake.credentials.clear();
    fake.next_id = fake.starts = fake.ends = 0;
    fake.requests_on_stopped_session = fake.ends_with_work_in_another_session = 0;
  }

  // One file of one byte per batch when the batch size is one byte.
  static CheckpointInventory Inventory(const std::string& store, unsigned files = 1)
  {
    CheckpointInventory inventory;
    for (unsigned i = 0; i < files; ++i)
      inventory.files.push_back(CheckpointFile{"s3://" + store + "/object-" + std::to_string(i), std::to_string(i), 1});
    return inventory;
  }

  static std::unique_ptr<ModelStreamerRestore> Session(
      const std::shared_ptr<ModelStreamerSessionGate>& gate, ModelStreamerSessionOptions options = {})
  {
    model_streamer::settings::Options settings;
    settings.restore_batch_bytes = 1;
    return std::make_unique<ModelStreamerRestore>(
        std::move(options), kDefaultModelStreamerSubmissionTimeout, settings, gate);
  }

  template <typename Predicate>
  static bool WaitFor(Predicate predicate)
  {
    std::unique_lock lock(fake.mutex);
    return fake.changed.wait_for(lock, 5s, predicate);
  }

  static bool WaitForEndPending(const ModelStreamerSessionGate& gate)
  {
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    while (!gate.EndPending() && std::chrono::steady_clock::now() < deadline)
      std::this_thread::sleep_for(1ms);
    return gate.EndPending();
  }

  static void Set(std::set<std::string>& stores, const std::string& store, bool present)
  {
    std::lock_guard lock(fake.mutex);
    if (present)
      stores.insert(store);
    else
      stores.erase(store);
    fake.changed.notify_all();
  }

  test::TemporaryDirectory temporary_;
};

TEST_F(ModelStreamerSessionGateTest, SessionsOfOneGateRestoreAtTheSameTime)
{
  const auto gate = std::make_shared<ModelStreamerSessionGate>();
  const auto a = Session(gate);
  const auto b = Session(gate);
  Set(fake.held, "a", true);
  Set(fake.held, "b", true);

  auto restore_a = std::async(std::launch::async, [&] { a->Stage(Inventory("a"), temporary_.path() / "a"); });
  auto restore_b = std::async(std::launch::async, [&] { b->Stage(Inventory("b"), temporary_.path() / "b"); });
  // Both submissions are inside the native library before either completes.
  ASSERT_TRUE(WaitFor([] { return fake.submitted["a"] == 1 && fake.submitted["b"] == 1; }));
  Set(fake.held, "a", false);
  Set(fake.held, "b", false);

  EXPECT_NO_THROW(restore_a.get());
  EXPECT_NO_THROW(restore_b.get());
  std::lock_guard lock(fake.mutex);
  EXPECT_EQ(fake.starts, 2U);
  EXPECT_EQ(fake.ends, 0U);
}

TEST_F(ModelStreamerSessionGateTest, FailedSessionEndsOnlyAfterTheOtherSessionDrains)
{
  const auto gate = std::make_shared<ModelStreamerSessionGate>();
  const auto a = Session(gate);
  const auto b = Session(gate);
  Set(fake.held, "b", true);
  Set(fake.failing, "a", true);

  auto restore_b = std::async(std::launch::async, [&] { b->Stage(Inventory("b"), temporary_.path() / "b"); });
  ASSERT_TRUE(WaitFor([] { return fake.submitted["b"] == 1; }));
  auto restore_a = std::async(std::launch::async, [&] { a->Stage(Inventory("a"), temporary_.path() / "a"); });

  // The failed session must end, but the other one has work in the library.
  ASSERT_TRUE(WaitForEndPending(*gate));
  {
    std::lock_guard lock(fake.mutex);
    EXPECT_EQ(fake.ends, 0U);
  }
  EXPECT_EQ(restore_a.wait_for(50ms), std::future_status::timeout);

  Set(fake.held, "b", false);
  EXPECT_NO_THROW(restore_b.get());
  EXPECT_THROW(restore_a.get(), std::runtime_error);
  // Both sessions ended together, after the healthy restore completed.
  ASSERT_TRUE(WaitFor([] { return fake.ends == 2; }));

  // The healthy store keeps working, on a new native session.
  Set(fake.failing, "a", false);
  EXPECT_NO_THROW(b->Stage(Inventory("b"), temporary_.path() / "b-again"));
  std::lock_guard lock(fake.mutex);
  EXPECT_EQ(fake.starts, 3U);
  EXPECT_EQ(fake.ends_with_work_in_another_session, 0U);
  EXPECT_EQ(fake.requests_on_stopped_session, 0U);
}

TEST_F(ModelStreamerSessionGateTest, RestoreContinuesOnANewSessionAfterAnotherSessionFails)
{
  const auto gate = std::make_shared<ModelStreamerSessionGate>();
  const auto a = Session(gate);
  const auto b = Session(gate);
  Set(fake.held, "b", true);
  Set(fake.failing, "a", true);

  // Three batches; the first is held inside the library.
  auto restore_b = std::async(std::launch::async, [&] { b->Stage(Inventory("b", 3), temporary_.path() / "b"); });
  ASSERT_TRUE(WaitFor([] { return fake.submitted["b"] == 1; }));
  auto restore_a = std::async(std::launch::async, [&] { a->Stage(Inventory("a"), temporary_.path() / "a"); });
  ASSERT_TRUE(WaitForEndPending(*gate));

  Set(fake.held, "b", false);
  EXPECT_NO_THROW(restore_b.get());
  EXPECT_THROW(restore_a.get(), std::runtime_error);

  std::lock_guard lock(fake.mutex);
  // While the end waited, the healthy session admitted no further batch.
  EXPECT_EQ(fake.submitted_at_first_end["b"], 1U);
  EXPECT_EQ(fake.submitted["b"], 3U);
  EXPECT_EQ(fake.starts, 3U);
  EXPECT_EQ(fake.ends_with_work_in_another_session, 0U);
  EXPECT_EQ(fake.requests_on_stopped_session, 0U);
}

TEST_F(ModelStreamerSessionGateTest, SessionThatNeverStartedEndsNoOtherSession)
{
  const auto gate = std::make_shared<ModelStreamerSessionGate>();
  const auto b = Session(gate);
  ASSERT_NO_THROW(b->Stage(Inventory("b"), temporary_.path() / "b"));
  {
    const auto unused = Session(gate);
  }
  {
    std::lock_guard lock(fake.mutex);
    EXPECT_EQ(fake.ends, 0U);
  }
  EXPECT_NO_THROW(b->Stage(Inventory("b"), temporary_.path() / "b-again"));
  std::lock_guard lock(fake.mutex);
  EXPECT_EQ(fake.starts, 1U);
}

TEST_F(ModelStreamerSessionGateTest, PassesTheAddressingModeOfTheSession)
{
  const auto gate = std::make_shared<ModelStreamerSessionGate>();
  const std::pair<std::optional<bool>, const char*> cases[] = {{false, "0"}, {true, "1"}};
  for (const auto& [mode, expected] : cases) {
    ModelStreamerSessionOptions options;
    options.region = "us-east-1";
    options.use_virtual_addressing = mode;
    const auto session = Session(gate, options);
    ASSERT_NO_THROW(session->Stage(Inventory("a"), temporary_.path() / expected));
    std::lock_guard lock(fake.mutex);
    ASSERT_FALSE(fake.credentials.empty());
    EXPECT_EQ(fake.credentials.back().at("use_virtual_addressing"), expected);
  }

  ModelStreamerSessionOptions options;
  options.region = "us-east-1";
  const auto session = Session(gate, options);
  ASSERT_NO_THROW(session->Stage(Inventory("a"), temporary_.path() / "unset"));
  std::lock_guard lock(fake.mutex);
  EXPECT_FALSE(fake.credentials.back().contains("use_virtual_addressing"));
}
}  // namespace
