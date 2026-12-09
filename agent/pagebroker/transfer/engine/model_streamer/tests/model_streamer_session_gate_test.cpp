// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#include "transfer/engine/model_streamer/model_streamer_restore.hpp"

#include <gtest/gtest.h>

#include <chrono>
#include <condition_variable>
#include <deque>
#include <filesystem>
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

  // Releases held responses when a test ends, also after a failed assertion.
  // Declare it after the futures of the test: a future of a held restore would
  // otherwise block until the submission timeout.
  struct ReleaseHeldResponses {
    ~ReleaseHeldResponses()
    {
      std::lock_guard lock(fake.mutex);
      fake.held.clear();
      fake.changed.notify_all();
    }
  };

  // By default three batches may exist at once, which is what one restore
  // prepares ahead.
  static std::shared_ptr<ModelStreamerRestoreResources> Resources(std::size_t batch_slots = 3)
  {
    return std::make_shared<ModelStreamerRestoreResources>(batch_slots);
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
      const std::shared_ptr<ModelStreamerRestoreResources>& resources, ModelStreamerSessionOptions options = {})
  {
    model_streamer::settings::Options settings;
    settings.restore_batch_bytes = 1;
    return std::make_unique<ModelStreamerRestore>(
        std::move(options), kDefaultModelStreamerSubmissionTimeout, settings, resources);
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
    while (!gate.HasPendingEnds() && std::chrono::steady_clock::now() < deadline)
      std::this_thread::sleep_for(1ms);
    return gate.HasPendingEnds();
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
  const auto resources = Resources();
  const auto a = Session(resources);
  const auto b = Session(resources);
  Set(fake.held, "a", true);
  Set(fake.held, "b", true);

  auto restore_a = std::async(std::launch::async, [&] { a->Stage(Inventory("a"), temporary_.path() / "a"); });
  auto restore_b = std::async(std::launch::async, [&] { b->Stage(Inventory("b"), temporary_.path() / "b"); });
  const ReleaseHeldResponses release;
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
  const auto resources = Resources();
  const auto a = Session(resources);
  const auto b = Session(resources);
  Set(fake.held, "b", true);
  Set(fake.failing, "a", true);

  std::future<void> restore_a;
  std::future<void> restore_b;
  const ReleaseHeldResponses release;
  restore_b = std::async(std::launch::async, [&] { b->Stage(Inventory("b"), temporary_.path() / "b"); });
  ASSERT_TRUE(WaitFor([] { return fake.submitted["b"] == 1; }));
  restore_a = std::async(std::launch::async, [&] { a->Stage(Inventory("a"), temporary_.path() / "a"); });

  // The failed session must end, but the other one has work in the library.
  ASSERT_TRUE(WaitForEndPending(resources->gate));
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
  // There is a slot for every batch of the test, so only the pending end can
  // hold a batch back.
  const auto resources = Resources(4);
  const auto a = Session(resources);
  const auto b = Session(resources);
  Set(fake.held, "b", true);
  Set(fake.failing, "a", true);

  std::future<void> restore_a;
  std::future<void> restore_b;
  std::future<void> later_restore_b;
  const ReleaseHeldResponses release;
  // One batch of the healthy session is held inside the library.
  restore_b = std::async(std::launch::async, [&] { b->Stage(Inventory("b"), temporary_.path() / "b"); });
  ASSERT_TRUE(WaitFor([] { return fake.submitted["b"] == 1; }));
  restore_a = std::async(std::launch::async, [&] { a->Stage(Inventory("a"), temporary_.path() / "a"); });
  ASSERT_TRUE(WaitForEndPending(resources->gate));
  // Two more batches for the healthy session arrive while the end waits.
  later_restore_b =
      std::async(std::launch::async, [&] { b->Stage(Inventory("b", 2), temporary_.path() / "b-later"); });
  EXPECT_EQ(later_restore_b.wait_for(50ms), std::future_status::timeout);

  Set(fake.held, "b", false);
  EXPECT_NO_THROW(restore_b.get());
  EXPECT_NO_THROW(later_restore_b.get());
  EXPECT_THROW(restore_a.get(), std::runtime_error);
  // The later restore staged its files, on a new session.
  for (const char* file : {"0", "1"})
    EXPECT_EQ(std::filesystem::file_size(temporary_.path() / "b-later" / file), 1U);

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
  const auto resources = Resources();
  const auto b = Session(resources);
  ASSERT_NO_THROW(b->Stage(Inventory("b"), temporary_.path() / "b"));
  {
    const auto unused = Session(resources);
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
  const auto resources = Resources();
  const std::pair<std::optional<bool>, const char*> cases[] = {{false, "0"}, {true, "1"}};
  for (const auto& [mode, expected] : cases) {
    ModelStreamerSessionOptions options;
    options.region = "us-east-1";
    options.use_virtual_addressing = mode;
    const auto session = Session(resources, options);
    ASSERT_NO_THROW(session->Stage(Inventory("a"), temporary_.path() / expected));
    std::lock_guard lock(fake.mutex);
    ASSERT_FALSE(fake.credentials.empty());
    EXPECT_EQ(fake.credentials.back().at("use_virtual_addressing"), expected);
  }

  ModelStreamerSessionOptions options;
  options.region = "us-east-1";
  const auto session = Session(resources, options);
  ASSERT_NO_THROW(session->Stage(Inventory("a"), temporary_.path() / "unset"));
  std::lock_guard lock(fake.mutex);
  EXPECT_FALSE(fake.credentials.back().contains("use_virtual_addressing"));
}

TEST_F(ModelStreamerSessionGateTest, SessionsShareTheBatchSlots)
{
  const auto resources = Resources(1);
  const auto a = Session(resources);
  const auto b = Session(resources);
  Set(fake.held, "a", true);

  std::future<void> restore_a;
  std::future<void> restore_b;
  const ReleaseHeldResponses release;
  restore_a = std::async(std::launch::async, [&] { a->Stage(Inventory("a"), temporary_.path() / "a"); });
  ASSERT_TRUE(WaitFor([] { return fake.submitted["a"] == 1; }));
  restore_b = std::async(std::launch::async, [&] { b->Stage(Inventory("b"), temporary_.path() / "b"); });

  // The first restore holds the only batch slot, so the second prepares
  // nothing.
  EXPECT_EQ(restore_b.wait_for(50ms), std::future_status::timeout);
  EXPECT_FALSE(std::filesystem::exists(temporary_.path() / "b" / "0"));
  {
    std::lock_guard lock(fake.mutex);
    EXPECT_EQ(fake.submitted["b"], 0U);
  }

  Set(fake.held, "a", false);
  EXPECT_NO_THROW(restore_a.get());
  EXPECT_NO_THROW(restore_b.get());
}

TEST_F(ModelStreamerSessionGateTest, RestoresOfOneSessionShareTheBatchSlots)
{
  const auto a = Session(Resources(1));
  Set(fake.held, "a", true);

  std::future<void> first;
  std::future<void> second;
  const ReleaseHeldResponses release;
  first = std::async(std::launch::async, [&] { a->Stage(Inventory("a"), temporary_.path() / "first"); });
  ASSERT_TRUE(WaitFor([] { return fake.submitted["a"] == 1; }));
  second = std::async(std::launch::async, [&] { a->Stage(Inventory("a"), temporary_.path() / "second"); });

  // The first restore holds the only batch slot, so the second prepares
  // nothing, although both use the same session.
  EXPECT_EQ(second.wait_for(50ms), std::future_status::timeout);
  EXPECT_FALSE(std::filesystem::exists(temporary_.path() / "second" / "0"));

  Set(fake.held, "a", false);
  EXPECT_NO_THROW(first.get());
  EXPECT_NO_THROW(second.get());
}

TEST_F(ModelStreamerSessionGateTest, AWaitingRestoreGetsTheNextBatchSlot)
{
  const auto resources = Resources(1);
  const auto a = Session(resources);
  const auto b = Session(resources);
  Set(fake.held, "a", true);
  Set(fake.held, "b", true);

  std::future<void> restore_a;
  std::future<void> restore_b;
  const ReleaseHeldResponses release;
  restore_a = std::async(std::launch::async, [&] { a->Stage(Inventory("a", 3), temporary_.path() / "a"); });
  ASSERT_TRUE(WaitFor([] { return fake.submitted["a"] == 1; }));
  restore_b = std::async(std::launch::async, [&] { b->Stage(Inventory("b"), temporary_.path() / "b"); });
  // Wait until the second restore is in line; no response announces it.
  const auto deadline = std::chrono::steady_clock::now() + 5s;
  while (resources->batch_slots.Waiting() != 1 && std::chrono::steady_clock::now() < deadline)
    std::this_thread::sleep_for(1ms);
  ASSERT_EQ(resources->batch_slots.Waiting(), 1U);

  // The first restore returns its slot and has two batches to go, but the
  // slot goes to the restore that waits.
  Set(fake.held, "a", false);
  ASSERT_TRUE(WaitFor([] { return fake.submitted["b"] == 1; }));
  {
    std::lock_guard lock(fake.mutex);
    EXPECT_EQ(fake.submitted["a"], 1U);
  }

  Set(fake.held, "b", false);
  EXPECT_NO_THROW(restore_a.get());
  EXPECT_NO_THROW(restore_b.get());
}

TEST_F(ModelStreamerSessionGateTest, FailedRestoreReturnsItsBatchSlot)
{
  const auto resources = Resources(1);
  const auto a = Session(resources);
  const auto b = Session(resources);
  Set(fake.failing, "a", true);

  EXPECT_THROW(a->Stage(Inventory("a"), temporary_.path() / "a"), std::runtime_error);
  EXPECT_TRUE(resources->batch_slots.TryAcquire(this, false));
  resources->batch_slots.Release();
  EXPECT_NO_THROW(b->Stage(Inventory("b"), temporary_.path() / "b"));
}

TEST_F(ModelStreamerSessionGateTest, RestoreWithSeveralBatchesFinishesWithOneBatchSlot)
{
  // One batch exists at a time, so the restore retires each batch before the next.
  const auto resources = Resources(1);
  const auto a = Session(resources);

  EXPECT_NO_THROW(a->Stage(Inventory("a", 5), temporary_.path() / "a"));
  std::lock_guard lock(fake.mutex);
  EXPECT_EQ(fake.submitted["a"], 5U);
}

TEST(RestoreBatchSlotsTest, TakesSlotsUpToTheLimit)
{
  RestoreBatchSlots slots(2);
  const int a = 0;
  EXPECT_TRUE(slots.TryAcquire(&a, false));
  EXPECT_TRUE(slots.TryAcquire(&a, false));
  EXPECT_FALSE(slots.TryAcquire(&a, false));
  slots.Release();
  EXPECT_TRUE(slots.TryAcquire(&a, false));
}

TEST(RestoreBatchSlotsTest, TheFirstRestoreInLineTakesTheFreeSlot)
{
  RestoreBatchSlots slots(1);
  const int a = 0, b = 0, c = 0;
  EXPECT_TRUE(slots.TryAcquire(&a, true));
  EXPECT_FALSE(slots.TryAcquire(&b, true));
  EXPECT_FALSE(slots.TryAcquire(&c, true));
  slots.Release();
  // The slot is free, but two restores wait ahead.
  EXPECT_FALSE(slots.TryAcquire(&a, false));
  EXPECT_FALSE(slots.TryAcquire(&c, true));
  EXPECT_TRUE(slots.TryAcquire(&b, true));
  slots.Release();
  EXPECT_TRUE(slots.TryAcquire(&c, true));
}

TEST(RestoreBatchSlotsTest, ARestoreThatLeavesTheLineDoesNotBlockIt)
{
  RestoreBatchSlots slots(1);
  const int a = 0, b = 0, c = 0;
  EXPECT_TRUE(slots.TryAcquire(&a, true));
  EXPECT_FALSE(slots.TryAcquire(&b, true));
  EXPECT_FALSE(slots.TryAcquire(&c, true));
  slots.LeaveLine(&b);
  slots.Release();
  EXPECT_TRUE(slots.TryAcquire(&c, true));
}

TEST(RestoreBatchSlotsTest, RejectsALimitOfZero)
{
  EXPECT_THROW(RestoreBatchSlots(0), std::invalid_argument);
}
}  // namespace
