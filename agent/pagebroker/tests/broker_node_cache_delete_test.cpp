// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#include "tests/broker_transfer_fixture.hpp"

#include <atomic>
#include <cerrno>
#include <climits>
#include <fcntl.h>
#include <future>
#include <mntent.h>
#include <sys/stat.h>
#include <unistd.h>
#include <stdexcept>
#include <sys/statvfs.h>
#include <string>
#include <system_error>
#include <vector>

namespace snapshot::pagebroker {
// Run a one-shot callback after registration, before the first transaction lock.
namespace {
thread_local std::function<void()> before_transaction_lock;
thread_local bool deny_next_stat = false;
thread_local Path next_mount_table;
}

// Use the real mount parser without requiring a privileged mount in CI.
extern "C" FILE* __real_setmntent(const char*, const char*);
extern "C" FILE* __wrap_setmntent(const char* path, const char* mode)
{
  const auto table = std::exchange(next_mount_table, {});
  return __real_setmntent(table.empty() ? path : table.c_str(), mode);
}

extern "C" int __real_fstatat(int, const char*, struct stat*, int);
extern "C" int __wrap_fstatat(int dir, const char* name, struct stat* result, int flags)
{
  if (std::exchange(deny_next_stat, false)) {
    errno = EACCES;
    return -1;
  }
  return __real_fstatat(dir, name, result, flags);
}

std::mutex& RealMutex(Transaction*) asm("__real__ZN8snapshot10pagebroker11Transaction5mutexEv");
std::mutex& WrappedMutex(Transaction*) asm("__wrap__ZN8snapshot10pagebroker11Transaction5mutexEv");
std::mutex& WrappedMutex(Transaction* transaction)
{
  if (auto callback = std::exchange(before_transaction_lock, {}))
    callback();
  return RealMutex(transaction);
}

class BrokerNodeCacheDeleteTest : public BrokerTransferTest {
 protected:
  void SetUp() override
  {
    BrokerTransferTest::SetUp();
    fs::create_directory(cache_);
  }

  void CreateCopy()
  {
    fs::create_directories(container_);
    std::ofstream(container_ / "image") << "image";
    std::ofstream(container_ / "manifest.yaml") << "manifest";
  }

  Request Delete(const std::string& uid = "content-uid")
  {
    auto request = RequestFor("delete");
    request.clear_transaction_id();
    request.mutable_delete_node_cache_copy()->set_artifact_uid(uid);
    return request;
  }

  Request Probe(const std::string& uid = "content-uid")
  {
    auto request = RequestFor("probe");
    request.clear_transaction_id();
    request.mutable_probe_node_cache_copy()->set_artifact_uid(uid);
    return request;
  }

  Request Inspect(const std::string& uid = "content-uid")
  {
    auto request = RequestFor("inspect");
    request.clear_transaction_id();
    request.mutable_inspect_node_cache_copy()->set_artifact_uid(uid);
    return request;
  }

  Request Reset()
  {
    auto request = RequestFor("reset");
    request.clear_transaction_id();
    request.mutable_reset_node_cache();
    return request;
  }

  Request Clean()
  {
    auto request = RequestFor("clean");
    request.clear_transaction_id();
    request.mutable_abort_tracked_node_cache_fills();
    return request;
  }

  Request OpenCopy(const std::string& id, bool direct = true)
  {
    auto request = RequestFor(id);
    if (direct) {
      auto* restore = request.mutable_direct_restore();
      test::Configure(restore->mutable_source(), restore->mutable_io_engine(), container_);
    } else {
      auto* restore = request.mutable_staged_restore();
      test::Configure(restore->mutable_source(), restore->mutable_io_engine(), container_);
    }
    return request;
  }

  Request Fill(const std::string& id)
  {
    auto request = RequestFor(id);
    test::ConfigureCacheFill(request, storage_);
    return request;
  }

  Response RunWhileCleanWaits(const Request& other)
  {
    using namespace std::chrono_literals;
    const auto fill = Fill("active");
    const auto clean = Clean();
    std::promise<void> copying, cancelled, release;
    auto started = copying.get_future();
    auto interrupted = cancelled.get_future();
    auto resume = release.get_future();
    std::atomic<bool> first{true};
    Intercept(broker_, [&](test::Boundary boundary, Cancellation cancellation) {
      if (boundary != test::Boundary::StageRestore || !first.exchange(false))
        return;
      std::stop_callback on_stop(cancellation.Token(), [&] { cancelled.set_value(); });
      copying.set_value();
      if (resume.wait_for(10s) != std::future_status::ready)
        throw std::runtime_error("timed out waiting to release the first fill");
    });
    auto filling = std::async(std::launch::async, [&] { return broker_.HandleRequest(fill); });
    if (started.wait_for(3s) != std::future_status::ready) {
      release.set_value();
      ADD_FAILURE() << "fill did not reach staging: " << filling.get().DebugString();
      return {};
    }

    auto cleaning = std::async(std::launch::async, [&] { return broker_.HandleRequest(clean); });
    const auto signalled = interrupted.wait_for(3s);
    auto concurrent = std::async(std::launch::async, [&] { return broker_.HandleRequest(other); });
    const auto completed = concurrent.wait_for(3s);
    const auto waiting = cleaning.wait_for(0s);
    release.set_value();

    EXPECT_EQ(signalled, std::future_status::ready);
    EXPECT_EQ(completed, std::future_status::ready);
    EXPECT_EQ(waiting, std::future_status::timeout);
    EXPECT_EQ(filling.get().failure().code(), Failure::UNAVAILABLE);
    const auto cleaned = cleaning.get();
    EXPECT_TRUE(cleaned.has_abort_tracked_node_cache_fills_complete()) << cleaned.DebugString();
    EXPECT_FALSE(fs::exists(fills_ / "fill-uid.active"));
    EXPECT_FALSE(fs::exists(cache_ / "artifacts/fill-uid"));
    return concurrent.get();
  }

  bool IsCopyRemoval(const Path& path) const
  {
    return path == cache_ / ".delete/content-uid";
  }

  void ExpectNoDetachedCopies() const
  {
    EXPECT_TRUE(!fs::exists(fills_) || fs::is_empty(fills_));
    EXPECT_TRUE(!fs::exists(cache_ / ".delete") || fs::is_empty(cache_ / ".delete"));
  }

  const Path cache_ = root_.path() / "cache";
  const Path fills_ = cache_ / ".fill";
  const Path copy_ = cache_ / "artifacts/content-uid";
  const Path container_ = copy_ / "containers/main";
  Broker broker_{staging_, storage_, nullptr, std::nullopt, kDefaultTransactionLifetime, {}, cache_};
};

TEST_F(BrokerNodeCacheDeleteTest, ResetClearsOnlyTheDedicatedCacheTrees)
{
  CreateCopy();
  fs::create_directories(cache_ / ".delete/old");
  fs::create_directories(fills_ / "partial");
  fs::create_directories(cache_ / "artifacts/imported");
  std::ofstream(cache_ / "keep") << "keep";
  fs::create_directory_symlink(storage_, copy_ / "link");
  std::ofstream(storage_ / "store-sentinel") << "store";
  for (int attempt = 0; attempt < 2; ++attempt) {
    const auto result = broker_.HandleRequest(Reset());
    ASSERT_TRUE(result.has_reset_node_cache_complete()) << result.DebugString();
    EXPECT_FALSE(result.has_transaction_id());
    EXPECT_FALSE(fs::exists(cache_ / "artifacts"));
    EXPECT_FALSE(fs::exists(cache_ / ".reset"));
    ExpectNoDetachedCopies();
    EXPECT_TRUE(fs::exists(cache_ / "keep"));
    EXPECT_TRUE(fs::exists(storage_ / "store-sentinel"));
  }
  ASSERT_TRUE(broker_.HandleRequest(Fill("new")).has_node_cache_fill_staged());
  EXPECT_EQ(broker_.HandleRequest(Reset()).failure().code(), Failure::NODE_CACHE_COPY_IN_USE);
  ASSERT_TRUE(broker_.HandleRequest(Clean()).has_abort_tracked_node_cache_fills_complete());
  EXPECT_TRUE(broker_.HandleRequest(Reset()).has_reset_node_cache_complete());
}

TEST_F(BrokerNodeCacheDeleteTest, ResetRetriesDetachedWorkAndExcludesOtherCacheUsers)
{
  CreateCopy();
  {
    test::ScopedRemoveStagingHook hook([&](const Path& path) {
      if (path != cache_ / ".reset")
        return;
      for (const auto& request : {Reset(), Probe(), Inspect(), Delete(), Fill("blocked")})
        EXPECT_EQ(broker_.HandleRequest(request).failure().code(), Failure::NODE_CACHE_COPY_IN_USE);
      throw fs::filesystem_error("interrupted reset", path, std::make_error_code(std::errc::io_error));
    });
    EXPECT_EQ(broker_.HandleRequest(Reset()).failure().code(), Failure::STORAGE_ERROR);
  }
  ASSERT_TRUE(fs::exists(cache_ / ".reset/content-uid"));
  ASSERT_TRUE(broker_.HandleRequest(Reset()).has_reset_node_cache_complete());
  EXPECT_FALSE(fs::exists(cache_ / ".reset"));
}

TEST_F(BrokerNodeCacheDeleteTest, ResetRefusesUnsafeRootsAndPrivateLinks)
{
  Broker disabled(staging_ / "disabled", storage_, nullptr);
  EXPECT_EQ(disabled.HandleRequest(Reset()).failure().code(), Failure::INVALID_REQUEST);
  CreateCopy();
  fs::create_directory_symlink(storage_, cache_ / ".reset");
  EXPECT_EQ(broker_.HandleRequest(Reset()).failure().code(), Failure::STORAGE_ERROR);
  EXPECT_TRUE(fs::exists(copy_));
}

TEST_F(BrokerNodeCacheDeleteTest, NestedMountPreventsStartupCleanupAndReset)
{
  CreateCopy();
  fs::create_directories(fills_ / "unfinished");
  const auto table = root_.path() / "mounts";
  std::ofstream(table) << "device " << cache_.string() << " ext4 rw 0 0\n"
                       << "device " << container_.string() << " ext4 rw 0 0\n";

  next_mount_table = table;
  Broker restarted(staging_, storage_, nullptr, std::nullopt, kDefaultTransactionLifetime, {}, cache_);
  EXPECT_TRUE(fs::exists(fills_ / "unfinished"));
  next_mount_table = table;
  EXPECT_EQ(restarted.HandleRequest(Reset()).failure().code(), Failure::STORAGE_ERROR);
  EXPECT_TRUE(fs::exists(fills_ / "unfinished"));
  EXPECT_TRUE(fs::exists(container_ / "image"));

  // The cache itself may still be a mount point.
  std::ofstream(table) << "device " << cache_.string() << " ext4 rw 0 0\n";
  next_mount_table = table;
  EXPECT_TRUE(restarted.HandleRequest(Reset()).has_reset_node_cache_complete());
  EXPECT_FALSE(fs::exists(copy_));
  EXPECT_FALSE(fs::exists(fills_));
}

TEST_F(BrokerNodeCacheDeleteTest, ResetRefusesStoreOverlapAndMalformedRequests)
{
  CreateCopy();
  auto invalid = Reset();
  invalid.set_transaction_id("unexpected");
  EXPECT_EQ(broker_.HandleRequest(invalid).failure().code(), Failure::INVALID_REQUEST);
  fs::create_directories(cache_ / ".reset/keep");
  for (const auto& store : {cache_, cache_ / "artifacts", cache_.parent_path()}) {
    Broker overlapping(staging_ / "overlap", store, nullptr, std::nullopt, kDefaultTransactionLifetime, {}, cache_);
    EXPECT_EQ(overlapping.HandleRequest(Reset()).failure().code(), Failure::INVALID_REQUEST);
    EXPECT_TRUE(fs::exists(cache_ / ".reset/keep"));
    EXPECT_TRUE(fs::exists(copy_));
  }
}

TEST_F(BrokerNodeCacheDeleteTest, DeletingAnAbsentCopySucceeds)
{
  EXPECT_TRUE(broker_.HandleRequest(Delete()).has_delete_node_cache_copy_complete());
  EXPECT_TRUE(fs::is_empty(cache_));
}

TEST_F(BrokerNodeCacheDeleteTest, DeletingACopyRemovesItAndItsTemporaryDirectory)
{
  CreateCopy();
  const auto request = Delete();
  const auto deleted = broker_.HandleRequest(request);

  EXPECT_TRUE(deleted.has_delete_node_cache_copy_complete()) << deleted.DebugString();
  EXPECT_FALSE(fs::exists(copy_));
  ExpectNoDetachedCopies();
  EXPECT_TRUE(broker_.HandleRequest(request).has_delete_node_cache_copy_complete());
}

TEST_F(BrokerNodeCacheDeleteTest, DirectRestoreHoldsTheCopyUntilCommitOrAbort)
{
  for (const bool commit : {false, true}) {
    SCOPED_TRACE(commit);
    CreateCopy();
    auto restore = OpenCopy(commit ? "commit-restore" : "abort-restore");
    ASSERT_TRUE(broker_.HandleRequest(restore).has_direct_restore_ready());
    EXPECT_EQ(broker_.HandleRequest(Reset()).failure().code(), Failure::NODE_CACHE_COPY_IN_USE);
    EXPECT_EQ(broker_.HandleRequest(Delete()).failure().code(), Failure::NODE_CACHE_COPY_IN_USE);
    EXPECT_TRUE(fs::is_regular_file(container_ / "image"));
    if (commit) {
      restore.mutable_commit();
      ASSERT_TRUE(broker_.HandleRequest(restore).has_commit_complete());
    } else {
      restore.mutable_abort();
      ASSERT_TRUE(broker_.HandleRequest(restore).has_abort_complete());
    }
    EXPECT_TRUE(broker_.HandleRequest(Delete()).has_delete_node_cache_copy_complete());
    EXPECT_FALSE(fs::exists(copy_));
  }
}

TEST_F(BrokerNodeCacheDeleteTest, AllRestoresMustReleaseTheCopyBeforeDelete)
{
  CreateCopy();
  auto direct = OpenCopy("direct");
  auto staged = OpenCopy("staged", false);
  ASSERT_TRUE(broker_.HandleRequest(direct).has_direct_restore_ready());
  ASSERT_TRUE(broker_.HandleRequest(staged).has_staged_restore_directory());

  direct.mutable_commit();
  ASSERT_TRUE(broker_.HandleRequest(direct).has_commit_complete());
  EXPECT_EQ(broker_.HandleRequest(Delete()).failure().code(), Failure::NODE_CACHE_COPY_IN_USE);

  staged.mutable_abort();
  ASSERT_TRUE(broker_.HandleRequest(staged).has_abort_complete());
  EXPECT_TRUE(broker_.HandleRequest(Delete()).has_delete_node_cache_copy_complete());
}

TEST_F(BrokerNodeCacheDeleteTest, ExpiryReleasesTheCopy)
{
  CreateCopy();
  const auto restore = OpenCopy("expire");
  ASSERT_TRUE(broker_.HandleRequest(restore).has_direct_restore_ready());
  EXPECT_EQ(broker_.HandleRequest(Delete()).failure().code(), Failure::NODE_CACHE_COPY_IN_USE);

  broker_.ReapExpiredTransactions(Cancellation::Clock::now() + kDefaultTransactionLifetime);
  EXPECT_TRUE(broker_.HandleRequest(Delete()).has_delete_node_cache_copy_complete());
}

TEST_F(BrokerNodeCacheDeleteTest, FailedPreparationReleasesTheReader)
{
  CreateCopy();
  auto restore = OpenCopy("missing");
  restore.mutable_direct_restore()->mutable_source()->mutable_filesystem()->set_directory((container_ / "missing").string());
  EXPECT_EQ(broker_.HandleRequest(restore).failure().code(), Failure::INVALID_REQUEST);
  EXPECT_TRUE(broker_.HandleRequest(Delete()).has_delete_node_cache_copy_complete());
}

TEST_F(BrokerNodeCacheDeleteTest, DeleteDoesNotFollowLinksInTheCopy)
{
  CreateCopy();
  const auto outside = root_.path() / "outside";
  std::ofstream(outside) << "keep";
  fs::create_symlink(outside, container_ / "link");
  const auto deleted = broker_.HandleRequest(Delete());

  EXPECT_TRUE(deleted.has_delete_node_cache_copy_complete()) << deleted.DebugString();
  EXPECT_FALSE(fs::exists(copy_));
  EXPECT_EQ(fs::file_size(outside), 4u);
  ExpectNoDetachedCopies();
}

TEST_F(BrokerNodeCacheDeleteTest, RefusesUnsafeContentUIDs)
{
  CreateCopy();
  for (const auto* uid : {"", ".", "..", "../content-uid", "content-uid/containers", "a\\b"}) {
    SCOPED_TRACE(uid);
    EXPECT_EQ(broker_.HandleRequest(Delete(uid)).failure().code(), Failure::INVALID_REQUEST);
  }
  EXPECT_TRUE(fs::is_regular_file(container_ / "image"));
}

TEST_F(BrokerNodeCacheDeleteTest, CleanRemovesOnlyTheStagedFillItOwns)
{
  CreateCopy();
  const auto leftover = fills_ / "interrupted";
  fs::create_directories(leftover);
  std::ofstream(leftover / "partial") << "partial";
  auto fill = Fill("stage");
  ASSERT_TRUE(broker_.HandleRequest(fill).has_node_cache_fill_staged());
  ASSERT_TRUE(fs::is_directory(fills_ / "fill-uid.stage"));

  ASSERT_TRUE(broker_.HandleRequest(Clean()).has_abort_tracked_node_cache_fills_complete());
  EXPECT_FALSE(fs::exists(fills_ / "fill-uid.stage"));
  EXPECT_TRUE(fs::is_regular_file(leftover / "partial"));
  EXPECT_TRUE(fs::is_regular_file(container_ / "image"));
  fill.mutable_commit();
  EXPECT_EQ(broker_.HandleRequest(fill).failure().code(), Failure::TRANSACTION_NOT_FOUND);
}

TEST_F(BrokerNodeCacheDeleteTest, CleanRetriesFailedCleanupOfAnOwnedFill)
{
  auto fill = Fill("retry");
  ASSERT_TRUE(broker_.HandleRequest(fill).has_node_cache_fill_staged());
  const auto staged = fills_ / "fill-uid.retry";
  fs::create_directory(fills_ / "unrelated");
  {
    test::ScopedRemoveStagingHook fault([&](const Path& path) {
      if (path == staged)
        throw fs::filesystem_error("cannot remove fill", path, std::make_error_code(std::errc::io_error));
    });
    EXPECT_EQ(broker_.HandleRequest(Clean()).failure().code(), Failure::STORAGE_ERROR);
    EXPECT_TRUE(fs::is_directory(staged));
  }
  ASSERT_TRUE(broker_.HandleRequest(Clean()).has_abort_tracked_node_cache_fills_complete());
  EXPECT_FALSE(fs::exists(staged));
  EXPECT_TRUE(fs::is_directory(fills_ / "unrelated"));
  fill.mutable_commit();
  EXPECT_EQ(broker_.HandleRequest(fill).failure().code(), Failure::TRANSACTION_NOT_FOUND);
}

TEST_F(BrokerNodeCacheDeleteTest, FillStagedWhileCleanDrainsAnEarlierFillCanCommitAfterward)
{
  auto late = Fill("late");
  const auto staged = RunWhileCleanWaits(late);
  ASSERT_TRUE(staged.has_node_cache_fill_staged()) << staged.DebugString();
  ASSERT_TRUE(fs::is_directory(fills_ / "fill-uid.late"));

  late.mutable_commit();
  ASSERT_TRUE(broker_.HandleRequest(late).has_commit_complete());
  const auto published = cache_ / "artifacts/fill-uid/containers/main";
  std::string manifest, image;
  std::ifstream(published / "manifest.yaml") >> manifest;
  std::ifstream(published / "image") >> image;
  EXPECT_EQ(manifest, "manifest");
  EXPECT_EQ(image, "image");
  ExpectNoDetachedCopies();
}

TEST_F(BrokerNodeCacheDeleteTest, UnrelatedDeleteFinishesWhileCleanDrainsAFill)
{
  CreateCopy();
  const auto removed = RunWhileCleanWaits(Delete());
  ASSERT_TRUE(removed.has_delete_node_cache_copy_complete()) << removed.DebugString();
  EXPECT_FALSE(fs::exists(copy_));
  ExpectNoDetachedCopies();
}

TEST_F(BrokerNodeCacheDeleteTest, CleanSucceedsAndDeleteFailsWithoutANodeCacheRoot)
{
  Broker without_cache(staging_ / "without-cache", storage_);
  EXPECT_TRUE(without_cache.HandleRequest(Clean()).has_abort_tracked_node_cache_fills_complete());
  EXPECT_EQ(without_cache.HandleRequest(Delete()).failure().code(), Failure::INVALID_REQUEST);
}

TEST_F(BrokerNodeCacheDeleteTest, FailedRemovalCanBeRetriedWithOnlyARequestID)
{
  for (const bool new_request : {false, true}) {
    SCOPED_TRACE(new_request ? "new request" : "same request");
    CreateCopy();
    bool failed = false;
    {
      test::ScopedRemoveStagingHook hook([&](const Path& path) {
        if (!IsCopyRemoval(path))
          return;
        fs::remove(path / "containers/main/image");
        fs::remove(path / "containers/main/manifest.yaml");
        failed = true;
        throw fs::filesystem_error("injected partial removal", path, std::make_error_code(std::errc::io_error));
      });
      EXPECT_EQ(broker_.HandleRequest(Delete()).failure().code(), Failure::STORAGE_ERROR);
    }
    ASSERT_TRUE(failed);
    EXPECT_EQ(broker_.HandleRequest(OpenCopy("direct-after-failure")).failure().code(), Failure::UNAVAILABLE);
    EXPECT_EQ(broker_.HandleRequest(OpenCopy("staged-after-failure", false)).failure().code(), Failure::UNAVAILABLE);
    auto retry = Delete();
    if (new_request)
      retry.set_request_id("retry-delete");
    EXPECT_TRUE(broker_.HandleRequest(retry).has_delete_node_cache_copy_complete());
    EXPECT_FALSE(fs::exists(copy_));
    ExpectNoDetachedCopies();
    EXPECT_TRUE(broker_.HandleRequest(Delete()).has_delete_node_cache_copy_complete());
  }
}

TEST_F(BrokerNodeCacheDeleteTest, RemovingACopyBlocksItsReadersAndOtherDeletesOnly)
{
  CreateCopy();
  const auto unrelated_path = cache_ / "artifacts/other-uid/containers/main";
  fs::create_directories(unrelated_path);
  std::ofstream(unrelated_path / "image") << "other";
  std::promise<void> entered, release;
  auto started = entered.get_future();
  auto released = release.get_future();
  auto deleting = std::async(std::launch::async, [&] {
    test::ScopedRemoveStagingHook hook([&](const Path& path) {
      if (IsCopyRemoval(path)) {
        entered.set_value();
        released.wait();
      }
    });
    return broker_.HandleRequest(Delete());
  });
  if (started.wait_for(std::chrono::seconds(3)) != std::future_status::ready) {
    release.set_value();
    ADD_FAILURE() << "delete did not reach cleanup: " << deleting.get().DebugString();
    return;
  }
  // Run competing requests asynchronously: a lock held across cleanup must
  // fail the bounded wait, rather than deadlock the test.
  auto competing = std::async(std::launch::async, [&] {
    const auto second = broker_.HandleRequest(Delete());
    const auto direct = broker_.HandleRequest(OpenCopy("direct-during-delete"));
    const auto staged = broker_.HandleRequest(OpenCopy("staged-during-delete", false));
    auto other = OpenCopy("unrelated");
    other.mutable_direct_restore()->mutable_source()->mutable_filesystem()->set_directory(unrelated_path.string());
    const auto unrelated = broker_.HandleRequest(other);
    other.mutable_commit();
    const auto committed = broker_.HandleRequest(other);
    return std::vector<Response>{second, direct, staged, unrelated, committed};
  });
  const auto responsive = competing.wait_for(std::chrono::seconds(3));
  release.set_value();
  const auto deleted = deleting.get();
  const auto results = competing.get();
  ASSERT_EQ(responsive, std::future_status::ready);
  ASSERT_TRUE(deleted.has_delete_node_cache_copy_complete()) << deleted.DebugString();
  for (size_t i = 0; i < 3; ++i)
    EXPECT_EQ(results[i].failure().code(), Failure::UNAVAILABLE) << results[i].DebugString();
  EXPECT_TRUE(results[3].has_direct_restore_ready()) << results[3].DebugString();
  EXPECT_TRUE(results[4].has_commit_complete());
  EXPECT_FALSE(fs::exists(copy_));
}

TEST_F(BrokerNodeCacheDeleteTest, FillCommitWaitsForRemovalOfTheSameUID)
{
  auto fill = Fill("replacement");
  fill.mutable_fill_node_cache()->set_artifact_uid("content-uid");
  ASSERT_TRUE(broker_.HandleRequest(fill).has_node_cache_fill_staged());
  CreateCopy();
  std::promise<void> entered, release;
  auto started = entered.get_future();
  auto released = release.get_future();
  auto deleting = std::async(std::launch::async, [&] {
    test::ScopedRemoveStagingHook hook([&](const Path& path) {
      if (IsCopyRemoval(path)) {
        entered.set_value();
        released.wait();
      }
    });
    return broker_.HandleRequest(Delete());
  });
  if (started.wait_for(std::chrono::seconds(3)) != std::future_status::ready) {
    release.set_value();
    ADD_FAILURE() << "delete did not reach cleanup: " << deleting.get().DebugString();
    return;
  }
  fill.mutable_commit();
  auto committing = std::async(std::launch::async, [&] { return broker_.HandleRequest(fill); });
  const auto responsive = committing.wait_for(std::chrono::seconds(3));
  release.set_value();
  const auto first_commit = committing.get();
  const auto deleted = deleting.get();
  ASSERT_EQ(responsive, std::future_status::ready);
  EXPECT_EQ(first_commit.failure().code(), Failure::UNAVAILABLE) << first_commit.DebugString();
  ASSERT_TRUE(deleted.has_delete_node_cache_copy_complete());
  ASSERT_TRUE(broker_.HandleRequest(fill).has_commit_complete());
  const auto reader = OpenCopy("replacement-reader");
  EXPECT_TRUE(broker_.HandleRequest(reader).has_direct_restore_ready());
  EXPECT_TRUE(fs::is_regular_file(container_ / "manifest.yaml"));
}

TEST_F(BrokerNodeCacheDeleteTest, RestartCanFinishPartialRemovalAndRetryALostReply)
{
  CreateCopy();
  {
    test::ScopedRemoveStagingHook hook([&](const Path& path) {
      if (!IsCopyRemoval(path))
        return;
      fs::remove(path / "containers/main/image");
      fs::remove(path / "containers/main/manifest.yaml");
      throw fs::filesystem_error("injected partial removal", path, std::make_error_code(std::errc::io_error));
    });
    EXPECT_EQ(broker_.HandleRequest(Delete()).failure().code(), Failure::STORAGE_ERROR);
  }
  Broker restarted(staging_ / "restarted", storage_, nullptr, std::nullopt, kDefaultTransactionLifetime, {}, cache_);
  EXPECT_TRUE(restarted.HandleRequest(Delete()).has_delete_node_cache_copy_complete());
  EXPECT_FALSE(fs::exists(copy_));
  ExpectNoDetachedCopies();
  auto repeated = Delete();
  repeated.set_request_id("after-lost-reply");
  EXPECT_TRUE(restarted.HandleRequest(repeated).has_delete_node_cache_copy_complete());
}

TEST_F(BrokerNodeCacheDeleteTest, FailedRemovalBlocksPublicationEvenAfterClean)
{
  auto fill = Fill("replacement-after-failure");
  fill.mutable_fill_node_cache()->set_artifact_uid("content-uid");
  ASSERT_TRUE(broker_.HandleRequest(fill).has_node_cache_fill_staged());
  CreateCopy();
  {
    test::ScopedRemoveStagingHook hook([&](const Path& path) {
      if (!IsCopyRemoval(path))
        return;
      fs::remove(path / "containers/main/image");
      fs::remove(path / "containers/main/manifest.yaml");
      throw fs::filesystem_error("injected partial removal", path, std::make_error_code(std::errc::io_error));
    });
    EXPECT_EQ(broker_.HandleRequest(Delete()).failure().code(), Failure::STORAGE_ERROR);
  }
  fill.mutable_commit();
  EXPECT_EQ(broker_.HandleRequest(fill).failure().code(), Failure::UNAVAILABLE);
  // Clean discards the staged replacement. The detached copy still blocks access.
  EXPECT_TRUE(broker_.HandleRequest(Clean()).has_abort_tracked_node_cache_fills_complete());
  EXPECT_EQ(broker_.HandleRequest(OpenCopy("after-clean")).failure().code(), Failure::UNAVAILABLE);
  EXPECT_TRUE(broker_.HandleRequest(Delete()).has_delete_node_cache_copy_complete());
  ExpectNoDetachedCopies();
  auto replacement = Fill("after-removal");
  replacement.mutable_fill_node_cache()->set_artifact_uid("content-uid");
  ASSERT_TRUE(broker_.HandleRequest(replacement).has_node_cache_fill_staged());
  replacement.mutable_commit();
  ASSERT_TRUE(broker_.HandleRequest(replacement).has_commit_complete());
  EXPECT_TRUE(broker_.HandleRequest(OpenCopy("new-copy")).has_direct_restore_ready());
}

TEST_F(BrokerNodeCacheDeleteTest, DetachedPathBlocksAdmissionAndSurvivesAConflict)
{
  const auto detached = cache_ / ".delete/content-uid";
  fs::create_directories(detached);
  std::ofstream(detached / "remaining") << "remaining";
  auto fill = Fill("blocked-fill");
  fill.mutable_fill_node_cache()->set_artifact_uid("content-uid");
  EXPECT_EQ(broker_.HandleRequest(fill).failure().code(), Failure::UNAVAILABLE);
  CreateCopy();
  EXPECT_EQ(broker_.HandleRequest(Delete()).failure().code(), Failure::STORAGE_ERROR);
  EXPECT_TRUE(fs::exists(container_ / "image"));
  EXPECT_TRUE(fs::exists(detached / "remaining"));

  fs::remove_all(detached);
  EXPECT_EQ(broker_.HandleRequest(fill).failure().code(), Failure::NODE_CACHE_COPY_EXISTS);
  EXPECT_TRUE(fs::exists(container_ / "image"));
  ASSERT_TRUE(broker_.HandleRequest(Delete()).has_delete_node_cache_copy_complete());
  fs::create_symlink(cache_ / "missing", copy_);
  EXPECT_EQ(broker_.HandleRequest(fill).failure().code(), Failure::NODE_CACHE_COPY_EXISTS);
  EXPECT_TRUE(fs::is_symlink(fs::symlink_status(copy_)));
  fs::remove(copy_);
  EXPECT_TRUE(broker_.HandleRequest(fill).has_node_cache_fill_staged());
}

TEST_F(BrokerNodeCacheDeleteTest, RejectsSymlinkedRemovalParentsAndCopies)
{
  CreateCopy();
  const auto outside = root_.path() / "outside";
  fs::create_directories(outside);
  std::ofstream(outside / "keep") << "keep";
  fs::create_directory_symlink(outside, cache_ / ".delete");
  EXPECT_EQ(broker_.HandleRequest(Delete()).failure().code(), Failure::STORAGE_ERROR);
  EXPECT_TRUE(fs::exists(container_ / "image"));
  EXPECT_TRUE(fs::exists(outside / "keep"));
}

TEST_F(BrokerNodeCacheDeleteTest, ReadOnlyRestartLeavesReservedWorkUntouched)
{
  const auto detached = cache_ / ".delete/content-uid";
  fs::create_directories(detached);
  std::ofstream(detached / "remaining") << "remaining";
  const auto fill = fills_ / "interrupted";
  fs::create_directories(fill);
  std::ofstream(fill / "remaining") << "remaining";
  test::ScopedStatvfsHook mount(cache_, 0, 0, ST_RDONLY);
  EXPECT_EQ(broker_.HandleRequest(Reset()).failure().code(), Failure::STORAGE_ERROR);
  { Broker restarted(staging_ / "manual", storage_, nullptr, std::nullopt,
        kDefaultTransactionLifetime, {}, cache_); }
  EXPECT_TRUE(fs::exists(detached / "remaining"));
  EXPECT_TRUE(fs::exists(fill / "remaining"));
}

TEST_F(BrokerNodeCacheDeleteTest, OverlappingArtifactRootAcquiresAReader)
{
  CreateCopy();
  std::ofstream(container_ / "manifest.yaml") << "manifest";
  Broker overlapping(staging_ / "overlap", cache_, nullptr, std::nullopt,
      kDefaultTransactionLifetime, {}, cache_);
  for (const bool metadata : {false, true}) {
    auto request = RequestFor(metadata ? "artifact-metadata" : "artifact-restore");
    auto* artifact = metadata ? request.mutable_get_artifact_metadata()->mutable_artifact()
                             : request.mutable_direct_restore()->mutable_artifact();
    artifact->set_store_id("test-store");
    artifact->set_artifact_handle("artifacts/content-uid/containers/main");
    artifact->mutable_storage()->mutable_filesystem()->set_directory(cache_.string());
    const auto opened = overlapping.HandleRequest(request);
    ASSERT_FALSE(opened.has_failure()) << opened.DebugString();
    EXPECT_EQ(overlapping.HandleRequest(Delete()).failure().code(), Failure::NODE_CACHE_COPY_IN_USE);
    request.mutable_abort();
    EXPECT_TRUE(overlapping.HandleRequest(request).has_abort_complete());
  }
  EXPECT_TRUE(overlapping.HandleRequest(Delete()).has_delete_node_cache_copy_complete());
}

TEST_F(BrokerNodeCacheDeleteTest, FillProtectsAnOverlappingSourceUntilCopyingEnds)
{
  for (const std::string outcome : {"success", "size-limit", "cancel"}) {
    SCOPED_TRACE(outcome);
    auto fill = Fill(outcome);
    const auto store = storage_ / "claim";
    Broker overlapping(staging_ / outcome, storage_, nullptr, std::nullopt, kDefaultTransactionLifetime, {}, store);
    const bool too_large = outcome == "size-limit";
    const bool cancel = outcome == "cancel";
    if (too_large)
      fill.mutable_fill_node_cache()->set_free_bytes(1);
    fs::create_directories(store / "artifacts/other");
    bool prepared = false, copied = false;
    Intercept(overlapping, [&](test::Boundary boundary, Cancellation cancellation) {
      // Issue Delete while the fill is inside the engine, before and after the copy.
      EXPECT_EQ(overlapping.HandleRequest(Delete("source-uid")).failure().code(), Failure::NODE_CACHE_COPY_IN_USE);
      if (boundary == test::Boundary::PrepareRestore) {
        prepared = true;
        EXPECT_TRUE(overlapping.HandleRequest(Delete("other")).has_delete_node_cache_copy_complete());
        EXPECT_FALSE(fs::exists(store / "artifacts/other"));
      } else if (boundary == test::Boundary::StageRestore) {
        copied = true;
        if (cancel)
          cancellation.Cancel();
      }
    });
    const auto response = overlapping.HandleRequest(fill);
    EXPECT_TRUE(prepared);
    EXPECT_EQ(copied, !too_large);
    if (too_large)
      EXPECT_EQ(response.failure().code(), Failure::NODE_CACHE_SIZE_LIMIT);
    else if (cancel)
      EXPECT_EQ(response.failure().code(), Failure::UNAVAILABLE);
    else
      EXPECT_TRUE(response.has_node_cache_fill_staged()) << response.DebugString();
    EXPECT_TRUE(overlapping.HandleRequest(Delete("source-uid")).has_delete_node_cache_copy_complete());
    EXPECT_FALSE(fs::exists(store / "artifacts/source-uid"));
  }
}

TEST_F(BrokerNodeCacheDeleteTest, OverlappingRootCannotReadPrivateWork)
{
  const auto private_copy = cache_ / ".delete/content-uid/containers/main";
  fs::create_directories(private_copy);
  std::ofstream(private_copy / "image") << "image";
  Broker overlapping(staging_ / "overlap", cache_, nullptr, std::nullopt,
      kDefaultTransactionLifetime, {}, cache_);
  auto request = OpenCopy("private");
  request.mutable_direct_restore()->mutable_source()->mutable_filesystem()->set_directory(private_copy.string());
  EXPECT_EQ(overlapping.HandleRequest(request).failure().code(), Failure::ACCESS_DENIED);
  for (const auto& path : {cache_, cache_ / ".delete", cache_ / ".fill"}) {
    request.set_transaction_id("private-root");
    request.mutable_direct_restore()->mutable_source()->mutable_filesystem()->set_directory(path.string());
    EXPECT_EQ(overlapping.HandleRequest(request).failure().code(), Failure::ACCESS_DENIED);
  }
}

TEST_F(BrokerNodeCacheDeleteTest, RenameFailurePreservesBothOriginalAndConflictingDestination)
{
  CreateCopy();
  const auto detached = cache_ / ".delete/content-uid";
  bool injected = false;
  test::ScopedMkdirHook hook([&](const char* path) {
    if (injected || Path(path) != detached.parent_path())
      return;
    injected = true;
    fs::create_directory(detached);
    std::ofstream(detached / "sentinel") << "keep";
  });
  const auto response = broker_.HandleRequest(Delete());
  EXPECT_TRUE(response.has_failure()) << response.DebugString();
  EXPECT_TRUE(injected);
  EXPECT_EQ(fs::file_size(container_ / "image"), 5u);
  EXPECT_TRUE(fs::is_regular_file(container_ / "manifest.yaml"));
  EXPECT_EQ(fs::file_size(detached / "sentinel"), 4u);
}

}

namespace snapshot::pagebroker {
TEST_F(BrokerNodeCacheDeleteTest, UnrelatedCopiesRemainUsableDuringFillFilesystemWork)
{
  using namespace std::chrono_literals;
  for (int boundary = 0; boundary < 4; ++boundary) {
    SCOPED_TRACE(boundary);
    CreateCopy();
    fs::create_directories(cache_ / ".delete");
    fs::create_directories(cache_ / "artifacts/other/containers/main");
    std::ofstream(cache_ / "artifacts/other/containers/main/image") << "other";
    auto fill = Fill("held-fill-" + std::to_string(boundary));
    if (boundary == 1 || boundary == 2) {
      ASSERT_TRUE(broker_.HandleRequest(fill).has_node_cache_fill_staged());
      fill.mutable_commit();
    }
    auto active = OpenCopy("active-" + std::to_string(boundary));
    ASSERT_TRUE(broker_.HandleRequest(active).has_direct_restore_ready());
    active.mutable_commit();
    auto direct = OpenCopy("direct-" + std::to_string(boundary));
    auto staged = OpenCopy("staged-" + std::to_string(boundary), false);
    auto remove = Delete("other");
    auto same = Delete("fill-uid");
    auto pvc = OpenCopy("pvc-" + std::to_string(boundary));
    pvc.mutable_direct_restore()->mutable_source()->mutable_filesystem()->set_directory((storage_ / "claim/artifacts/source-uid/containers/main").string());
    std::promise<void> entered, release;
    auto entry = entered.get_future();
    auto released = release.get_future().share();
    auto held = std::async(std::launch::async, [&] {
      bool paused = false;
      test::ScopedCacheIoHook hook([&](test::CacheIo operation, const Path& path) {
        const bool match = boundary < 2 ? operation == test::CacheIo::Status && path == cache_ / ".delete" :
            boundary == 2 ? operation == test::CacheIo::Rename && path == cache_ / "artifacts/fill-uid" :
            operation == test::CacheIo::Sync;
        if (!paused && match) {
          paused = true;
          entered.set_value();
          released.wait_for(5s);
        }
      });
      return broker_.HandleRequest(fill);
    });
    const bool reached = entry.wait_for(2s) == std::future_status::ready;
    std::vector<std::future<Response>> pending;
    for (const auto& request : {direct, staged, active, remove, pvc})
      pending.push_back(std::async(std::launch::async, [&, request] { return broker_.HandleRequest(request); }));
    auto same_pending = std::async(std::launch::async, [&] { return broker_.HandleRequest(same); });
    std::vector<bool> ready;
    for (auto& future : pending)
      ready.push_back(future.wait_for(1s) == std::future_status::ready);
    const bool same_ready = same_pending.wait_for(1s) == std::future_status::ready;
    release.set_value();
    const auto result = held.get();
    const auto same_result = same_pending.get();
    EXPECT_TRUE(reached);
    for (size_t i = 0; i < pending.size(); ++i) {
      EXPECT_TRUE(ready[i]) << i;
      const auto response = pending[i].get();
      EXPECT_FALSE(response.has_failure()) << response.DebugString();
    }
    EXPECT_TRUE(same_ready);
    if (boundary == 1 || boundary == 2) {
      EXPECT_EQ(same_result.failure().code(), Failure::UNAVAILABLE) << same_result.DebugString();
    }
    EXPECT_FALSE(result.has_failure()) << result.DebugString();
    for (auto request : {direct, staged, pvc}) {
      request.mutable_abort();
      EXPECT_TRUE(broker_.HandleRequest(request).has_abort_complete());
    }
    if (boundary == 0 || boundary == 3) {
      fill.mutable_abort();
      EXPECT_TRUE(broker_.HandleRequest(fill).has_abort_complete());
    } else {
      EXPECT_TRUE(broker_.HandleRequest(Delete("fill-uid")).has_delete_node_cache_copy_complete());
    }
  }
}

TEST_F(BrokerNodeCacheDeleteTest, FailedPublicationKeepsExistingReadersProtected)
{
  auto fill = Fill("replacement");
  fill.mutable_fill_node_cache()->set_artifact_uid("content-uid");
  ASSERT_TRUE(broker_.HandleRequest(fill).has_node_cache_fill_staged());
  CreateCopy();
  auto restore = OpenCopy("existing-copy");
  ASSERT_TRUE(broker_.HandleRequest(restore).has_direct_restore_ready());

  fill.mutable_commit();
  EXPECT_EQ(broker_.HandleRequest(fill).failure().code(), Failure::TRANSACTION_CONFLICT);
  EXPECT_EQ(broker_.HandleRequest(Delete()).failure().code(), Failure::NODE_CACHE_COPY_IN_USE);
  restore.mutable_commit();
  ASSERT_TRUE(broker_.HandleRequest(restore).has_commit_complete());
  ASSERT_TRUE(broker_.HandleRequest(Delete()).has_delete_node_cache_copy_complete());
  EXPECT_TRUE(broker_.HandleRequest(fill).has_commit_complete());
}

TEST_F(BrokerNodeCacheDeleteTest, FailedPublicationAllowsRetry)
{
  auto fill = Fill("failed-rename");
  ASSERT_TRUE(broker_.HandleRequest(fill).has_node_cache_fill_staged());
  fill.mutable_commit();
  {
    test::ScopedCacheIoHook hook([&](test::CacheIo operation, const Path& path) {
      if (operation == test::CacheIo::Rename && path == cache_ / "artifacts/fill-uid")
        fs::create_directory(path);
    });
    EXPECT_TRUE(broker_.HandleRequest(fill).has_failure());
  }
  fs::remove(cache_ / "artifacts/fill-uid");
  EXPECT_TRUE(broker_.HandleRequest(fill).has_commit_complete());
  EXPECT_TRUE(broker_.HandleRequest(Delete("fill-uid")).has_delete_node_cache_copy_complete());
}

TEST_F(BrokerNodeCacheDeleteTest, StartupAttemptsBothDirectoriesOnceAndContinuesAfterErrors)
{
  CreateCopy();
  for (const auto& failed : {fills_, cache_ / ".delete"}) {
    const auto other = failed == fills_ ? cache_ / ".delete" : fills_;
    fs::create_directories(failed / "unfinished");
    fs::create_directories(other / "unfinished");
    int attempts = 0;
    testing::internal::CaptureStderr();
    {
      test::ScopedRemoveStagingHook fault([&](const Path& path) {
        if (path == failed) {
          ++attempts;
          throw fs::filesystem_error("injected failure", path, std::make_error_code(std::errc::io_error));
        }
      });
      Broker restarted(staging_, storage_, nullptr, std::nullopt, kDefaultTransactionLifetime, {}, cache_);
      EXPECT_TRUE(restarted.HandleRequest(OpenCopy("unrelated")).has_direct_restore_ready());
    }
    const auto log = testing::internal::GetCapturedStderr();
    EXPECT_NE(log.find(failed.string()), std::string::npos);
    EXPECT_NE(log.find("injected failure"), std::string::npos);
    EXPECT_EQ(attempts, 1);
    EXPECT_TRUE(fs::exists(failed));
    EXPECT_FALSE(fs::exists(other));
    Broker recovered(staging_, storage_, nullptr, std::nullopt, kDefaultTransactionLifetime, {}, cache_);
    EXPECT_FALSE(fs::exists(failed));
    EXPECT_EQ(fs::file_size(container_ / "image"), 5u);
  }
}

TEST_F(BrokerNodeCacheDeleteTest, StartupSkipsUnknownMountAndDoesNotFollowPrivateLinks)
{
  CreateCopy();
  fs::create_directory_symlink(copy_, fills_);
  fs::create_directories(cache_ / ".delete/old");
  {
    test::ScopedStatvfsHook mount(cache_, 0, EIO);
    Broker unknown(staging_, storage_, nullptr, std::nullopt, kDefaultTransactionLifetime, {}, cache_);
    EXPECT_TRUE(fs::exists(cache_ / ".delete/old"));
  }
  Broker writable(staging_, storage_, nullptr, std::nullopt, kDefaultTransactionLifetime, {}, cache_);
  EXPECT_TRUE(fs::is_symlink(fills_));
  EXPECT_TRUE(fs::exists(container_ / "image"));
  EXPECT_FALSE(fs::exists(cache_ / ".delete"));
}

TEST_F(BrokerNodeCacheDeleteTest, BulkAbortSeesFillBeforeItTakesItsFirstLock)
{
  const auto fill = Fill("registered");
  const auto abort = Clean();
  bool ran = false;
  before_transaction_lock = [&] {
    ran = true;
    EXPECT_TRUE(broker_.HandleRequest(abort).has_abort_tracked_node_cache_fills_complete());
  };
  const auto reply = broker_.HandleRequest(fill);
  before_transaction_lock = {};
  EXPECT_TRUE(ran);
  EXPECT_TRUE(reply.has_failure());
  EXPECT_FALSE(fs::exists(fills_));
}

TEST_F(BrokerNodeCacheDeleteTest, BulkAbortPreservesCommittedFill)
{
  const auto staged = broker_.HandleRequest(Fill("fill"));
  ASSERT_TRUE(staged.has_node_cache_fill_staged());
  auto commit = RequestFor("fill");
  commit.mutable_commit();
  ASSERT_TRUE(broker_.HandleRequest(commit).has_commit_complete());

  ASSERT_TRUE(broker_.HandleRequest(Clean()).has_abort_tracked_node_cache_fills_complete());
  EXPECT_TRUE(broker_.HandleRequest(commit).has_commit_complete());
  const auto copy = broker_.HandleRequest(Inspect("fill-uid")).inspect_node_cache_copy_complete();
  EXPECT_EQ(copy.state(), v1::MANAGED);
  EXPECT_EQ(copy.size_bytes(), staged.node_cache_fill_staged().size_bytes());
}

TEST_F(BrokerNodeCacheDeleteTest, BulkAbortAttemptsEveryCleanupAndRetainsOnlyFailedWork)
{
  for (const auto* id : {"first", "second", "third"})
    ASSERT_TRUE(broker_.HandleRequest(Fill(id)).has_node_cache_fill_staged());
  std::vector<Path> paths;
  {
    test::ScopedRemoveStagingHook fault([&](const Path& path) {
      paths.push_back(path);
      if (paths.size() == 2)
        throw fs::filesystem_error("injected failure", path, std::make_error_code(std::errc::io_error));
    });
    EXPECT_EQ(broker_.HandleRequest(Clean()).failure().code(), Failure::STORAGE_ERROR);
  }
  ASSERT_EQ(paths.size(), 3u);
  EXPECT_FALSE(fs::exists(paths[0]));
  EXPECT_TRUE(fs::exists(paths[1]));
  EXPECT_FALSE(fs::exists(paths[2]));
  EXPECT_TRUE(broker_.HandleRequest(Clean()).has_abort_tracked_node_cache_fills_complete());
  EXPECT_TRUE(fs::is_empty(fills_));
}

TEST_F(BrokerNodeCacheDeleteTest, RestoreProtectsTheCopyDuringArtifactValidation)
{
  CreateCopy();
  Broker overlapping(staging_, cache_, nullptr, std::nullopt, kDefaultTransactionLifetime, {}, cache_);
  int checks = 0;
  UseEngine(overlapping, std::make_unique<test::InterruptingEngine>(cache_, [&](test::Boundary point, Cancellation) {
    if (point == test::Boundary::ValidateArtifact) {
      ++checks;
      EXPECT_EQ(overlapping.HandleRequest(Delete()).failure().code(), Failure::NODE_CACHE_COPY_IN_USE);
    }
  }));
  for (const std::string id : {"metadata", "direct", "staged"}) {
    auto request = RequestFor(id);
    auto* artifact = id == "metadata" ? request.mutable_get_artifact_metadata()->mutable_artifact()
        : id == "direct" ? request.mutable_direct_restore()->mutable_artifact()
                        : request.mutable_staged_restore()->mutable_artifact();
    artifact->set_store_id("test-store");
    artifact->set_artifact_handle("artifacts/content-uid/containers/main");
    artifact->mutable_storage()->mutable_filesystem()->set_directory(cache_.string());
    const auto opened = overlapping.HandleRequest(request);
    ASSERT_FALSE(opened.has_failure()) << opened.DebugString();
    request.mutable_abort();
    ASSERT_TRUE(overlapping.HandleRequest(request).has_abort_complete());
  }
  EXPECT_EQ(checks, 3);
  EXPECT_TRUE(overlapping.HandleRequest(Delete()).has_delete_node_cache_copy_complete());
}

TEST_F(BrokerNodeCacheDeleteTest, StagingCleanupFailureDoesNotKeepACacheReader)
{
  for (const bool commit : {true, false}) {
    CreateCopy();
    auto request = OpenCopy(commit ? "cleanup-commit" : "cleanup-abort", false);
    ASSERT_TRUE(broker_.HandleRequest(request).has_staged_restore_directory());
    const auto staged = staging_ / "restore" / request.transaction_id();
    ASSERT_TRUE(fs::exists(staged));
    {
      test::ScopedRemoveStagingHook fault([&](const Path& path) {
        if (path == staged)
          throw fs::filesystem_error("cleanup failed", path, std::make_error_code(std::errc::io_error));
      });
      if (commit) {
        request.mutable_commit();
        EXPECT_TRUE(broker_.HandleRequest(request).has_commit_complete());
      } else {
        request.mutable_abort();
        EXPECT_TRUE(broker_.HandleRequest(request).has_failure());
      }
      EXPECT_TRUE(fs::exists(staged));
      EXPECT_TRUE(broker_.HandleRequest(Delete()).has_delete_node_cache_copy_complete());
    }
    EXPECT_FALSE(broker_.HandleRequest(request).has_failure());
    EXPECT_FALSE(fs::exists(staged));
  }
}

TEST_F(BrokerNodeCacheDeleteTest, MaintenanceRequiresOnlyARequestID)
{
  CreateCopy();
  auto restore = OpenCopy("completed");
  ASSERT_TRUE(broker_.HandleRequest(restore).has_direct_restore_ready());
  restore.mutable_commit();
  ASSERT_TRUE(broker_.HandleRequest(restore).has_commit_complete());

  for (auto request : {Probe(), Inspect(), Delete(), Clean()}) {
    // An ID supplied by an old client must not retain a completed restore.
    request.set_transaction_id("completed");
    bool locked = false;
    before_transaction_lock = [&] { locked = true; };
    const auto result = broker_.HandleRequest(request);
    before_transaction_lock = {};
    EXPECT_FALSE(result.has_failure());
    EXPECT_FALSE(locked);
    request.clear_transaction_id();
    EXPECT_FALSE(broker_.HandleRequest(request).has_failure());
    request.set_request_broker_pidfd(true);
    EXPECT_EQ(broker_.HandleRequest(request).failure().code(), Failure::INVALID_REQUEST);
    request.set_request_broker_pidfd(false);
    request.set_request_id("");
    EXPECT_EQ(broker_.HandleRequest(request).failure().code(), Failure::INVALID_REQUEST);
    request.clear_request_id();
    EXPECT_EQ(broker_.HandleRequest(request).failure().code(), Failure::INVALID_REQUEST);
  }
}

TEST_F(BrokerNodeCacheDeleteTest, InspectionLogsTheFailedOperationAndPreservesTheFailureCode)
{
  CreateCopy();
  // A component longer than NAME_MAX fails when opening the copy.
  testing::internal::CaptureStderr();
  const auto open_error = broker_.HandleRequest(Inspect(std::string(NAME_MAX + 1, 'x')));
  const auto open_log = testing::internal::GetCapturedStderr();
  EXPECT_EQ(open_error.failure().code(), Failure::STORAGE_ERROR);
  EXPECT_NE(open_log.find("open node cache child"), std::string::npos);

  testing::internal::CaptureStderr();
  deny_next_stat = true;
  const auto stat_error = broker_.HandleRequest(Inspect());
  deny_next_stat = false;
  const auto stat_log = testing::internal::GetCapturedStderr();
  EXPECT_EQ(stat_error.failure().code(), Failure::ACCESS_DENIED);
  EXPECT_NE(stat_log.find("stat node cache entry"), std::string::npos);
  EXPECT_EQ(broker_.HandleRequest(Inspect("missing")).inspect_node_cache_copy_complete().state(), v1::ABSENT);
}

TEST_F(BrokerNodeCacheDeleteTest, InspectionReadsOnlyCommittedCopiesAndMatchesStageSize)
{
  auto inspect = Inspect("fill-uid");
  const auto staged = broker_.HandleRequest(Fill("fill"));
  ASSERT_TRUE(staged.has_node_cache_fill_staged()) << staged.DebugString();
  EXPECT_EQ(broker_.HandleRequest(inspect).inspect_node_cache_copy_complete().state(), v1::ABSENT);
  auto commit = RequestFor("fill");
  commit.mutable_commit();
  ASSERT_TRUE(broker_.HandleRequest(commit).has_commit_complete());
  const auto result = broker_.HandleRequest(inspect).inspect_node_cache_copy_complete();
  ASSERT_EQ(result.state(), v1::MANAGED);
  EXPECT_EQ(result.size_bytes(), staged.node_cache_fill_staged().size_bytes());
}

TEST_F(BrokerNodeCacheDeleteTest, InspectionCountsLargeManifestWithoutParsingIt)
{
  CreateCopy();
  std::ofstream(copy_ / ".snapshot-managed").close();
  fs::resize_file(container_ / "manifest.yaml", 2 << 20);
  const auto response = broker_.HandleRequest(Inspect());
  ASSERT_EQ(response.inspect_node_cache_copy_complete().state(), v1::MANAGED);
  EXPECT_EQ(response.inspect_node_cache_copy_complete().size_bytes(), (2u << 20) + 5);
  EXPECT_LT(response.ByteSizeLong(), 128u);
}

TEST_F(BrokerNodeCacheDeleteTest, InspectionLeavesUnmanagedCopiesUntouched)
{
  CreateCopy();
  const auto marker = copy_ / ".snapshot-managed";
  auto unmanaged = [&] {
    EXPECT_EQ(broker_.HandleRequest(Inspect()).inspect_node_cache_copy_complete().state(), v1::UNMANAGED);
    EXPECT_TRUE(fs::exists(container_ / "image"));
  };
  unmanaged();
  std::ofstream(copy_ / "extra") << "x";
  unmanaged();
  std::ofstream(marker) << "x";
  unmanaged();
  EXPECT_EQ(fs::file_size(marker), 1u);
  EXPECT_EQ(broker_.HandleRequest(Inspect("../uid")).failure().code(), Failure::INVALID_REQUEST);
}

TEST_F(BrokerNodeCacheDeleteTest, InspectionReportsCorruptManagedCopies)
{
  CreateCopy();
  std::ofstream(copy_ / "extra") << "x";
  std::ofstream(copy_ / ".snapshot-managed").close();
  auto corrupt = [&] {
    EXPECT_EQ(broker_.HandleRequest(Inspect()).failure().code(), Failure::ARTIFACT_CORRUPT);
    EXPECT_TRUE(fs::exists(container_ / "image"));
  };
  corrupt();
  fs::remove(copy_ / "extra");
  fs::create_symlink("image", container_ / "link");
  corrupt();
  fs::remove(container_ / "link");
  fs::remove(container_ / "manifest.yaml");
  ASSERT_EQ(mkfifo((container_ / "manifest.yaml").c_str(), 0600), 0);
  corrupt();
  fs::remove_all(container_);
  EXPECT_EQ(broker_.HandleRequest(Inspect()).failure().code(), Failure::ARTIFACT_CORRUPT);
  ASSERT_TRUE(fs::remove(copy_ / "containers"));
  EXPECT_EQ(broker_.HandleRequest(Inspect()).failure().code(), Failure::ARTIFACT_CORRUPT);
  EXPECT_TRUE(fs::exists(copy_ / ".snapshot-managed"));
}

TEST_F(BrokerNodeCacheDeleteTest, PresenceChecksDoNotAdoptOrReadManifests)
{
  CreateCopy();
  fs::remove(container_ / "manifest.yaml");
  auto probe = Probe();
  probe.mutable_probe_node_cache_copy()->set_container_name("main");
  auto state = [&] { return broker_.HandleRequest(probe).probe_node_cache_copy_complete().state(); };
  EXPECT_EQ(state(), v1::PRESENT);
  fs::remove_all(container_);
  EXPECT_EQ(state(), v1::ABSENT);
  fs::create_directory_symlink("absent", container_);
  EXPECT_EQ(broker_.HandleRequest(probe).failure().code(), Failure::STORAGE_ERROR);
  fs::create_directories(cache_ / ".delete/content-uid");
  EXPECT_EQ(state(), v1::DELETION_PENDING);
  EXPECT_EQ(broker_.HandleRequest(Inspect()).inspect_node_cache_copy_complete().state(), v1::DELETION_PENDING);
  fs::remove_all(copy_);
  EXPECT_EQ(state(), v1::DELETION_PENDING);
}

TEST_F(BrokerNodeCacheDeleteTest, StalledInspectionProtectsOnlyItsCopy)
{
  using namespace std::chrono_literals;
  CreateCopy();
  std::ofstream(copy_ / ".snapshot-managed").close();
  const auto other = cache_ / "artifacts/other";
  fs::create_directories(other / "containers/main");
  std::ofstream(other / ".snapshot-managed").close();
  std::ofstream(other / "containers/main/image") << "image";
  auto inspect = Inspect();
  std::promise<void> held, release;
  auto resume = release.get_future();
  auto started = held.get_future();
  auto task = std::async(std::launch::async, [&] {
    test::ScopedCacheIoHook hook([&](test::CacheIo op, const Path& path) {
      if (op == test::CacheIo::Status && path == cache_ / ".delete") {
        held.set_value();
        if (resume.wait_for(10s) != std::future_status::ready)
          throw std::runtime_error("timed out waiting to release inspection");
      }
    });
    return broker_.HandleRequest(inspect);
  });
  const bool reached = started.wait_for(5s) == std::future_status::ready;
  if (reached) {
    EXPECT_EQ(broker_.HandleRequest(Delete()).failure().code(), Failure::NODE_CACHE_COPY_IN_USE);
    EXPECT_EQ(broker_.HandleRequest(Probe("other")).probe_node_cache_copy_complete().state(), v1::PRESENT);
    const auto result = broker_.HandleRequest(Inspect("other")).inspect_node_cache_copy_complete();
    EXPECT_EQ(result.state(), v1::MANAGED);
    EXPECT_EQ(result.size_bytes(), 5u);
    EXPECT_TRUE(broker_.HandleRequest(Delete("other")).has_delete_node_cache_copy_complete());
    EXPECT_TRUE(broker_.HandleRequest(OpenCopy("reader")).has_direct_restore_ready());
  }
  release.set_value();
  ASSERT_TRUE(reached);
  EXPECT_EQ(task.get().inspect_node_cache_copy_complete().state(), v1::MANAGED);
  auto abort = RequestFor("reader");
  abort.mutable_abort();
  EXPECT_TRUE(broker_.HandleRequest(abort).has_abort_complete());
  int checks = 0;
  const auto cancelled = broker_.HandleRequest(Inspect(), [&] {
    if (++checks == 5)
      throw TransferError(Failure::UNAVAILABLE, "cancelled");
  });
  EXPECT_EQ(cancelled.failure().code(), Failure::UNAVAILABLE);
  EXPECT_TRUE(broker_.HandleRequest(Delete()).has_delete_node_cache_copy_complete());
}
}  // namespace snapshot::pagebroker
