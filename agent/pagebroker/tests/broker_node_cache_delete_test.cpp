// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#include "tests/broker_transfer_fixture.hpp"

#include <future>
#include <stop_token>

namespace snapshot::pagebroker {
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
  }

  Request Delete(const std::string& uid = "content-uid")
  {
    auto request = RequestFor("delete");
    request.mutable_delete_node_cache_copy()->set_content_uid(uid);
    return request;
  }

  Request Clean()
  {
    auto request = RequestFor("clean");
    request.mutable_clean_node_cache_fills();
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
    const Path store = storage_ / "claim";
    const Path handle = "artifacts/source-uid/containers/main";
    if (!fs::exists(store / handle)) {
      fs::create_directories(store / handle);
      std::ofstream(store / handle / "manifest.yaml") << "manifest";
      std::ofstream(store / handle / "image") << "image";
    }
    auto request = RequestFor(id);
    auto* fill = request.mutable_fill_node_cache();
    fill->set_content_uid("fill-uid");
    fill->set_free_bytes(4096);
    auto* source = fill->add_sources();
    source->set_container_name("main");
    auto* artifact = source->mutable_artifact();
    artifact->set_store_id("test-store");
    artifact->set_artifact_handle(handle.string());
    artifact->mutable_storage()->mutable_filesystem()->set_directory(store.string());
    return request;
  }

  const Path cache_ = root_.path() / "cache";
  const Path fills_ = cache_ / ".fill";
  const Path copy_ = cache_ / "artifacts/content-uid";
  const Path container_ = copy_ / "containers/main";
  Broker broker_{staging_, storage_, nullptr, std::nullopt, kDefaultTransactionLifetime, {}, cache_};
};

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
  EXPECT_TRUE(fs::is_empty(fills_));
  EXPECT_TRUE(broker_.HandleRequest(request).has_delete_node_cache_copy_complete());
}

TEST_F(BrokerNodeCacheDeleteTest, DirectRestoreHoldsTheCopyUntilCommitOrAbort)
{
  for (const bool commit : {false, true}) {
    SCOPED_TRACE(commit);
    CreateCopy();
    auto restore = OpenCopy(commit ? "commit-restore" : "abort-restore");
    ASSERT_TRUE(broker_.HandleRequest(restore).has_direct_restore_ready());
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
  EXPECT_TRUE(fs::is_empty(fills_));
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

TEST_F(BrokerNodeCacheDeleteTest, CleanRemovesStagedAndLeftoverFillsButKeepsPublishedCopies)
{
  CreateCopy();
  const auto leftover = fills_ / "interrupted";
  fs::create_directories(leftover);
  std::ofstream(leftover / "partial") << "partial";
  auto fill = Fill("stage");
  ASSERT_TRUE(broker_.HandleRequest(fill).has_fill_node_cache_complete());

  const auto cleaned = broker_.HandleRequest(Clean());
  EXPECT_TRUE(cleaned.has_clean_node_cache_fills_complete()) << cleaned.DebugString();
  EXPECT_TRUE(fs::is_empty(fills_));
  EXPECT_TRUE(fs::is_regular_file(container_ / "image"));

  fill.mutable_commit();
  EXPECT_EQ(broker_.HandleRequest(fill).failure().code(), Failure::TRANSACTION_NOT_FOUND);
}

TEST_F(BrokerNodeCacheDeleteTest, CleanRefusesASymbolicLinkForTheFillDirectory)
{
  const auto outside = root_.path() / "outside";
  fs::create_directory(outside);
  std::ofstream(outside / "keep") << "keep";
  fs::create_directory_symlink(outside, fills_);

  EXPECT_EQ(broker_.HandleRequest(Clean()).failure().code(), Failure::STORAGE_ERROR);
  EXPECT_TRUE(fs::is_regular_file(outside / "keep"));
}

TEST_F(BrokerNodeCacheDeleteTest, CleanCancelsAnActiveFillBeforeSweeping)
{
  const auto fill = Fill("active");
  const auto late_fill = Fill("late");
  const auto clean = Clean();

  std::promise<void> copying;
  std::promise<void> cancelled;
  std::promise<void> release_copy;
  auto copy_started = copying.get_future();
  auto copy_cancelled = cancelled.get_future();
  auto release = release_copy.get_future();
  Intercept(broker_, [&](test::Boundary boundary, Cancellation cancellation) {
    if (boundary == test::Boundary::StageRestore) {
      std::stop_callback on_stop(cancellation.Token(), [&] { cancelled.set_value(); });
      copying.set_value();
      release.wait();
    }
  });
  auto filling = std::async(std::launch::async, [&] { return broker_.HandleRequest(fill); });
  const auto timeout = std::chrono::seconds(3);
  if (copy_started.wait_for(timeout) != std::future_status::ready) {
    release_copy.set_value();
    ADD_FAILURE() << "fill did not reach the copy boundary: " << filling.get().DebugString();
    return;
  }

  auto cleaning = std::async(std::launch::async, [&] { return broker_.HandleRequest(clean); });
  const auto signalled = copy_cancelled.wait_for(timeout);
  auto late = std::async(std::launch::async, [&] { return broker_.HandleRequest(late_fill); });
  const auto late_done = late.wait_for(timeout);
  release_copy.set_value();

  const auto interrupted = filling.get();
  const auto cleaned = cleaning.get();
  const auto rejected = late.get();
  EXPECT_EQ(signalled, std::future_status::ready);
  EXPECT_EQ(late_done, std::future_status::ready);
  EXPECT_EQ(rejected.failure().code(), Failure::UNAVAILABLE);
  EXPECT_EQ(interrupted.failure().code(), Failure::UNAVAILABLE) << interrupted.DebugString();
  EXPECT_TRUE(cleaned.has_clean_node_cache_fills_complete()) << cleaned.DebugString();
  EXPECT_TRUE(fs::is_empty(fills_));
  EXPECT_FALSE(fs::exists(cache_ / "artifacts/fill-uid"));
}

TEST_F(BrokerNodeCacheDeleteTest, CleanSucceedsAndDeleteFailsWithoutANodeCacheRoot)
{
  Broker without_cache(staging_ / "without-cache", storage_);
  EXPECT_TRUE(without_cache.HandleRequest(Clean()).has_clean_node_cache_fills_complete());
  EXPECT_EQ(without_cache.HandleRequest(Delete()).failure().code(), Failure::INVALID_REQUEST);
}
}  // namespace snapshot::pagebroker
