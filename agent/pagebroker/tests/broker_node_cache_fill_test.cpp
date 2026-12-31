// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#include "tests/broker_transfer_fixture.hpp"
#include "tests/file_contents.hpp"
#include "transfer/engine/model_streamer/model_streamer_transfer_engine.hpp"
#include "transfer/filesystem/filesystem_storage.hpp"

#include <algorithm>
#include <cerrno>
#include <condition_variable>
#include <exception>
#include <sys/stat.h>
#include <unistd.h>
#include <future>
#include <initializer_list>
#include <stdexcept>
#include <system_error>
#include <thread>
#include <vector>

namespace snapshot::pagebroker {
using test::Contents;
namespace {
PublishedArtifact S3Publication()
{
  PublishedArtifact artifact;
  artifact.set_store_id("s3-store");
  artifact.set_artifact_handle("artifacts/source-uid/containers/main");
  artifact.mutable_storage()->mutable_s3()->set_bucket("test-bucket");
  return artifact;
}

class NodeCacheS3Engine : public TransferEngine {
 public:
  explicit NodeCacheS3Engine(bool fail_download = false) : fail_download_(fail_download) {}

  IoEngine type() const override { return IoEngine::MODEL_STREAMER; }

  void ValidateArtifact(const PublishedArtifact& artifact, const StorageBackend& storage) const override
  {
    EXPECT_EQ(artifact.artifact_handle(), "artifacts/source-uid/containers/main");
    EXPECT_EQ(storage.s3().bucket(), "test-bucket");
    ++validations;
    validated_ = true;
  }

  PreparedRestore PrepareRestore(const StorageBackend& source, Cancellation cancellation,
      const PublishedArtifact* artifact, InventoryScope scope, TransferMode mode) const override
  {
    EXPECT_TRUE(validated_);
    EXPECT_EQ(source.s3().bucket(), "test-bucket");
    EXPECT_NE(artifact, nullptr);
    scopes.push_back(scope);
    EXPECT_EQ(mode, TransferMode::Staged);
    cancellation.ThrowIfCancelled();
    PreparedRestore prepared;
    prepared.mode = mode;
    prepared.inventory.directories.push_back({"gpu"});
    prepared.inventory.files.push_back({"s3://test-bucket/manifest.yaml", "manifest.yaml", 8});
    prepared.inventory.files.push_back({"s3://test-bucket/gpu/memory", "gpu/memory", 9});
    return prepared;
  }

  RestoreAccess StageRestore(PreparedRestore prepared, const Path& destination, Cancellation cancellation) const override
  {
    EXPECT_EQ(prepared.mode, TransferMode::Staged);
    EXPECT_EQ(prepared.sync_files, scopes.back() == InventoryScope::FullPublication);
    if (before_copy)
      before_copy(cancellation);
    cancellation.ThrowIfCancelled();
    fs::create_directories(destination / "gpu");
    std::ofstream(destination / "manifest.yaml") << "manifest";
    if (fail_download_)
      throw TransferError(Failure::STORAGE_UNAVAILABLE, "S3 download failed");
    std::ofstream(destination / "gpu/memory") << "gpu bytes";
    return {destination, destination, FileDescriptor(-1)};
  }

  mutable std::vector<InventoryScope> scopes;
  mutable unsigned validations = 0;
  std::function<void(Cancellation)> before_copy;

 private:
  const bool fail_download_;
  mutable bool validated_ = false;
};
}  // namespace

class BrokerNodeCacheFillTest : public BrokerTransferTest {
 protected:
  void SetUp() override
  {
    BrokerTransferTest::SetUp();
    fs::create_directory(cache_);
  }

  PublishedArtifact Publish(const std::string& container, bool has_gpu = false)
  {
    auto request = RequestFor("publish-" + container);
    auto* target = request.mutable_prepare_staged_checkpoint()->mutable_target();
    target->set_store_id("test-store");
    target->mutable_artifact()->set_artifact_uid("content-uid");
    target->mutable_artifact()->set_container_name(container);
    target->mutable_storage()->mutable_filesystem()->set_directory((storage_ / "claim" / "prod").string());

    const auto prepared = broker_.HandleRequest(request);
    if (!prepared.has_staged_checkpoint_directory()) {
      ADD_FAILURE() << prepared.DebugString();
      return {};
    }
    const Path output(prepared.staged_checkpoint_directory().image_directory());
    std::ofstream(output / "manifest.yaml") << "manifest";
    std::ofstream(output / "pages.img") << container;
    if (has_gpu) {
      fs::create_directory(output / "gpu");
      std::ofstream(output / "gpu/memory") << "gpu bytes";
    }

    request.mutable_commit();
    const auto committed = broker_.HandleRequest(request);
    EXPECT_TRUE(committed.has_commit_complete()) << committed.DebugString();
    return committed.commit_complete().published_artifact();
  }

  Request Fill(std::initializer_list<std::pair<std::string, PublishedArtifact>> sources)
  {
    auto request = RequestFor("fill");
    auto* fill = request.mutable_fill_node_cache();
    fill->set_artifact_uid("content-uid");
    fill->set_free_bytes(4096);
    for (const auto& [container, artifact] : sources) {
      auto* source = fill->add_sources();
      source->set_container_name(container);
      *source->mutable_artifact() = artifact;
    }
    return request;
  }

  void ExpectChangedSourceFails(const std::string& replacement, bool initially_empty = false)
  {
    const auto publication = Publish("main");
    const auto source = Path(filesystem_storage::ArtifactDirectory(publication).filesystem().directory()) / "pages.img";
    if (initially_empty)
      std::ofstream(source).close();
    auto request = Fill({{"main", publication}});
    request.mutable_fill_node_cache()->set_free_bytes(initially_empty ? 8 : 12);
    bool changed = false;
    test::ScopedMkdirHook hook([&](const char* path) {
      if (Path(path) != fills_ / "content-uid.fill")
        return;
      std::ofstream output(source);
      output << replacement;
      output.close();
      EXPECT_TRUE(output.good());
      changed = true;
    });
    const auto response = broker_.HandleRequest(request);
    EXPECT_TRUE(changed);
    EXPECT_EQ(response.failure().code(), Failure::ARTIFACT_CORRUPT) << response.DebugString();
    EXPECT_FALSE(fs::exists(published_));
    EXPECT_FALSE(fs::exists(fills_ / "content-uid.fill"));
    request.mutable_commit();
    EXPECT_TRUE(broker_.HandleRequest(request).has_failure());
    EXPECT_FALSE(fs::exists(published_));
  }

  const Path cache_ = root_.path() / "cache";
  const Path fills_ = cache_ / ".fill";
  const Path published_ = cache_ / "artifacts/content-uid";
  Broker broker_{staging_, storage_, nullptr, std::nullopt, kDefaultTransactionLifetime, {}, cache_};
};

TEST_F(BrokerNodeCacheFillTest, RefusesAFifoAfterInventoryWithoutWaitingForAWriter)
{
  const auto publication = Publish("main");
  const auto source = Path(filesystem_storage::ArtifactDirectory(publication).filesystem().directory()) / "pages.img";
  auto request = Fill({{"main", publication}});
  // Bound the entire request, even if the hook runs late and open waits for a writer.
  const auto check_fill = [&] {
    alarm(5);
    bool changed = false;
    test::ScopedMkdirHook hook([&](const char* path) {
      if (Path(path) != fills_ / "content-uid.fill")
        return;
      fs::remove(source);
      changed = mkfifo(source.c_str(), 0600) == 0;
    });
    const auto response = broker_.HandleRequest(request);
    EXPECT_TRUE(changed);
    EXPECT_EQ(response.failure().code(), Failure::ARTIFACT_CORRUPT) << response.DebugString();
    EXPECT_FALSE(fs::exists(fills_ / "content-uid.fill"));
    EXPECT_FALSE(fs::exists(published_));
    request.mutable_commit();
    EXPECT_TRUE(broker_.HandleRequest(request).has_failure());
    _exit(HasFailure() ? 1 : 0);
  };
  ASSERT_EXIT(check_fill(), ::testing::ExitedWithCode(0), "");
  EXPECT_FALSE(fs::exists(published_));
}

TEST_F(BrokerNodeCacheFillTest, ChecksTheCompleteStagingFilenameBeforeS3Io)
{
  const auto limit = pathconf(cache_.c_str(), _PC_NAME_MAX);
  ASSERT_GT(limit, 0);
  const std::string uid = "content-uid";
  Broker broker(staging_, storage_, nullptr, std::nullopt, kDefaultTransactionLifetime, {}, cache_, storage_, 1);
  auto engine = std::make_unique<NodeCacheS3Engine>();
  const auto* observed = engine.get();
  UseEngine(broker, std::move(engine));
  auto request = Fill({{"main", S3Publication()}});
  request.set_transaction_id(std::string(limit - uid.size(), 'x'));
  EXPECT_EQ(broker.HandleRequest(request).failure().code(), Failure::INVALID_REQUEST);
  EXPECT_EQ(observed->validations, 0u);
  EXPECT_FALSE(fs::exists(fills_));
  EXPECT_FALSE(fs::exists(published_));
  request.set_transaction_id(std::string(limit - uid.size() - 1, 'x'));
  const auto response = broker.HandleRequest(request);
  ASSERT_TRUE(response.has_node_cache_fill_staged()) << response.DebugString();
  const auto staged = fills_ / (uid + "." + request.transaction_id());
  EXPECT_TRUE(fs::is_directory(staged));
  request.mutable_abort();
  EXPECT_TRUE(broker.HandleRequest(request).has_abort_complete());
  EXPECT_FALSE(fs::exists(staged));
}

TEST_F(BrokerNodeCacheFillTest, CommitPublishesAllContainersTogether)
{
  const auto main = Publish("main", true);
  const auto sidecar = Publish("sidecar");
  auto request = Fill({{"main", main}, {"sidecar", sidecar}});

  const auto filled = broker_.HandleRequest(request);
  ASSERT_TRUE(filled.has_node_cache_fill_staged()) << filled.DebugString();
  EXPECT_EQ(filled.node_cache_fill_staged().size_bytes(), 36u);
  EXPECT_FALSE(fs::exists(published_));
  EXPECT_TRUE(fs::is_regular_file(fills_ / "content-uid.fill/.snapshot-managed"));
  EXPECT_EQ(Contents(fills_ / "content-uid.fill/containers/main/gpu/memory"), "gpu bytes");

  request.mutable_commit();
  const auto committed = broker_.HandleRequest(request);
  ASSERT_TRUE(committed.has_commit_complete()) << committed.DebugString();
  EXPECT_EQ(fs::file_size(published_ / ".snapshot-managed"), 0u);
  EXPECT_EQ(Contents(published_ / "containers/main/manifest.yaml"), "manifest");
  EXPECT_EQ(Contents(published_ / "containers/main/pages.img"), "main");
  EXPECT_EQ(Contents(published_ / "containers/main/gpu/memory"), "gpu bytes");
  EXPECT_EQ(Contents(published_ / "containers/sidecar/manifest.yaml"), "manifest");
  EXPECT_EQ(Contents(published_ / "containers/sidecar/pages.img"), "sidecar");
  EXPECT_TRUE(fs::is_empty(fills_));
  EXPECT_TRUE(broker_.HandleRequest(request).has_commit_complete());
  broker_.ReapExpiredTransactions(Cancellation::Clock::now() + kDefaultTransactionLifetime);
  EXPECT_EQ(Contents(published_ / "containers/main/pages.img"), "main");
}

TEST_F(BrokerNodeCacheFillTest, FillAndRestoreShareTheResolvedCacheRoot)
{
  const auto alias = root_.path() / "cache-link";
  fs::create_directory_symlink(cache_, alias);
  Broker broker(staging_ / "alias", storage_, nullptr, std::nullopt, kDefaultTransactionLifetime, {}, alias);
  fs::remove(alias);

  auto fill = Fill({{"main", Publish("main")}});
  ASSERT_TRUE(broker.HandleRequest(fill).has_node_cache_fill_staged());
  fill.mutable_commit();
  ASSERT_TRUE(broker.HandleRequest(fill).has_commit_complete());

  auto request = RequestFor("restore-copy");
  auto* restore = request.mutable_direct_restore();
  test::Configure(restore->mutable_source(), restore->mutable_io_engine(), published_ / "containers/main");
  EXPECT_TRUE(broker.HandleRequest(request).has_direct_restore_ready());
}

TEST_F(BrokerNodeCacheFillTest, SizeLimitRejectsTheCombinedSizeBeforeCreatingAFill)
{
  const auto main = Publish("main");
  const auto sidecar = Publish("sidecar");
  auto request = Fill({{"main", main}, {"sidecar", sidecar}});
  request.mutable_fill_node_cache()->set_free_bytes(20);

  EXPECT_EQ(broker_.HandleRequest(request).failure().code(), Failure::NODE_CACHE_SIZE_LIMIT);
  EXPECT_TRUE(fs::is_empty(cache_));
}

TEST_F(BrokerNodeCacheFillTest, AbortRemovesTheStagedCopy)
{
  auto request = Fill({{"main", Publish("main")}});
  ASSERT_TRUE(broker_.HandleRequest(request).has_node_cache_fill_staged());
  request.mutable_abort();

  EXPECT_TRUE(broker_.HandleRequest(request).has_abort_complete());
  EXPECT_TRUE(fs::is_empty(fills_));
  EXPECT_FALSE(fs::exists(published_));
}

TEST_F(BrokerNodeCacheFillTest, ExpiryAfterTheFillRemovesTheStagedCopy)
{
  auto request = Fill({{"main", Publish("main")}});
  ASSERT_TRUE(broker_.HandleRequest(request).has_node_cache_fill_staged());

  broker_.ReapExpiredTransactions(Cancellation::Clock::now() + kDefaultTransactionLifetime);
  EXPECT_TRUE(fs::is_empty(fills_));
  request.mutable_commit();
  EXPECT_TRUE(broker_.HandleRequest(request).has_failure());
  EXPECT_FALSE(fs::exists(published_));
}

TEST_F(BrokerNodeCacheFillTest, AMissingCacheRootIsAStorageError)
{
  const auto request = Fill({{"main", Publish("main")}});
  fs::remove(cache_);

  EXPECT_EQ(broker_.HandleRequest(request).failure().code(), Failure::STORAGE_ERROR);
  EXPECT_FALSE(fs::exists(cache_));
}

TEST_F(BrokerNodeCacheFillTest, ExpiryAtTheCopyBoundaryRemovesTheStagedFiles)
{
  auto request = Fill({{"main", Publish("main")}, {"sidecar", Publish("sidecar")}});
  request.mutable_fill_node_cache()->set_transaction_timeout_seconds(1);
  bool copied_first_container = false;
  Intercept(broker_, [&](test::Boundary boundary, Cancellation cancellation) {
    if (boundary != test::Boundary::StageRestore)
      return;
    copied_first_container = true;
    EXPECT_TRUE(fs::is_regular_file(fills_ / "content-uid.fill/containers/main/pages.img"));
    EXPECT_FALSE(fs::exists(fills_ / "content-uid.fill/containers/sidecar"));
    ASSERT_LE(cancellation.Deadline(), Cancellation::Clock::now() + std::chrono::seconds(1));
    std::this_thread::sleep_until(cancellation.Deadline());
  });

  const auto filled = broker_.HandleRequest(request);
  EXPECT_TRUE(copied_first_container);
  EXPECT_EQ(filled.failure().code(), Failure::TRANSACTION_EXPIRED) << filled.DebugString();
  EXPECT_TRUE(fs::is_empty(fills_));
  EXPECT_FALSE(fs::exists(published_));
}

TEST_F(BrokerNodeCacheFillTest, InvalidArgumentDependsOnStagingOwnership)
{
  const auto artifact = Publish("main");
  const auto source = Path(filesystem_storage::ArtifactDirectory(artifact).filesystem().directory()) / "pages.img";
  for (const auto boundary : {test::Boundary::PrepareRestore, test::Boundary::StageRestore}) {
    const bool preparing = boundary == test::Boundary::PrepareRestore;
    SCOPED_TRACE(preparing ? "before directory creation" : "after directory creation");
    auto request = Fill({{"main", artifact}});
    request.set_transaction_id(preparing ? "prepare" : "stage");
    Intercept(broker_, [boundary](test::Boundary current, Cancellation) {
      if (current == boundary)
        throw std::invalid_argument("injected invalid argument");
    });

    const auto response = broker_.HandleRequest(request);
    EXPECT_EQ(response.failure().code(), preparing ? Failure::INVALID_REQUEST : Failure::STORAGE_ERROR);
    EXPECT_TRUE(!fs::exists(fills_) || fs::is_empty(fills_));
    EXPECT_FALSE(fs::exists(published_));
    EXPECT_EQ(Contents(source), "main");
  }
}

TEST_F(BrokerNodeCacheFillTest, DiskFullWhileCopyingRemovesTheStagedFiles)
{
  const auto request = Fill({{"main", Publish("main")}});
  Intercept(broker_, [](test::Boundary boundary, Cancellation) {
    if (boundary == test::Boundary::StageRestore)
      throw std::system_error(std::make_error_code(std::errc::no_space_on_device), "write publication file");
  });

  const auto filled = broker_.HandleRequest(request);
  EXPECT_EQ(filled.failure().code(), Failure::INSUFFICIENT_STORAGE) << filled.DebugString();
  EXPECT_TRUE(fs::is_empty(fills_));
  EXPECT_FALSE(fs::exists(published_));
}

TEST_F(BrokerNodeCacheFillTest, FileSyncFailureAbortsOnlyTheFill)
{
  const auto request = Fill({{"main", Publish("main", true)}});
  std::vector<off_t> sizes;
  test::ScopedFsyncHook hook([&](int fd) {
    struct stat status {};
    EXPECT_EQ(fstat(fd, &status), 0);
    sizes.push_back(status.st_size);
    return sizes.size() == 3 ? ENOSPC : 0;
  });

  ASSERT_TRUE(broker_.HandleRequest(Restore()).has_staged_restore_directory());
  EXPECT_TRUE(sizes.empty());
  const auto response = broker_.HandleRequest(request);
  EXPECT_EQ(response.failure().code(), Failure::INSUFFICIENT_STORAGE) << response.DebugString();
  std::sort(sizes.begin(), sizes.end());
  EXPECT_EQ(sizes, (std::vector<off_t>{4, 8, 9}));
  EXPECT_TRUE(fs::is_empty(fills_));
  EXPECT_FALSE(fs::exists(published_));
}

TEST_F(BrokerNodeCacheFillTest, FillRefusesAnExistingCopy)
{
  const auto request = Fill({{"main", Publish("main")}});
  fs::create_directories(published_);
  std::ofstream(published_ / "original") << "keep";

  EXPECT_EQ(broker_.HandleRequest(request).failure().code(), Failure::NODE_CACHE_COPY_EXISTS);
  EXPECT_EQ(Find(broker_, request.transaction_id()), nullptr);
  EXPECT_EQ(Contents(published_ / "original"), "keep");
  EXPECT_FALSE(fs::exists(fills_));
}

TEST_F(BrokerNodeCacheFillTest, CommitCanRetryWhenACopyAppearsAfterFill)
{
  auto request = Fill({{"main", Publish("main")}});
  ASSERT_TRUE(broker_.HandleRequest(request).has_node_cache_fill_staged());
  fs::create_directories(published_);
  request.mutable_commit();

  EXPECT_EQ(broker_.HandleRequest(request).failure().code(), Failure::TRANSACTION_CONFLICT);
  EXPECT_TRUE(fs::is_empty(published_));
  EXPECT_TRUE(fs::exists(fills_ / "content-uid.fill"));
  fs::remove(published_);
  EXPECT_TRUE(broker_.HandleRequest(request).has_commit_complete());
  EXPECT_EQ(Contents(published_ / "containers/main/pages.img"), "main");
  EXPECT_TRUE(fs::is_empty(fills_));
}

TEST_F(BrokerNodeCacheFillTest, RefusesASymbolicLinkForTheFillDirectory)
{
  const auto request = Fill({{"main", Publish("main")}});
  const auto outside = root_.path() / "outside";
  fs::create_directory(outside);
  fs::create_directory_symlink(outside, fills_);

  EXPECT_EQ(broker_.HandleRequest(request).failure().code(), Failure::STORAGE_ERROR);
  EXPECT_TRUE(fs::is_empty(outside));
  EXPECT_FALSE(fs::exists(published_));
}

TEST_F(BrokerNodeCacheFillTest, S3FillAndRestoreMapTheSameTransferCauses)
{
  const struct {
    std::exception_ptr error;
    Failure::Code restore;
    Failure::Code fill;
  } cases[] = {
      {std::make_exception_ptr(std::system_error(std::make_error_code(std::errc::no_space_on_device))),
       Failure::STORAGE_ERROR, Failure::INSUFFICIENT_STORAGE},
      {std::make_exception_ptr(CancellationError(CancellationError::Reason::CANCELLED)),
       Failure::INTERNAL_ERROR, Failure::UNAVAILABLE},
      {std::make_exception_ptr(CancellationError(CancellationError::Reason::DEADLINE_EXCEEDED)),
       Failure::TRANSACTION_EXPIRED, Failure::TRANSACTION_EXPIRED},
  };
  for (const auto& item : cases) {
    SCOPED_TRACE(Failure::Code_Name(item.fill));
    Broker broker(staging_, storage_, nullptr, std::nullopt, kDefaultTransactionLifetime, {}, cache_, storage_, 1);
    auto engine = std::make_unique<NodeCacheS3Engine>();
    engine->before_copy = [&](Cancellation) { std::rethrow_exception(item.error); };
    UseEngine(broker, std::move(engine));
    auto restore = RequestFor("restore");
    *restore.mutable_staged_restore()->mutable_artifact() = S3Publication();
    EXPECT_EQ(broker.HandleRequest(restore).failure().code(), item.restore);
    EXPECT_FALSE(fs::exists(staging_ / "restore/restore"));
    EXPECT_EQ(broker.HandleRequest(Fill({{"main", S3Publication()}})).failure().code(), item.fill);
    EXPECT_TRUE(fs::is_empty(fills_));
    EXPECT_FALSE(fs::exists(published_));

    UseEngine(broker, std::make_unique<NodeCacheS3Engine>());
    restore.set_transaction_id("next");
    ASSERT_TRUE(broker.HandleRequest(restore).has_staged_restore_directory());
    restore.mutable_abort();
    EXPECT_TRUE(broker.HandleRequest(restore).has_abort_complete());
  }
}

TEST_F(BrokerNodeCacheFillTest, CommitPublishesTheS3Download)
{
  Broker broker(staging_, storage_, nullptr, std::nullopt, kDefaultTransactionLifetime, {}, cache_, storage_, 1);
  UseEngine(broker, std::make_unique<NodeCacheS3Engine>());
  auto request = Fill({{"main", S3Publication()}});

  const auto filled = broker.HandleRequest(request);
  ASSERT_TRUE(filled.has_node_cache_fill_staged()) << filled.DebugString();
  EXPECT_EQ(filled.node_cache_fill_staged().size_bytes(), 17u);
  EXPECT_FALSE(fs::exists(published_));

  auto next = Fill({{"main", S3Publication()}});
  next.set_transaction_id("next-fill");
  next.mutable_fill_node_cache()->set_artifact_uid("next-content");
  EXPECT_EQ(broker.HandleRequest(next).failure().code(), Failure::UNAVAILABLE);

  request.mutable_commit();
  ASSERT_TRUE(broker.HandleRequest(request).has_commit_complete());
  EXPECT_EQ(Contents(published_ / "containers/main/manifest.yaml"), "manifest");
  EXPECT_EQ(Contents(published_ / "containers/main/gpu/memory"), "gpu bytes");
  EXPECT_TRUE(fs::is_empty(fills_));

  // Commit frees the only S3 slot for another fill.
  ASSERT_TRUE(broker.HandleRequest(next).has_node_cache_fill_staged());
  next.mutable_abort();
  EXPECT_TRUE(broker.HandleRequest(next).has_abort_complete());
}

TEST_F(BrokerNodeCacheFillTest, FailedS3DownloadRemovesThePartialCopy)
{
  UseEngine(broker_, std::make_unique<NodeCacheS3Engine>(true));
  const auto request = Fill({{"main", S3Publication()}});

  const auto filled = broker_.HandleRequest(request);
  EXPECT_EQ(filled.failure().code(), Failure::STORAGE_UNAVAILABLE) << filled.DebugString();
  EXPECT_FALSE(fs::exists(published_));
  EXPECT_TRUE(fs::is_empty(fills_));
}

TEST_F(BrokerNodeCacheFillTest, RefusesMixedStoreKinds)
{
  const auto filesystem = Publish("sidecar");
  const auto s3 = S3Publication();
  for (const auto& request : {Fill({{"main", s3}, {"sidecar", filesystem}}),
                             Fill({{"sidecar", filesystem}, {"main", s3}})}) {
    EXPECT_EQ(broker_.HandleRequest(request).failure().code(), Failure::INVALID_REQUEST);
    EXPECT_TRUE(fs::is_empty(cache_));
  }
}

TEST_F(BrokerNodeCacheFillTest, RefusesASourceWithNoStore)
{
  PublishedArtifact artifact;
  artifact.set_store_id("test-store");
  const auto request = Fill({{"main", artifact}});

  EXPECT_EQ(broker_.HandleRequest(request).failure().code(), Failure::INVALID_REQUEST);
  EXPECT_TRUE(fs::is_empty(cache_));
}

TEST_F(BrokerNodeCacheFillTest, RefusesDuplicateContainers)
{
  const auto artifact = Publish("main");
  const auto request = Fill({{"main", artifact}, {"main", artifact}});

  EXPECT_EQ(broker_.HandleRequest(request).failure().code(), Failure::INVALID_REQUEST);
  EXPECT_TRUE(fs::is_empty(cache_));
}

TEST_F(BrokerNodeCacheFillTest, RequiresANodeCacheRoot)
{
  const auto request = Fill({{"main", Publish("main")}});
  Broker without_cache(staging_ / "without-cache", storage_);

  EXPECT_EQ(without_cache.HandleRequest(request).failure().code(), Failure::INVALID_REQUEST);
}
TEST_F(BrokerNodeCacheFillTest, RejectsSourceGrowthAfterInventory)
{
  ExpectChangedSourceFails(std::string(8192, 'x'));
}
TEST_F(BrokerNodeCacheFillTest, RejectsSourceTruncationAfterInventory)
{
  ExpectChangedSourceFails("x");
}
TEST_F(BrokerNodeCacheFillTest, RejectsGrowthOfAnEmptySourceAfterInventory)
{
  ExpectChangedSourceFails("x", true);
}
TEST_F(BrokerNodeCacheFillTest, ExactBudgetFitsIncludingAnEmptyFile)
{
  const auto publication = Publish("main");
  const auto directory = Path(filesystem_storage::ArtifactDirectory(publication).filesystem().directory());
  std::ofstream(directory / "empty").close();
  auto request = Fill({{"main", publication}});
  request.mutable_fill_node_cache()->set_free_bytes(12);
  const auto response = broker_.HandleRequest(request);
  ASSERT_TRUE(response.has_node_cache_fill_staged()) << response.DebugString();
  EXPECT_EQ(response.node_cache_fill_staged().size_bytes(), 12u);
  request.mutable_commit();
  ASSERT_TRUE(broker_.HandleRequest(request).has_commit_complete());
  EXPECT_EQ(fs::file_size(published_ / "containers/main/empty"), 0u);
  EXPECT_EQ(fs::file_size(published_ / "containers/main/pages.img"), 4u);
}
TEST_F(BrokerNodeCacheFillTest, DiskHeadroomAndPolicyBudgetAreIndependent)
{
  constexpr uintmax_t margin = 1ULL << 30;
  constexpr uintmax_t size = 21;  // manifest, CPU and GPU bytes
  const auto publication = Publish("main", true);
  for (uintmax_t free : {uintmax_t{0}, margin - 1, margin, margin + size - 1, margin + size, margin + size + 1}) {
    SCOPED_TRACE(free);
    test::ScopedStatvfsHook hook(cache_, free);
    auto request = Fill({{"main", publication}});
    request.set_transaction_id("policy-" + std::to_string(free));
    request.mutable_fill_node_cache()->set_free_bytes(12);
    EXPECT_EQ(broker_.HandleRequest(request).failure().code(), Failure::NODE_CACHE_SIZE_LIMIT);

    request.set_transaction_id("disk-" + std::to_string(free));
    request.mutable_fill_node_cache()->set_free_bytes(size);
    const auto response = broker_.HandleRequest(request);
    if (free < margin + size) {
      EXPECT_EQ(response.failure().code(), Failure::INSUFFICIENT_STORAGE);
      EXPECT_FALSE(fs::exists(fills_));
      EXPECT_FALSE(fs::exists(published_));
      continue;
    }
    ASSERT_TRUE(response.has_node_cache_fill_staged()) << response.DebugString();
    EXPECT_EQ(response.node_cache_fill_staged().size_bytes(), size);
    request.mutable_commit();
    ASSERT_TRUE(broker_.HandleRequest(request).has_commit_complete());
    EXPECT_EQ(Contents(published_ / "containers/main/gpu/memory"), "gpu bytes");
    fs::remove_all(published_);
  }
}

TEST_F(BrokerNodeCacheFillTest, DiskSpaceQueryFailureIsAStorageError)
{
  const auto request = Fill({{"main", Publish("main")}});
  test::ScopedStatvfsHook hook(cache_, 0, EIO);
  EXPECT_EQ(broker_.HandleRequest(request).failure().code(), Failure::STORAGE_ERROR);
  EXPECT_FALSE(fs::exists(published_));
  EXPECT_FALSE(fs::exists(fills_));
}
class InterruptedNodeCacheS3Engine : public NodeCacheS3Engine {
 public:
  explicit InterruptedNodeCacheS3Engine(bool expired) : expired_(expired) {}
  RestoreAccess StageRestore(PreparedRestore prepared, const Path& destination, Cancellation cancellation) const override
  {
    if (expired_)
      cancellation = cancellation.WithDeadline(Cancellation::Clock::now());
    else
      cancellation.Cancel();
    ModelStreamerTransferEngine engine(S3TransferOptions{}, {});
    return engine.StageRestore(std::move(prepared), destination, cancellation);
  }
 private:
  bool expired_;
};
TEST_F(BrokerNodeCacheFillTest, InterruptedS3FillPreservesTheBrokerFailureCodeAndCleansUp)
{
  for (const bool expired : {false, true}) {
    SCOPED_TRACE(expired ? "deadline" : "cancelled");
    UseEngine(broker_, std::make_unique<InterruptedNodeCacheS3Engine>(expired));
    auto request = Fill({{"main", S3Publication()}});
    request.set_transaction_id(expired ? "expired-s3-fill" : "cancelled-s3-fill");
    const auto response = broker_.HandleRequest(request);
    EXPECT_EQ(response.failure().code(), expired ? Failure::TRANSACTION_EXPIRED : Failure::UNAVAILABLE) << response.DebugString();
    EXPECT_FALSE(fs::exists(published_));
    EXPECT_TRUE(fs::is_empty(fills_));
    request.mutable_commit();
    EXPECT_TRUE(broker_.HandleRequest(request).has_failure());
    EXPECT_FALSE(fs::exists(published_));
  }
}

TEST_F(BrokerNodeCacheFillTest, RefusesAnExistingFillDirectoryWithoutRemovingIt)
{
  auto request = Fill({{"main", Publish("main")}});
  const auto existing = fills_ / "content-uid.fill";
  fs::create_directories(existing);
  std::ofstream(existing / "sentinel") << "keep";

  const auto filled = broker_.HandleRequest(request);
  EXPECT_EQ(filled.failure().code(), Failure::TRANSACTION_CONFLICT) << filled.DebugString();
  EXPECT_EQ(Contents(existing / "sentinel"), "keep");
  EXPECT_FALSE(fs::exists(published_));
  request.mutable_commit();
  EXPECT_TRUE(broker_.HandleRequest(request).has_failure());
  EXPECT_EQ(Contents(existing / "sentinel"), "keep");
}

TEST_F(BrokerNodeCacheFillTest, DiskQueryFailureRefusesStagedRestoreAdmission)
{
  const auto request = Restore();
  test::ScopedStatvfsHook hook(staging_, 0, EIO);
  const auto response = broker_.HandleRequest(request);
  EXPECT_EQ(response.failure().code(), Failure::INSUFFICIENT_STORAGE) << response.DebugString();
  EXPECT_FALSE(fs::exists(staging_ / "restore/restore"));
  EXPECT_TRUE(fs::is_regular_file(source_ / "image"));
}

TEST_F(BrokerNodeCacheFillTest, ZeroS3SlotsRefuseFillsBeforeEngineIOInBothStartupModes)
{
  for (bool startup : {false, true}) {
    SCOPED_TRACE(startup);
    S3Config config;
    config.active_transactions = 0;
    if (startup) {
      config.store_id = "s3-store";
      config.bucket = "test-bucket";
    }
    Broker broker(staging_, storage_, nullptr, config, kDefaultTransactionLifetime, {}, cache_, storage_, 0);
    auto engine = std::make_unique<NodeCacheS3Engine>();
    const auto* observed = engine.get();
    UseEngine(broker, std::move(engine));
    EXPECT_EQ(broker.HandleRequest(Fill({{"main", S3Publication()}})).failure().code(), Failure::UNAVAILABLE);
    EXPECT_EQ(observed->validations, 0u);
    EXPECT_FALSE(fs::exists(fills_));

    // An existing copy must be reported before slot admission or remote I/O.
    fs::create_directories(published_);
    const auto existing = broker.HandleRequest(Fill({{"main", S3Publication()}}));
    EXPECT_EQ(existing.failure().code(), Failure::NODE_CACHE_COPY_EXISTS);
    EXPECT_EQ(observed->validations, 0u);
    fs::remove(published_);
  }
}

TEST_F(BrokerNodeCacheFillTest, LegacyCheckpointDescriptorSurvivesMetadataCleanupAndFillsTheCache)
{
  const Path store = storage_ / "legacy-claim";
  const Path destination = store / "artifacts/content-uid/containers/main";
  auto checkpoint = RequestFor("legacy-checkpoint");
  auto* prepare = checkpoint.mutable_prepare_staged_checkpoint();
  test::Configure(prepare->mutable_destination(), prepare->mutable_io_engine(), destination);
  const auto prepared = broker_.HandleRequest(checkpoint);
  ASSERT_TRUE(prepared.has_staged_checkpoint_directory()) << prepared.DebugString();
  const Path output(prepared.staged_checkpoint_directory().image_directory());
  const std::string manifest = "artifact:\n  contentUID: content-uid\n  containerName: main\n";
  std::ofstream(output / "manifest.yaml") << manifest;
  std::ofstream(output / "pages.img") << "legacy pages";
  checkpoint.mutable_commit();
  ASSERT_TRUE(broker_.HandleRequest(checkpoint).has_commit_complete());

  auto metadata = RequestFor("legacy-metadata");
  auto* target = metadata.mutable_get_artifact_metadata()->mutable_target();
  target->set_store_id("legacy-store");
  target->mutable_artifact()->set_artifact_uid("content-uid");
  target->mutable_artifact()->set_container_name("main");
  target->mutable_storage()->mutable_filesystem()->set_directory(store.string());
  const auto looked_up = broker_.HandleRequest(metadata);
  ASSERT_TRUE(looked_up.has_get_artifact_metadata_complete()) << looked_up.DebugString();
  const auto& complete = looked_up.get_artifact_metadata_complete();
  const auto artifact = complete.artifact();
  const Path metadata_directory(complete.manifest_directory());
  EXPECT_EQ(artifact.store_id(), "legacy-store");
  EXPECT_EQ(Contents(metadata_directory / "manifest.yaml"), manifest);
  metadata.mutable_abort();
  ASSERT_TRUE(broker_.HandleRequest(metadata).has_abort_complete());
  EXPECT_FALSE(fs::exists(metadata_directory));
  EXPECT_TRUE(fs::is_regular_file(destination / "pages.img"));

  auto fill = Fill({{"main", artifact}});
  const auto staged = broker_.HandleRequest(fill);
  ASSERT_TRUE(staged.has_node_cache_fill_staged()) << staged.DebugString();
  fill.mutable_commit();
  ASSERT_TRUE(broker_.HandleRequest(fill).has_commit_complete());
  EXPECT_EQ(Contents(published_ / "containers/main/manifest.yaml"), manifest);
  EXPECT_EQ(Contents(published_ / "containers/main/pages.img"), "legacy pages");
}

TEST_F(BrokerNodeCacheFillTest, ImportsOfOnePublicationHaveIndependentReadersAndRemoval)
{
  const auto artifact = Publish("main");
  const Path source = filesystem_storage::ArtifactDirectory(artifact).filesystem().directory();
  const std::string manifest = "artifact:\n  contentUID: content-uid\n  containerName: main\n";
  std::ofstream(source / "manifest.yaml") << manifest;
  for (const std::string uid : {"import-b", "import-c"}) {
    auto fill = Fill({{"main", artifact}});
    fill.set_transaction_id("fill-" + uid);
    fill.mutable_fill_node_cache()->set_artifact_uid(uid);
    const auto staged = broker_.HandleRequest(fill);
    ASSERT_TRUE(staged.has_node_cache_fill_staged()) << staged.DebugString();
    fill.mutable_commit();
    ASSERT_TRUE(broker_.HandleRequest(fill).has_commit_complete());
    auto inspect = RequestFor("inspect-" + uid);
    inspect.clear_transaction_id();
    inspect.mutable_inspect_node_cache_copy()->set_artifact_uid(uid);
    const auto result = broker_.HandleRequest(inspect);
    ASSERT_EQ(result.inspect_node_cache_copy_complete().state(), v1::MANAGED) << result.DebugString();
    const auto directory = cache_ / "artifacts" / uid / "containers/main";
    EXPECT_EQ(Contents(directory / "manifest.yaml"), manifest);
    EXPECT_EQ(Contents(directory / "pages.img"), "main");
  }

  auto reader = RequestFor("reader");
  auto* restore = reader.mutable_direct_restore();
  test::Configure(restore->mutable_source(), restore->mutable_io_engine(), cache_ / "artifacts/import-b/containers/main");
  ASSERT_TRUE(broker_.HandleRequest(reader).has_direct_restore_ready());
  auto remove = RequestFor("delete");
  remove.clear_transaction_id();
  remove.mutable_delete_node_cache_copy()->set_artifact_uid("import-b");
  EXPECT_EQ(broker_.HandleRequest(remove).failure().code(), Failure::NODE_CACHE_COPY_IN_USE);
  remove.mutable_delete_node_cache_copy()->set_artifact_uid("import-c");
  ASSERT_TRUE(broker_.HandleRequest(remove).has_delete_node_cache_copy_complete());
  EXPECT_FALSE(fs::exists(cache_ / "artifacts/import-c"));
  EXPECT_EQ(Contents(cache_ / "artifacts/import-b/containers/main/pages.img"), "main");
  reader.mutable_commit();
  ASSERT_TRUE(broker_.HandleRequest(reader).has_commit_complete());
  remove.mutable_delete_node_cache_copy()->set_artifact_uid("import-b");
  EXPECT_TRUE(broker_.HandleRequest(remove).has_delete_node_cache_copy_complete());
  EXPECT_EQ(Contents(source / "manifest.yaml"), manifest);
  EXPECT_EQ(Contents(source / "pages.img"), "main");
}

TEST_F(BrokerNodeCacheFillTest, S3FillAndRestoreShareSlotsInBothStartupModes)
{
  for (bool startup : {false, true}) {
    SCOPED_TRACE(startup);
    S3Config config;
    config.active_transactions = 1;
    if (startup) {
      config.store_id = "s3-store";
      config.bucket = "test-bucket";
    }
    Broker broker(staging_, storage_, nullptr, config, kDefaultTransactionLifetime, {}, cache_, storage_, 1);
    UseEngine(broker, std::make_unique<NodeCacheS3Engine>());
    auto restore = RequestFor("restore-slot");
    *restore.mutable_staged_restore()->mutable_artifact() = S3Publication();
    ASSERT_TRUE(broker.HandleRequest(restore).has_staged_restore_directory());
    auto fill = Fill({{"main", S3Publication()}, {"sidecar", S3Publication()}});
    EXPECT_EQ(broker.HandleRequest(fill).failure().code(), Failure::UNAVAILABLE);
    restore.mutable_abort();
    ASSERT_TRUE(broker.HandleRequest(restore).has_abort_complete());
    ASSERT_TRUE(broker.HandleRequest(fill).has_node_cache_fill_staged());
    restore.set_transaction_id("blocked-restore");
    *restore.mutable_staged_restore()->mutable_artifact() = S3Publication();
    EXPECT_EQ(broker.HandleRequest(restore).failure().code(), Failure::INSUFFICIENT_STORAGE);
    fill.mutable_commit();
    ASSERT_TRUE(broker.HandleRequest(fill).has_commit_complete());
    restore.set_transaction_id("after-commit");
    ASSERT_TRUE(broker.HandleRequest(restore).has_staged_restore_directory());
    restore.mutable_abort();
    ASSERT_TRUE(broker.HandleRequest(restore).has_abort_complete());
    fs::remove_all(published_);
  }
}

TEST_F(BrokerNodeCacheFillTest, ReplayedCommitCannotReleaseAnotherFillsSlot)
{
  Broker broker(staging_, storage_, nullptr, std::nullopt, kDefaultTransactionLifetime, {}, cache_, storage_, 1);
  UseEngine(broker, std::make_unique<NodeCacheS3Engine>());
  auto first = Fill({{"main", S3Publication()}});
  ASSERT_TRUE(broker.HandleRequest(first).has_node_cache_fill_staged());
  first.mutable_commit();
  ASSERT_TRUE(broker.HandleRequest(first).has_commit_complete());

  auto second = Fill({{"main", S3Publication()}});
  second.set_transaction_id("second");
  second.mutable_fill_node_cache()->set_artifact_uid("second-uid");
  ASSERT_TRUE(broker.HandleRequest(second).has_node_cache_fill_staged());
  EXPECT_TRUE(broker.HandleRequest(first).has_commit_complete());
  auto third = Fill({{"main", S3Publication()}});
  third.set_transaction_id("third");
  third.mutable_fill_node_cache()->set_artifact_uid("third-uid");
  EXPECT_EQ(broker.HandleRequest(third).failure().code(), Failure::UNAVAILABLE);
  second.mutable_abort();
  ASSERT_TRUE(broker.HandleRequest(second).has_abort_complete());
  EXPECT_TRUE(broker.HandleRequest(third).has_node_cache_fill_staged());
}

TEST_F(BrokerNodeCacheFillTest, S3FillDoesNotChargeFilesAgainstAFullStagingBudget)
{
  S3Config config;
  config.staging_bytes = 17;
  Broker broker(staging_, storage_, nullptr, config, kDefaultTransactionLifetime, {}, cache_, storage_, 2);
  auto engine = std::make_unique<NodeCacheS3Engine>();
  auto* observed = engine.get();
  UseEngine(broker, std::move(engine));
  auto restore = RequestFor("full-byte-budget");
  *restore.mutable_staged_restore()->mutable_artifact() = S3Publication();
  ASSERT_TRUE(broker.HandleRequest(restore).has_staged_restore_directory());
  auto fill = Fill({{"main", S3Publication()}, {"sidecar", S3Publication()}});
  const auto result = broker.HandleRequest(fill);
  ASSERT_TRUE(result.has_node_cache_fill_staged()) << result.DebugString();
  EXPECT_EQ(result.node_cache_fill_staged().size_bytes(), 34u);
  EXPECT_EQ(observed->scopes, (std::vector<InventoryScope>{InventoryScope::Restore,
      InventoryScope::FullPublication, InventoryScope::FullPublication}));
  fill.mutable_abort();
  ASSERT_TRUE(broker.HandleRequest(fill).has_abort_complete());
}

TEST_F(BrokerNodeCacheFillTest, S3FailureAndPreMkdirRejectionReleaseTheirSlot)
{
  Broker broker(staging_, storage_, nullptr, std::nullopt, kDefaultTransactionLifetime, {}, cache_, storage_, 1);
  UseEngine(broker, std::make_unique<NodeCacheS3Engine>(true));
  auto fill = Fill({{"main", S3Publication()}});
  EXPECT_EQ(broker.HandleRequest(fill).failure().code(), Failure::STORAGE_UNAVAILABLE);
  UseEngine(broker, std::make_unique<NodeCacheS3Engine>());
  fill.set_transaction_id("after-failure");
  fs::create_directories(fills_ / "content-uid.after-failure");
  EXPECT_EQ(broker.HandleRequest(fill).failure().code(), Failure::TRANSACTION_CONFLICT);
  fs::remove_all(fills_ / "content-uid.after-failure");
  ASSERT_TRUE(broker.HandleRequest(fill).has_node_cache_fill_staged());
  fill.mutable_abort();
  ASSERT_TRUE(broker.HandleRequest(fill).has_abort_complete());
  fill.set_transaction_id("after-abort");
  *fill.mutable_fill_node_cache() = Fill({{"main", S3Publication()}}).fill_node_cache();
  ASSERT_TRUE(broker.HandleRequest(fill).has_node_cache_fill_staged());
}

TEST_F(BrokerNodeCacheFillTest, FilesystemFillNeedsNoSlotWithAStartupS3Store)
{
  const auto artifact = Publish("main");
  S3Config config;
  config.store_id = "s3-store";
  config.bucket = "test-bucket";
  config.active_transactions = 0;
  Broker broker(staging_, storage_, nullptr, config, kDefaultTransactionLifetime, {}, cache_, storage_, 0);
  ASSERT_TRUE(broker.HandleRequest(Fill({{"main", artifact}})).has_node_cache_fill_staged());
}

TEST_F(BrokerNodeCacheFillTest, AbortUnderS3LoadCancelsTheFillAndReleasesItsSlot)
{
  Broker broker(staging_, storage_, nullptr, std::nullopt, kDefaultTransactionLifetime, {}, cache_, storage_, 1);
  std::promise<void> started;
  auto start = started.get_future();
  auto engine = std::make_unique<NodeCacheS3Engine>();
  engine->before_copy = [&](Cancellation cancellation) {
    std::mutex mutex;
    std::condition_variable_any stopped;
    std::unique_lock lock(mutex);
    started.set_value();
    stopped.wait_until(lock, cancellation.Token(), Cancellation::Clock::now() + std::chrono::seconds(5), [] { return false; });
    cancellation.ThrowIfCancelled();
  };
  UseEngine(broker, std::move(engine));
  const auto fill = Fill({{"main", S3Publication()}});
  auto pending = std::async(std::launch::async, [&] { return broker.HandleRequest(fill); });
  if (start.wait_for(std::chrono::seconds(1)) != std::future_status::ready) {
    if (pending.wait_for(std::chrono::seconds(0)) != std::future_status::ready) {
      auto cancel = RequestFor(fill.transaction_id());
      cancel.mutable_abort();
      broker.HandleRequest(cancel);
    }
    const auto result = pending.get();
    FAIL() << "fill did not start: " << result.DebugString();
  }
  auto abort = RequestFor(fill.transaction_id());
  abort.mutable_abort();
  const auto aborted = broker.HandleRequest(abort);
  const auto result = pending.get();
  EXPECT_TRUE(aborted.has_abort_complete()) << aborted.DebugString();
  EXPECT_EQ(result.failure().code(), Failure::UNAVAILABLE);
  UseEngine(broker, std::make_unique<NodeCacheS3Engine>());
  auto next = fill;
  next.set_transaction_id("after-cancellation");
  EXPECT_TRUE(broker.HandleRequest(next).has_node_cache_fill_staged());
}
}  // namespace snapshot::pagebroker
