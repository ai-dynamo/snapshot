// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#include <fcntl.h>
#include <gtest/gtest.h>
#include <unistd.h>


#include <algorithm>
#include <atomic>
#include <cerrno>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <string>
#include <system_error>
#include <thread>
#include <vector>

#include "tests/temporary_directory.hpp"
#include "transfer/engine/transfer_engine.hpp"
#include "transfer/filesystem/filesystem_storage.hpp"
#include "transfer/filesystem/origin_publication.hpp"

namespace snapshot::pagebroker {
namespace fs = std::filesystem;

TEST(FilesystemStorageTest, ExclusiveCreationPreservesEveryExistingEntry)
{
  test::TemporaryDirectory root;
  fs::create_directory(root.path() / "directory");
  std::ofstream(root.path() / "directory/marker") << "keep";
  std::ofstream(root.path() / "file") << "keep";
  fs::create_directory_symlink(root.path() / "directory", root.path() / "live");
  fs::create_directory_symlink(root.path() / "missing", root.path() / "dangling");
  for (const auto* name : {"directory", "file", "live", "dangling"}) {
    SCOPED_TRACE(name);
    const auto path = root.path() / name;
    const auto before = fs::symlink_status(path);
    try {
      filesystem_storage::CreateDirectoryExclusive(path, fs::perms::owner_all);
      FAIL() << "existing entry was accepted";
    }
    catch (const TransferError& error) {
      EXPECT_EQ(error.code, Failure::TRANSACTION_CONFLICT);
    }
    EXPECT_EQ(fs::symlink_status(path).type(), before.type());
    EXPECT_EQ(fs::symlink_status(path).permissions(), before.permissions());
  }
  EXPECT_EQ(fs::file_size(root.path() / "directory/marker"), 4u);
  EXPECT_EQ(fs::file_size(root.path() / "file"), 4u);
  EXPECT_EQ(fs::read_symlink(root.path() / "live"), root.path() / "directory");
  EXPECT_EQ(fs::read_symlink(root.path() / "dangling"), root.path() / "missing");
  EXPECT_FALSE(fs::exists(root.path() / "missing"));
}

TEST(FilesystemStorageTest, ExclusiveCreationRespectsRequestedPermissionsAndUmask)
{
  for (const auto permissions : {fs::perms::all, fs::perms::owner_all}) {
    SCOPED_TRACE(static_cast<unsigned>(permissions));
    test::TemporaryDirectory root;
    fs::create_directory(root.path() / "reference");
    const auto expected = fs::status(root.path() / "reference").permissions() & permissions;
    filesystem_storage::CreateDirectoryExclusive(root.path() / "created", permissions);
    EXPECT_TRUE(fs::is_directory(root.path() / "created"));
    EXPECT_EQ(fs::status(root.path() / "created").permissions() & fs::perms::all, expected);
  }
}

TEST(FilesystemStorageTest, ExclusiveCreationPreservesNonConflictErrors)
{
  test::TemporaryDirectory root;
  try {
    filesystem_storage::CreateDirectoryExclusive(root.path() / "missing/child", fs::perms::all);
    FAIL() << "missing parent was accepted";
  }
  catch (const std::system_error& error) {
    EXPECT_EQ(error.code(), std::errc::no_such_file_or_directory);
    EXPECT_EQ(TransferFailureCode(error), Failure::STORAGE_ERROR);
  }
  EXPECT_FALSE(fs::exists(root.path() / "missing"));
}

TEST(FilesystemStorageTest, AppliesOnlyKnownRestorePermissions)
{
  for (bool known : {false, true}) {
    SCOPED_TRACE(known);
    test::TemporaryDirectory root;
    const auto source = root.path() / "source";
    const auto destination = root.path() / "restored";
    std::ofstream(source) << "image";
    const auto file_mode = fs::perms::owner_read | fs::perms::owner_write;
    fs::permissions(source, file_mode);
    fs::create_directory(destination);
    fs::permissions(destination, fs::perms::owner_all);
    fs::create_directory(root.path() / "reference");
    const auto created_mode = fs::status(root.path() / "reference").permissions();

    CheckpointInventory inventory;
    inventory.directories.push_back(CheckpointDirectory{"nested"});
    inventory.files.push_back(CheckpointFile{source.string(), "nested/image", 5});
    const auto root_mode = fs::perms::owner_all | fs::perms::group_read | fs::perms::group_exec;
    if (known) {
      inventory.root_permissions = root_mode;
      inventory.directories.front().permissions = fs::perms::owner_all;
      inventory.files.front().permissions = fs::perms::owner_read;
    }

    filesystem_storage::StageRestore(inventory, destination, {});
    EXPECT_EQ(fs::status(destination).permissions(), known ? root_mode : fs::perms::owner_all);
    EXPECT_EQ(fs::status(destination / "nested").permissions(), known ? fs::perms::owner_all : created_mode);
    EXPECT_EQ(fs::status(destination / "nested/image").permissions(), known ? fs::perms::owner_read : file_mode);
    EXPECT_EQ(fs::file_size(destination / "nested/image"), 5u);
  }
}

namespace {
StorageBackend
Publication(const Path& store, const std::string& uid = "content-1", const std::string& container = "main")
{
  StorageBackend destination;
  destination.mutable_filesystem()->set_directory((store / "artifacts" / uid / "containers" / container).string());
  return destination;
}

std::string
Contents(const Path& path)
{
  std::ifstream input(path, std::ios::binary);
  return std::string(std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>());
}
}  // namespace

TEST(FilesystemStorageTest, WritesTheOriginRecordBesideTheContainers)
{
  test::TemporaryDirectory root;
  const auto store = root.path() / "claim";
  fs::create_directories(store);
  filesystem_storage::WriteOriginIfAbsent(Publication(store), root.path(), "{\"version\":1}");
  const auto origin = store / "artifacts/content-1/.origin";
  EXPECT_EQ(Contents(origin), "{\"version\":1}");
  EXPECT_TRUE(fs::is_regular_file(origin));
  EXPECT_EQ(fs::status(origin).permissions() & (fs::perms::others_write | fs::perms::group_write | fs::perms::owner_exec),
            fs::perms::none);
  // No private name stays behind, and the publication directory is not created.
  EXPECT_EQ(std::distance(fs::directory_iterator(store / "artifacts/content-1"), fs::directory_iterator()), 1);
  EXPECT_FALSE(fs::exists(store / "artifacts/content-1/containers"));
}

TEST(FilesystemStorageTest, NeverChangesAnExistingOriginRecord)
{
  test::TemporaryDirectory root;
  const auto store = root.path() / "claim";
  filesystem_storage::WriteOriginIfAbsent(Publication(store), root.path(), "first");
  filesystem_storage::WriteOriginIfAbsent(Publication(store), root.path(), "second");
  filesystem_storage::WriteOriginIfAbsent(Publication(store, "content-1", "sidecar"), root.path(), "third");
  EXPECT_EQ(Contents(store / "artifacts/content-1/.origin"), "first");
}

TEST(FilesystemStorageTest, PublishesACompleteOriginRecordWithoutHardLinks)
{
  test::TemporaryDirectory root;
  std::ofstream(root.path() / ".origin.tmp") << "complete record";
  const int fd = open(root.path().c_str(), O_RDONLY | O_DIRECTORY);
  ASSERT_GE(fd, 0);
  filesystem_storage::PublishOriginWithoutLink(fd, ".origin.tmp");
  EXPECT_EQ(Contents(root.path() / ".origin"), "complete record");
  EXPECT_FALSE(fs::exists(root.path() / ".origin.tmp"));

  std::ofstream(root.path() / ".origin.tmp") << "other record";
  filesystem_storage::PublishOriginWithoutLink(fd, ".origin.tmp");
  EXPECT_EQ(Contents(root.path() / ".origin"), "complete record");
  EXPECT_FALSE(fs::exists(root.path() / ".origin.tmp"));
  close(fd);
}

TEST(FilesystemStorageTest, FailsClosedWhenNoAtomicPublicationKeepsAnExistingFile)
{
  test::TemporaryDirectory root;
  std::ofstream(root.path() / ".origin.tmp") << "record";
  const int fd = open(root.path().c_str(), O_RDONLY | O_DIRECTORY);
  ASSERT_GE(fd, 0);
  for (const int error : {EINVAL, ENOSYS, ENOTSUP, EOPNOTSUPP}) {
    std::ofstream(root.path() / ".origin.tmp") << "record";
    static int unsupported;
    unsupported = error;
    EXPECT_THROW(
        filesystem_storage::PublishOriginWithoutLink(
            fd, ".origin.tmp",
            [](int, const char*, const char*) {
              errno = unsupported;
              return -1;
            }),
        std::system_error);
    EXPECT_FALSE(fs::exists(root.path() / ".origin"));
    EXPECT_FALSE(fs::exists(root.path() / ".origin.tmp"));
  }
  close(fd);
}

TEST(FilesystemStorageTest, ConcurrentWritersPublishExactlyOneWholeOriginRecord)
{
  constexpr int kWriters = 8;
  constexpr int kRounds = 200;
  test::TemporaryDirectory root;
  const auto store = root.path() / "claim";
  for (int round = 0; round < kRounds; ++round) {
    const std::string uid = "content-" + std::to_string(round);
    std::vector<std::string> records;
    for (int writer = 0; writer < kWriters; ++writer)
      records.push_back(std::string(4096 + writer, static_cast<char>('a' + writer)));
    std::atomic<bool> go{false};
    std::vector<std::thread> threads;
    for (int writer = 0; writer < kWriters; ++writer) {
      threads.emplace_back([&, writer] {
        while (!go.load()) {
        }
        filesystem_storage::WriteOriginIfAbsent(Publication(store, uid), root.path(), records[writer]);
      });
    }
    go = true;
    for (auto& thread : threads)
      thread.join();
    const auto origin = store / "artifacts" / uid / ".origin";
    EXPECT_NE(std::find(records.begin(), records.end(), Contents(origin)), records.end());
    EXPECT_EQ(std::distance(fs::directory_iterator(origin.parent_path()), fs::directory_iterator()), 1);
  }
}

TEST(FilesystemStorageTest, ConcurrentRenamePublishersNeverReplaceTheOriginRecord)
{
  constexpr int kWriters = 8;
  constexpr int kRounds = 200;
  test::TemporaryDirectory root;
  const int fd = open(root.path().c_str(), O_RDONLY | O_DIRECTORY);
  ASSERT_GE(fd, 0);
  for (int round = 0; round < kRounds; ++round) {
    std::vector<std::string> records;
    for (int writer = 0; writer < kWriters; ++writer) {
      records.push_back(std::string(4096 + writer, static_cast<char>('a' + writer)));
      std::ofstream(root.path() / (".origin.tmp" + std::to_string(writer))) << records.back();
    }
    std::atomic<bool> go{false};
    std::vector<std::thread> threads;
    for (int writer = 0; writer < kWriters; ++writer) {
      threads.emplace_back([&, writer] {
        while (!go.load()) {
        }
        filesystem_storage::PublishOriginWithoutLink(fd, (".origin.tmp" + std::to_string(writer)).c_str());
      });
    }
    go = true;
    for (auto& thread : threads)
      thread.join();
    const std::string winner = Contents(root.path() / ".origin");
    EXPECT_NE(std::find(records.begin(), records.end(), winner), records.end());
    EXPECT_EQ(std::distance(fs::directory_iterator(root.path()), fs::directory_iterator()), 1);
    fs::remove(root.path() / ".origin");
  }
  close(fd);
}

TEST(FilesystemStorageTest, KeepsAnExistingOriginThatIsNotARegularFile)
{
  test::TemporaryDirectory root;
  const auto store = root.path() / "claim";
  fs::create_directories(store / "artifacts/content-1");
  fs::create_symlink(root.path() / "elsewhere", store / "artifacts/content-1/.origin");
  filesystem_storage::WriteOriginIfAbsent(Publication(store), root.path(), "record");
  EXPECT_TRUE(fs::is_symlink(store / "artifacts/content-1/.origin"));
  EXPECT_FALSE(fs::exists(root.path() / "elsewhere"));
}

TEST(FilesystemStorageTest, WritesNothingForAnEmptyOriginRecord)
{
  test::TemporaryDirectory root;
  const auto store = root.path() / "claim";
  filesystem_storage::WriteOriginIfAbsent(Publication(store), root.path(), "");
  EXPECT_FALSE(fs::exists(store));
}

TEST(FilesystemStorageTest, RefusesAnOriginOutsideTheArtifactLayoutOrBehindALink)
{
  test::TemporaryDirectory root;
  const auto store = root.path() / "claim";
  fs::create_directories(store);
  StorageBackend elsewhere;
  elsewhere.mutable_filesystem()->set_directory((store / "other/content-1/containers/main").string());
  EXPECT_THROW(filesystem_storage::WriteOriginIfAbsent(elsewhere, root.path(), "record"), std::invalid_argument);
  elsewhere.mutable_filesystem()->set_directory((root.path().parent_path() / "outside/artifacts/u/containers/main").string());
  EXPECT_THROW(filesystem_storage::WriteOriginIfAbsent(elsewhere, root.path(), "record"), std::invalid_argument);
  fs::create_directories(root.path() / "target");
  fs::create_directory_symlink(root.path() / "target", store / "artifacts");
  EXPECT_THROW(filesystem_storage::WriteOriginIfAbsent(Publication(store), root.path(), "record"), std::invalid_argument);
  EXPECT_TRUE(fs::is_empty(root.path() / "target"));
}
}  // namespace snapshot::pagebroker
