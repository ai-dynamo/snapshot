// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <filesystem>
#include <fstream>
#include <future>
#include <iterator>
#include <string>
#include <system_error>
#include <vector>

#include "tests/file_contents.hpp"
#include "tests/temporary_directory.hpp"
#include "transfer/engine/transfer_engine.hpp"
#include "transfer/filesystem/filesystem_storage.hpp"

namespace snapshot::pagebroker {
using test::Contents;
namespace fs = std::filesystem;

TEST(FilesystemStorageTest, OnlyEnsureDirectoryAcceptsAnExistingRealDirectory)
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
    if (fs::is_directory(before)) {
      EXPECT_NO_THROW(filesystem_storage::EnsureDirectory(path, fs::perms::owner_read));
    } else {
      try {
        filesystem_storage::EnsureDirectory(path, fs::perms::owner_all);
        FAIL() << "non-directory entry was accepted";
      }
      catch (const TransferError& error) {
        EXPECT_EQ(error.code, Failure::STORAGE_ERROR);
      }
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

TEST(FilesystemStorageTest, DirectoryCreationRespectsRequestedPermissionsAndUmask)
{
  for (const auto permissions : {fs::perms::all, fs::perms::owner_all}) {
    SCOPED_TRACE(static_cast<unsigned>(permissions));
    test::TemporaryDirectory root;
    fs::create_directory(root.path() / "reference");
    const auto expected = fs::status(root.path() / "reference").permissions() & permissions;
    filesystem_storage::CreateDirectoryExclusive(root.path() / "created", permissions);
    filesystem_storage::EnsureDirectory(root.path() / "ensured", permissions);
    EXPECT_TRUE(fs::is_directory(root.path() / "ensured"));
    EXPECT_EQ(fs::status(root.path() / "ensured").permissions() & fs::perms::all, expected);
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
    const auto file_mode = fs::perms::owner_read | fs::perms::owner_write | fs::perms::group_read;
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
}  // namespace

TEST(FilesystemStorageTest, StagingCopiesOnlyThePreparedFilesForEachScope)
{
  test::TemporaryDirectory root;
  const auto publication = Publication(root.path());
  const Path source = publication.filesystem().directory();
  fs::create_directories(source / "gpu");
  std::ofstream(source / "manifest.yaml") << "manifest";
  std::ofstream(source / "gpu/memory") << "gpu data";
  std::ofstream(source / "cpu.img") << "cpu data";

  for (const auto scope : {InventoryScope::Manifest, InventoryScope::Restore, InventoryScope::FullPublication}) {
    SCOPED_TRACE(static_cast<int>(scope));
    const bool cpu = scope != InventoryScope::Manifest;
    const bool gpu = scope == InventoryScope::FullPublication;
    const auto prepared = filesystem_storage::PrepareRestore(publication, root.path(), TransferMode::Staged, {}, scope);
    EXPECT_EQ(prepared.inventory.size_bytes(), 8u + (cpu ? 8u : 0u) + (gpu ? 8u : 0u));
    std::ofstream(source / "late") << "new file";
    const auto destination = root.path() / "copy";
    filesystem_storage::StageRestore(prepared.inventory, destination);
    EXPECT_EQ(Contents(destination / "manifest.yaml"), "manifest");
    EXPECT_EQ(fs::exists(destination / "cpu.img"), cpu);
    EXPECT_EQ(fs::exists(destination / "gpu"), gpu);
    if (gpu) {
      EXPECT_EQ(Contents(destination / "gpu/memory"), "gpu data");
    }
    EXPECT_FALSE(fs::exists(destination / "late"));
    fs::remove(source / "late");
    fs::remove_all(destination);
  }
}

TEST(FilesystemStorageTest, DirectRestoreOpensTheSourceWithoutScanningIt)
{
  test::TemporaryDirectory root;
  const auto publication = Publication(root.path());
  const Path source = publication.filesystem().directory();
  fs::create_directories(source);
  fs::create_symlink("missing", source / "link");
  const auto direct = filesystem_storage::PrepareRestore(publication, root.path(), TransferMode::Direct);
  EXPECT_GE(direct.source.get(), 0);
  EXPECT_TRUE(direct.inventory.files.empty());
  EXPECT_TRUE(direct.inventory.directories.empty());
  EXPECT_THROW(filesystem_storage::PrepareRestore(publication, root.path(), TransferMode::Staged), std::invalid_argument);
}

TEST(FilesystemStorageTest, CopiesPublicationContentsAndModes)
{
  test::TemporaryDirectory root;
  const auto source = root.path() / "source";
  const auto destination = root.path() / "copy";
  fs::create_directories(source / "gpu");
  std::ofstream(source / "gpu/memory") << "gpu data";

  const auto root_mode = fs::perms::owner_all | fs::perms::group_exec;
  const auto directory_mode = fs::perms::owner_read | fs::perms::owner_exec;
  const auto file_mode = fs::perms::owner_read | fs::perms::group_read;
  fs::permissions(source, root_mode);
  fs::permissions(source / "gpu", directory_mode);
  fs::permissions(source / "gpu/memory", file_mode);

  const auto inventory = filesystem_storage::BuildCheckpointInventory(source);
  filesystem_storage::StageRestore(inventory, destination);

  EXPECT_EQ(Contents(destination / "gpu/memory"), "gpu data");
  EXPECT_EQ(fs::status(destination).permissions(), root_mode);
  EXPECT_EQ(fs::status(destination / "gpu").permissions(), directory_mode);
  EXPECT_EQ(fs::status(destination / "gpu/memory").permissions(), file_mode);
}

TEST(FilesystemStorageTest, CopyCancelledBeforeStartCreatesNoFiles)
{
  test::TemporaryDirectory root;
  const auto source = root.path() / "source";
  const auto destination = root.path() / "copy";
  fs::create_directory(source);
  std::ofstream(source / "cpu.img") << "cpu data";
  const auto inventory = filesystem_storage::BuildCheckpointInventory(source);
  Cancellation cancellation;
  cancellation.Cancel();

  EXPECT_THROW(filesystem_storage::StageRestore(inventory, destination, cancellation), CancellationError);
  EXPECT_FALSE(fs::exists(destination));
}

TEST(FilesystemStorageTest, RenameWithoutOverwriteKeepsExistingDestination)
{
  test::TemporaryDirectory root;
  const auto source = root.path() / "source";
  const auto destination = root.path() / "published";
  fs::create_directory(source);
  fs::create_directory(destination);
  std::ofstream(source / "image") << "new";

  // A plain rename would replace the empty destination directory.
  try {
    filesystem_storage::RenameWithoutOverwrite(source, destination);
    FAIL() << "existing destination was replaced";
  }
  catch (const TransferError& error) {
    EXPECT_EQ(error.code, Failure::TRANSACTION_CONFLICT);
  }
  EXPECT_EQ(Contents(source / "image"), "new");
  EXPECT_TRUE(fs::is_empty(destination));
}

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

// Writers of one artifact directory may overlap. The record must be whole, and
// no private name may stay behind.
TEST(FilesystemStorageTest, ConcurrentWritersLeaveOneWholeOriginRecord)
{
  constexpr int kWriters = 8;
  test::TemporaryDirectory root;
  const auto store = root.path() / "claim";
  std::vector<std::string> records;
  for (int writer = 0; writer < kWriters; ++writer)
    records.push_back(std::string(4096 + writer, static_cast<char>('a' + writer)));
  std::atomic<bool> go{false};
  std::vector<std::future<void>> writers;
  for (int writer = 0; writer < kWriters; ++writer) {
    writers.push_back(std::async(std::launch::async, [&, writer] {
      while (!go.load()) {
      }
      filesystem_storage::WriteOriginIfAbsent(Publication(store), root.path(), records[writer]);
    }));
  }
  go = true;
  // Every writer is joined, and a failure is reported from this thread.
  for (int writer = 0; writer < kWriters; ++writer)
    EXPECT_NO_THROW(writers[writer].get()) << "writer " << writer;
  const auto origin = store / "artifacts/content-1/.origin";
  EXPECT_NE(std::find(records.begin(), records.end(), Contents(origin)), records.end());
  EXPECT_EQ(std::distance(fs::directory_iterator(origin.parent_path()), fs::directory_iterator()), 1);
}

// Cleanup reads only a regular file, so a checkpoint must not publish beside another entry.
TEST(FilesystemStorageTest, FailsWhenTheExistingOriginIsNotARegularFile)
{
  test::TemporaryDirectory root;
  const auto store = root.path() / "claim";
  const auto origin = store / "artifacts/content-1/.origin";
  fs::create_directories(origin.parent_path());
  fs::create_symlink(root.path() / "elsewhere", origin);
  EXPECT_THROW(filesystem_storage::WriteOriginIfAbsent(Publication(store), root.path(), "record"), TransferError);
  EXPECT_TRUE(fs::is_symlink(origin));
  EXPECT_FALSE(fs::exists(root.path() / "elsewhere"));

  fs::remove(origin);
  fs::create_directory(origin);
  EXPECT_THROW(filesystem_storage::WriteOriginIfAbsent(Publication(store), root.path(), "record"), TransferError);
  EXPECT_TRUE(fs::is_directory(origin));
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
TEST(FilesystemStorageTest, CopyRejectsANonRegularSourceAfterInventory)
{
  test::TemporaryDirectory root;
  const auto source = root.path() / "source";
  fs::create_directory(source);
  std::ofstream(source / "image") << "data";
  const auto inventory = filesystem_storage::BuildCheckpointInventory(source);
  fs::remove(source / "image");
  fs::create_directory(source / "image");
  try {
    filesystem_storage::StageRestore(inventory, root.path() / "copy");
    FAIL() << "accepted a directory in place of a file";
  }
  catch (const TransferError& error) {
    EXPECT_EQ(error.code, Failure::ARTIFACT_CORRUPT);
  }
}

TEST(FilesystemStorageTest, CopyPreservesSourceOpenErrors)
{
  test::TemporaryDirectory root;
  const auto source = root.path() / "source";
  fs::create_directory(source);
  std::ofstream(source / "image") << "data";
  const auto inventory = filesystem_storage::BuildCheckpointInventory(source);
  fs::remove(source / "image");
  try {
    filesystem_storage::StageRestore(inventory, root.path() / "copy");
    FAIL() << "accepted a missing source file";
  }
  catch (const std::system_error& error) {
    EXPECT_EQ(error.code(), std::errc::no_such_file_or_directory);
  }
}
}
