// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#include "transfer/s3/ca_bundle_file.hpp"
#include "tests/temporary_directory.hpp"

#include <gtest/gtest.h>
#include <sys/stat.h>

#include <algorithm>
#include <fstream>
#include <iterator>
#include <stdexcept>
#include <thread>

namespace snapshot::pagebroker {
namespace {
constexpr char kFirst[] = "-----BEGIN CERTIFICATE-----\nQUJD\n-----END CERTIFICATE-----\n";
constexpr char kSecond[] = "-----BEGIN CERTIFICATE-----\nREVG\n-----END CERTIFICATE-----\n";

std::string Read(const std::filesystem::path& path)
{
  std::ifstream input(path, std::ios::binary);
  return {std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>()};
}

TEST(CaBundleParserTest, NormalizesCertificates)
{
  EXPECT_EQ(ParseCaBundle(kFirst), std::vector<std::string>{kFirst});
  EXPECT_EQ(ParseCaBundle(std::string(kFirst) + kSecond), (std::vector<std::string>{kFirst, kSecond}));
  EXPECT_EQ(ParseCaBundle(" \n-----BEGIN CERTIFICATE-----\r\nQU\r\nJD\n-----END CERTIFICATE-----  "),
      std::vector<std::string>{kFirst});
  const std::string long_certificate = "-----BEGIN CERTIFICATE-----\n" + std::string(80, 'A') +
      "\n-----END CERTIFICATE-----\n";
  EXPECT_EQ(ParseCaBundle(long_certificate).front(),
      "-----BEGIN CERTIFICATE-----\n" + std::string(64, 'A') + "\n" + std::string(16, 'A') +
      "\n-----END CERTIFICATE-----\n");
}

TEST(CaBundleParserTest, RefusesInvalidInput)
{
  for (const auto* input : {"", " \n", "-----BEGIN PRIVATE KEY-----\nQUJD\n-----END PRIVATE KEY-----",
      "-----BEGIN CERTIFICATE-----\nQUJD", "-----BEGIN CERTIFICATE-----\nQ!JD\n-----END CERTIFICATE-----",
      "-----BEGIN CERTIFICATE-----\n====\n-----END CERTIFICATE-----",
      "-----BEGIN CERTIFICATE-----\nQU JD\n-----END CERTIFICATE-----"})
    EXPECT_THROW(ParseCaBundle(input), std::invalid_argument);
  EXPECT_THROW(ParseCaBundle(std::string(kFirst) + "unexpected" + kSecond), std::invalid_argument);
  EXPECT_THROW(ParseCaBundle(std::string(256 * 1024 + 1, 'A')), std::invalid_argument);
}

class CaBundleFileTest : public ::testing::Test {
 protected:
  std::filesystem::path Initial(std::string_view content = kFirst)
  {
    auto path = root_.path() / "initial.pem";
    std::ofstream(path) << content;
    return path;
  }
  test::TemporaryDirectory root_;
};

TEST_F(CaBundleFileTest, CopiesInitialFileAndProtectsDirectory)
{
  const auto initial = Initial();
  CaBundleFile bundle(initial);
  EXPECT_EQ(Read(bundle.path()), Read(initial));
  EXPECT_NE(bundle.path(), initial);
  struct stat info{};
  ASSERT_EQ(stat(bundle.path().c_str(), &info), 0);
  EXPECT_EQ(info.st_mode & 0777, 0644U);
  ASSERT_EQ(stat(std::filesystem::path(bundle.path()).parent_path().c_str(), &info), 0);
  EXPECT_EQ(info.st_mode & 0777, 0700U);
}

TEST_F(CaBundleFileTest, HandlesEmptyAndMissingInitialFile)
{
  CaBundleFile empty({});
  EXPECT_TRUE(Read(empty.path()).empty());
  EXPECT_THROW(CaBundleFile{root_.path() / "missing"}, std::invalid_argument);
  CaBundleFile empty_file(Initial(""));
  EXPECT_TRUE(Read(empty_file.path()).empty());
}

TEST_F(CaBundleFileTest, PreservesCommentedInitialBundleAndDeduplicatesCertificates)
{
  const std::string initial =
      "# Configured trust\r\nBag Attributes\r\n"
      "-----BEGIN CERTIFICATE-----\r\nQU\r\nJD\r\n-----END CERTIFICATE-----\r\n"
      "# Trailing comment without a newline";
  CaBundleFile bundle(Initial(initial));
  EXPECT_EQ(Read(bundle.path()), initial);
  bundle.Add(kFirst);
  EXPECT_EQ(Read(bundle.path()), initial);
  bundle.Add(kSecond);
  EXPECT_EQ(Read(bundle.path()), initial + "\n" + kSecond);
  EXPECT_THROW(bundle.Add(initial), std::invalid_argument);
  EXPECT_EQ(Read(bundle.path()), initial + "\n" + kSecond);
}

TEST_F(CaBundleFileTest, PreservesUnrecognizedStartupText)
{
  const std::string initial =
      "Other startup text\n-----BEGIN CERTIFICATE-----\nnot!base64\n-----END CERTIFICATE-----\n";
  CaBundleFile bundle(Initial(initial));
  EXPECT_EQ(Read(bundle.path()), initial);
  bundle.Add(kFirst);
  EXPECT_EQ(Read(bundle.path()), initial + kFirst);
}

TEST_F(CaBundleFileTest, AddsOnlyNewCertificatesAndPreservesOldOnInvalidInput)
{
  CaBundleFile bundle(Initial());
  bundle.Add(kSecond);
  EXPECT_EQ(Read(bundle.path()), std::string(kFirst) + kSecond);
  bundle.Add("-----BEGIN CERTIFICATE-----\nRE\nVG\n-----END CERTIFICATE-----");
  EXPECT_EQ(Read(bundle.path()), std::string(kFirst) + kSecond);
  EXPECT_THROW(bundle.Add("invalid"), std::invalid_argument);
  EXPECT_EQ(Read(bundle.path()), std::string(kFirst) + kSecond);
}

TEST_F(CaBundleFileTest, EnforcesFileLimitAndAllowsLargeInitialBundle)
{
  // Each certificate is below the request limit; the startup bundle is not.
  const std::string body(120 * 1024, 'A');
  const auto certificate = [&](int i) {
    return "-----BEGIN CERTIFICATE-----\n" + body + std::string(i, 'B') + "\n-----END CERTIFICATE-----\n";
  };
  CaBundleFile bundle(Initial(certificate(0) + certificate(1) + certificate(2)));
  int i = 3;
  while (Read(bundle.path()).size() + ParseCaBundle(certificate(i)).front().size() <= 4 * 1024 * 1024)
    bundle.Add(certificate(i++));
  const auto before = Read(bundle.path());
  EXPECT_THROW(bundle.Add(certificate(i)), std::invalid_argument);
  EXPECT_EQ(Read(bundle.path()), before);
  EXPECT_THROW(CaBundleFile{Initial(std::string(4 * 1024 * 1024 + 1, 'A'))}, std::invalid_argument);
}

TEST_F(CaBundleFileTest, ConcurrentAdditionsLoseNoCertificates)
{
  CaBundleFile bundle({});
  std::vector<std::thread> threads;
  for (int i = 1; i <= 24; ++i) {
    threads.emplace_back([&, i] {
      bundle.Add("-----BEGIN CERTIFICATE-----\n" + std::string(i, 'A') + "\n-----END CERTIFICATE-----\n");
    });
  }
  for (auto& thread : threads)
    thread.join();
  const auto parsed = ParseCaBundle(Read(bundle.path()));
  EXPECT_EQ(parsed.size(), 24U);
  for (int i = 1; i <= 24; ++i)
    EXPECT_NE(std::find(parsed.begin(), parsed.end(),
        "-----BEGIN CERTIFICATE-----\n" + std::string(i, 'A') + "\n-----END CERTIFICATE-----\n"), parsed.end());
}

TEST_F(CaBundleFileTest, FailedRenamePreservesFileAndRememberedCertificates)
{
  CaBundleFile bundle(Initial());
  const std::filesystem::path path(bundle.path());
  const auto saved = path.parent_path() / "saved.pem";
  std::filesystem::rename(path, saved);
  // Force rename failure even when the test runs as root.
  std::filesystem::create_directory(path);
  EXPECT_THROW(bundle.Add(kSecond), std::runtime_error);
  EXPECT_EQ(Read(saved), kFirst);
  EXPECT_FALSE(std::filesystem::exists(path.parent_path() / "ca-bundle.pem.tmp"));
  std::filesystem::remove(path);
  std::filesystem::rename(saved, path);
  bundle.Add(kSecond);
  EXPECT_EQ(Read(path), std::string(kFirst) + kSecond);
}

TEST_F(CaBundleFileTest, DuplicateDoesNotWriteAndDestructorCleansUp)
{
  std::filesystem::path path;
  {
    CaBundleFile bundle(Initial());
    path = bundle.path();
    const auto timestamp = std::filesystem::last_write_time(path);
    bundle.Add(kFirst);
    EXPECT_EQ(std::filesystem::last_write_time(path), timestamp);
  }
  EXPECT_FALSE(std::filesystem::exists(path));
  EXPECT_FALSE(std::filesystem::exists(path.parent_path()));
}
}  // namespace
}  // namespace snapshot::pagebroker
