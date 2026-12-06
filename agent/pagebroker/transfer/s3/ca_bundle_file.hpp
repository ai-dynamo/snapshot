// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <filesystem>
#include <mutex>
#include <set>
#include <string>
#include <string_view>
#include <vector>

namespace snapshot::pagebroker {
// Parses and normalizes CERTIFICATE blocks. Refuses empty or malformed PEM
// and request bundles larger than 256 KiB with std::invalid_argument.
std::vector<std::string> ParseCaBundle(std::string_view pem);

// Owns the CA file shared by all S3 stores until process shutdown.
class CaBundleFile {
 public:
  // Copies startup trust verbatim; scans certificate blocks only to deduplicate
  // later requests. Text outside certificate blocks is preserved.
  explicit CaBundleFile(const std::filesystem::path& initial_file);
  ~CaBundleFile() noexcept;

  const std::string& path() const { return path_; }

  // Atomically adds new certificates. Invalid input or a file larger than
  // 4 MiB throws std::invalid_argument; write errors throw std::runtime_error.
  // On failure the published file and remembered certificates are unchanged.
  void Add(std::string_view pem);

 private:
  void Write(const std::string& content) const;

  std::filesystem::path directory_;
  std::string path_;
  std::mutex mutex_;
  std::set<std::string> certificates_;
  std::string content_;
};
}  // namespace snapshot::pagebroker
