// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#include "ca_bundle_file.hpp"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>
#include <cctype>
#include <cstdlib>
#include <fstream>
#include <stdexcept>
#include <utility>

namespace snapshot::pagebroker {
namespace {
constexpr char kBeginCertificate[] = "-----BEGIN CERTIFICATE-----";
constexpr char kEndCertificate[] = "-----END CERTIFICATE-----";
constexpr char kDirectoryTemplate[] = "pagebroker-ca-XXXXXX";
constexpr char kBundleFileName[] = "ca-bundle.pem";
constexpr char kTemporaryFileName[] = "ca-bundle.pem.tmp";
// Byte limits bound one request's PEM input and the entire shared file.
constexpr std::size_t kMaxRequestCaBundleBytes = 256 * 1024;
constexpr std::size_t kMaxCaBundleFileBytes = 4 * 1024 * 1024;

std::vector<std::string>
Parse(std::string_view pem, std::size_t limit)
{
  if (pem.empty() || pem.size() > limit)
    throw std::invalid_argument("invalid CA bundle size");
  std::vector<std::string> certificates;
  while (!pem.empty()) {
    if (std::isspace(static_cast<unsigned char>(pem.front()))) {
      pem.remove_prefix(1);
      continue;
    }
    if (!pem.starts_with(kBeginCertificate))
      throw std::invalid_argument("CA bundle requires CERTIFICATE blocks");
    pem.remove_prefix(std::string_view(kBeginCertificate).size());
    const auto end = pem.find(kEndCertificate);
    if (end == std::string_view::npos)
      throw std::invalid_argument("incomplete CA certificate");
    std::string base64;
    bool has_base64 = false;
    for (const char c : pem.substr(0, end)) {
      const bool digit = (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') ||
                         (c >= '0' && c <= '9') || c == '+' || c == '/';
      if (digit || c == '=') {
        base64 += c;
        has_base64 |= digit;
      } else if (c != '\r' && c != '\n') {
        throw std::invalid_argument("invalid CA certificate encoding");
      }
    }
    if (!has_base64)
      throw std::invalid_argument("empty CA certificate");
    std::string certificate = std::string(kBeginCertificate) + '\n';
    for (std::size_t offset = 0; offset < base64.size(); offset += 64)
      certificate.append(base64, offset, 64).append(1, '\n');
    certificate.append(kEndCertificate).append(1, '\n');
    certificates.push_back(std::move(certificate));
    pem.remove_prefix(end + std::string_view(kEndCertificate).size());
  }
  if (certificates.empty())
    throw std::invalid_argument("empty CA bundle");
  return certificates;
}
// Startup trust is copied verbatim. Only recognizable certificates contribute
// to deduplication; comments, other PEM blocks, and malformed blocks stay intact.
std::set<std::string>
CollectInitialCertificates(std::string_view pem)
{
  std::set<std::string> certificates;
  while (true) {
    const auto begin = pem.find(kBeginCertificate);
    if (begin == std::string_view::npos)
      break;
    pem.remove_prefix(begin);
    const auto end = pem.find(kEndCertificate);
    if (end == std::string_view::npos)
      break;
    const auto length = end + std::string_view(kEndCertificate).size();
    try {
      for (auto& certificate : Parse(pem.substr(0, length), kMaxCaBundleFileBytes))
        certificates.insert(std::move(certificate));
    } catch (const std::invalid_argument&) {
      // A block that cannot be normalized must not reject existing startup trust.
    }
    pem.remove_prefix(std::string_view(kBeginCertificate).size());
  }
  return certificates;
}
}  // namespace

std::vector<std::string>
ParseCaBundle(std::string_view pem)
{
  return Parse(pem, kMaxRequestCaBundleBytes);
}

CaBundleFile::CaBundleFile(const std::filesystem::path& initial_file)
{
  if (!initial_file.empty()) {
    std::ifstream input(initial_file, std::ios::binary);
    if (!input)
      throw std::invalid_argument("cannot read initial CA bundle");
    content_.resize(kMaxCaBundleFileBytes + 1);
    input.read(content_.data(), static_cast<std::streamsize>(content_.size()));
    if (input.bad())
      throw std::invalid_argument("cannot read initial CA bundle");
    content_.resize(static_cast<std::size_t>(input.gcount()));
    if (content_.size() > kMaxCaBundleFileBytes)
      throw std::invalid_argument("CA bundle file size limit exceeded");
    certificates_ = CollectInitialCertificates(content_);
  }
  std::string pattern = (std::filesystem::temp_directory_path() / kDirectoryTemplate).string();
  if (!mkdtemp(pattern.data()))
    throw std::runtime_error("cannot create CA bundle directory");
  // Clean up even if path allocation or the initial write fails.
  try {
    directory_ = pattern;
    path_ = (directory_ / kBundleFileName).string();
    Write(content_);
  } catch (...) {
    std::error_code error;
    std::filesystem::remove_all(pattern, error);
    throw;
  }
}

CaBundleFile::~CaBundleFile() noexcept
{
  std::error_code error;
  std::filesystem::remove_all(directory_, error);
}

void
CaBundleFile::Write(const std::string& content) const
{
  const auto temporary = directory_ / kTemporaryFileName;
  int fd = open(temporary.c_str(), O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0644);
  if (fd < 0)
    throw std::runtime_error("cannot create temporary CA bundle");
  try {
    if (fchmod(fd, 0644) != 0)
      throw std::runtime_error("cannot set CA bundle permissions");
    std::size_t offset = 0;
    while (offset < content.size()) {
      const auto written = write(fd, content.data() + offset, content.size() - offset);
      if (written < 0 && errno == EINTR)
        continue;
      if (written <= 0)
        throw std::runtime_error("cannot write CA bundle");
      offset += static_cast<std::size_t>(written);
    }
    if (fsync(fd) != 0)
      throw std::runtime_error("cannot sync CA bundle");
    if (close(std::exchange(fd, -1)) != 0)
      throw std::runtime_error("cannot close CA bundle");
    if (rename(temporary.c_str(), path_.c_str()) != 0)
      throw std::runtime_error("cannot publish CA bundle");
  } catch (...) {
    if (fd >= 0)
      close(fd);
    unlink(temporary.c_str());
    throw;
  }
}

void
CaBundleFile::Add(std::string_view pem)
{
  std::lock_guard lock(mutex_);
  auto certificates = certificates_;
  auto content = content_;
  for (auto& certificate : ParseCaBundle(pem)) {
    if (certificates.insert(certificate).second) {
      // Startup files need not end with a line break (for example, a comment).
      if (!content.empty() && content.back() != '\n')
        content += '\n';
      content += certificate;
    }
  }
  if (content.size() > kMaxCaBundleFileBytes)
    throw std::invalid_argument("CA bundle file size limit exceeded");
  if (content.size() == content_.size())
    return;
  Write(content);
  certificates_.swap(certificates);
  content_.swap(content);
}
}  // namespace snapshot::pagebroker
