// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <string>
#include <string_view>

#include "model_streamer_config.hpp"
#include "transfer/s3/s3_client.hpp"

namespace snapshot::pagebroker::v1 {
class S3Storage;
}  // namespace snapshot::pagebroker::v1

namespace snapshot::pagebroker {
// Shares connection settings between SDK uploads and native Model Streamer
// restores while keeping their resource limits and timeouts separate.
struct S3TransferOptions {
  void Validate() const;

  S3Connection connection;
  S3Limits upload_limits;
  // Bounds each native restore submission, including its response wait.
  std::chrono::milliseconds restore_timeout = kDefaultModelStreamerSubmissionTimeout;
};

// Checks upload/restore agreement with the Model Streamer process environment.
void ValidateModelStreamerEnvironment(const S3TransferOptions& options);

// Admission defaults for S3 transactions: staged bytes and transactions at once.
inline constexpr std::uint64_t kDefaultS3StagingBytes = 1ULL << 40;
inline constexpr unsigned kDefaultS3ActiveTransactions = 8;

// Resolved startup settings for one store. An empty store ID means that the
// file defines no store and holds only limits. Static credentials are supplied
// externally through AWS_SHARED_CREDENTIALS_FILE and snapshotted once by the
// daemon; without that variable the default credential chain is used.
struct S3Config {
  // Validates the supported bucket and canonical configured prefix.
  void ValidateLocation() const;
  S3TransferOptions transfer;
  // Logical store identity and the bucket/key prefix used for its checkpoints.
  std::string store_id;
  std::string bucket;
  std::string prefix;
  // Broker admission and lifetime policy, separate from upload buffer limits.
  std::chrono::seconds transaction_lifetime = std::chrono::hours(2);
  std::uint64_t staging_bytes = kDefaultS3StagingBytes;
  unsigned active_transactions = kDefaultS3ActiveTransactions;
};

// Builds the settings of the store that a request names. Limits and timeouts
// come from defaults. The CA bundle comes from AWS_CA_BUNDLE, not from the request.
S3Config RequestS3Config(const S3TransferOptions& defaults, const std::string& store_id,
    const v1::S3Storage& storage);

// Addressing modes of a store, as storage.yaml and a request spell them.
inline constexpr char kPathAddressing[] = "path";
inline constexpr char kVirtualAddressing[] = "virtual";

// Parses bounded startup JSON and validates fields, locations and limits.
// A file with only limits gives a configuration with no store.
// Credential fields are rejected; external credential resolution is separate.
S3Config ParseS3Config(std::string_view text);
// Reads at most the configuration size limit plus one byte, then parses it so
// oversized files are rejected without loading their full contents.
S3Config ReadS3Config(const std::filesystem::path& path);
// Loads only the mounted file's default profile and resolves the optional CA fallback.
// An unset AWS_SHARED_CREDENTIALS_FILE selects the default credential chain and
// leaves the credentials empty. A file that is named but missing or invalid
// fails before native startup settings are applied.
S3Connection LoadS3Credentials(S3Connection connection);
}  // namespace snapshot::pagebroker
