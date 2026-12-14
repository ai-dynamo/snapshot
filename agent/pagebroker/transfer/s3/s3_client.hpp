// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

#include "cancellation.hpp"

namespace snapshot::pagebroker {
inline constexpr char kHttpsEndpointPrefix[] = "https://";
inline constexpr char kHttpEndpointPrefix[] = "http://";
inline constexpr char kAwsCaBundleEnv[] = "AWS_CA_BUNDLE";
inline constexpr char kAwsRegionEnv[] = "AWS_REGION";
inline constexpr char kAwsDefaultRegionEnv[] = "AWS_DEFAULT_REGION";
inline constexpr char kAwsSharedCredentialsFileEnv[] = "AWS_SHARED_CREDENTIALS_FILE";
inline constexpr char kAwsConfigFileEnv[] = "AWS_CONFIG_FILE";
// The inputs of web identity and container credentials. Under the default
// credential chain these are the only ambient AWS_* variables that rclone and
// the native reader receive; the region is chosen by TokenExchangeRegion.
inline constexpr char kAwsWebIdentityTokenFileEnv[] = "AWS_WEB_IDENTITY_TOKEN_FILE";
inline constexpr const char* kWorkloadIdentityVariables[] = {"AWS_ROLE_ARN",
                                                             kAwsWebIdentityTokenFileEnv,
                                                             "AWS_ROLE_SESSION_NAME",
                                                             "AWS_STS_REGIONAL_ENDPOINTS",
                                                             "AWS_CONTAINER_CREDENTIALS_FULL_URI",
                                                             "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE"};
inline constexpr std::uint64_t kDefaultS3PartSize = 64ULL * 1024 * 1024;

// Connection settings shared by rclone clients and native restore configuration.
// The daemon supplies its configured endpoint and region.
struct S3Connection {
  std::string region;
  std::string endpoint;
  bool use_virtual_addressing = true;
  std::string ca_file;
  // Static credentials resolved at startup. Never log these values. All empty
  // selects the default credential chain, which resolves and refreshes
  // workload identity credentials on its own.
  std::string access_key_id;
  std::string secret_access_key;
  std::string session_token;

  bool UsesDefaultCredentialChain() const { return access_key_id.empty(); }
  void ClearCredentials()
  {
    access_key_id.clear();
    secret_access_key.clear();
    session_token.clear();
  }

  // Checks text, endpoint scheme, absolute CA path and credential completeness without network I/O.
  void Validate() const;
  bool operator==(const S3Connection&) const = default;
};

// Region of the workload identity token exchange, for rclone and the native
// reader alike: AWS_REGION, else AWS_DEFAULT_REGION, else the region of the
// startup store. A store that a request names never supplies it.
inline std::string
TokenExchangeRegion(const S3Connection& connection)
{
  for (const auto* name : {kAwsRegionEnv, kAwsDefaultRegionEnv}) {
    const auto* value = std::getenv(name);
    if (value != nullptr && *value != '\0')
      return value;
  }
  return connection.region;
}

// Identifies one object using a bucket and its literal key, rather than a URL.
struct S3ObjectLocation {
  std::string bucket;
  std::string key;

  // Rejects unsupported bucket names, empty or oversized keys, NUL and line breaks.
  void Validate() const;
};

// One payload file relative to the caller-owned, immutable source tree.
struct S3UploadFile {
  std::filesystem::path relative_path;
  std::uint64_t size_bytes;
};

// Bounds resources shared by concurrent calls to one S3Client and the duration
// and retries of its requests. rclone owns multipart scheduling and buffering.
struct S3Limits {
  // S3 allows 10,000 parts per object: the default supports files up to 625 GiB.
  std::uint64_t part_size = kDefaultS3PartSize;
  // Active buffer budget split equally between concurrent rclone processes.
  // Each share must fit one part plus rclone's allocation padding.
  // Idle buffer caches, process overhead, metadata, and file lists are additional.
  std::uint64_t buffer_budget = 1024ULL * 1024 * 1024;
  // Concurrent CLI operations. Each payload batch transfers one file at a time.
  unsigned active_files = 2;
  // Additional attempts at each configurable rclone layer, not an HTTP cap.
  // The S3 backend also has one fixed pacer retry, even when this is zero.
  unsigned request_retries = 3;
  std::chrono::milliseconds connect_timeout{5000};
  std::chrono::milliseconds request_timeout{60000};

  // Rejects inconsistent part/buffer sizes, zero concurrency and invalid timeouts.
  void Validate() const;
  // Checks the configured part count without allocating file-sized resources.
  void ValidateFileSize(std::uint64_t size) const;
  bool operator==(const S3Limits&) const = default;
};

// Exposes HTTP status when available, without retaining server text or credentials.
// A failed write may have completed remotely; callers must confirm publication.
// credentials_unresolved is set when the client found no credentials at all,
// so the operation never reached the store.
class S3Error : public std::runtime_error {
 public:
  explicit S3Error(int status = 0, bool credentials_unresolved = false)
      : std::runtime_error(credentials_unresolved ? kCredentialsUnresolvedMessage : "S3 operation failed"),
        http_status(status), credentials_unresolved(credentials_unresolved)
  {
  }
  static constexpr char kCredentialsUnresolvedMessage[] = "S3 credentials did not resolve";
  int http_status;
  bool credentials_unresolved;
};

// True when rclone's JSON log lines report that the credential chain produced
// no credentials; the lines themselves are never retained.
bool CredentialsUnresolved(const std::string& rclone_logs);

// Reports invalid or inconsistent object sizes in otherwise successful reads.
class S3ResponseError : public std::runtime_error {
 public:
  using std::runtime_error::runtime_error;
};

// Counts the S3 operations that run at one time. Clients that share one object
// share its limit, so the limit holds for the process and not for each store.
class S3OperationPermits {
 public:
  // limit is the number of operations that may hold a permit together.
  explicit S3OperationPermits(unsigned limit);
  S3OperationPermits(const S3OperationPermits&) = delete;
  S3OperationPermits& operator=(const S3OperationPermits&) = delete;

  // Holds one permit until it is destroyed.
  class Permit {
   public:
    // Waits for a free permit. Throws when the caller is cancelled or its
    // deadline passes first, and when the caller has no deadline.
    Permit(S3OperationPermits& permits, const Cancellation& cancellation);
    ~Permit();
    Permit(const Permit&) = delete;
    Permit& operator=(const Permit&) = delete;

   private:
    S3OperationPermits& permits_;
  };

 private:
  const unsigned limit_;
  std::mutex mutex_;
  std::condition_variable_any changed_;
  unsigned active_ = 0;
};

// Performs bounded rclone uploads and small metadata requests. Payload restores
// remain with Model Streamer; Get is intended for bounded metadata objects.
// Every call requires a caller deadline, including time spent waiting for admission.
// Cancellation terminates and reaps the child, with up to two seconds before SIGKILL.
// Forced termination cannot guarantee multipart abort; configure bucket lifecycle cleanup.
// Keep the client alive until all calls return; concurrent calls share resource limits.
class S3Client {
 public:
  // Static credentials are passed to rclone as given. Without them rclone runs
  // the default credential chain on the workload identity variables captured here.
  // Clients given the same permits share one operation limit, and with it one
  // buffer budget: each admitted operation gets buffer_budget / active_files.
  // Without permits the client counts only its own operations.
  explicit S3Client(S3Connection connection, S3Limits limits = {},
                    std::shared_ptr<S3OperationPermits> permits = nullptr);
  S3Client(const S3Client&) = delete;
  S3Client& operator=(const S3Client&) = delete;

  // Upload only the listed files, preserving paths beneath destination_prefix.
  // Callers must keep the source tree unchanged until return. Concurrent writers
  // to the same source tree or destination prefix are unsupported.
  void UploadFiles(const std::filesystem::path& source_root, const S3ObjectLocation& destination_prefix,
                   const std::vector<S3UploadFile>& files, Cancellation cancellation);
  // Returns the object size, or nullopt for a missing object; other failures throw.
  std::optional<std::uint64_t> Head(const S3ObjectLocation& object, Cancellation cancellation);
  // Returns at most max_bytes after checking HEAD/GET sizes, or returns nullopt
  // for a missing object. Oversized or inconsistent responses throw S3ResponseError.
  std::optional<std::string> Get(const S3ObjectLocation& object, std::size_t max_bytes, Cancellation cancellation);
  // Metadata writes are create-only; a lost response requires caller confirmation.
  // Rejects input larger than max_bytes before sending a request.
  void Put(const S3ObjectLocation& object, const std::string& bytes, std::size_t max_bytes, Cancellation cancellation);

 private:
  // A permit spans preparation, execution and cleanup of one admitted operation.
  struct Operation;
  std::string Execute(Operation& operation, std::vector<std::string> command, int input, std::size_t output_limit);

  const S3Limits limits_;
  std::vector<std::string> environment_;
  std::vector<std::string> arguments_;
  const std::shared_ptr<S3OperationPermits> permits_;
};
} // namespace snapshot::pagebroker
