// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#include "model_streamer_config.hpp"

#include <unistd.h>

#include <algorithm>
#include <cstdlib>
#include <iterator>
#include <limits>
#include <set>
#include <stdexcept>
#include <string_view>
#include <vector>

#include "s3_config.hpp"
#include "utils/config.hpp"
#include "utils/json.hpp"

extern char** environ;

namespace snapshot::pagebroker::model_streamer::settings {
namespace {
using Json = nlohmann::json;
constexpr char kReadChunkBytesKey[] = "readChunkBytes";
constexpr char kRestoreBatchBytesKey[] = "restoreBatchBytes";
constexpr char kRestorePreparationSlotsKey[] = "restorePreparationSlots";
constexpr char kRestorePreallocateKey[] = "restorePreallocate";
constexpr char kProcessGroupSizeKey[] = "processGroupSize";
constexpr char kS3ReaderKey[] = "s3Reader";
constexpr char kConcurrencyKey[] = "concurrency";
constexpr char kTargetGbpsKey[] = "targetGbps";
constexpr char kMaxConnectionsKey[] = "maxConnections";
constexpr char kMaxInflightMiBKey[] = "maxInflightMiB";
constexpr char kMaxRetriesKey[] = "maxRetries";
constexpr char kRetryWindowSecondsKey[] = "retryWindowSeconds";
constexpr char kLowSpeedTimeoutMsKey[] = "lowSpeedTimeoutMs";
constexpr char kLowSpeedBytesPerSecondKey[] = "lowSpeedBytesPerSecond";
constexpr char kLoggingKey[] = "logging";
constexpr char kLevelKey[] = "level";
constexpr char kToStderrKey[] = "toStderr";

constexpr char kReadChunkBytesEnv[] = "RUNAI_STREAMER_CHUNK_BYTESIZE";
constexpr char kProcessGroupSizeEnv[] = "RUNAI_STREAMER_PROCESS_GROUP_SIZE";
constexpr char kS3ConcurrencyEnv[] = "RUNAI_STREAMER_OBJ_CONCURRENCY";
constexpr char kS3TargetGbpsEnv[] = "RUNAI_STREAMER_S3_TARGET_GBPS";
constexpr char kS3MaxConnectionsEnv[] = "RUNAI_STREAMER_S3_MAX_CONNECTIONS";
constexpr char kS3MaxInflightMiBEnv[] = "RUNAI_STREAMER_S3_MAX_INFLIGHT_MIB";
constexpr char kS3MaxRetriesEnv[] = "RUNAI_STREAMER_S3_MAX_RETRIES";
constexpr char kS3RetryWindowSecondsEnv[] = "RUNAI_STREAMER_S3_TIMEOUT";
constexpr char kS3LowSpeedTimeoutMsEnv[] = "RUNAI_STREAMER_S3_REQUEST_TIMEOUT_MS";
constexpr char kS3LowSpeedBytesPerSecondEnv[] = "RUNAI_STREAMER_S3_LOW_SPEED_LIMIT";
constexpr char kLogLevelEnv[] = "RUNAI_STREAMER_LOG_LEVEL";
constexpr char kLogToStderrEnv[] = "RUNAI_STREAMER_LOG_TO_STDERR";
constexpr char kLegacyConcurrencyEnv[] = "RUNAI_STREAMER_CONCURRENCY";
constexpr char kAwsEc2MetadataDisabledEnv[] = "AWS_EC2_METADATA_DISABLED";
constexpr char kAwsVariablePrefix[] = "AWS_";
constexpr char kNoFile[] = "/dev/null";

constexpr char kNativeBooleanTrue[] = "1";
constexpr char kNativeBooleanFalse[] = "0";
constexpr char kDisableEc2Metadata[] = "true";

constexpr char kSpamLogLevel[] = "SPAM";
constexpr char kDebugLogLevel[] = "DEBUG";
constexpr char kInfoLogLevel[] = "INFO";
constexpr char kWarningLogLevel[] = "WARNING";
constexpr char kErrorLogLevel[] = "ERROR";

constexpr std::size_t kMaxConfigBytes = 65536;
constexpr std::uint64_t kMiB = 1024 * 1024;
constexpr std::uint64_t kDefaultS3MaxInflightMiB = 512;
constexpr std::uint64_t kMaxCount = std::numeric_limits<unsigned>::max();

struct NumericSetting {
  const char* group;
  const char* field;
  const char* environment;
  std::optional<std::uint64_t> Options::*member;
  std::uint64_t minimum;
  std::uint64_t maximum;
};

// One mapping drives parsing, validation and native translation, keeping the
// JSON contract and environment fallback rules identical.
constexpr NumericSetting kNumbers[] = {
    {"", kReadChunkBytesKey, kReadChunkBytesEnv, &Options::read_chunk_bytes, 2 * kMiB, 1024 * kMiB},
    {"", kProcessGroupSizeKey, kProcessGroupSizeEnv, &Options::process_group_size, 1, kMaxCount},
    {kS3ReaderKey, kConcurrencyKey, kS3ConcurrencyEnv, &Options::s3_concurrency, 1, 1024},
    {kS3ReaderKey, kTargetGbpsKey, kS3TargetGbpsEnv, &Options::s3_target_gbps, 1, kMaxCount},
    {kS3ReaderKey, kMaxConnectionsKey, kS3MaxConnectionsEnv, &Options::s3_max_connections, 1, kMaxCount},
    {kS3ReaderKey, kMaxInflightMiBKey, kS3MaxInflightMiBEnv, &Options::s3_max_inflight_mib, 1, 1024 * 1024},
    {kS3ReaderKey, kMaxRetriesKey, kS3MaxRetriesEnv, &Options::s3_max_retries, 0, 10},
    {kS3ReaderKey, kRetryWindowSecondsKey, kS3RetryWindowSecondsEnv, &Options::s3_retry_window_seconds, 0, 86400},
    {kS3ReaderKey, kLowSpeedTimeoutMsKey, kS3LowSpeedTimeoutMsEnv, &Options::s3_low_speed_timeout_ms, 1, 86400000},
    {kS3ReaderKey, kLowSpeedBytesPerSecondKey, kS3LowSpeedBytesPerSecondEnv, &Options::s3_low_speed_bytes_per_second, 1, kMaxCount},
};

std::string
FieldName(const NumericSetting& setting)
{
  return std::string(setting.group) + (*setting.group ? "." : "") + setting.field;
}

[[noreturn]] void
Invalid(const std::string& field)
{
  // Only schema-owned names appear in diagnostics, never supplied values.
  throw std::invalid_argument("invalid Model Streamer configuration: " + field);
}

std::uint64_t
Number(std::string_view value, const std::string& field)
{
  try {
    return utils::config::ParseUnsigned(value);
  }
  catch (const std::invalid_argument&) {
    Invalid(field);
  }
}

void
ValidateFields(const Json& value, const std::string& group, std::set<std::string> allowed)
{
  if (!value.is_object())
    Invalid(group.empty() ? "root" : group);
  for (const auto& setting : kNumbers) {
    if (group == setting.group)
      allowed.insert(setting.field);
  }
  for (const auto& [key, ignored] : value.items()) {
    if (!allowed.contains(key))
      Invalid(group.empty() ? "unknown field" : group + ".unknown field");
  }
}

void
Inherit(std::optional<std::string>& target, const char* name)
{
  if (!target) {
    if (const auto* value = std::getenv(name))
      target = value;
  }
}

bool
IsWithinBounds(const std::optional<std::uint64_t>& value, const NumericSetting& setting)
{
  if (!value)
    return true;
  return *value >= setting.minimum && *value <= setting.maximum;
}
}  // namespace

void
Options::Validate() const
{
  if (restore_batch_bytes == 0)
    Invalid(kRestoreBatchBytesKey);
  if (restore_preparation_slots && (*restore_preparation_slots == 0 ||
                                  *restore_preparation_slots > kMaxRestorePreparationSlots))
    Invalid(kRestorePreparationSlotsKey);
  for (const auto& setting : kNumbers) {
    const auto& value = this->*setting.member;
    if (!IsWithinBounds(value, setting))
      Invalid(FieldName(setting));
  }
  const std::set<std::string> levels{kSpamLogLevel, kDebugLogLevel, kInfoLogLevel, kWarningLogLevel, kErrorLogLevel};
  if (log_level && !levels.contains(*log_level))
    Invalid("logging.level");
}

std::map<std::string, std::string>
Options::NativeEnvironment() const
{
  Validate();
  std::map<std::string, std::string> result;
  for (const auto& setting : kNumbers) {
    if (const auto& value = this->*setting.member; value)
      result.emplace(setting.environment, std::to_string(*value));
  }
  if (log_level)
    result.emplace(kLogLevelEnv, *log_level);
  if (log_to_stderr)
    result.emplace(kLogToStderrEnv, *log_to_stderr ? kNativeBooleanTrue : kNativeBooleanFalse);
  return result;
}

void
Options::ValidateEnvironment() const
{
  for (const auto& [name, expected] : NativeEnvironment()) {
    const auto* actual = std::getenv(name.c_str());
    if (!actual || expected != actual)
      throw std::invalid_argument("Model Streamer startup environment does not match " + name);
  }
}

Options
ParseConfig(std::string_view text)
{
  Json value;
  try {
    value = utils::ParseJson(text, kMaxConfigBytes);
  }
  catch (const std::exception&) {
    Invalid("JSON");
  }
  ValidateFields(value, "", {kRestoreBatchBytesKey, kRestorePreparationSlotsKey, kRestorePreallocateKey, kS3ReaderKey, kLoggingKey});
  if (value.contains(kS3ReaderKey))
    ValidateFields(value.at(kS3ReaderKey), kS3ReaderKey, {});
  if (value.contains(kLoggingKey))
    ValidateFields(value.at(kLoggingKey), kLoggingKey, {kLevelKey, kToStderrKey});

  Options options;
  if (value.contains(kRestorePreparationSlotsKey)) {
    try {
      options.restore_preparation_slots = utils::Unsigned(
          value.at(kRestorePreparationSlotsKey), kMaxRestorePreparationSlots, 1);
    }
    catch (const std::exception&) {
      Invalid(kRestorePreparationSlotsKey);
    }
  }
  if (value.contains(kRestorePreallocateKey)) {
    try {
      options.restore_preallocate = utils::config::ReadField<bool>(value, kRestorePreallocateKey);
    }
    catch (const std::exception&) {
      Invalid(kRestorePreallocateKey);
    }
  }
  if (value.contains(kRestoreBatchBytesKey)) {
    try {
      options.restore_batch_bytes = utils::Unsigned(
          value.at(kRestoreBatchBytesKey), std::numeric_limits<std::uint64_t>::max(), 1);
    }
    catch (const std::exception&) {
      Invalid(kRestoreBatchBytesKey);
    }
  }
  for (const auto& setting : kNumbers) {
    const Json* group = &value;
    if (*setting.group) {
      if (!value.contains(setting.group))
        continue;
      group = &value.at(setting.group);
    }
    if (group->contains(setting.field)) {
      try {
        options.*setting.member = utils::Unsigned(group->at(setting.field), setting.maximum, setting.minimum);
      }
      catch (const std::exception&) {
        Invalid(FieldName(setting));
      }
    }
  }
  if (value.contains(kLoggingKey)) {
    const auto& logging = value.at(kLoggingKey);
    if (logging.contains(kLevelKey)) {
      try {
        options.log_level = utils::config::ReadField<std::string>(logging, kLevelKey);
      }
      catch (const std::invalid_argument&) {
        Invalid("logging.level");
      }
    }
    if (logging.contains(kToStderrKey)) {
      try {
        options.log_to_stderr = utils::config::ReadField<bool>(logging, kToStderrKey);
      }
      catch (const std::invalid_argument&) {
        Invalid("logging.toStderr");
      }
    }
  }
  options.Validate();
  return options;
}

Options
ReadConfig(const std::filesystem::path& path)
{
  try {
    return ParseConfig(utils::config::ReadBoundedConfigFile(path, kMaxConfigBytes));
  }
  catch (const std::ios_base::failure&) {
    Invalid("unreadable file");
  }
}

Options
ResolveOptions(Options options, const S3Config* storage)
{
  for (const auto& setting : kNumbers) {
    if (!(options.*setting.member)) {
      if (const auto* value = std::getenv(setting.environment))
        options.*setting.member = Number(value, FieldName(setting));
    }
  }
  Inherit(options.log_level, kLogLevelEnv);
  if (!options.log_to_stderr) {
    if (const auto* value = std::getenv(kLogToStderrEnv)) {
      const std::string_view flag(value);
      if (flag != kNativeBooleanFalse && flag != kNativeBooleanTrue)
        Invalid("logging.toStderr");
      options.log_to_stderr = flag == kNativeBooleanTrue;
    }
  }
  // Preserve the legacy fallback for S3 concurrency when no explicit setting exists.
  if (const auto* legacy = std::getenv(kLegacyConcurrencyEnv)) {
    if (!options.s3_concurrency)
      options.s3_concurrency = Number(legacy, "s3Reader.concurrency");
  }
  if (storage) {
    const auto& upload = storage->transfer.upload_limits;
    options.s3_max_retries = options.s3_max_retries.value_or(3);
    options.s3_retry_window_seconds = options.s3_retry_window_seconds.value_or(0);
    options.s3_low_speed_timeout_ms = options.s3_low_speed_timeout_ms.value_or(upload.request_timeout.count());
    // Keep native reader memory and connection defaults independent of upload limits.
    options.s3_max_inflight_mib = options.s3_max_inflight_mib.value_or(kDefaultS3MaxInflightMiB);
    options.read_chunk_bytes = options.read_chunk_bytes.value_or(std::min<std::uint64_t>(16 * kMiB, upload.part_size));
    options.s3_max_connections = options.s3_max_connections.value_or(4);
  }
  options.Validate();
  return options;
}

namespace {
// Ambient AWS_* variables that are neither workload identity inputs nor set by
// ConfigureEnvironment. rclone never receives them, so the native reader must not either.
std::vector<std::string>
UnlistedAwsVariables(const std::map<std::string, std::string>& kept)
{
  std::vector<std::string> names;
  for (char** variable = environ; variable != nullptr && *variable != nullptr; ++variable) {
    const std::string_view entry(*variable);
    const std::string name(entry.substr(0, entry.find('=')));
    if (!name.starts_with(kAwsVariablePrefix) || kept.contains(name))
      continue;
    if (std::find(std::begin(kWorkloadIdentityVariables), std::end(kWorkloadIdentityVariables), name) ==
        std::end(kWorkloadIdentityVariables))
      names.push_back(name);
  }
  return names;
}

void
UnsetUnlistedAwsVariables(const std::map<std::string, std::string>& kept)
{
  for (const auto& name : UnlistedAwsVariables(kept)) {
    if (unsetenv(name.c_str()) != 0)
      throw std::runtime_error("configure Model Streamer startup environment: " + name);
  }
}
}  // namespace

void
ConfigureEnvironment(const Options& options, const S3Config* storage)
{
  auto environment = options.NativeEnvironment();
  // A request with no credentials uses the default chain of this process, so the
  // process keeps no ambient keys, profiles or node-role access.
  environment[kAwsEc2MetadataDisabledEnv] = kDisableEc2Metadata;
  environment[kAwsConfigFileEnv] = kNoFile;
  environment[kAwsSharedCredentialsFileEnv] = kNoFile;
  if (storage) {
    environment[kAwsCaBundleEnv] = storage->transfer.connection.ca_file;
  } else if (const auto* bundle = std::getenv(kAwsCaBundleEnv); bundle && *bundle) {
    // With no startup store, the chart's CA bundle still applies to every store that a request names.
    environment[kAwsCaBundleEnv] = bundle;
  }
  // The native chain takes the token exchange region only from AWS_DEFAULT_REGION.
  // The configured region is kept in every mode, for a request with no credentials.
  // Only a startup store on the default chain falls back to its own region.
  const bool startup_chain = storage && storage->transfer.connection.UsesDefaultCredentialChain();
  if (const auto region = TokenExchangeRegion(startup_chain ? storage->transfer.connection : S3Connection{});
      !region.empty()) {
    environment[kAwsRegionEnv] = region;
    environment[kAwsDefaultRegionEnv] = region;
  }
  UnsetUnlistedAwsVariables(environment);
  for (const auto& [name, value] : environment) {
    if (setenv(name.c_str(), value.c_str(), 1) != 0)
      throw std::runtime_error("configure Model Streamer startup environment: " + name);
  }
}
}  // namespace snapshot::pagebroker::model_streamer::settings
