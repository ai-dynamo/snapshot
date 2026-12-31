// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#include "s3_storage_backend.hpp"

#include <algorithm>
#include <filesystem>
#include <string>
#include <utility>
#include <vector>

#include "transfer/filesystem/filesystem_storage.hpp"
#include "transfer/engine/transfer_engine.hpp"
#include <string_view>

namespace snapshot::pagebroker {
namespace fs = std::filesystem;
namespace {
constexpr char kS3UriPrefix[] = "s3://";
constexpr char kPayloadDirectory[] = "data";
const std::string kPayloadPrefix = std::string(kPayloadDirectory) + "/";

const std::string kArtifactsPrefix = std::string(kArtifactsDirectory) + "/";
const std::string kContainersComponent = "/" + std::string(kContainersDirectory) + "/";

void
ValidateArtifactHandle(std::string_view handle)
{
  if (!handle.starts_with(kArtifactsPrefix))
    throw std::invalid_argument("invalid S3 artifact handle");
  handle.remove_prefix(kArtifactsPrefix.size());
  const auto separator = handle.find(kContainersComponent);
  if (separator == handle.npos)
    throw std::invalid_argument("invalid S3 artifact handle");
  filesystem_storage::ValidateArtifactIdentity(handle.substr(0, separator), handle.substr(separator + kContainersComponent.size()));
}

}  // namespace

S3StorageBackend::S3StorageBackend(S3Config config, std::shared_ptr<S3OperationPermits> operation_permits)
    : config_(std::move(config)), operation_permits_(std::move(operation_permits))
{
  if (config_.bucket.empty() || config_.store_id.empty())
    throw std::invalid_argument("S3 checkpoint storage is not configured");
  config_.transfer.Validate();
  config_.ValidateLocation();
}

const S3Config&
S3StorageBackend::config() const
{
  return config_;
}

S3Client&
S3StorageBackend::Client() const
{
  std::call_once(client_once_, [this] {
    client_ = std::make_unique<S3Client>(config_.transfer.connection, config_.transfer.upload_limits, operation_permits_);
  });
  return *client_;
}

void
S3StorageBackend::UploadFiles(const Path& source, const CheckpointInventory& inventory,
    const PublishedArtifact& storage, Cancellation cancellation) const
{
  std::vector<S3UploadFile> files;
  files.reserve(inventory.files.size());
  for (const auto& file : inventory.files) {
    cancellation.ThrowIfCancelled();
    files.push_back({file.relative_path, file.size_bytes});
  }
  // Source files and this destination prefix must remain exclusive to the caller.
  Client().UploadFiles(source, Object(storage, kPayloadDirectory), files, cancellation);
}

PublishedArtifact
S3StorageBackend::ResolveTarget(const ArtifactTarget& target) const
{
  const auto& identity = target.artifact();
  if (target.store_id().empty())
    throw std::invalid_argument("artifact target requires a store ID");
  if (target.store_id() != config_.store_id)
    throw CheckpointError(Failure::STORE_MISMATCH, "target belongs to another store");
  filesystem_storage::ValidateArtifactIdentity(identity.artifact_uid(), identity.container_name());
  const auto handle = kArtifactsPrefix + identity.artifact_uid() + kContainersComponent + identity.container_name();
  PublishedArtifact artifact;
  artifact.set_store_id(config_.store_id);
  artifact.set_artifact_handle(handle);
  ValidateArtifactDescriptor(artifact);
  return artifact;
}

void
S3StorageBackend::ValidateArtifactDescriptor(const PublishedArtifact& storage) const
{
  if (storage.store_id().empty())
    throw std::invalid_argument("artifact requires store ID and handle");
  if (storage.store_id() != config_.store_id)
    throw CheckpointError(Failure::STORE_MISMATCH, "artifact belongs to another store");
  ValidateArtifactHandle(storage.artifact_handle());
  Object(storage, std::string(kPayloadPrefix) + kManifestName).Validate();
}

S3ObjectLocation
S3StorageBackend::Object(const PublishedArtifact& storage, const std::string& key) const
{
  return {config_.bucket, KeyPrefix() + storage.artifact_handle() + "/" + key};
}

std::string
S3StorageBackend::KeyPrefix() const
{
  return config_.prefix.empty() ? "" : config_.prefix + "/";
}

void
S3StorageBackend::CheckCheckpointDestination(const PublishedArtifact& storage, Cancellation cancellation) const
{
  const auto object = Object(storage, kCheckpointIndexName);
  if (Client().Head(object, cancellation).has_value())
    throw CheckpointError(Failure::TRANSACTION_CONFLICT, "checkpoint is already published; recover using its ID");
}

CheckpointInventory
S3StorageBackend::BuildCheckpointInventory(const Path& source, const PublishedArtifact& storage, Cancellation cancellation) const
{
  auto inventory = filesystem_storage::BuildCheckpointInventory(source, cancellation, kMaxCheckpointEntries);
  (void)SerializeCheckpointIndex(inventory);
  for (const auto& file : inventory.files) {
    Object(storage, kPayloadPrefix + file.relative_path.generic_string()).Validate();
    config_.transfer.upload_limits.ValidateFileSize(file.size_bytes);
  }
  return inventory;
}

std::string
S3StorageBackend::UploadCheckpointPayloads(const Path& source, const CheckpointInventory& inventory,
    const PublishedArtifact& storage, Cancellation cancellation) const
{
  UploadFiles(source, inventory, storage, cancellation);
  return SerializeCheckpointIndex(inventory);
}

bool
S3StorageBackend::ConfirmIndex(const S3ObjectLocation& object, const std::string& index, Cancellation cancellation) const
{
  const auto existing = Client().Get(object, kMaxIndexBytes, cancellation);
  if (!existing)
    return false;
  if (*existing != index)
    throw CheckpointError(Failure::TRANSACTION_CONFLICT, "checkpoint contains a different index");
  return true;
}

void
S3StorageBackend::PublishIndex(const PublishedArtifact& storage, const std::string& index, Cancellation cancellation) const
{
  try {
    const auto object = Object(storage, kCheckpointIndexName);
    auto& client = Client();
    // The checkpoint publication state saves these exact bytes before publication. Every
    // error here remains uncertain independently of concurrent Abort/expiry.
    if (ConfirmIndex(object, index, cancellation))
      return;
    try {
      client.Put(object, index, kMaxIndexBytes, cancellation);
      return;
    }
    catch (...) {
      if (ConfirmIndex(object, index, cancellation))
        return;
    }
  }
  catch (const CheckpointError&) {
    throw;
  }
  catch (...) {
  }
  throw CheckpointError(Failure::OUTCOME_UNKNOWN, "checkpoint publication could not be confirmed; recover without recapturing");
}

CheckpointInventory
S3StorageBackend::LoadCheckpointInventory(const PublishedArtifact& storage, InventoryScope scope, Cancellation cancellation) const
{
  const auto object = Object(storage, kCheckpointIndexName);
  auto& client = Client();
  const auto text = client.Get(object, kMaxIndexBytes, cancellation);
  if (!text)
    throw CheckpointError(Failure::ARTIFACT_NOT_FOUND, "checkpoint index not found");
  auto inventory = ParseCheckpointIndex(*text);
  if (scope == InventoryScope::Manifest) {
    std::erase_if(inventory.files, [](const auto& file) { return file.relative_path != kManifestName; });
    inventory.directories.clear();
    inventory.root_permissions = fs::perms::owner_all;
    inventory.files.front().permissions = fs::perms::owner_read | fs::perms::owner_write;
  }
  for (auto& file : inventory.files) {
    cancellation.ThrowIfCancelled();
    const auto payload = Object(storage, kPayloadPrefix + file.relative_path.generic_string());
    payload.Validate();
    file.source_locator = kS3UriPrefix + payload.bucket + "/" + payload.key;
  }
  cancellation.ThrowIfCancelled();
  return inventory;
}

PreparedRestore
S3StorageBackend::PrepareRestore(const PublishedArtifact& storage, InventoryScope scope,
    TransferMode mode, Cancellation cancellation) const
{
  if (mode == TransferMode::Direct)
    throw std::invalid_argument("S3 restores require staging");
  PreparedRestore prepared;
  prepared.mode = mode;
  prepared.inventory = LoadCheckpointInventory(storage, scope, cancellation);
  return prepared;
}

S3ObjectLocation
S3StorageBackend::OriginObject(const PublishedArtifact& storage) const
{
  ValidateArtifactHandle(storage.artifact_handle());
  const auto& handle = storage.artifact_handle();
  // The content UID starts after the prefix, so a UID that equals the name of
  // the containers directory is not taken for the separator.
  const auto directory = handle.substr(0, handle.find(kContainersComponent, kArtifactsPrefix.size()));
  return {config_.bucket, KeyPrefix() + directory + "/" + kOriginName};
}

void
S3StorageBackend::WriteOrigin(const PublishedArtifact& storage, const std::string& origin, Cancellation cancellation) const
{
  if (origin.empty())
    return;
  const auto object = OriginObject(storage);
  auto& client = Client();
  if (client.Head(object, cancellation).has_value())
    return;
  try {
    client.Put(object, origin, kMaxOriginBytes, cancellation);
  }
  catch (const S3Error&) {
    // A concurrent writer may have created the object between the check and the write.
    if (client.Head(object, cancellation).has_value())
      return;
    throw;
  }
}

void
S3StorageBackend::PublishCheckpoint(const Path& source, CheckpointInventory inventory, CheckpointPublication& publication,
    Cancellation cancellation) const
{
  if (publication.pending_index.empty()) {
    CheckCheckpointDestination(publication.artifact, cancellation);
    WriteOrigin(publication.artifact, publication.origin, cancellation);
    publication.pending_index = UploadCheckpointPayloads(source, inventory, publication.artifact, cancellation);
  }
  else if (!publication.origin.empty() && !Client().Head(OriginObject(publication.artifact), cancellation)) {
    // Cleanup removed the artifact after the upload, so the index would name missing payload.
    throw CheckpointError(Failure::STORAGE_ERROR, "the artifact was removed before its index was published");
  }
  // Retry the saved index verbatim when the preceding publication outcome was uncertain.
  PublishIndex(publication.artifact, publication.pending_index, cancellation);
  publication.published = true;
}

}  // namespace snapshot::pagebroker
