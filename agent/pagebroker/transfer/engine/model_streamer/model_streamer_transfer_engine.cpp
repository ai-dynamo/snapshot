// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#include "model_streamer_transfer_engine.hpp"

#include <cstddef>
#include <exception>
#include <stdexcept>
#include <string>
#include <system_error>
#include <utility>

#include "transfer/filesystem/filesystem_storage.hpp"

namespace snapshot::pagebroker {
namespace {
[[noreturn]] void
RethrowS3TransferError(std::exception_ptr exception, Cancellation cancellation, bool node_cache_fill = false)
{
  try {
    std::rethrow_exception(exception);
  }
  catch (const TransferError&) {
    throw;
  }
  catch (const S3ResponseError&) {
    throw TransferError(Failure::ARTIFACT_CORRUPT, "invalid checkpoint object size");
  }
  catch (const CancellationError& error) {
    if (node_cache_fill)
      throw;
    throw TransferError(TransferFailureCode(error), error.what());
  }
  catch (const S3Error& error) {
    if (const auto reason = cancellation.Reason()) {
      if (node_cache_fill)
        throw CancellationError(*reason);
      throw TransferError(TransferFailureCode(CancellationError(*reason)), "S3 checkpoint operation cancelled");
    }
    std::string message = "S3 checkpoint operation failed";
    if (error.credentials_unresolved)
      message.append(": ").append(S3Error::kCredentialsUnresolvedMessage);
    throw TransferError(error.http_status == 401 || error.http_status == 403
                            ? Failure::ACCESS_DENIED : Failure::STORAGE_UNAVAILABLE,
                        message.c_str());
  }
  catch (const std::invalid_argument&) {
    throw TransferError(Failure::INVALID_REQUEST, "invalid checkpoint request or source");
  }
  catch (const std::exception& error) {
    // A fill reserves each file first, so a full disk fails here and not during the download.
    const auto* io_error = dynamic_cast<const std::system_error*>(&error);
    if (node_cache_fill && io_error && io_error->code() == std::errc::no_space_on_device)
      throw TransferError(Failure::INSUFFICIENT_STORAGE, "node cache copy does not fit on the disk");
    throw TransferError(Failure::STORAGE_ERROR, "checkpoint storage operation failed");
  }
}

// The S3 storage that the request names, or null for the startup store.
const S3Storage*
StorageOf(const StorageBackend& storage)
{
  return storage.has_s3() ? &storage.s3() : nullptr;
}
}  // namespace

ModelStreamerTransferEngine::ModelStreamerTransferEngine(S3Config config, model_streamer::settings::Options model_streamer)
    : defaults_(config.transfer), model_streamer_(std::move(model_streamer)),
      operation_permits_(std::make_shared<S3OperationPermits>(defaults_.upload_limits.active_files)),
      store_(std::make_shared<S3StorageBackend>(std::move(config), operation_permits_)),
      restore_resources_(std::make_shared<ModelStreamerRestoreResources>(model_streamer_))
{
  ValidateModelStreamerEnvironment(store_->config().transfer);
  // Build a coordinator of the configured store now, so that invalid restore
  // settings fail at startup. It is not kept: it has no worker and no session
  // before its first restore.
  CreateRestore(store_->config().transfer.connection);
}

ModelStreamerTransferEngine::ModelStreamerTransferEngine(S3TransferOptions defaults,
    model_streamer::settings::Options model_streamer)
    : defaults_(std::move(defaults)), model_streamer_(std::move(model_streamer)),
      operation_permits_(std::make_shared<S3OperationPermits>(defaults_.upload_limits.active_files)),
      restore_resources_(std::make_shared<ModelStreamerRestoreResources>(model_streamer_))
{
}

std::shared_ptr<const S3StorageBackend>
ModelStreamerTransferEngine::BackendFor(const std::string& store_id, const S3Storage* storage) const
{
  if (storage)
    return std::make_shared<S3StorageBackend>(RequestS3Config(defaults_, store_id, *storage), operation_permits_);
  if (!store_)
    throw std::invalid_argument("configured I/O engine not found");
  return store_;
}

std::shared_ptr<ModelStreamerRestore>
ModelStreamerTransferEngine::CreateRestore(const S3Connection& connection) const
{
  model_streamer_.ValidateEnvironment();
  return std::make_shared<ModelStreamerRestore>(
      ModelStreamerSessionOptions{connection.region, connection.endpoint, connection.access_key_id,
                                  connection.secret_access_key, connection.session_token,
                                  connection.use_virtual_addressing},
      defaults_.restore_timeout, model_streamer_, restore_resources_);
}

// Existing callers keep a replaced wrapper until they finish cleanup.
std::shared_ptr<ModelStreamerRestore>
ModelStreamerTransferEngine::AcquireRestore(const S3Connection& connection) const
{
  // Declare before the lock so destruction joins the old worker after unlocking.
  std::shared_ptr<ModelStreamerRestore> previous;
  std::lock_guard lock(restore_mutex_);
  for (auto& session : sessions_) {
    if (session.connection == connection) {
      if (session.restore->Failed())
        previous = std::exchange(session.restore, CreateRestore(connection));
      ++running_restores_;
      return session.restore;
    }
  }
  // No limit on the number of connections. A coordinator stays until it fails
  // or no restore runs.
  const auto& restore = sessions_.emplace_back(connection, CreateRestore(connection)).restore;
  ++running_restores_;
  return restore;
}

void
ModelStreamerTransferEngine::ReleaseRestore() const noexcept
{
  // The coordinators end their sessions under the lock. A restore that
  // arrives meanwhile must not start reading first: this caller would then
  // wait for its download.
  std::lock_guard lock(restore_mutex_);
  if (--running_restores_ == 0)
    sessions_.clear();
}

class ModelStreamerTransferEngine::RunningRestore {
 public:
  RunningRestore(const ModelStreamerTransferEngine& engine, const S3Connection& connection)
      : engine_(engine), restore_(engine.AcquireRestore(connection))
  {
  }
  ~RunningRestore()
  {
    // Release the coordinator first, so that the engine holds the last reference.
    restore_.reset();
    engine_.ReleaseRestore();
  }
  RunningRestore(const RunningRestore&) = delete;
  RunningRestore& operator=(const RunningRestore&) = delete;
  ModelStreamerRestore* operator->() const noexcept { return restore_.get(); }

 private:
  const ModelStreamerTransferEngine& engine_;
  std::shared_ptr<ModelStreamerRestore> restore_;
};

IoEngine
ModelStreamerTransferEngine::type() const
{
  return IoEngine::MODEL_STREAMER;
}

RestoreAccess
ModelStreamerTransferEngine::StageRestore(PreparedRestore preparation, const Path& destination, Cancellation cancellation) const
{
  const bool node_cache_fill = preparation.mode == TransferMode::FullCopy;
  try {
    cancellation.ThrowIfCancelled();
    if (!preparation.s3_connection)
      throw std::invalid_argument("S3 restore requires a prepared S3 store");
    const RunningRestore restore(*this, *preparation.s3_connection);
    restore->Stage(preparation.inventory, destination, cancellation,
        node_cache_fill ? FileReservation::Always : FileReservation::FromSetting);
    cancellation.ThrowIfCancelled();
    return {destination, destination, filesystem_storage::OpenDirectory(destination)};
  }
  catch (...) {
    RethrowS3TransferError(std::current_exception(), cancellation, node_cache_fill);
  }
}

PublishedArtifact
ModelStreamerTransferEngine::ResolveArtifactTarget(const ArtifactTarget& target) const
{
  return BackendFor(target.store_id(), StorageOf(target.storage()))->ResolveTarget(target);
}

void
ModelStreamerTransferEngine::ValidateArtifact(const PublishedArtifact& artifact, const StorageBackend& storage) const
{
  BackendFor(artifact.store_id(), StorageOf(storage))->ValidateArtifactDescriptor(artifact);
}

PreparedRestore
ModelStreamerTransferEngine::PrepareRestore(const StorageBackend& source, Cancellation cancellation,
    const PublishedArtifact* artifact, bool metadata_only, TransferMode mode) const
{
  if (!artifact || source.has_filesystem())
    throw std::invalid_argument("S3 restore requires an artifact source");
  try {
    const auto backend = BackendFor(artifact->store_id(), StorageOf(source));
    auto prepared = backend->PrepareRestore(*artifact, metadata_only, mode, cancellation);
    prepared.s3_connection = std::make_shared<const S3Connection>(backend->config().transfer.connection);
    return prepared;
  }
  catch (...) {
    RethrowS3TransferError(std::current_exception(), cancellation, mode == TransferMode::FullCopy);
  }
}

Path
ModelStreamerTransferEngine::PrepareCheckpoint(const StorageBackend& destination, const Path& staging_directory,
    const std::string&, TransferMode mode, const PublishedArtifact* artifact, Cancellation cancellation) const
{
  if (!artifact || destination.has_filesystem())
    throw std::invalid_argument("S3 checkpoint requires an artifact destination");
  try {
    if (mode == TransferMode::Direct)
      throw std::invalid_argument("S3 checkpoints require staging");
    const auto backend = BackendFor(artifact->store_id(), StorageOf(destination));
    backend->CheckCheckpointDestination(*artifact, cancellation);
    cancellation.ThrowIfCancelled();
    return staging_directory;
  }
  catch (...) {
    RethrowS3TransferError(std::current_exception(), cancellation);
  }
}

CheckpointInventory
ModelStreamerTransferEngine::InspectCheckpoint(const Path& source, const StorageBackend& destination,
    const PublishedArtifact* artifact, Cancellation cancellation) const
{
  if (!artifact)
    throw std::invalid_argument("S3 checkpoint requires an artifact");
  try {
    return BackendFor(artifact->store_id(), StorageOf(destination))->BuildCheckpointInventory(source, *artifact, cancellation);
  }
  catch (...) {
    RethrowS3TransferError(std::current_exception(), cancellation);
  }
}

void
ModelStreamerTransferEngine::PublishCheckpoint(const Path& source, const StorageBackend& destination, CheckpointInventory inventory,
    CheckpointPublication* publication, Cancellation cancellation, TransferMode) const
{
  if (!publication || destination.has_filesystem())
    throw std::invalid_argument("S3 checkpoint requires an artifact destination");
  try {
    BackendFor(publication->artifact.store_id(), StorageOf(destination))
        ->PublishCheckpoint(source, std::move(inventory), *publication, cancellation);
  }
  catch (...) {
    RethrowS3TransferError(std::current_exception(), cancellation);
  }
}

}  // namespace snapshot::pagebroker
