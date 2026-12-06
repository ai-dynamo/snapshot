// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#include "model_streamer_transfer_engine.hpp"

#include <algorithm>
#include <cstddef>
#include <exception>
#include <stdexcept>
#include <string>
#include <utility>

#include "transfer/filesystem/filesystem_storage.hpp"
#include "transfer/s3/s3_store_request.hpp"

namespace snapshot::pagebroker {
namespace {
// Bounds the reader memory and connections that concurrent stores can use.
constexpr std::size_t kMaxRestoreSessions = 4;

[[noreturn]] void
RethrowS3TransferError(std::exception_ptr exception, Cancellation cancellation)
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
    throw TransferError(TransferFailureCode(error), error.what());
  }
  catch (const S3Error& error) {
    if (const auto reason = cancellation.Reason())
      throw TransferError(TransferFailureCode(CancellationError(*reason)), "S3 checkpoint operation cancelled");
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
  catch (const std::exception&) {
    throw TransferError(Failure::STORAGE_ERROR, "checkpoint storage operation failed");
  }
}

}  // namespace

ModelStreamerTransferEngine::ModelStreamerTransferEngine(S3Config config, model_streamer::settings::Options model_streamer,
    std::shared_ptr<CaBundleFile> ca_bundle_file)
    : ca_bundle_file_(std::move(ca_bundle_file)), store_(std::make_shared<const S3StorageBackend>(std::move(config))), model_streamer_(std::move(model_streamer)),
      gate_(std::make_shared<ModelStreamerSessionGate>())
{
  ValidateModelStreamerEnvironment(store_->config().transfer);
  // Create the session of the configured store now, so that invalid restore
  // settings fail at startup.
  const auto& connection = store_->config().transfer.connection;
  sessions_.push_back(Session{connection, CreateRestore(connection)});
}

std::shared_ptr<ModelStreamerRestore>
ModelStreamerTransferEngine::CreateRestore(const S3Connection& connection) const
{
  model_streamer_.ValidateEnvironment();
  return std::make_shared<ModelStreamerRestore>(
      ModelStreamerSessionOptions{connection.region, connection.endpoint, connection.access_key_id,
                                  connection.secret_access_key, connection.session_token,
                                  connection.use_virtual_addressing},
      store_->config().transfer.restore_timeout, model_streamer_, gate_);
}

// Existing callers keep a replaced or removed wrapper until they finish cleanup.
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
      return session.restore;
    }
  }
  if (sessions_.size() == kMaxRestoreSessions) {
    // Each session holds its own reader memory and connections. Make room by
    // removing a session that no restore is using.
    const auto idle = std::find_if(sessions_.begin(), sessions_.end(),
        [](const Session& session) { return session.restore.use_count() == 1; });
    if (idle == sessions_.end())
      throw TransferError(Failure::STORAGE_UNAVAILABLE, "too many S3 stores are being restored at once");
    previous = std::move(idle->restore);
    sessions_.erase(idle);
  }
  return sessions_.emplace_back(Session{connection, CreateRestore(connection)}).restore;
}

IoEngine
ModelStreamerTransferEngine::type() const
{
  return IoEngine::MODEL_STREAMER;
}

RestoreAccess
ModelStreamerTransferEngine::StageRestore(PreparedRestore preparation, const Path& destination, Cancellation cancellation) const
{
  try {
    cancellation.ThrowIfCancelled();
    const auto& connection = preparation.connection ? *preparation.connection : store_->config().transfer.connection;
    AcquireRestore(connection)->Stage(preparation.inventory, destination, cancellation);
    cancellation.ThrowIfCancelled();
    return {destination, destination, filesystem_storage::OpenDirectory(destination)};
  }
  catch (...) {
    RethrowS3TransferError(std::current_exception(), cancellation);
  }
}

std::shared_ptr<const S3StorageBackend>
ModelStreamerTransferEngine::StoreOf(const std::string& store_id, const StorageBackend* storage) const
{
  if (!storage)
    return store_;
  if (!storage->has_s3())
    throw std::invalid_argument("artifact store must be an S3 store");
  auto config = MakeStoreConfig(store_->config(), store_id, storage->s3());
  if (!storage->s3().ca_bundle().empty()) {
    if (!ca_bundle_file_)
      throw std::invalid_argument("a store CA bundle needs a CA file at startup");
    ca_bundle_file_->Add(storage->s3().ca_bundle());
  }
  return stores_.Acquire(std::move(config));
}

PublishedArtifact
ModelStreamerTransferEngine::ResolveArtifactTarget(const ArtifactTarget& target) const
{
  const auto store = StoreOf(target.store_id(), target.has_storage() ? &target.storage() : nullptr);
  auto artifact = store->ResolveTarget(target);
  if (target.has_storage())
    *artifact.mutable_storage() = target.storage();
  return artifact;
}

void
ModelStreamerTransferEngine::ValidateArtifact(const PublishedArtifact& artifact) const
{
  const auto store = StoreOf(artifact.store_id(), artifact.has_storage() ? &artifact.storage() : nullptr);
  store->ValidateArtifactDescriptor(artifact);
}

PreparedRestore
ModelStreamerTransferEngine::PrepareRestore(const StorageBackend& source, Cancellation cancellation,
    const PublishedArtifact* artifact, bool metadata_only, TransferMode mode) const
{
  if (!artifact || source.has_filesystem())
    throw std::invalid_argument("S3 restore requires an artifact source");
  try {
    const auto store = StoreOf(artifact->store_id(), artifact->has_storage() ? &artifact->storage() : nullptr);
    auto preparation = store->PrepareRestore(*artifact, metadata_only, mode, cancellation);
    preparation.connection = std::make_shared<const S3Connection>(store->config().transfer.connection);
    return preparation;
  }
  catch (...) {
    RethrowS3TransferError(std::current_exception(), cancellation);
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
    const auto store = StoreOf(artifact->store_id(), artifact->has_storage() ? &artifact->storage() : nullptr);
    store->CheckCheckpointDestination(*artifact, cancellation);
    cancellation.ThrowIfCancelled();
    return staging_directory;
  }
  catch (...) {
    RethrowS3TransferError(std::current_exception(), cancellation);
  }
}

CheckpointInventory
ModelStreamerTransferEngine::InspectCheckpoint(const Path& source, const PublishedArtifact* artifact,
    Cancellation cancellation) const
{
  if (!artifact)
    throw std::invalid_argument("S3 checkpoint requires an artifact");
  try {
    const auto store = StoreOf(artifact->store_id(), artifact->has_storage() ? &artifact->storage() : nullptr);
    return store->BuildCheckpointInventory(source, *artifact, cancellation);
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
    const auto& artifact = publication->artifact;
    const auto store = StoreOf(artifact.store_id(), artifact.has_storage() ? &artifact.storage() : nullptr);
    store->PublishCheckpoint(source, std::move(inventory), *publication, cancellation);
  }
  catch (...) {
    RethrowS3TransferError(std::current_exception(), cancellation);
  }
}

}  // namespace snapshot::pagebroker
