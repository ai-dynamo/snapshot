// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#include "model_streamer_transfer_engine.hpp"

#include <cstddef>
#include <exception>
#include <stdexcept>
#include <string>
#include <utility>
#include <limits>
#include <map>

#include "gpu/storage_manifest.hpp"
#include "transfer/gpu_extent_source.hpp"
#include "transfer/filesystem/filesystem_storage.hpp"

namespace snapshot::pagebroker {
namespace {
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

namespace {
// Only S3 submission/wait errors pass through this boundary. CUDA errors are
// handled by the GPU consumer after these methods return.
class S3ChunkRead final : public ChunkRead {
 public:
  S3ChunkRead(std::unique_ptr<ChunkRead> read, Cancellation cancellation)
      : read_(std::move(read)), cancellation_(std::move(cancellation)) {}
  void Withdraw() noexcept override { read_->Withdraw(); }
  void Wait() override {
    try { read_->Wait(); }
    catch (...) { RethrowS3TransferError(std::current_exception(), cancellation_); }
  }
 private:
  std::unique_ptr<ChunkRead> read_;
  Cancellation cancellation_;
};
}  // namespace

class ModelStreamerTransferEngine::ExtentSource final : public GpuExtentSource {
 public:
  ExtentSource(const ModelStreamerTransferEngine& engine, std::shared_ptr<const S3Connection> connection,
               std::vector<CheckpointFile> files, const Cancellation& cancellation)
      : engine_(engine), connection_(std::move(connection)), restore_(engine_, *connection_) {
    for (auto& file : files) {
      cancellation.ThrowIfCancelled();
      if (!IsSafeRelativePath(file.relative_path) ||
          file.size_bytes > std::numeric_limits<size_t>::max() ||
          !files_.emplace(file.relative_path, std::move(file)).second)
        throw TransferError(Failure::ARTIFACT_CORRUPT, "invalid GPU extent index");
    }
    cancellation.ThrowIfCancelled();
  }
  std::optional<size_t> Size(const Path& path) const override {
    const auto found = files_.find(path);
    if (found == files_.end()) return std::nullopt;
    return static_cast<size_t>(found->second.size_bytes);
  }
  std::unique_ptr<ChunkReader> Open(const Path& path) override {
    const auto found = files_.find(path);
    if (found == files_.end())
      throw TransferError(Failure::ARTIFACT_CORRUPT, "GPU extent is absent from checkpoint index");
    try {
      // A peer may have stopped the staging coordinator while CRIU ran.
      // Acquire the current coordinator once per file, before the first read.
      return std::make_unique<S3ChunkReader>(engine_, *connection_, found->second);
    } catch (...) { RethrowS3TransferError(std::current_exception(), {}); }
  }
  void Stage(const CheckpointInventory& inventory, const Path& destination, Cancellation cancellation) {
    restore_->Stage(inventory, destination, std::move(cancellation));
  }
 private:
  class S3ChunkReader final : public ChunkReader {
   public:
    S3ChunkReader(const ModelStreamerTransferEngine& engine, const S3Connection& connection,
                  const CheckpointFile& file)
        : restore_(engine, connection),
          reader_(restore_->OpenRanges(file.source_locator, static_cast<size_t>(file.size_bytes))) {}
    std::unique_ptr<ChunkRead> Read(void* destination, size_t offset, size_t bytes,
                                   const Cancellation& cancellation) override {
      try {
        // The local handle drains during unwinding if wrapper allocation fails;
        // a published read always retains its drain owner.
        auto read = reader_->Read(destination, offset, bytes, cancellation);
        return std::make_unique<S3ChunkRead>(std::move(read), cancellation);
      } catch (...) { RethrowS3TransferError(std::current_exception(), cancellation); }
    }
   private:
    RunningRestore restore_;
    std::unique_ptr<ChunkReader> reader_;
  };

  const ModelStreamerTransferEngine& engine_;
  const std::shared_ptr<const S3Connection> connection_;
  // Keep healthy sessions available between staging and subsequent opens.
  RunningRestore restore_;
  std::map<Path, CheckpointFile> files_;
};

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
    if (!preparation.s3_connection)
      throw std::invalid_argument("S3 restore requires a prepared S3 store");
    std::shared_ptr<ExtentSource> source;
    if (!preparation.gpu_extents.empty()) {
      source = std::make_shared<ExtentSource>(*this, std::move(preparation.s3_connection),
          std::move(preparation.gpu_extents), cancellation);
      source->Stage(preparation.inventory, destination, cancellation);
    } else {
      const RunningRestore restore(*this, *preparation.s3_connection);
      restore->Stage(preparation.inventory, destination, cancellation);
    }
    cancellation.ThrowIfCancelled();
    return {destination, destination, filesystem_storage::OpenDirectory(destination), std::move(source)};
  }
  catch (...) {
    RethrowS3TransferError(std::current_exception(), cancellation);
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
    const PublishedArtifact* artifact, InventoryScope scope, TransferMode mode) const
{
  if (!artifact || source.has_filesystem())
    throw std::invalid_argument("S3 restore requires an artifact source");
  try {
    const auto backend = BackendFor(artifact->store_id(), StorageOf(source));
    auto prepared = backend->PrepareRestore(*artifact, scope == InventoryScope::Manifest, mode, cancellation);
    prepared.s3_connection = std::make_shared<const S3Connection>(backend->config().transfer.connection);
    if (scope == InventoryScope::GpuRestore) {
      std::vector<CheckpointFile> staged;
      staged.reserve(prepared.inventory.files.size());
      for (auto& file : prepared.inventory.files) {
        cancellation.ThrowIfCancelled();
        if (gpu::storage::IsGpuDataPath(file.relative_path))
          prepared.gpu_extents.push_back(std::move(file));
        else
          staged.push_back(std::move(file));
      }
      prepared.inventory.files = std::move(staged);
      cancellation.ThrowIfCancelled();
    }
    return prepared;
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
