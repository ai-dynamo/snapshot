// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <memory>
#include <mutex>
#include <vector>

#include "s3_config.hpp"
#include "transfer/s3/ca_bundle_file.hpp"
#include "model_streamer_config.hpp"
#include "transfer/s3/s3_store_cache.hpp"

#include "model_streamer_restore.hpp"
#include "transfer/engine/transfer_engine.hpp"

namespace snapshot::pagebroker {
// Artifact operations require descriptors resolved or validated by this engine
// at request admission through ResolveArtifactTarget() or ValidateArtifact().
class ModelStreamerTransferEngine final : public TransferEngine {
 public:
  // Sets the default S3 store for artifact operations.
  explicit ModelStreamerTransferEngine(S3Config config, model_streamer::settings::Options model_streamer = {},
      std::shared_ptr<CaBundleFile> ca_bundle_file = nullptr);

  // Identifies the Model Streamer transfer implementation.
  IoEngine type() const override;

  // Loads and validates the published index and payload keys for staging.
  PreparedRestore PrepareRestore(const StorageBackend& source, Cancellation cancellation = {},
      const PublishedArtifact* artifact = nullptr, bool metadata_only = false,
      TransferMode mode = TransferMode::Staged) const override;

  // Streams prepared S3 objects into owned local staging.
  // Requires preparation from this engine's PrepareRestore.
  RestoreAccess StageRestore(PreparedRestore preparation, const Path& destination,
      Cancellation cancellation = {}) const override;

  // Selects local capture for a staged S3 checkpoint.
  Path PrepareCheckpoint(const StorageBackend& destination, const Path& staging_directory,
      const std::string& transaction_id, TransferMode mode = TransferMode::Staged,
      const PublishedArtifact* artifact = nullptr, Cancellation cancellation = {}) const override;

  // Scans local checkpoint output before publication admission.
  CheckpointInventory InspectCheckpoint(const Path& source, const PublishedArtifact* artifact = nullptr,
      Cancellation cancellation = {}) const override;

  // Delegates checkpoint publication and retry state to the storage backend.
  // Requires a staged checkpoint accepted by PrepareCheckpoint.
  void PublishCheckpoint(const Path& source, const StorageBackend& destination, CheckpointInventory inventory,
      CheckpointPublication* publication = nullptr, Cancellation cancellation = {},
      TransferMode mode = TransferMode::Staged) const override;

  // Resolves a logical artifact target in its S3 store.
  PublishedArtifact ResolveArtifactTarget(const ArtifactTarget& target) const override;

  // Validates the store identity and handle of an S3 publication descriptor.
  void ValidateArtifact(const PublishedArtifact& artifact) const override;

 private:
  // Checks restore settings at startup; process-level settings must remain fixed.

  friend class ModelStreamerTransferEngineTestPeer;
  // One native restore session and the connection it is fixed to.
  struct Session {
    S3Connection connection;
    std::shared_ptr<ModelStreamerRestore> restore;
  };

  // Creates a coordinator for native restore submissions to one connection.
  std::shared_ptr<ModelStreamerRestore> CreateRestore(const S3Connection& connection) const;

  // Returns the coordinator of the connection: a healthy one is reused, a
  // failed one is replaced, and a new connection gets its own. Throws
  // STORAGE_UNAVAILABLE when the session limit is reached and every session
  // has a restore in progress.
  std::shared_ptr<ModelStreamerRestore> AcquireRestore(const S3Connection& connection) const;
  // Returns the backend of the request's store, or the configured backend.
  std::shared_ptr<const S3StorageBackend> StoreOf(const std::string& store_id, const StorageBackend* storage) const;

  const std::shared_ptr<CaBundleFile> ca_bundle_file_;
  const std::shared_ptr<const S3StorageBackend> store_;
  mutable S3StoreCache stores_;
  const model_streamer::settings::Options model_streamer_;
  // Shared by every session, so that they end their native sessions together.
  const std::shared_ptr<ModelStreamerSessionGate> gate_;
  mutable std::mutex restore_mutex_;
  mutable std::vector<Session> sessions_;
};
}  // namespace snapshot::pagebroker
