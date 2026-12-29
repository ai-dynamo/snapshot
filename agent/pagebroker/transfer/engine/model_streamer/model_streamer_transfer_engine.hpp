// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <memory>
#include <mutex>
#include <vector>

#include "s3_config.hpp"
#include "model_streamer_config.hpp"
#include "transfer/s3/s3_storage_backend.hpp"

#include "model_streamer_restore.hpp"
#include "transfer/engine/transfer_engine.hpp"

namespace snapshot::pagebroker {
// Artifact operations require descriptors resolved or validated by this engine
// at request admission through ResolveArtifactTarget() or ValidateArtifact().
// A request that names its S3 storage uses that store. A request that names none
// uses the startup store, when the engine has one.
// Restore coordinators and their native sessions exist only while a restore runs.
class ModelStreamerTransferEngine final : public TransferEngine {
 public:
  // Serves the startup store for requests that name no storage.
  explicit ModelStreamerTransferEngine(S3Config config, model_streamer::settings::Options model_streamer = {});

  // Serves only the stores that requests name. Limits and timeouts come from defaults.
  explicit ModelStreamerTransferEngine(S3TransferOptions defaults, model_streamer::settings::Options model_streamer = {});

  // Identifies the Model Streamer transfer implementation.
  IoEngine type() const override;

  // Loads and validates the published index and payload keys for staging.
  PreparedRestore PrepareRestore(const StorageBackend& source, Cancellation cancellation = {},
      const PublishedArtifact* artifact = nullptr, InventoryScope scope = InventoryScope::Restore,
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
  CheckpointInventory InspectCheckpoint(const Path& source, const StorageBackend& destination,
      const PublishedArtifact* artifact = nullptr,
      Cancellation cancellation = {}) const override;

  // Delegates checkpoint publication and retry state to the storage backend.
  // Requires a staged checkpoint accepted by PrepareCheckpoint.
  void PublishCheckpoint(const Path& source, const StorageBackend& destination, CheckpointInventory inventory,
      CheckpointPublication* publication = nullptr, Cancellation cancellation = {},
      TransferMode mode = TransferMode::Staged) const override;

  // Resolves a logical artifact target in the S3 store that the target names.
  PublishedArtifact ResolveArtifactTarget(const ArtifactTarget& target) const override;

  // Validates the store identity and handle of an S3 publication descriptor.
  void ValidateArtifact(const PublishedArtifact& artifact, const StorageBackend& storage = {}) const override;

 private:
  // The store of a request: built from the storage that it names for this
  // call, else the startup store.
  std::shared_ptr<const S3StorageBackend> BackendFor(const std::string& store_id, const S3Storage* storage) const;

  // One native restore session and the connection it is fixed to.
  struct RestoreSession {
    S3Connection connection;
    std::shared_ptr<ModelStreamerRestore> restore;
  };

  // Creates a coordinator for native restore submissions to one connection.
  std::shared_ptr<ModelStreamerRestore> CreateRestore(const S3Connection& connection) const;

  // Returns the coordinator of the connection: a healthy one is reused, a
  // failed one is replaced, and a new connection gets its own. Counts the
  // caller as a running restore; pair it with ReleaseRestore().
  std::shared_ptr<ModelStreamerRestore> AcquireRestore(const S3Connection& connection) const;

  // Ends one running restore. After the last one, destroys every coordinator,
  // so that an idle PageBroker holds no native session or worker. The caller
  // waits here for the sessions to end.
  void ReleaseRestore() const noexcept;

  // Holds the coordinator of one restore from AcquireRestore() to ReleaseRestore().
  class RunningRestore;
  class ExtentSource;
  const S3TransferOptions defaults_;
  const model_streamer::settings::Options model_streamer_;
  // Counts the S3 operations of every store, so that uploadActiveFiles and the
  // upload buffer bound the process and not each store.
  const std::shared_ptr<S3OperationPermits> operation_permits_;
  // The startup store. Null when the engine serves only the stores that requests name.
  const std::shared_ptr<const S3StorageBackend> store_;
  // Shared by every coordinator, so that they end their native sessions
  // together and stage within one set of batch slots.
  const std::shared_ptr<ModelStreamerRestoreResources> restore_resources_;
  mutable std::mutex restore_mutex_;
  // The coordinators that running restores use or may use again. Empty while
  // no restore runs.
  mutable std::vector<RestoreSession> sessions_;
  // Guarded by restore_mutex_.
  mutable std::size_t running_restores_ = 0;
};
}  // namespace snapshot::pagebroker
