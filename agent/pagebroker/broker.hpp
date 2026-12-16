// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <chrono>
#include <deque>
#include <exception>
#include <functional>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <system_error>
#include <optional>
#include <unordered_map>
#include <vector>

#include "checkpoint_transaction_descriptor.hpp"
#include "pagebroker_types.hpp"
#include "restore_transaction_descriptor.hpp"
#include "transaction.hpp"
#include "transaction_defaults.hpp"
#include "s3_config.hpp"
#include "model_streamer_config.hpp"
#include "transfer/engine/transfer_engine.hpp"

namespace snapshot::pagebroker {
class Broker {
 public:
  Broker(Path staging_root, Path storage_root, gpu::GpuEnginePtr gpu_engine = nullptr,
      std::optional<S3Config> config = std::nullopt,
      std::chrono::seconds lifetime = kDefaultTransactionLifetime, model_streamer::settings::Options model_streamer = {},
      Path node_cache_root = {}, Path filesystem_store_root = {},
      unsigned request_store_transactions = kDefaultS3ActiveTransactions);
  ~Broker();
  Response HandleGpuRequest(const Request& request, CancellationPtr cancellation,
                            std::vector<FileDescriptor> target_descriptors);
  Response HandleRequest(const Request& request);
  void ReapExpiredTransactions(std::chrono::steady_clock::time_point now);
  using Clock = std::function<std::chrono::steady_clock::time_point()>;
  void SetClock(Clock clock);
  // Stops admission and signals transfer/GPU cancellation without taking transaction
  // mutexes or waiting for work to finish. Safe to call repeatedly; callers drain handlers.
  void Shutdown();

 private:
  friend class BrokerTransferTest;
  using Engines = std::vector<std::unique_ptr<TransferEngine>>;
  using TransactionHandle = std::shared_ptr<Transaction>;
  using Transactions = std::unordered_map<std::string, TransactionHandle>;
  struct TerminalTransaction {
    std::string id;
    TransactionHandle transaction;
    std::chrono::steady_clock::time_point completed;
  };

  const TransferEngine& Engine(IoEngine engine_type) const;
  const TransferEngine& Engine(const IOEngine& engine) const;
  const TransferEngine& ArtifactEngine(const IOEngine* engine = nullptr) const;
  // Serves a target or a descriptor whose store is a directory.
  const TransferEngine& FilesystemArtifactEngine(const IOEngine* engine = nullptr) const;
  Response Metadata(const Request& request);
  Response FillNodeCache(const Request& request);
  // Caller holds transaction.mutex(); the transaction owns any created staging.
  uintmax_t StageNodeCacheFillLocked(const v1::FillNodeCacheRequest& fill, const TransferEngine& engine,
      Transaction& transaction, const Path& fill_directory);
  Response DeleteNodeCacheCopy(const Request& request);
  Response CleanNodeCacheFills(const Request& request);
  // Returns a reader when the restore source is a node cache copy, else null.
  std::unique_ptr<NodeCacheReader> HoldNodeCacheReader(const StorageBackend& source) const;
  TransactionHandle CreateOrGetTransaction(const std::string& transaction_id);
  TransactionHandle FindTransaction(const std::string& transaction_id);
  // Acquires transactions_mutex_ and removes only the matching transaction instance.
  void EraseTransaction(const std::string& id, const TransactionHandle& transaction);
  std::vector<std::pair<std::string, TransactionHandle>> TransactionSnapshot();
  // Attempts retention without waiting for the transaction mutex. Caller must not hold it.
  void RetainTerminalTransaction(const std::string& transaction_id);
  // Caller must hold transaction->mutex().
  void RetainTerminalTransactionLocked(const std::string& id, const TransactionHandle& transaction);
  void ReapTerminalTransactions(std::chrono::steady_clock::time_point now);
  bool ReserveStaging(uintmax_t bytes);
  void ReleaseStaging(uintmax_t bytes);
  // Caller must hold transaction->mutex(); no capture directory has been acquired.
  Response RejectBeforeOwnership(const Request& request, const TransactionHandle& transaction,
      Failure::Code code, const std::string& message);
  Response AbortStaging(
      const Request& request, Transaction& transaction, const Path& staging_directory, const std::exception& error);
  Response PrepareDirectCheckpoint(const Request& request);
  Response ExecuteGpu(const Request& request, const Transaction::GpuOperationPtr& operation,
                      std::unique_lock<std::mutex> lock);
  Response Restore(const Request& request);
  Response DirectRestore(const Request& request);
  Response StageRestore(const Request& request, const StorageBackend& source, const TransferEngine& engine,
      const PublishedArtifact* artifact = nullptr, std::unique_ptr<NodeCacheReader> node_cache_reader = {});
  Response PrepareCheckpoint(const Request& request);
  Response StageCheckpoint(const Request& request, const StorageBackend& destination, const TransferEngine& engine,
      const PublishedArtifact* artifact = nullptr, std::string origin = {});
  // The Snapshot Agent sends COMMIT after CRIU returns; the provider will send it directly later.
  Response Commit(const Request& request);
  Response CleanupRestore(
      const Request& request, Transaction& transaction, const RestoreTransactionDescriptor& descriptor);
  Response PublishCheckpoint(
      const Request& request, Transaction& transaction, const CheckpointTransactionDescriptor& descriptor);
  Response Abort(const Request& request);
  std::chrono::seconds lifetime_;
  Path staging_root_;
  Path node_cache_root_;
  std::shared_ptr<NodeCacheReaders> node_cache_readers_ = std::make_shared<NodeCacheReaders>();
  // The cleanup sweep excludes fill admission and deletion until it finishes.
  std::shared_mutex node_cache_maintenance_mutex_;
  Engines io_engines_;
  // True when the daemon started with an S3 store for requests that name no storage.
  bool startup_store_ = false;
  gpu::GpuEnginePtr gpu_engine_;
  std::shared_ptr<TransactionResources> resources_;
  // Admission for requests that name an S3 store when the daemon has no startup store.
  // A limit of zero refuses them. Filesystem requests keep their own paths and take no part in it.
  std::shared_ptr<TransactionResources> request_store_resources_;
  std::shared_ptr<TransactionResources> ResourcesFor(const StorageBackend& storage, bool direct) const;
  std::mutex transactions_mutex_;
  Transactions transactions_;
  bool stopping_ = false;
  std::mutex terminal_transactions_mutex_;
  std::deque<TerminalTransaction> terminal_transactions_;
  uintmax_t reserved_staging_bytes_ = 0;
  Clock now_ = [] { return std::chrono::steady_clock::now(); };
};
}  // namespace snapshot::pagebroker
