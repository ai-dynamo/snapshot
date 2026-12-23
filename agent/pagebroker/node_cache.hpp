// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <exception>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <thread>

#include "node_cache_readers.hpp"
#include "transaction.hpp"
#include "transfer/engine/transfer_engine.hpp"

namespace snapshot::pagebroker {
// Manages local checkpoint copies. The caller owns each fill transaction and holds its mutex.
class NodeCache {
 public:
  // An empty root means that the daemon has no node cache.
  explicit NodeCache(Path root);
  void StartRecovery();
  bool RecoveringFills() const { return recovering_fills_.load(); }
  void CheckFillAvailable(const std::string& content_uid) const;
  bool enabled() const { return !root_.empty(); }

  // Where a fill stages its files, and where the copy is published.
  Path FillDirectory(const std::string& content_uid, const std::string& transaction_id) const;
  Path CopyDirectory(const std::string& content_uid) const;

  // Checks the request alone, before a transaction exists.
  static StorageBackend::KindCase ValidateFill(const v1::FillNodeCacheRequest& fill);
  // The failure code of an error from a fill or its publication.
  static Failure::Code FailureCode(const std::exception& error);

  // Mark the fill unless startup is still removing interrupted fills.
  bool TryAdmitFill(Transaction& transaction);
  // Copies every source into fill_directory and returns their total size.
  // Caller holds transaction.mutex(); the transaction owns any created staging.
  uintmax_t StageFill(const v1::FillNodeCacheRequest& fill, const TransferEngine& engine,
      Transaction& transaction, const Path& fill_directory) const;
  // Renames the staged fill to its copy directory. Caller holds transaction.mutex().
  void PublishFill(Transaction& transaction, const NodeCacheFillDescriptor& fill);

  // Removes a copy. Refuses while a restore or fill reads it.
  void DeleteCopy(const std::string& content_uid);

  // Returns a reader when the source is a copy in this cache, else null.
  std::unique_ptr<NodeCacheReader> HoldReader(const StorageBackend& source) const;

 private:
  Path DetachedCopyPath(const std::string& uid) const;
  bool HasDetachedCopy(const std::string& uid) const;
  void CheckNoDetachedCopy(const std::string& uid) const;

  void Recover(std::stop_token stop);
  void RecoverFills();
  void RemoveFillDirectories() const;
  bool DiscoverDetachedCopies();
  void QueueDetached(const std::string& uid);
  std::set<std::string> TakeDetachedCopies(std::stop_token stop, bool startup_pending);
  bool RemoveDetachedCopies(std::stop_token stop, const std::set<std::string>& pending);
  void RemoveDetached(const std::string& uid);
  void WaitForRecoveryRetry(std::stop_token stop);

  Path root_;
  std::shared_ptr<NodeCacheCopyClaims> claims_ = std::make_shared<NodeCacheCopyClaims>();

  bool managed_ = false;
  // Managed startup sets this before serving requests. Only a successful sweep clears it.
  std::atomic<bool> recovering_fills_{false};

  std::mutex recovery_mutex_;
  std::condition_variable_any recovery_ready_;
  std::set<std::string> detached_uids_;

  // Stop and join before destroying any state that the worker uses.
  std::jthread recovery_worker_;
};
}  // namespace snapshot::pagebroker
