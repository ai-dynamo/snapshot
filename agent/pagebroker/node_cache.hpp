// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <exception>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <thread>

#include "transfer/engine/transfer_engine.hpp"

namespace snapshot::pagebroker {
struct NodeCacheAccessState;
struct NodeCacheFillDescriptor;
class Transaction;

// Protects one cached copy until the read, publication or removal ends.
class NodeCacheCopyAccess {
 public:
  enum class Operation { Read, Publish, Remove };

  NodeCacheCopyAccess(std::shared_ptr<NodeCacheAccessState> state, std::string content_uid, Operation operation);
  ~NodeCacheCopyAccess();

  NodeCacheCopyAccess(const NodeCacheCopyAccess&) = delete;
  NodeCacheCopyAccess& operator=(const NodeCacheCopyAccess&) = delete;

 private:
  std::shared_ptr<NodeCacheAccessState> state_;
  std::string content_uid_;
  Operation operation_;
};

// Manages local checkpoint copies. Readers prevent removal.
// Only one request can publish or remove a given copy at a time.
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

  // Holds a reader to prevent removal. Returns null for sources outside the cache.
  // Rejects unsafe paths and copies being published, removed or awaiting cleanup.
  std::unique_ptr<NodeCacheCopyAccess> AcquireReadAccess(const StorageBackend& source) const;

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
  void ReportRecoveryFailure(const std::string& step, const std::exception& error);
  void ClearRecoveryFailure(const std::string& step);

  Path root_;
  std::shared_ptr<NodeCacheAccessState> access_state_;

  bool managed_ = false;
  // Managed startup sets this before serving requests. Only a successful sweep clears it.
  std::atomic<bool> recovering_fills_{false};

  std::mutex recovery_mutex_;
  std::condition_variable_any recovery_ready_;
  std::set<std::string> detached_uids_;

  // Only the recovery worker tracks the last error for each step or copy.
  std::map<std::string, std::string> reported_failures_;

  // Stop and join before destroying any state that the worker uses.
  std::jthread recovery_worker_;
};
}  // namespace snapshot::pagebroker
