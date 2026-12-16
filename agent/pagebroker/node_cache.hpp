// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstdint>
#include <exception>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>

#include "node_cache_fill_descriptor.hpp"
#include "node_cache_readers.hpp"
#include "transaction.hpp"
#include "transfer/engine/transfer_engine.hpp"

namespace snapshot::pagebroker {
// The checkpoint copies on the local disk of the node. Owns the cache root,
// the readers of each copy and the lock that the cleanup sweep takes. The
// caller owns the transaction of a fill and holds its mutex.
class NodeCache {
 public:
  // An empty root means that the daemon has no node cache.
  explicit NodeCache(Path root);
  bool enabled() const { return !root_.empty(); }

  // Where a fill stages its files, and where the copy is published.
  Path FillDirectory(const std::string& content_uid, const std::string& transaction_id) const;
  Path CopyDirectory(const std::string& content_uid) const;

  // Checks the request alone, before a transaction exists.
  static StorageBackend::KindCase ValidateFill(const v1::FillNodeCacheRequest& fill);
  // The failure code of an error from a fill or its publication.
  static Failure::Code FailureCode(const std::exception& error);

  // Marks the transaction as a fill unless a cleanup sweep is running. Never
  // waits. It can also fail with no sweep running; the caller retries.
  bool TryAdmitFill(Transaction& transaction);
  bool CopyExists(const std::string& content_uid) const;
  // Copies every source into fill_directory and returns their total size.
  // Caller holds transaction.mutex(); the transaction owns any created staging.
  uintmax_t StageFill(const v1::FillNodeCacheRequest& fill, const TransferEngine& engine,
      Transaction& transaction, const Path& fill_directory) const;
  // Renames the staged fill to its copy directory. Caller holds transaction.mutex().
  void PublishFill(Transaction& transaction, const NodeCacheFillDescriptor& fill);

  // Removes a copy. Refuses while a restore reads it.
  void DeleteCopy(const std::string& content_uid);

  // No fill starts and no delete runs while the returned lock is held.
  [[nodiscard]] std::unique_lock<std::shared_mutex> BlockFillsAndDeletes();
  // Removes what interrupted fills left. Caller holds the lock above.
  void RemoveFillDirectories() const;

  // Returns a reader when the restore source is a copy in this cache, else null.
  std::unique_ptr<NodeCacheReader> HoldReader(const StorageBackend& source) const;

 private:
  Path root_;
  std::shared_ptr<NodeCacheReaders> readers_ = std::make_shared<NodeCacheReaders>();
  // The cleanup sweep excludes fill admission and deletion until it finishes.
  std::shared_mutex maintenance_mutex_;
};
}  // namespace snapshot::pagebroker
