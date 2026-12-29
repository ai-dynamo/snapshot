// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "node_cache_access.hpp"
#include "transfer/engine/transfer_engine.hpp"

namespace snapshot::pagebroker {
struct NodeCacheFillDescriptor;
class Transaction;

struct PreparedFillSource {
  std::string container_name;
  std::unique_ptr<NodeCacheCopyAccess> reader;
  PreparedRestore publication;
};

struct PreparedFill {
  uintmax_t size_bytes = 0;
  std::vector<PreparedFillSource> sources;
};

// The broker holds the appropriate artifact lease for each filesystem operation.
class NodeCache {
 public:
  // An empty root means that the daemon has no node cache.
  explicit NodeCache(Path root);
  const Path& root() const { return root_; }
  // Run once before the broker serves requests.
  void CleanupOnStartup() const;
  std::string CopyUidOf(const StorageBackend& source) const;
  // Caller holds a reader or a publication lease for this UID.
  void CheckNoDetachedCopy(const std::string& uid) const;
  // Caller holds a reader during the availability check.
  void CheckFillAvailable(const std::string& artifact_uid) const;
  bool enabled() const { return !root_.empty(); }

  Path FillDirectory(const std::string& artifact_uid, const std::string& transaction_id) const;

  // Checks the request alone, before a transaction exists.
  static StorageBackend::KindCase ValidateFill(const v1::FillNodeCacheRequest& fill);

  // The caller holds transaction.mutex() and a reader for each cached source.
  void StageFill(PreparedFill prepared, const TransferEngine& engine,
      Transaction& transaction, const Path& fill_directory) const;
  // Caller holds transaction.mutex() and the publication lease.
  void PublishFill(Transaction& transaction, const NodeCacheFillDescriptor& fill);

  // Both calls require a reader. Only Inspect walks the copy to count bytes.
  v1::NodeCacheCopyState ProbeCopy(const std::string& uid, const std::string& container);
  v1::InspectNodeCacheCopyComplete InspectCopy(const std::string& uid, const std::function<void()>& check);

  // Caller holds the removal lease for the entire operation.
  void DeleteCopy(const std::string& artifact_uid);

 private:
  std::unique_lock<std::mutex> AcquireInspectionSlot();
  Path CopyDirectory(const std::string& artifact_uid) const;
  Path DetachedCopyPath(const std::string& uid) const;
  bool HasDetachedCopy(const std::string& uid) const;

  // A stuck filesystem call can hold one handler. Retries never wait behind it.
  std::mutex inspection_slot_;
  Path root_;
};
}  // namespace snapshot::pagebroker
