// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstdint>
#include <exception>
#include <string>

#include "transaction.hpp"
#include "transfer/engine/transfer_engine.hpp"

namespace snapshot::pagebroker {
// Owns the node cache root and stages and publishes copies on the local disk.
// The broker owns the transaction and holds its mutex during both operations.
class NodeCache {
 public:
  // An empty root means that the daemon has no node cache.
  explicit NodeCache(Path root);
  const Path& root() const { return root_; }
  bool enabled() const { return !root_.empty(); }

  // Where a fill stages its files, and where the copy is published.
  Path FillDirectory(const std::string& content_uid, const std::string& transaction_id) const;
  Path CopyDirectory(const std::string& content_uid) const;

  // Checks the request alone, before a transaction exists.
  static StorageBackend::KindCase ValidateFill(const v1::FillNodeCacheRequest& fill);
  // The failure code of an error from a fill or its publication.
  static Failure::Code FailureCode(const std::exception& error);

  bool CopyExists(const std::string& content_uid) const;
  // Copies every source into fill_directory and returns their total size.
  // Caller holds transaction.mutex(); the transaction owns any created staging.
  uintmax_t StageFill(const v1::FillNodeCacheRequest& fill, const TransferEngine& engine,
      Transaction& transaction, const Path& fill_directory) const;
  // Renames the staged fill to its copy directory. Caller holds transaction.mutex().
  void PublishFill(Transaction& transaction, const NodeCacheFillDescriptor& fill);

 private:
  Path root_;
};
}  // namespace snapshot::pagebroker
