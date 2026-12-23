// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#include "restore_transaction_descriptor.hpp"

#include <utility>

namespace snapshot::pagebroker {
RestoreTransactionDescriptor::RestoreTransactionDescriptor(Path staging_directory, FileDescriptor source,
    std::unique_ptr<NodeCacheCopyAccess> node_cache_reader)
    : staging_directory_(std::move(staging_directory)), node_cache_reader_(std::move(node_cache_reader)),
      source_(std::move(source))
{
}

const Path&
RestoreTransactionDescriptor::staging_directory() const
{
  return staging_directory_;
}
}  // namespace snapshot::pagebroker
