// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <memory>

#include "transfer/engine/transfer_engine.hpp"
#include "file_descriptor.hpp"
#include "node_cache_access.hpp"

namespace snapshot::pagebroker {
class RestoreTransactionDescriptor {
 public:
  explicit RestoreTransactionDescriptor(Path staging_directory, FileDescriptor source = FileDescriptor(-1),
      std::unique_ptr<NodeCacheCopyAccess> node_cache_reader = {});

  const Path& staging_directory() const;
  void ReleaseReader()
  {
    source_ = FileDescriptor(-1);
    node_cache_reader_.reset();
  }

  int source_fd() const
  {
    return source_.get();
  }

 private:
  Path staging_directory_;
  // Keeps a node cache copy from deletion while this restore reads it.
  std::unique_ptr<NodeCacheCopyAccess> node_cache_reader_;
  FileDescriptor source_;
};
}  // namespace snapshot::pagebroker
