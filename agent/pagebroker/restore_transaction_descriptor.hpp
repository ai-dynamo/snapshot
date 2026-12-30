// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "transfer/engine/transfer_engine.hpp"
#include "file_descriptor.hpp"

namespace snapshot::pagebroker {
class RestoreTransactionDescriptor {
 public:
  explicit RestoreTransactionDescriptor(Path staging_directory, FileDescriptor source = FileDescriptor(-1),
      std::shared_ptr<GpuExtentSource> gpu_source = {});
  const std::shared_ptr<GpuExtentSource>& gpu_source() const { return gpu_source_; }
  void ReleaseGpuSource() { gpu_source_.reset(); }

  const Path& staging_directory() const;
  int source_fd() const
  {
    return source_.get();
  }

 private:
  Path staging_directory_;
  FileDescriptor source_;
  std::shared_ptr<GpuExtentSource> gpu_source_;
};
}  // namespace snapshot::pagebroker
