// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstddef>
#include <filesystem>
#include <memory>
#include <optional>

#include "transfer/chunk_reader.hpp"

namespace snapshot::pagebroker {
// Immutable indexed GPU payloads relative to the publication root. Each
// reader retains its coordinator. Keep the reader alive until its reads drain.
class GpuExtentSource {
 public:
  virtual ~GpuExtentSource() = default;
  virtual std::optional<std::size_t> Size(const std::filesystem::path& relative_path) const = 0;
  virtual std::unique_ptr<ChunkReader> Open(const std::filesystem::path& relative_path) = 0;
};
}  // namespace snapshot::pagebroker
