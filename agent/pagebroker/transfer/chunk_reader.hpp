// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstddef>
#include <memory>

#include "cancellation.hpp"

namespace snapshot::pagebroker {
// One owner retains this handle until the producer cannot access its buffer.
// Serialize Withdraw, Wait and destruction of a handle. A synchronized
// handoff to another thread is safe.
class ChunkRead {
 public:
  // An abandoned read withdraws pending admission and drains without throwing.
  virtual ~ChunkRead() = default;
  virtual void Withdraw() noexcept = 0;
  // Returns or throws only after all producer access to the destination ends.
  virtual void Wait() = 0;
};

// Lanes may submit different offsets concurrently. The caller retains the
// reader until the blocking pool Restore returns, including failure drains.
class ChunkReader {
 public:
  virtual ~ChunkReader() = default;
  // Submit asynchronously. Return a non-null owner, or throw after stopping
  // all access to destination. Cancellation must never expose partial bytes.
  virtual std::unique_ptr<ChunkRead> Read(
      void* destination, std::size_t offset, std::size_t size,
      const Cancellation& cancellation) = 0;
};
}  // namespace snapshot::pagebroker
