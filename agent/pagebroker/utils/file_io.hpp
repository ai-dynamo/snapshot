// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <unistd.h>

#include <cerrno>
#include <cstddef>
#include <string_view>

namespace snapshot::pagebroker::utils {
// Writes all of bytes to descriptor. Returns false on failure and leaves the
// cause in errno; a write that makes no progress leaves errno unchanged.
inline bool
WriteAll(int descriptor, std::string_view bytes)
{
  std::size_t written = 0;
  while (written < bytes.size()) {
    const auto count = write(descriptor, bytes.data() + written, bytes.size() - written);
    if (count < 0 && errno == EINTR)
      continue;
    if (count <= 0)
      return false;
    written += static_cast<std::size_t>(count);
  }
  return true;
}
}  // namespace snapshot::pagebroker::utils
