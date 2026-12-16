// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#include "node_cache_fill_descriptor.hpp"

#include <utility>

namespace snapshot::pagebroker {
NodeCacheFillDescriptor::NodeCacheFillDescriptor(Path fill_directory, Path final_directory)
    : fill_directory_(std::move(fill_directory)), final_directory_(std::move(final_directory))
{
}

const Path&
NodeCacheFillDescriptor::fill_directory() const
{
  return fill_directory_;
}

const Path&
NodeCacheFillDescriptor::final_directory() const
{
  return final_directory_;
}
}  // namespace snapshot::pagebroker
