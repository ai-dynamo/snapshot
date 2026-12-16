// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "transfer/checkpoint_inventory.hpp"

namespace snapshot::pagebroker {
class NodeCacheFillDescriptor {
 public:
  NodeCacheFillDescriptor(Path fill_directory, Path final_directory);

  const Path& fill_directory() const;
  const Path& final_directory() const;

 private:
  Path fill_directory_;
  Path final_directory_;
};
}  // namespace snapshot::pagebroker
