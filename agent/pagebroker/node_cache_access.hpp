// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <memory>
#include <string>

namespace snapshot::pagebroker {
struct NodeCacheAccessState;

// Holds access to one copy or prevents a reset for the lifetime of a fill.
class NodeCacheCopyAccess {
 public:
  enum class Operation { Read, Publish, Remove, Fill, Reset };

  NodeCacheCopyAccess(std::shared_ptr<NodeCacheAccessState> state, std::string artifact_uid, Operation operation);
  ~NodeCacheCopyAccess();

  NodeCacheCopyAccess(const NodeCacheCopyAccess&) = delete;
  NodeCacheCopyAccess& operator=(const NodeCacheCopyAccess&) = delete;

 private:
  std::shared_ptr<NodeCacheAccessState> state_;
  std::string artifact_uid_;
  Operation operation_;
};

// The broker owns one gate for all operations on a physical artifact.
class NodeCacheAccess {
 public:
  NodeCacheAccess();
  NodeCacheCopyAccess AcquireReset() const;
  std::unique_ptr<NodeCacheCopyAccess> AcquireFill() const;
  std::unique_ptr<NodeCacheCopyAccess> AcquireRead(const std::string& uid) const;
  NodeCacheCopyAccess AcquirePublish(const std::string& uid) const;
  NodeCacheCopyAccess AcquireRemove(const std::string& uid) const;

 private:
  std::shared_ptr<NodeCacheAccessState> state_;
};
}  // namespace snapshot::pagebroker
