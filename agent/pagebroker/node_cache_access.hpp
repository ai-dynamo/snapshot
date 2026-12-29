// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <memory>
#include <string>

namespace snapshot::pagebroker {
struct NodeCacheAccessState;

// Protects one cached copy until the read, publication or removal ends.
class NodeCacheCopyAccess {
 public:
  enum class Operation { Read, Publish, Remove };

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
  std::unique_ptr<NodeCacheCopyAccess> AcquireRead(const std::string& uid) const;
  NodeCacheCopyAccess AcquirePublish(const std::string& uid) const;
  NodeCacheCopyAccess AcquireRemove(const std::string& uid) const;

 private:
  std::shared_ptr<NodeCacheAccessState> state_;
};
}  // namespace snapshot::pagebroker
