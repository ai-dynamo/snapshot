// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

// Internal to the filesystem storage. Declared here for its tests.
namespace snapshot::pagebroker::filesystem_storage {
// Renames from to to in directory and fails with EEXIST when to exists.
using RenameNoReplaceFn = int (*)(int directory, const char* from, const char* to);

// Publishes the complete file temporary as the origin record of directory unless
// a record exists, and removes temporary. Fails with ENOTSUP when the filesystem
// has no rename that keeps an existing file. A null function selects renameat2.
void PublishOriginWithoutLink(int directory, const char* temporary, RenameNoReplaceFn rename_no_replace = nullptr);
}  // namespace snapshot::pagebroker::filesystem_storage
