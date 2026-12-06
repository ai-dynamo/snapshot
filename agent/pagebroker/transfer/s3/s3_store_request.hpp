// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "pagebroker_types.hpp"
#include "s3_config.hpp"

namespace snapshot::pagebroker {
// Builds the settings of the store named in a request. Limits, timeouts and
// the CA file shared by all stores come from startup. Throws std::invalid_argument
// for an invalid store. The message excludes credentials.
S3Config MakeStoreConfig(const S3Config& defaults, const std::string& store_id, const S3Storage& storage);

// The part of an artifact that a reply may carry: the store ID, the handle,
// and a filesystem store. An S3 store is left out: it can hold credentials.
PublishedArtifact ArtifactDescriptor(const PublishedArtifact& artifact);
}  // namespace snapshot::pagebroker
