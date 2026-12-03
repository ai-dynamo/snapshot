// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#include "s3_store_request.hpp"

#include <stdexcept>
#include <utility>

namespace snapshot::pagebroker {

S3Config
MakeStoreConfig(const S3Config& defaults, const std::string& store_id, const S3Storage& storage)
{
  if (!IsValidStoreID(store_id))
    throw std::invalid_argument("S3 storeId must be a nonempty bounded identifier");
  if (storage.region().empty() ||
      !(storage.endpoint().starts_with(kHttpsEndpointPrefix) ||
          (storage.allow_http() && storage.endpoint().starts_with(kHttpEndpointPrefix))))
    throw std::invalid_argument("invalid S3 endpoint or region");
  const auto& addressing = storage.addressing();
  if (!addressing.empty() && addressing != kPathAddressing && addressing != kVirtualAddressing)
    throw std::invalid_argument("invalid S3 addressing mode");
  if (!storage.ca_bundle().empty())
    throw std::invalid_argument("a CA bundle for each store is not supported");

  S3Config config = defaults;
  config.store_id = store_id;
  config.bucket = storage.bucket();
  config.prefix = storage.prefix();
  auto& connection = config.transfer.connection;
  connection.region = storage.region();
  connection.endpoint = storage.endpoint();
  connection.use_virtual_addressing = addressing != kPathAddressing;
  if (storage.credentials().empty())
    connection.ClearCredentials();
  else
    connection = ParseS3Credentials(storage.credentials(), std::move(connection));
  config.transfer.Validate();
  config.ValidateLocation();
  return config;
}

PublishedArtifact
ArtifactDescriptor(const PublishedArtifact& artifact)
{
  PublishedArtifact descriptor;
  descriptor.set_store_id(artifact.store_id());
  descriptor.set_artifact_handle(artifact.artifact_handle());
  if (artifact.storage().has_filesystem())
    *descriptor.mutable_storage()->mutable_filesystem() = artifact.storage().filesystem();
  return descriptor;
}
}  // namespace snapshot::pagebroker
