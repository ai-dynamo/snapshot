// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstdint>
#include <filesystem>
#include <limits>
#include <string_view>

#include "pagebroker_types.hpp"
#include "transfer/checkpoint_inventory.hpp"
#include "cancellation.hpp"

namespace snapshot::pagebroker::filesystem_storage {
using Path = std::filesystem::path;

// Resolve a configured root and preserve an empty root for a disabled store or cache.
Path CanonicalPath(const Path& path);

// A failed query is a storage error, not a full disk.
uintmax_t AvailableBytes(const Path& filesystem);

// Returns an existing source directory beneath storage_root, rejecting symlink components.
Path SourcePath(const StorageBackend& source, const Path& storage_root);

// Reports whether a filesystem location is lexically beneath root. An empty root
// contains nothing. Does not touch the filesystem; SourcePath still validates the path.
bool IsWithinRoot(const StorageBackend& storage, const Path& root);

// Checks the identity of an artifact, for every kind of store. The UID is one
// path component of valid UTF-8 with no whitespace or control characters. The
// container name is a DNS label. Throws std::invalid_argument.
void ValidateArtifactIdentity(std::string_view uid, std::string_view container);

// Resolves a logical target into the descriptor of its publication. The handle
// is the path of the publication below the directory of the store.
PublishedArtifact ResolveArtifactTarget(const ArtifactTarget& target);

// Returns the directory of a publication in a filesystem store.
StorageBackend ArtifactDirectory(const PublishedArtifact& artifact);

// Throws unless a publication exists beneath storage_root: its directory holds
// a manifest. A directory outside the root is refused before the lookup. Only
// an absent manifest is ARTIFACT_NOT_FOUND; any other error is STORAGE_ERROR,
// which the caller must not take for authoritative absence.
void RequirePublished(const StorageBackend& directory, const Path& storage_root);

// Returns a destination beneath storage_root, rejecting symlink components.
Path DestinationPath(const StorageBackend& destination, const Path& storage_root);

// Creates a new directory with permissions filtered by umask; parents must exist.
// Any existing final entry, including a symlink, is a transaction conflict.
void CreateDirectoryExclusive(const Path& directory, std::filesystem::perms permissions);

// Removes an owned staging tree, restoring directory access without following links.
void RemoveStaging(const Path& directory);

// Copies the planned files into staging and applies saved permissions.
void StageRestore(const CheckpointInventory& inventory, const Path& destination, Cancellation cancellation = {});

// Copies a whole publication to disk and checks cancellation between file chunks.
// A failed copy leaves partial files, which the caller removes.
void CopyPublication(const CheckpointInventory& inventory, const Path& destination, Cancellation cancellation = {});

// Makes a finished copy survive a node crash: flushes the files and directory
// entries of the filesystem that contains directory. The call also waits for
// other writes on that filesystem and does not stop on cancellation.
void SyncFilesystem(const Path& directory);

// Renames an entry, reporting a transaction conflict if the destination exists.
void RenameWithoutOverwrite(const Path& from, const Path& to);

// Scans a checkpoint tree into an inventory, enforcing the entry limit.
CheckpointInventory BuildCheckpointInventory(
    const Path& source, Cancellation cancellation = {}, std::size_t limit = std::numeric_limits<std::size_t>::max());

// Builds a CPU restore inventory that omits the payload directory owned by the GPU engine.
CheckpointInventory BuildCpuRestoreInventory(const Path& source, Cancellation cancellation = {});

// Opens a local directory without following its final symlink.
FileDescriptor OpenDirectory(const Path& directory);

// Retains the source descriptor and scans files for staged restores and full copies.
// A metadata read takes the manifest alone and does not scan.
PreparedRestore PrepareRestore(const StorageBackend& source, const Path& storage_root,
    TransferMode mode, Cancellation cancellation = {}, bool metadata_only = false);

// Returns local access, borrowing the original GPU source when one was prepared.
RestoreAccess CompleteRestore(PreparedRestore preparation, const Path& destination);

// Selects staging or a transaction-specific directory beside the final destination.
Path PrepareCheckpoint(const StorageBackend& destination, const Path& storage_root,
    const Path& staging_directory, const std::string& transaction_id, TransferMode mode);

// Writes the origin record of the artifact that holds destination, whole or not
// at all. An existing record is kept, and an empty origin writes nothing.
// Fails when the existing entry is not a regular file.
void WriteOriginIfAbsent(const StorageBackend& destination, const Path& storage_root, const std::string& origin);

// Publishes by direct rename or staged copy, checking cancellation before promotion.
void PublishCheckpoint(const Path& source, const StorageBackend& destination, const Path& storage_root,
    const CheckpointInventory& inventory, TransferMode mode, Cancellation cancellation = {});
}  // namespace snapshot::pagebroker::filesystem_storage
