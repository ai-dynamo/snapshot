/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: Apache-2.0
 */

#include "storage_manifest.hpp"

#include <unistd.h>

#include <cstdlib>
#include <array>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <string>
#include <vector>

namespace storage = snapshot::pagebroker::gpu::storage;

namespace {

constexpr const char *kSourceA = "GPU-00000000-0000-0000-0000-00000000000a";
constexpr const char *kSourceB = "GPU-00000000-0000-0000-0000-00000000000b";
constexpr const char *kSourceFallback =
    "GPU-00000000-0000-0000-0000-00000000000c";
constexpr const char *kDestinationA =
    "GPU-10000000-0000-0000-0000-00000000000a";
constexpr const char *kDestinationB =
    "GPU-10000000-0000-0000-0000-00000000000b";
constexpr const char *kDestinationFallback =
    "GPU-10000000-0000-0000-0000-00000000000c";

bool Check(bool condition, const std::string &message) {
  if (!condition) {
    std::cerr << message << "\n";
  }
  return condition;
}

bool TestCanonicalGpuPaths() {
  for (const char* path : {"gpu/1/device-0000.bin", "gpu/2147483647/device-1023.bin"}) {
    if (!Check(storage::IsGpuDataPath(path), std::string("valid GPU path rejected: ") + path)) return false;
  }
  for (const char* path : {"gpu/0/device-0000.bin", "gpu/01/device-0000.bin", "gpu/+1/device-0000.bin",
      "gpu/-1/device-0000.bin", "gpu/1x/device-0000.bin", "gpu/2147483648/device-0000.bin",
      "gpu/4294967295/device-0000.bin", "gpu/4294967296/device-0000.bin", "gpu/1/device-0.bin",
      "gpu/1/device-1024.bin", "gpu/1/device-0000.bin.sidecar", "gpu/1/manifest.txt",
      "gpu/1/device-00000.bin", "gpu/device-0000.bin", "gpu//1/device-0000.bin",
      "manifest.yaml", "/gpu/1/device-0000.bin", "gpu/1/nested/device-0000.bin",
      "gpu/../1/device-0000.bin", "gpu/1/./device-0000.bin", "gpu/1/device-.bin"}) {
    if (!Check(!storage::IsGpuDataPath(path), std::string("invalid GPU path accepted: ") + path)) return false;
  }
  return Check(!storage::IsGpuDataPath(std::string("gpu/1/device-0000.bin\0suffix", 27)), "embedded NUL accepted");
}

bool TestIndexedExtentSizes() {
  const std::vector<storage::GpuDataFile> extents{{kSourceA, 4096, "device-0000.bin"}};
  std::string error;
  auto size = [](const std::string& name) -> std::optional<size_t> {
    return name == "device-0000.bin" ? std::optional<size_t>{4096} : std::nullopt;
  };
  auto wrong = [](const std::string&) { return std::optional<size_t>{8192}; };
  auto missing = [](const std::string&) { return std::optional<size_t>{}; };
  return Check(storage::ValidateExtentSizes(extents, size, &error), error) &&
      Check(!storage::ValidateExtentSizes(extents, wrong, &error), "wrong indexed size accepted") &&
      Check(!storage::ValidateExtentSizes(extents, missing, &error), "missing indexed extent accepted") &&
      Check(storage::ValidateExtentSizes({}, missing, &error), "zero extents rejected");
}

bool TestGPUUUIDParsing() {
  std::array<unsigned char, 16> parsed{};
  std::string canonical;
  return Check(storage::ParseGPUUUID(kSourceA, &parsed),
               "canonical GPU UUID was rejected") &&
         Check(storage::FormatGPUUUID(parsed) == kSourceA,
               "GPU UUID did not round-trip") &&
         Check(storage::CanonicalizeGPUUUID(
                   "00000000-0000-0000-0000-00000000000A", &canonical) &&
                   canonical == kSourceA,
               "bare uppercase GPU UUID was not canonicalized") &&
         Check(!storage::ParseGPUUUID(
                   "GPU-00000000-0000-0000-0000-00000000000g", &parsed),
               "non-hex GPU UUID was accepted") &&
         Check(!storage::ParseGPUUUID("GPU-0000", &parsed),
               "short GPU UUID was accepted");
}

bool TestEqualSizeNonOrderPreservingMap() {
  const std::vector<storage::GpuDataFile> extents{
      {kSourceA, 4096, storage::DeviceFilename(0)},
      {kSourceB, 4096, storage::DeviceFilename(1)},
  };
  // CUDA returns destination B first. Equal sizes must not permit an
  // index-based A/B swap.
  const std::vector<storage::GpuDataRegion> destinations{
      {kDestinationB, 4096},
      {kDestinationA, 4096},
  };
  const std::vector<storage::DevicePair> pairs{
      {kSourceA, kDestinationA},
      {kSourceB, kDestinationB},
      // This GPU is assigned to the container but is not exported by this
      // process. Its explicit fallback pair must not invalidate the subset.
      {kSourceFallback, kDestinationFallback},
  };

  std::vector<storage::TransferJob> jobs;
  std::string error;
  return Check(storage::BuildTransferJobs(extents, destinations, pairs, &jobs,
                                          &error),
               error) &&
         Check(jobs.size() == 2, "expected two transfer jobs") &&
         Check(jobs[0].device_index == 0 && jobs[0].extent_index == 1,
               "destination B was not matched to source B's deterministic "
               "file") &&
         Check(
             jobs[1].device_index == 1 && jobs[1].extent_index == 0,
             "destination A was not matched to source A's deterministic file");
}

bool TestEmptyV4Manifest() {
  char path[] = "/tmp/cuda-storage-manifest-test-XXXXXX";
  const char *directory = mkdtemp(path);
  if (!Check(directory != nullptr, "mkdtemp failed")) {
    return false;
  }

  std::string error;
  std::vector<storage::GpuDataFile> loaded;
  std::vector<storage::TransferJob> jobs;
  const bool result =
      Check(storage::WriteManifest(directory, {}, &error), error) &&
      Check(storage::ReadManifest(directory, &loaded, &error), error) &&
      Check(loaded.empty(), "empty v4 manifest did not round-trip") &&
      Check(storage::BuildTransferJobs(loaded, {}, {}, &jobs, &error), error) &&
      Check(jobs.empty(), "zero-device restore produced transfer jobs");
  std::error_code ignored;
  std::filesystem::remove_all(directory, ignored);
  return result;
}

bool TestNonemptyV4ManifestRoundTrip() {
  char path[] = "/tmp/cuda-storage-manifest-roundtrip-test-XXXXXX";
  const char *directory = mkdtemp(path);
  if (!Check(directory != nullptr, "mkdtemp failed")) {
    return false;
  }
  const std::vector<storage::GpuDataFile> extents{
      {kSourceA, 4096, storage::DeviceFilename(0)},
      {kSourceB, 8192, storage::DeviceFilename(1)},
  };

  std::string error;
  std::vector<storage::GpuDataFile> loaded;
  const auto manifest_path =
      std::filesystem::path(directory) / storage::kManifestName;
  const bool result =
      Check(storage::WriteManifest(directory, extents, &error), error) &&
      Check((std::filesystem::status(manifest_path).permissions() &
             std::filesystem::perms::all) ==
                (std::filesystem::perms::owner_read |
                 std::filesystem::perms::owner_write),
            "committed manifest permissions are not 0600") &&
      Check(storage::ReadManifest(directory, &loaded, &error), error) &&
      Check(loaded.size() == 2 && loaded[0].source_uuid == kSourceA &&
                loaded[0].size == 4096 &&
                loaded[0].filename == "device-0000.bin" &&
                loaded[1].source_uuid == kSourceB && loaded[1].size == 8192 &&
                loaded[1].filename == "device-0001.bin",
            "nonempty v4 manifest did not preserve UUID, size, and filename");
  std::error_code ignored;
  std::filesystem::remove_all(directory, ignored);
  return result;
}

bool TestV1Rejected() {
  char path[] = "/tmp/cuda-storage-manifest-v1-test-XXXXXX";
  const char *directory = mkdtemp(path);
  if (!Check(directory != nullptr, "mkdtemp failed")) {
    return false;
  }
  {
    std::ofstream output(std::filesystem::path(directory) /
                         storage::kManifestName);
    output << "version 1\n"
              "device_count 1\n"
              "device 0 4096 device-0000.bin\n";
  }

  std::vector<storage::GpuDataFile> extents;
  std::string error;
  const bool result = Check(!storage::ReadManifest(directory, &extents, &error),
                            "unsafe v1 manifest was accepted") &&
                      Check(error.find("unsupported GPU manifest version") !=
                                std::string::npos,
                            "v1 rejection did not identify unsupported version");
  std::error_code ignored;
  std::filesystem::remove_all(directory, ignored);
  return result;
}

bool TestV3Rejected() {
  char path[] = "/tmp/cuda-storage-manifest-v3-test-XXXXXX";
  const char *directory = mkdtemp(path);
  if (!Check(directory != nullptr, "mkdtemp failed")) {
    return false;
  }
  {
    std::ofstream output(std::filesystem::path(directory) /
                         storage::kManifestName);
    output << "version 3\n"
              "device_count 1\n"
              "device 0 "
           << kSourceA << " 4096 device-0000.bin " << std::string(64, 'a') << "\n";
  }

  std::vector<storage::GpuDataFile> extents;
  std::string error;
  const bool result =
      Check(!storage::ReadManifest(directory, &extents, &error),
            "old v3 manifest was accepted") &&
      Check(error.find("unsupported GPU manifest version") != std::string::npos,
            "v3 rejection did not identify unsupported version");
  std::error_code ignored;
  std::filesystem::remove_all(directory, ignored);
  return result;
}

bool TestInvalidUnsignedFieldsRejected() {
  char path[] = "/tmp/cuda-storage-manifest-unsigned-test-XXXXXX";
  const char *directory = mkdtemp(path);
  if (!Check(directory != nullptr, "mkdtemp failed")) {
    return false;
  }
  const auto manifest =
      std::filesystem::path(directory) / storage::kManifestName;
  std::vector<storage::GpuDataFile> extents;
  std::string error;
  const auto rejected = [&](const std::string &contents,
                            const std::string &message) {
    std::ofstream(manifest, std::ios::trunc) << contents;
    extents.clear();
    error.clear();
    return Check(!storage::ReadManifest(directory, &extents, &error), message);
  };

  const std::string device_prefix =
      std::string("version 4\ndevice_count 1\ndevice 0 ") + kSourceA;
  const bool result =
      rejected("version -1\ndevice_count 0\n",
               "negative manifest version was accepted") &&
      rejected("version +4\ndevice_count 0\n",
               "explicitly signed manifest version was accepted") &&
      rejected("version 4\ndevice_count -1\n",
               "negative device count was accepted") &&
      rejected("version 4\ndevice_count +1\n",
               "explicitly signed device count was accepted") &&
      rejected(std::string("version 4\ndevice_count 1\ndevice -1 ") +
                   kSourceA + " 1 device-0000.bin\n",
               "negative device index was accepted") &&
      rejected(device_prefix + " -1 device-0000.bin\n",
               "negative extent size was accepted") &&
      rejected(device_prefix + " +1 device-0000.bin\n",
               "explicitly signed extent size was accepted") &&
      rejected(device_prefix +
                   " 184467440737095516160 device-0000.bin\n",
               "overflowing extent size was accepted");
  std::error_code ignored;
  std::filesystem::remove_all(directory, ignored);
  return result;
}

bool TestManifestSymlinkRejected() {
  char path[] = "/tmp/cuda-storage-manifest-symlink-test-XXXXXX";
  const char *directory = mkdtemp(path);
  if (!Check(directory != nullptr, "mkdtemp failed")) {
    return false;
  }
  const auto target = std::filesystem::path(directory) / "target.txt";
  const auto manifest =
      std::filesystem::path(directory) / storage::kManifestName;
  {
    std::ofstream output(target);
    output << "version 4\ndevice_count 0\n";
  }
  const bool linked = symlink(target.c_str(), manifest.c_str()) == 0;

  std::vector<storage::GpuDataFile> extents;
  std::string error;
  const bool rejected =
      linked && !storage::ReadManifest(directory, &extents, &error);
  std::error_code ignored;
  std::filesystem::remove_all(directory, ignored);
  return Check(linked, "failed to create manifest symlink fixture") &&
         Check(rejected, "GPU manifest symlink was accepted");
}

bool TestUnconsumedExtentRejected() {
  const std::vector<storage::GpuDataFile> extents{
      {kSourceA, 4096, storage::DeviceFilename(0)},
      {kSourceB, 4096, storage::DeviceFilename(1)},
  };
  const std::vector<storage::GpuDataRegion> destinations{{kSourceA, 4096}};
  std::vector<storage::TransferJob> jobs;
  std::string error;
  return Check(
      !storage::BuildTransferJobs(extents, destinations, {}, &jobs, &error),
      "restore accepted an unconsumed saved extent");
}

bool TestUnsafeMappingsRejected() {
  const std::vector<storage::GpuDataFile> extents{
      {kSourceA, 4096, storage::DeviceFilename(0)},
      {kSourceB, 4096, storage::DeviceFilename(1)},
  };
  std::vector<storage::TransferJob> jobs;
  std::string error;

  if (!Check(!storage::BuildTransferJobs(
                 extents, {{kDestinationA, 4096}, {kDestinationB, 4096}},
                 {{kSourceA, kDestinationA}}, &jobs, &error),
             "restore accepted a destination missing from the device map")) {
    return false;
  }
  if (!Check(!storage::BuildTransferJobs(
                 extents, {{kDestinationA, 4096}, {kDestinationB, 4096}},
                 {{kSourceA, kDestinationA}, {kSourceB, kDestinationA}}, &jobs,
                 &error),
             "restore accepted an ambiguous destination UUID")) {
    return false;
  }
  if (!Check(!storage::BuildTransferJobs(
                 extents, {{kDestinationA, 4096}, {kDestinationB, 8192}},
                 {{kSourceA, kDestinationA}, {kSourceB, kDestinationB}}, &jobs,
                 &error),
             "restore accepted a UUID-matched extent with the wrong size")) {
    return false;
  }
  if (!Check(!storage::BuildTransferJobs(
                 {{kSourceA, 4096, storage::DeviceFilename(0)},
                  {kSourceA, 4096, storage::DeviceFilename(1)}},
                 {{kSourceA, 4096}, {kSourceB, 4096}}, {}, &jobs, &error),
             "restore accepted duplicate saved source UUIDs")) {
    return false;
  }
  return Check(!storage::BuildTransferJobs(extents,
                                           {{kSourceA, 4096}, {kSourceA, 4096}},
                                           {}, &jobs, &error),
               "restore accepted duplicate destination UUIDs");
}

bool TestDuplicateCheckpointUUIDRejected() {
  std::vector<storage::GpuDataFile> extents;
  std::string error;
  return Check(!storage::BuildCheckpointManifest(
                   {{kSourceA, 4096}, {kSourceA, 4096}}, &extents, &error),
               "checkpoint accepted duplicate source UUIDs");
}

bool TestWrongDeterministicFilenameRejected() {
  std::vector<storage::TransferJob> jobs;
  std::string error;
  return Check(!storage::BuildTransferJobs(
                   {{kSourceA, 4096, "device-0001.bin"}},
                   {{kSourceA, 4096}}, {}, &jobs, &error),
               "manifest accepted an extent with the wrong deterministic "
               "filename");
}

bool TestValidateExtentFiles() {
  char path[] = "/tmp/cuda-storage-extent-test-XXXXXX";
  const char *directory = mkdtemp(path);
  if (!Check(directory != nullptr, "mkdtemp failed")) {
    return false;
  }
  const std::filesystem::path extent_path =
      std::filesystem::path(directory) / storage::DeviceFilename(0);
  {
    std::ofstream extent(extent_path, std::ios::binary);
    extent << "bad";
  }
  const std::vector<storage::GpuDataFile> extents{
      {kSourceA, 4, storage::DeviceFilename(0)},
  };
  std::string error;
  const bool rejected_wrong_size =
      !storage::ValidateExtentFiles(directory, extents, &error);
  const bool resized = truncate(extent_path.c_str(), 4) == 0;
  const bool accepted_exact_size =
      resized && storage::ValidateExtentFiles(directory, extents, &error);
  const auto target_path = std::filesystem::path(directory) / "extent-target";
  std::error_code rename_error;
  std::filesystem::rename(extent_path, target_path, rename_error);
  const bool linked = !rename_error &&
                      symlink(target_path.c_str(), extent_path.c_str()) == 0;
  const bool rejected_symlink =
      linked && !storage::ValidateExtentFiles(directory, extents, &error);
  std::error_code ignored;
  std::filesystem::remove_all(directory, ignored);
  return Check(rejected_wrong_size,
               "ValidateExtentFiles accepted an incorrect extent size") &&
         Check(resized, "failed to resize extent fixture") &&
         Check(accepted_exact_size,
               "ValidateExtentFiles rejected the exact extent size") &&
         Check(!rename_error, "failed to rename extent fixture") &&
         Check(linked, "failed to create extent symlink fixture") &&
         Check(rejected_symlink,
               "ValidateExtentFiles accepted an extent symlink");
}

} // namespace

int main() {
  if (!TestCanonicalGpuPaths() || !TestIndexedExtentSizes() || !TestGPUUUIDParsing() || !TestEqualSizeNonOrderPreservingMap() ||
      !TestEmptyV4Manifest() ||
      !TestNonemptyV4ManifestRoundTrip() || !TestV1Rejected() ||
      !TestV3Rejected() || !TestInvalidUnsignedFieldsRejected() ||
      !TestManifestSymlinkRejected() ||
      !TestUnconsumedExtentRejected() || !TestUnsafeMappingsRejected() ||
      !TestDuplicateCheckpointUUIDRejected() ||
      !TestWrongDeterministicFilenameRejected() ||
      !TestValidateExtentFiles()) {
    return 1;
  }
  std::cout << "cuda checkpoint storage manifest tests passed\n";
  return 0;
}
