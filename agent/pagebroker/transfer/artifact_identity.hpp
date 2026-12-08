// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <algorithm>
#include <cstddef>
#include <stdexcept>
#include <string>
#include <string_view>

#include <nlohmann/json.hpp>

namespace snapshot::pagebroker {
inline constexpr std::size_t kMaxArtifactUidBytes = 256;
inline constexpr std::size_t kMaxContainerNameBytes = 63;

// Checks the identity of an artifact, for every kind of store. The UID is one
// path component of valid UTF-8 with no whitespace or control characters. The
// container name is a DNS label. Throws std::invalid_argument.
inline void
ValidateArtifactIdentity(std::string_view uid, std::string_view container)
{
  if (uid.empty() || uid.size() > kMaxArtifactUidBytes || uid == "." || uid == ".." ||
      uid.find_first_of("/\\") != uid.npos)
    throw std::invalid_argument("invalid artifact UID");
  try {
    (void)nlohmann::json(std::string(uid)).dump(); // Validate UTF-8 before decoding below.
  }
  catch (const nlohmann::json::type_error&) {
    throw std::invalid_argument("invalid artifact UID");
  }
  // Match the Go identity contract's Unicode whitespace and control exclusions.
  for (std::size_t i = 0; i < uid.size();) {
    auto code = static_cast<unsigned char>(uid[i++]);
    unsigned point = code;
    if (code >= 0xc0) {
      const unsigned continuation = code < 0xe0 ? 1 : code < 0xf0 ? 2 : 3;
      point = code & (0x7f >> (continuation + 1));
      for (unsigned n = 0; n < continuation; ++n)
        point = (point << 6) | (static_cast<unsigned char>(uid[i++]) & 0x3f);
    }
    if (point <= 0x20 || (point >= 0x7f && point <= 0xa0) || point == 0x1680 ||
        (point >= 0x2000 && point <= 0x200a) || point == 0x2028 || point == 0x2029 ||
        point == 0x202f || point == 0x205f || point == 0x3000)
      throw std::invalid_argument("invalid artifact UID");
  }
  auto alnum = [](char c) { return (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9'); };
  if (container.empty() || container.size() > kMaxContainerNameBytes ||
      !alnum(container.front()) || !alnum(container.back()) ||
      !std::all_of(container.begin(), container.end(), [&](char c) { return alnum(c) || c == '-'; }))
    throw std::invalid_argument("invalid artifact container name");
}
}  // namespace snapshot::pagebroker
