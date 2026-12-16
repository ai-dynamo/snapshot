# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""The models that seed_model_cache copies into the shared CI model cache, one file per model."""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True)
class CacheModel:
    """The files of one model, under directory in the shared model cache."""

    directory: str
    downloads: dict[str, str] = field(default_factory=dict)
    files: dict[str, str] = field(default_factory=dict)
