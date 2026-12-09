# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""The Triton recipe's densenet_onnx model."""

from __future__ import annotations

import posixpath

from snapshot_e2e import frameworks
from snapshot_e2e.framework_workloads import GUIDE_CACHE_INIT_CONTAINER
from snapshot_e2e.framework_workloads import load_manifest
from snapshot_e2e.frameworks import MODEL_CACHE_MOUNT
from snapshot_e2e.infra.models import CacheModel


def triton_densenet_onnx() -> CacheModel:
    """The Triton recipe's model, as the recipe's model-cache init container writes it."""
    manifest = frameworks.FRAMEWORKS["triton"].deployment_manifest
    deployment = load_manifest(manifest)
    init = next(
        c
        for c in deployment["spec"]["template"]["spec"]["initContainers"]
        if c["name"] == GUIDE_CACHE_INIT_CONTAINER
    )
    url, model_dir, config = init["args"][1:4]
    directory = posixpath.relpath(model_dir, MODEL_CACHE_MOUNT)
    if directory.startswith(".."):
        raise SystemExit(f"{manifest}: {model_dir} is not under {MODEL_CACHE_MOUNT}")
    return CacheModel(
        directory=directory,
        downloads={"1/model.onnx": url},
        files={"config.pbtxt": config},
    )
