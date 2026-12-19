# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Inference framework workloads under e2e test.

Each framework's manifests, and its program if the guide has one, live under
docs/using-snapshot/<name>/ in the repository root. This module pins what the
tests need to know about each one: which control-dir files it writes, how long
each phase may take, and which model it serves.
"""

from __future__ import annotations

import json
import os
import re
import urllib.request
from dataclasses import dataclass, field, replace
from enum import StrEnum
from pathlib import Path

import yaml

FRAMEWORKS_DIR = Path(__file__).resolve().parent.parent.parent / "docs" / "using-snapshot"

CONTAINER = "main"
API_PORT = 8000

REQUEST_TIMEOUT_SECONDS = 120

# Phase budgets: source covers image pull, model load, and warm-up generation
# (300s was exceeded mid-init on a cold 10-20 GB image pull); checkpoint
# covers the dump and upload; restore covers the agent restore plus resume
# and the first post-restore generation.
#
# test_frameworks.py waits on restore_timeout_seconds twice (the agent's
# RestoreRequested event, then restore success plus the traffic sentinel), so
# it counts double. The inner `timeout` around pytest in e2e-frameworks.yaml
# is the binding limit: it must exceed SOURCE_READY_TIMEOUT_SECONDS +
# CHECKPOINT_TIMEOUT_SECONDS + POD_DELETE_TIMEOUT_SECONDS +
# 2 * restore_timeout_seconds + 3 * REQUEST_TIMEOUT_SECONDS + 60s for source
# prompt rendering, or pytest is
# interrupted before the failure dump runs -- e.g. sglang's 600s override
# makes that 900+300+180+2*600+3*120+60 = 3000s (50 min), the largest of the three.
SOURCE_READY_TIMEOUT_SECONDS = 900
CHECKPOINT_TIMEOUT_SECONDS = 300
RESTORE_TIMEOUT_SECONDS = 300
POD_DELETE_TIMEOUT_SECONDS = 180


class InferenceAPI(StrEnum):
    GENERATE = "/generate"
    OPENAI = "/v1/completions"
    KSERVE = "/v2/models/{model}/infer"


@dataclass(frozen=True)
class NightlyServer:
    image: str
    command: tuple[str, ...]
    args: tuple[str, ...]
    cold_start_log: str


NIGHTLY_SERVERS = {
    "vllm": NightlyServer(
        image="vllm/vllm-openai:nightly",
        command=("vllm", "serve"),
        args=("--enable-sleep-mode", "--checkpoint-prepare-on-startup",
              "--max-model-len", "2048", "--gpu-memory-utilization", "0.30"),
        cold_start_log="Model loading took",
    ),
}


@dataclass(frozen=True)
class FrameworkSpec:
    name: str
    # The model the guide downloads and serves. test_guide_deploys_the_expected_model
    # holds every Hugging Face guide to these three.
    model: str
    revision: str | None = None
    tensor_parallel_size: int = 1
    # The Secrets the guide has the user create, as name to key. The e2e fills
    # each with a random value.
    secrets: dict[str, str] = field(default_factory=dict)
    # Written by the restored process once its API is listening; holds the
    # first post-restore generation. None for a stock server with no guide
    # program: the restored Pod's readiness is then the traffic signal.
    restore_ready_file: str | None = None
    # Written by the restored process if resuming or serving raised; holds the
    # traceback. The restored process keeps the dead source container's stdout,
    # so this file is the only place such a failure is visible.
    restore_error_file: str | None = None
    # The API the e2e queries on the source and restored Pods; GENERATE is
    # the guide program's.
    inference_api: InferenceAPI = InferenceAPI.GENERATE
    # The guides' model cache PVC manifest, relative to manifest_dir.
    model_cache_manifest: str | None = None
    # Overrides RESTORE_TIMEOUT_SECONDS for this framework's restore-condition
    # and restore-outcome waits.
    restore_timeout_seconds: int = RESTORE_TIMEOUT_SECONDS
    source_ready_timeout_seconds: int = SOURCE_READY_TIMEOUT_SECONDS
    checkpoint_timeout_seconds: int = CHECKPOINT_TIMEOUT_SECONDS
    recipe: str | None = None
    nightly: NightlyServer | None = None
    capture_manifest: str = "qwen3-0.6b"
    # Logged only when the container's own command starts the workload, which
    # the restore proxy replaces: in a restore Pod's log it means a cold start.
    cold_start_log: str = "pre-checkpoint output="

    @property
    def case_name(self) -> str:
        if self.nightly:
            return f"{self.name}-nightly"
        return f"{self.name}-{self.recipe}" if self.recipe else self.name

    @property
    def has_guide_program(self) -> bool:
        return self.restore_ready_file is not None

    @property
    def manifest_dir(self) -> Path:
        return FRAMEWORKS_DIR / self.name

    @property
    def deployment_manifest(self) -> Path:
        return self.manifest_dir / "capture" / f"{self.recipe or self.capture_manifest}.yaml"

    @property
    def podsnapshot_manifest(self) -> Path:
        return self.manifest_dir / "capture" / f"{self.recipe or self.capture_manifest}-podsnapshot.yaml"

    @property
    def restore_deployment_manifest(self) -> Path:
        filename = "8-gpu.yaml" if self.recipe else "1-gpu.yaml"
        return self.manifest_dir / "restore" / filename

    @property
    def app_py(self) -> Path:
        return self.manifest_dir / "app.py"

    @property
    def app_configmap_name(self) -> str:
        # Matches the configMap.name this framework's capture manifest
        # references, including the multi-GPU variants.
        return f"{self.name}-app"

    @property
    def model_cache_manifest_path(self) -> Path | None:
        if self.model_cache_manifest is None:
            return None
        return self.manifest_dir / self.model_cache_manifest


# The model cache PVC every recipe mounts, relative to the framework's manifest
# directory.
MODEL_CACHE_PVC_MANIFEST = "../model-cache-pvc.yaml"

FRAMEWORKS: dict[str, FrameworkSpec] = {
    "vllm": FrameworkSpec(
        name="vllm",
        model="Qwen/Qwen3-0.6B",
        restore_ready_file="/snapshot-control/vllm-restore-ready",
        restore_error_file="/snapshot-control/vllm-restore-error",
        model_cache_manifest=MODEL_CACHE_PVC_MANIFEST,
    ),
    "sglang": FrameworkSpec(
        name="sglang",
        model="Qwen/Qwen3-0.6B",
        restore_ready_file="/snapshot-control/sglang-restore-ready",
        restore_error_file="/snapshot-control/sglang-restore-error",
        model_cache_manifest=MODEL_CACHE_PVC_MANIFEST,
        secrets={"sglang-admin-api-key": "key"},
        # SGLang's own log line, so it holds for the guide program and the
        # stock server alike.
        cold_start_log="Load weight begin",
        # engine.resume_memory_occupation() has come within seconds of the
        # default 300s budget in CI; give it more room than the other
        # frameworks need.
        restore_timeout_seconds=600,
    ),
    "tensorrt-llm": FrameworkSpec(
        name="tensorrt-llm",
        model="Qwen/Qwen3-0.6B",
        restore_ready_file="/snapshot-control/trtllm-restore-ready",
        restore_error_file="/snapshot-control/trtllm-restore-error",
        model_cache_manifest=MODEL_CACHE_PVC_MANIFEST,
    ),
    "triton": FrameworkSpec(
        name="triton",
        model="densenet_onnx",
        inference_api=InferenceAPI.KSERVE,
        model_cache_manifest=MODEL_CACHE_PVC_MANIFEST,
        capture_manifest="densenet-onnx",
        cold_start_log="Started HTTPService",
    ),
}


# The model, revision and tensor-parallel size of each multi-GPU recipe, the
# same in every framework's guide that has the recipe.
RECIPE_MODELS: dict[str, tuple[str, str, int]] = {
    "glm-5.3": ("RadixArk/GLM-5.3-NVFP4", "363e8f086905afd83db356a620f9aa401c23800a", 8),
    "deepseek-v4.1-flash": (
        "deepseek-ai/DeepSeek-V4.1-Flash", "2cba9e42aa026125f3ed06c6d98c1db82f7ca027", 8,
    ),
}


def framework_spec(name: str) -> FrameworkSpec:
    spec = FRAMEWORKS[name]
    recipe = os.environ.get("SNAPSHOT_E2E_RECIPE", "")
    if not recipe:
        return spec
    if recipe == "nightly":
        if name not in NIGHTLY_SERVERS:
            raise ValueError(f"{name} has no nightly server")
        server = NIGHTLY_SERVERS[name]
        return replace(
            spec, nightly=server, cold_start_log=server.cold_start_log,
            inference_api=InferenceAPI.OPENAI, restore_ready_file=None, restore_error_file=None,
        )
    if recipe not in RECIPE_MODELS:
        raise ValueError(f"unknown SNAPSHOT_E2E_RECIPE: {recipe}")
    spec = replace(spec, recipe=recipe)
    if not spec.deployment_manifest.is_file():
        raise ValueError(f"{name} has no {recipe} recipe")
    model, revision, tensor_parallel_size = RECIPE_MODELS[recipe]
    return replace(
        spec,
        model=model,
        revision=revision,
        tensor_parallel_size=tensor_parallel_size,
        model_cache_manifest=MODEL_CACHE_PVC_MANIFEST,
        source_ready_timeout_seconds=3600,
        checkpoint_timeout_seconds=1800,
        restore_timeout_seconds=1800,
    )


@dataclass(frozen=True)
class SharedModelCache:
    """An NFS export holding a Hugging Face cache in HF_HOME layout, and the
    Triton model repository in its triton directory.

    CI clusters commonly block or throttle model downloads from the pods, and
    even where they work, pulling weights on every run is wasted minutes. With
    a shared cache the framework pods mount the export at MODEL_CACHE_MOUNT,
    point HF_HOME at it, and run offline; the guide's own model cache (its
    download init container and PVC) is replaced, not duplicated.
    """

    server: str
    path: str
    pvc_name: str

    @classmethod
    def from_env(cls) -> "SharedModelCache | None":
        server = os.environ.get("SNAPSHOT_E2E_MODEL_CACHE_SERVER", "").strip()
        path = os.environ.get("SNAPSHOT_E2E_MODEL_CACHE_PATH", "").strip()
        if not server and not path:
            return None
        if not (server and path):
            raise RuntimeError(
                "SNAPSHOT_E2E_MODEL_CACHE_SERVER and SNAPSHOT_E2E_MODEL_CACHE_PATH "
                "must be set together"
            )
        return cls(
            server=server,
            path=path,
            # Not the guides' own `model-cache` claim: a claim left behind by a
            # run that downloaded through the guide must not shadow this one.
            pvc_name=os.environ.get("SNAPSHOT_E2E_MODEL_CACHE_PVC", "shared-model-cache"),
        )


MODEL_CACHE_MOUNT = "/models"
MODEL_CACHE_VOLUME = "model-cache"


def selected_frameworks() -> list[str]:
    """Frameworks to run, from SNAPSHOT_E2E_FRAMEWORK (comma-separated) or all."""
    raw = os.environ.get("SNAPSHOT_E2E_FRAMEWORK", "").strip()
    if not raw:
        return sorted(FRAMEWORKS)
    names = [name.strip() for name in raw.split(",") if name.strip()]
    unknown = sorted(set(names) - set(FRAMEWORKS))
    if unknown:
        raise RuntimeError(
            f"SNAPSHOT_E2E_FRAMEWORK names unknown frameworks {unknown}; "
            f"known: {sorted(FRAMEWORKS)}"
        )
    return names


def framework_image_overridden() -> bool:
    return bool(os.environ.get("SNAPSHOT_E2E_FRAMEWORK_IMAGE"))


def framework_image(spec: FrameworkSpec) -> str:
    """Resolve the nightly once for both Pods, or use the guide image and its override."""
    if spec.nightly:
        # Docker Hub publishes one digest for the multi-platform index. Pin it
        # before starting the source so a tag update cannot change the restore.
        namespace, repository = spec.nightly.image.split("/")
        repository, tag = repository.split(":")
        url = f"https://hub.docker.com/v2/namespaces/{namespace}/repositories/{repository}/tags/{tag}"
        with urllib.request.urlopen(url, timeout=30) as response:
            digest = json.load(response).get("digest")
        if not re.fullmatch(r"sha256:[0-9a-f]{64}", digest or ""):
            raise ValueError(f"Invalid digest for {spec.nightly.image}: {digest!r}")
        image = f"{spec.nightly.image}@{digest}"
        print(f"[{spec.case_name}] Testing {image}")
        return image
    override = os.environ.get("SNAPSHOT_E2E_FRAMEWORK_IMAGE")
    if override:
        return override
    with spec.deployment_manifest.open(encoding="utf-8") as handle:
        deployment = yaml.safe_load(handle)
    return deployment["spec"]["template"]["spec"]["containers"][0]["image"]
