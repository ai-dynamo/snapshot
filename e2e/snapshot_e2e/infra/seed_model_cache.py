# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Copy a model that the e2e tests read into the shared CI model cache.

The framework e2e reads its models from the shared model cache
(SharedModelCache), which its owners fill with Hugging Face models. MODELS
lists the models they do not add, and each of them has its own file in
models/. The Seed Shared Model Cache workflow
(.github/workflows/seed-model-cache.yaml) runs this module to copy one of them
in from a short-lived Pod on the host cluster. A file that is already in the
cache is not copied again.

When the cache owners add a listed model themselves, delete its file in
models/, and remove it from MODELS and from the workflow's model options. With
no models left, delete models/, this module and the workflow.
"""

from __future__ import annotations

import argparse
import dataclasses
import hashlib
import json
import os
import posixpath
import subprocess
from collections.abc import Callable, Sequence
from typing import Any

from snapshot_e2e import k8s
from snapshot_e2e import lifecycle
from snapshot_e2e.framework_workloads import shared_model_cache_volume
from snapshot_e2e.frameworks import MODEL_CACHE_MOUNT
from snapshot_e2e.frameworks import SharedModelCache
from snapshot_e2e.infra import pod_files
from snapshot_e2e.infra.models import CacheModel
from snapshot_e2e.infra.models.triton_densenet_onnx import triton_densenet_onnx
from snapshot_e2e.infra.setup import create_host_namespace

POD = "seed"
IMAGE = "busybox:1.37.0@sha256:9db7b59979c38555a39def84a31fb98b5296952f9e3afd4f6f11f05b07adfab0"
# Records the URL each downloaded file came from, so a changed URL is copied again.
SOURCES_FILE = ".seed-sources.json"

MODELS: dict[str, Callable[[], CacheModel]] = {
    "triton-densenet-onnx": triton_densenet_onnx,
}


def resources(config: k8s.E2EConfig, cache: SharedModelCache) -> list[dict[str, Any]]:
    name = config.namespace
    volume, claim = shared_model_cache_volume(config=config, cache=cache)
    volume["metadata"]["name"] = name
    volume["spec"]["claimRef"] = {"namespace": name, "name": cache.pvc_name}
    claim["spec"]["volumeName"] = name
    pod = {
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {"name": POD, "namespace": name},
        "spec": {
            "restartPolicy": "Never",
            "activeDeadlineSeconds": 1800,
            # The e2e Pods mount the cache from GPU nodes, and the chart already pulls IMAGE there.
            "nodeSelector": {"nvidia.com/gpu.present": "true"},
            "tolerations": [
                {"key": key, "operator": "Exists", "effect": "NoSchedule"}
                for key in ("nvidia.com/gpu", "dedicated", "CriticalAddonsOnly")
            ],
            "containers": [{
                "name": "main",
                "image": IMAGE,
                "command": ["sleep", "1800"],
                "resources": {"requests": {"cpu": "10m", "memory": "32Mi"}},
                "volumeMounts": [{"name": "cache", "mountPath": MODEL_CACHE_MOUNT}],
            }],
            "volumes": [{"name": "cache", "persistentVolumeClaim": {"claimName": cache.pvc_name}}],
        },
    }
    return [volume, claim, pod]


def seed(namespace: str, model: CacheModel, suffix: str) -> None:
    root = posixpath.join(MODEL_CACHE_MOUNT, model.directory)
    sources_path = posixpath.join(root, SOURCES_FILE)
    try:
        sources = json.loads(pod_files.read(namespace, POD, sources_path) or "{}")
    except json.JSONDecodeError:
        sources = {}

    for relative, url in model.downloads.items():
        target = posixpath.join(root, relative)
        if sources.get(relative) == url and pod_files.present(namespace, POD, target):
            print(f"{target} is already in the shared model cache")
            continue
        data = pod_files.download(url)
        digest = hashlib.sha256(data).hexdigest()
        print(f"Copying {url} ({len(data)} bytes, sha256 {digest}) to {target}")
        pod_files.write(namespace, POD, target, data, suffix)
        copied = pod_files.sha256(namespace, POD, target)
        if copied != digest:
            raise SystemExit(f"{target} has sha256 {copied} after the copy, expected {digest}")
        sources[relative] = url
        sources_text = json.dumps(sources, indent=2, sort_keys=True) + "\n"
        pod_files.write(namespace, POD, sources_path, sources_text.encode(), suffix)

    for relative, content in model.files.items():
        target = posixpath.join(root, relative)
        if pod_files.read(namespace, POD, target) == content:
            print(f"{target} is already in the shared model cache")
            continue
        print(f"Writing {target}")
        pod_files.write(namespace, POD, target, content.encode(), suffix)


def parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Copy a model into the shared CI model cache.")
    parser.add_argument("--model", required=True, choices=sorted(MODELS), help="the model to copy")
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    cache = SharedModelCache.from_env()
    if cache is None:
        raise SystemExit("SNAPSHOT_E2E_MODEL_CACHE_SERVER and SNAPSHOT_E2E_MODEL_CACHE_PATH must be set")
    model = MODELS[args.model]()
    run_id = os.environ.get("GITHUB_RUN_ID", "manual")
    attempt = os.environ.get("GITHUB_RUN_ATTEMPT", "1")
    suffix = f"{run_id}-{attempt}"
    name = f"snapshot-e2e-model-cache-{suffix}"
    config = dataclasses.replace(k8s.E2EConfig.from_env(), namespace=name)
    k8s.configure(config)
    volume, claim, pod = resources(config, cache)

    try:
        create_host_namespace(name)
        lifecycle.ensure_pv(volume)
        lifecycle.ensure_pvc(claim)
        k8s.create_pod(pod)
        lifecycle.wait_for_pod_ready(name, POD, timeout=300)
        seed(name, model, suffix)
    except BaseException:
        subprocess.run(["kubectl", "describe", "-n", name, f"pod/{POD}"], check=False)
        raise
    finally:
        subprocess.run(
            ["kubectl", "delete", "namespace", name, "--ignore-not-found", "--wait=false"],
            check=False,
        )
        subprocess.run(
            ["kubectl", "delete", "persistentvolume", name, "--ignore-not-found", "--wait=false"],
            check=False,
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
