# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Copy a model that the e2e tests read into the shared CI model cache.

The framework e2e reads its models from the shared model cache
(SharedModelCache), which its owners fill with Hugging Face models. MODELS
lists the models they do not add. The Seed Shared Model Cache workflow
(.github/workflows/seed-model-cache.yaml) runs this module to copy one of them
in from a short-lived Pod on the host cluster. A file that is already in the
cache is not copied again.

When the cache owners add a listed model themselves, remove it from MODELS and
from the workflow's model options. With no models left, delete both.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import posixpath
import shlex
import subprocess
import urllib.request
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from typing import Any

from snapshot_e2e import frameworks
from snapshot_e2e.framework_workloads import GUIDE_CACHE_INIT_CONTAINER
from snapshot_e2e.framework_workloads import MANIFESTS_DIR
from snapshot_e2e.framework_workloads import load_manifest
from snapshot_e2e.frameworks import MODEL_CACHE_MOUNT
from snapshot_e2e.frameworks import SharedModelCache

POD = "seed"
IMAGE = "busybox:1.37.0@sha256:9db7b59979c38555a39def84a31fb98b5296952f9e3afd4f6f11f05b07adfab0"
# Records the URL each downloaded file came from, so a changed URL is copied again.
SOURCES_FILE = ".seed-sources.json"
DOWNLOAD_TIMEOUT_SECONDS = 300


@dataclass(frozen=True)
class CacheModel:
    """The files of one model, under directory in the shared model cache."""

    directory: str
    downloads: dict[str, str] = field(default_factory=dict)
    files: dict[str, str] = field(default_factory=dict)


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


MODELS: dict[str, Callable[[], CacheModel]] = {
    "triton-densenet-onnx": triton_densenet_onnx,
}


def kubectl(*args: str, stdin: bytes | None = None) -> str:
    completed = subprocess.run(["kubectl", *args], input=stdin, capture_output=True, check=False)
    if completed.returncode != 0:
        stderr = completed.stderr.decode(errors="replace").strip()
        raise SystemExit(f"kubectl {' '.join(args[:3])} failed: {stderr}")
    return completed.stdout.decode(errors="replace")


def apply(*objects: dict[str, Any]) -> None:
    items = {"apiVersion": "v1", "kind": "List", "items": list(objects)}
    kubectl("apply", "-f", "-", stdin=json.dumps(items).encode())


def resources(name: str, cache: SharedModelCache, labels: dict[str, str]) -> list[dict[str, Any]]:
    volume = load_manifest(MANIFESTS_DIR / "shared-model-cache-pv.yaml")
    volume["metadata"] = {"name": name, "labels": labels}
    volume["spec"]["nfs"] = {"server": cache.server, "path": cache.path}
    volume["spec"]["claimRef"] = {"namespace": name, "name": cache.pvc_name}
    claim = load_manifest(MANIFESTS_DIR / "shared-model-cache-pvc.yaml")
    claim["metadata"] = {"name": cache.pvc_name, "namespace": name, "labels": labels}
    claim["spec"]["volumeName"] = name
    pod = {
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {"name": POD, "namespace": name, "labels": labels},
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


def in_pod(namespace: str, script: str, stdin: bytes | None = None) -> str:
    interactive = ["-i"] if stdin is not None else []
    return kubectl("exec", "-n", namespace, POD, *interactive, "--", "sh", "-c", script, stdin=stdin)


def read(namespace: str, path: str) -> str:
    return in_pod(namespace, f"cat {shlex.quote(path)} 2>/dev/null || true")


def present(namespace: str, path: str) -> bool:
    return in_pod(namespace, f"test -s {shlex.quote(path)} && echo yes || echo no").strip() == "yes"


def write(namespace: str, path: str, data: bytes, suffix: str) -> None:
    part = shlex.quote(f"{path}.part-{suffix}")
    directory = shlex.quote(posixpath.dirname(path))
    in_pod(namespace, f"mkdir -p {directory} && cat > {part} && mv {part} {shlex.quote(path)}", data)


def download(url: str) -> bytes:
    with urllib.request.urlopen(url, timeout=DOWNLOAD_TIMEOUT_SECONDS) as response:
        data = response.read()
        expected = response.headers.get("Content-Length")
    if expected is not None and len(data) != int(expected):
        raise SystemExit(f"{url}: got {len(data)} of {expected} bytes")
    return data


def seed(namespace: str, model: CacheModel, suffix: str) -> None:
    root = posixpath.join(MODEL_CACHE_MOUNT, model.directory)
    sources_path = posixpath.join(root, SOURCES_FILE)
    try:
        sources = json.loads(read(namespace, sources_path) or "{}")
    except json.JSONDecodeError:
        sources = {}

    for relative, url in model.downloads.items():
        target = posixpath.join(root, relative)
        if sources.get(relative) == url and present(namespace, target):
            print(f"{target} is already in the shared model cache")
            continue
        data = download(url)
        digest = hashlib.sha256(data).hexdigest()
        print(f"Copying {url} ({len(data)} bytes, sha256 {digest}) to {target}")
        write(namespace, target, data, suffix)
        copied = in_pod(namespace, f"sha256sum {shlex.quote(target)}").split()[0]
        if copied != digest:
            raise SystemExit(f"{target} has sha256 {copied} after the copy, expected {digest}")
        sources[relative] = url
        write(namespace, sources_path, (json.dumps(sources, indent=2, sort_keys=True) + "\n").encode(), suffix)

    for relative, content in model.files.items():
        target = posixpath.join(root, relative)
        if read(namespace, target) == content:
            print(f"{target} is already in the shared model cache")
            continue
        print(f"Writing {target}")
        write(namespace, target, content.encode(), suffix)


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
    labels = {
        "snapshot-e2e": "true",
        "snapshot.github/run-id": run_id,
        "snapshot.github/run-attempt": attempt,
    }

    try:
        apply({"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": name, "labels": labels}})
        apply(*resources(name, cache, labels))
        kubectl("wait", "-n", name, f"pod/{POD}", "--for=condition=Ready", "--timeout=5m")
        seed(name, model, suffix)
    except SystemExit:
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
