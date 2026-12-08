# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Copy the Triton guide's model into the shared CI model cache when it is missing.

The Triton e2e case reads its model repository from the shared model cache, as
the other cases read their Hugging Face models. The cache does not have the
Triton model yet, so this script copies it in from a short-lived Pod on the
host cluster. The model URL, the model directory and the config.pbtxt content
come from the guide's model-cache init container, so the cache follows the
guide. When the cache already has them, the script copies nothing.

Delete this script with .github/workflows/seed-model-cache.yaml once the cache
owners add the model themselves.
"""

from __future__ import annotations

import hashlib
import json
import os
import posixpath
import shlex
import subprocess
import sys
import urllib.request
from pathlib import Path
from typing import Any

import yaml


GUIDE_MANIFEST = (
    Path(__file__).resolve().parents[1] / "docs/using-snapshot/triton/capture/densenet-onnx.yaml"
)
GUIDE_INIT_CONTAINER = "model-cache"
CACHE_MOUNT = "/models"
CLAIM = "shared-model-cache"
POD = "seed"
IMAGE = "busybox:1.37.0@sha256:9db7b59979c38555a39def84a31fb98b5296952f9e3afd4f6f11f05b07adfab0"
SOURCE_FILE = ".source-url"
DOWNLOAD_TIMEOUT_SECONDS = 300


def guide_model() -> tuple[str, str, str]:
    deployment = yaml.safe_load(GUIDE_MANIFEST.read_text())
    init = next(
        c
        for c in deployment["spec"]["template"]["spec"]["initContainers"]
        if c["name"] == GUIDE_INIT_CONTAINER
    )
    url, model_dir, config = init["args"][1:4]
    if not model_dir.startswith(f"{CACHE_MOUNT}/"):
        raise SystemExit(f"{GUIDE_MANIFEST}: {model_dir} is not under {CACHE_MOUNT}")
    return url, model_dir, config


def kubectl(*args: str, stdin: bytes | None = None) -> str:
    completed = subprocess.run(["kubectl", *args], input=stdin, capture_output=True, check=False)
    if completed.returncode != 0:
        stderr = completed.stderr.decode(errors="replace").strip()
        raise SystemExit(f"kubectl {' '.join(args[:3])} failed: {stderr}")
    return completed.stdout.decode(errors="replace")


def apply(*objects: dict[str, Any]) -> None:
    items = {"apiVersion": "v1", "kind": "List", "items": list(objects)}
    kubectl("apply", "-f", "-", stdin=json.dumps(items).encode())


def resources(name: str, server: str, path: str, labels: dict[str, str]) -> list[dict[str, Any]]:
    volume = {
        "apiVersion": "v1",
        "kind": "PersistentVolume",
        "metadata": {"name": name, "labels": labels},
        "spec": {
            "capacity": {"storage": "1024Gi"},
            "accessModes": ["ReadWriteMany"],
            "persistentVolumeReclaimPolicy": "Retain",
            "storageClassName": "",
            "claimRef": {"namespace": name, "name": CLAIM},
            "mountOptions": [
                "vers=4",
                "minorversion=1",
                "sec=sys",
                "nconnect=4",
                "rsize=1048576",
                "wsize=1048576",
                "hard",
            ],
            "nfs": {"server": server, "path": path},
        },
    }
    claim = {
        "apiVersion": "v1",
        "kind": "PersistentVolumeClaim",
        "metadata": {"name": CLAIM, "namespace": name, "labels": labels},
        "spec": {
            "accessModes": ["ReadWriteMany"],
            "storageClassName": "",
            "volumeName": name,
            "resources": {"requests": {"storage": "1024Gi"}},
        },
    }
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
                "volumeMounts": [{"name": "cache", "mountPath": CACHE_MOUNT}],
            }],
            "volumes": [{"name": "cache", "persistentVolumeClaim": {"claimName": CLAIM}}],
        },
    }
    return [volume, claim, pod]


def in_pod(namespace: str, script: str, stdin: bytes | None = None) -> str:
    interactive = ["-i"] if stdin is not None else []
    return kubectl("exec", "-n", namespace, POD, *interactive, "--", "sh", "-c", script, stdin=stdin)


def read(namespace: str, path: str) -> str:
    return in_pod(namespace, f"cat {shlex.quote(path)} 2>/dev/null || true")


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


def seed(namespace: str, url: str, model_dir: str, config: str, suffix: str) -> None:
    model = f"{model_dir}/1/model.onnx"
    source = f"{model_dir}/{SOURCE_FILE}"
    config_path = f"{model_dir}/config.pbtxt"
    present = in_pod(namespace, f"test -s {shlex.quote(model)} && echo yes || echo no").strip() == "yes"

    if present and read(namespace, source).strip() == url:
        print(f"{model} is already in the shared model cache")
    else:
        data = download(url)
        digest = hashlib.sha256(data).hexdigest()
        print(f"Copying {url} ({len(data)} bytes, sha256 {digest}) to {model}")
        write(namespace, model, data, suffix)
        copied = in_pod(namespace, f"sha256sum {shlex.quote(model)}").split()[0]
        if copied != digest:
            raise SystemExit(f"{model} has sha256 {copied} after the copy, expected {digest}")
        write(namespace, source, url.encode(), suffix)

    if read(namespace, config_path) != config:
        print(f"Writing {config_path}")
        write(namespace, config_path, config.encode(), suffix)
    else:
        print(f"{config_path} is already in the shared model cache")


def main() -> int:
    server = os.environ["SNAPSHOT_E2E_MODEL_CACHE_SERVER"]
    path = os.environ["SNAPSHOT_E2E_MODEL_CACHE_PATH"]
    run_id = os.environ.get("GITHUB_RUN_ID", "manual")
    attempt = os.environ.get("GITHUB_RUN_ATTEMPT", "1")
    suffix = f"{run_id}-{attempt}"
    name = f"snapshot-e2e-model-cache-{suffix}"
    labels = {
        "snapshot-e2e": "true",
        "snapshot.github/run-id": run_id,
        "snapshot.github/run-attempt": attempt,
    }
    url, model_dir, config = guide_model()

    try:
        apply({"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": name, "labels": labels}})
        apply(*resources(name, server, path, labels))
        kubectl("wait", "-n", name, f"pod/{POD}", "--for=condition=Ready", "--timeout=5m")
        seed(name, url, model_dir, config, suffix)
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
    sys.exit(main())
