# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""What `compare` needs from ModelExpress: the Pod settings, the transfer log
lines, and the removal of the records that deleted replicas leave behind."""

from __future__ import annotations

import re

from kubernetes import client
from kubernetes.client import ApiException

from snapshot_benchmarks.schema import WeightTransfer

DEFAULT_SERVER = "modelexpress.modelexpress:8001"
# The name in the vLLM ModelExpress guide. The cluster admin chooses the name.
DEFAULT_RDMA_RESOURCE = "rdma/shared_ib"
LOAD_FORMAT = "modelexpress"
# Leaves out a UCX transport that stops the second and later copies from one
# replica (openucx/ucx#11968). The vLLM guide sets the same value.
UCX_TLS = "^rc_gda"

_GROUP, _VERSION, _PLURAL = "modelexpress.nvidia.com", "v1alpha1", "modelmetadatas"
_SOURCE_LABEL = "modelexpress.nvidia.com/mx-source-id"
_SOURCE_ID = re.compile(r"mx_source_id=([0-9a-f]{16})\b")
_SERVING = re.compile(r"\[Worker (\d+)\] Status -> READY")
_TRANSFER = re.compile(
    r"\[Worker (\d+)\] \[TIMING\] RDMA transfer complete: "
    r"\d+ tensors, ([\d.]+) GB, ([\d.]+)s"
)


def environment(server: str, run_id: str) -> dict[str, str]:
    """The run id in the revision gives the run its own replicas: a Pod never
    copies weights from a replica that this run did not start."""
    return {
        "MX_SERVER_ADDRESS": server,
        "MX_MODEL_REVISION": "bench-" + run_id,
        "UCX_TLS": UCX_TLS,
    }


def serving_workers(log_text: str) -> int:
    """The number of workers that offer their weights to other replicas."""
    return len(set(_SERVING.findall(log_text)))


def parse_transfer(log_text: str) -> WeightTransfer | None:
    """The copy from a running replica, or None when there was none. Workers
    copy at the same time, so the slowest one sets the time."""
    workers = {
        worker: (float(gigabytes), float(seconds))
        for worker, gigabytes, seconds in _TRANSFER.findall(log_text)
    }
    if not workers:
        return None
    return WeightTransfer(
        workers=len(workers),
        bytes=round(sum(size for size, _ in workers.values()) * 1e9),
        seconds=max(seconds for _, seconds in workers.values()),
    )


def source_id(log_text: str) -> str | None:
    found = _SOURCE_ID.findall(log_text)
    return found[-1] if found else None


def server_namespace(server: str, default: str) -> str:
    """`service.namespace:port` names the namespace; `service:port` does not."""
    parts = server.rsplit(":", 1)[0].split(".")
    return parts[1] if len(parts) > 1 else default


def list_records(namespace: str, source: str) -> set[str] | None:
    """The names of the run's records, or None when the server does not keep
    them as Kubernetes objects."""
    try:
        found = client.CustomObjectsApi().list_namespaced_custom_object(
            _GROUP, _VERSION, namespace, _PLURAL, label_selector=f"{_SOURCE_LABEL}={source}"
        )
    except ApiException as exc:
        if exc.status == 404:
            return None
        raise
    return {item["metadata"]["name"] for item in found["items"]}


def delete_records(namespace: str, source: str, keep: set[str] = frozenset()) -> bool:
    """Deletes the run's records, except `keep`. A deleted replica stays listed
    for a while, and the next replica loses time when it tries that one first.
    Returns False when the records are not Kubernetes objects."""
    names = list_records(namespace, source)
    if names is None:
        return False
    for name in sorted(names - set(keep)):
        try:
            client.CustomObjectsApi().delete_namespaced_custom_object(
                _GROUP, _VERSION, namespace, _PLURAL, name
            )
        except ApiException as exc:
            if exc.status != 404:
                raise
    return True
