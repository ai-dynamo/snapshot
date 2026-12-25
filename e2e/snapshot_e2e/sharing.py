# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Helpers for SharedSnapshot objects and the PodSnapshot objects that name them."""

from __future__ import annotations

from typing import Any

from kubernetes import client
from kubernetes.client import ApiException

from snapshot_e2e import lifecycle

SHAREDSNAPSHOTS = "sharedsnapshots"


def shared_snapshot_body(
    name: str, source: dict[str, Any], allowed_namespaces: list[str]
) -> dict[str, Any]:
    return {
        "apiVersion": f"{lifecycle.GROUP}/{lifecycle.VERSION}",
        "kind": "SharedSnapshot",
        "metadata": {"name": name},
        "spec": {
            "allowedNamespaces": {"from": "List", "names": allowed_namespaces},
            "source": source,
        },
    }


def import_body(
    name: str,
    *,
    store_name: str,
    artifacts: list[dict[str, Any]],
    allowed_namespaces: list[str],
) -> dict[str, Any]:
    """A SharedSnapshot that imports a snapshot from a store by its artifact handles."""
    source = {"storage": {"snapshotStoreName": store_name, "artifacts": artifacts}}
    return shared_snapshot_body(name, source, allowed_namespaces)


def share_body(
    name: str, *, namespace: str, snapshot: str, allowed_namespaces: list[str]
) -> dict[str, Any]:
    """A SharedSnapshot that shares the snapshot of a PodSnapshot of this cluster."""
    source = {"podSnapshotRef": {"namespace": namespace, "name": snapshot}}
    return shared_snapshot_body(name, source, allowed_namespaces)


def create_shared_snapshot(body: dict[str, Any]) -> dict[str, Any]:
    return client.CustomObjectsApi().create_cluster_custom_object(
        lifecycle.GROUP, lifecycle.VERSION, SHAREDSNAPSHOTS, body
    )


def delete_shared_snapshot(name: str) -> None:
    try:
        client.CustomObjectsApi().delete_cluster_custom_object(
            lifecycle.GROUP, lifecycle.VERSION, SHAREDSNAPSHOTS, name
        )
    except ApiException as exc:
        if exc.status != 404:
            raise


def wait_for_shared_snapshot_ready(name: str, timeout: int = 180) -> dict[str, Any]:
    return lifecycle.wait_for_condition(
        None, name, plural=SHAREDSNAPSHOTS, condition_type="Ready", timeout=timeout
    )


def create_podsnapshot_from(namespace: str, name: str, shared_snapshot: str) -> dict[str, Any]:
    """A PodSnapshot that takes no checkpoint: it uses the snapshot of a SharedSnapshot."""
    body = {
        "apiVersion": f"{lifecycle.GROUP}/{lifecycle.VERSION}",
        "kind": "PodSnapshot",
        "metadata": {"name": name, "namespace": namespace},
        "spec": {"source": {"sharedSnapshotRef": {"name": shared_snapshot}}},
    }
    return client.CustomObjectsApi().create_namespaced_custom_object(
        lifecycle.GROUP, lifecycle.VERSION, namespace, lifecycle.PODSNAPSHOTS, body
    )
