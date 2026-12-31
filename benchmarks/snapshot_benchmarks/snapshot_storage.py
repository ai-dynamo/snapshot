# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Finds the storage that holds a snapshot, so `compare` reports the storage
it measured and not the one a flag names."""

from __future__ import annotations

import shlex
from dataclasses import dataclass

from kubernetes.client import ApiException

from snapshot_e2e import k8s, lifecycle, stores


@dataclass(frozen=True)
class SnapshotStorage:
    type: str  # "pvc" | "s3"
    store: str | None = None  # None when Snapshot does not bind snapshots to stores
    claim: str | None = None
    directory: str | None = None  # in the agent container; None for S3

    def artifact_path(self, content_uid: str) -> str | None:
        """The shell-quoted directory of the snapshot in the agent container."""
        if self.directory is None:
            return None
        return shlex.quote(
            f"{self.directory}/artifacts/{content_uid}/containers/{lifecycle.CONTAINER}"
        )


def check_store(name: str) -> None:
    """Fails before the first Pod when snapshots cannot go to this store. A
    PodSnapshot that names such a store only waits."""
    store = stores.get_store(name)
    if store is None:
        raise RuntimeError(f"SnapshotStore {name!r} does not exist")
    ready = stores.ready_condition(store) or {}
    if ready.get("status") != "True":
        raise RuntimeError(
            f"SnapshotStore {name!r} is not Ready "
            f"({ready.get('reason', 'no Ready condition')}: {ready.get('message', '')}). "
            "A store other than the default one needs the Helm values "
            "pageBroker.artifactAddressing=true and operator.bindNewContents=true"
        )


def find(namespace: str, agent_pod: str, content: dict) -> SnapshotStorage:
    """The storage of a finished snapshot, from its PodSnapshotContent."""
    name = (content["spec"].get("storage") or {}).get("snapshotStoreName")
    pod = k8s.read_pod(namespace, agent_pod)
    if not name:
        # Without a binding, the snapshot is in the volume at the agent's
        # checkpoint directory. Only a PVC works this way.
        directory = lifecycle.AGENT_CHECKPOINT_DIR
        claims = {path: claim for claim, path in _claim_paths(pod).items()}
        return SnapshotStorage("pvc", claim=claims.get(directory), directory=directory)
    try:
        store = stores.get_store(name)
    except ApiException as exc:
        raise RuntimeError(f"Cannot read SnapshotStore {name!r}: {exc.reason}") from exc
    if store is None:
        raise RuntimeError(f"SnapshotStore {name!r} does not exist")
    if "s3" in store["spec"]:
        return SnapshotStorage("s3", store=name)
    pvc = store["spec"]["pvc"]
    path = _claim_paths(pod).get(pvc["claimName"])
    if path is None:
        raise RuntimeError(f"The agent does not mount the claim {pvc['claimName']!r}")
    if pvc.get("subPath"):
        path += "/" + pvc["subPath"]
    return SnapshotStorage("pvc", store=name, claim=pvc["claimName"], directory=path)


def _claim_paths(pod) -> dict[str, str]:
    """The mount path in the agent container of each claim."""
    claims = {
        v.name: v.persistent_volume_claim.claim_name
        for v in pod.spec.volumes
        if v.persistent_volume_claim
    }
    agent = next(c for c in pod.spec.containers if c.name == lifecycle.AGENT_CONTAINER)
    return {
        claims[m.name]: m.mount_path for m in agent.volume_mounts if m.name in claims
    }
