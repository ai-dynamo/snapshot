# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Import of a snapshot from a store with a SharedSnapshot.

A cluster that imports a snapshot has a store on the location that holds the
data, and no object of the cluster that took the snapshot. One cluster shows
the same state: the test takes a snapshot into a store that keeps its data,
deletes the PodSnapshot, and then has only the store and the artifact handles.
A second store on the same location is refused, so the import names the store
that took the snapshot.

The tests need an install that binds new contents to stores
(``SNAPSHOT_E2E_MULTI_STORE=true``). They skip on any other install.
"""

from __future__ import annotations

import dataclasses
import shlex
from dataclasses import dataclass, field
from typing import Any

import pytest
from kubernetes import client
from kubernetes.client import ApiException

from snapshot_e2e import k8s
from snapshot_e2e import lifecycle as snap
from snapshot_e2e import sharing
from snapshot_e2e import stores

from test_snapshot_stores import (  # noqa: F401  (the fixtures are used by name)
    Checkpoint,
    Store,
    StoreScope,
    another_node,
    delete_snapshot_and_content,
    get_content,
    ignore_missing,
    multi_store,
    scope,
)

CHECKPOINT_CLAIM_VOLUME = "checkpoint-storage"


@dataclass
class Imports:
    """The cluster objects and the namespaces of one test, for the cleanup."""

    suffix: str
    shared_snapshots: list[str] = field(default_factory=list)
    namespaces: list[str] = field(default_factory=list)

    def namespace(self, label: str) -> str:
        name = f"{self.suffix}-{label}"
        client.CoreV1Api().create_namespace(
            client.V1Namespace(metadata=client.V1ObjectMeta(name=name))
        )
        self.namespaces.append(name)
        return name

    def shared_snapshot(
        self, label: str, *, store: Store, artifacts: list[dict[str, Any]], allowed_namespaces: list[str]
    ) -> str:
        name = f"{self.suffix}-{label}"
        sharing.create_shared_snapshot(
            sharing.import_body(
                name,
                store_name=store.name,
                artifacts=artifacts,
                allowed_namespaces=allowed_namespaces,
            )
        )
        self.shared_snapshots.append(name)
        return name

    def share(
        self, label: str, *, namespace: str, snapshot: str, allowed_namespaces: list[str]
    ) -> str:
        name = f"{self.suffix}-{label}"
        sharing.create_shared_snapshot(
            sharing.share_body(
                name, namespace=namespace, snapshot=snapshot, allowed_namespaces=allowed_namespaces
            )
        )
        self.shared_snapshots.append(name)
        return name


@pytest.fixture
def imports(run: snap.TestRun, scope: StoreScope):
    # After scope, so that this cleanup runs first: a store ends only after
    # its content is gone.
    value = Imports(run.suffix)
    yield value
    core = client.CoreV1Api()
    for namespace in value.namespaces:
        ignore_missing(lambda: core.delete_namespace(namespace))
    for namespace in value.namespaces:
        try:
            snap.wait_for(
                f"namespace {namespace} is gone",
                lambda: None if namespace_exists(namespace) else True,
                180,
            )
        except AssertionError as exc:
            print(f"cleanup warning: {exc}")
    for name in value.shared_snapshots:
        sharing.delete_shared_snapshot(name)
    for name in value.shared_snapshots:
        try:
            snap.wait_for_custom_object_deleted(None, name, sharing.SHAREDSNAPSHOTS)
        except AssertionError as exc:
            print(f"cleanup warning: {exc}")


def namespace_exists(name: str) -> bool:
    try:
        client.CoreV1Api().read_namespace(name)
    except ApiException as exc:
        if exc.status == 404:
            return False
        raise
    return True


def without_checkpoint_claim(pod: dict[str, Any]) -> dict[str, Any]:
    """Removes the claim of the test namespace from the Pod.

    The restore runs in a namespace that does not have the claim. The source
    Pod and the restore target have the same mounts, so neither has it.
    """
    spec = pod["spec"]
    spec["volumes"] = [v for v in spec["volumes"] if v["name"] != CHECKPOINT_CLAIM_VOLUME]
    for container in spec["containers"]:
        container["volumeMounts"] = [
            m for m in container["volumeMounts"] if m["name"] != CHECKPOINT_CLAIM_VOLUME
        ]
    return pod


def take_snapshot(config: k8s.E2EConfig, run: snap.TestRun, store: Store, *, bounded: bool = False) -> Checkpoint:
    k8s.create_pod(without_checkpoint_claim(snap.source_pod(config=config, run=run, gpu=False)),
                   **({"request_timeout": k8s.REQUEST_TIMEOUT} if bounded else {}))
    source = snap.wait_for_pod_ready(config.namespace, run.source_pod, **({"bounded": True} if bounded else {}))
    snap.wait_for_file(config.namespace, run.source_pod, snap.SOURCE_READY)
    observations = snap.wait_for_state_observations(
        config.namespace, run.source_pod, run.source_token, gpu=False, minimum=2
    )
    snap.create_podsnapshot(
        config.namespace,
        run.snapshot_name,
        run.source_pod,
        source.metadata.uid,
        store_name=store.name,
    )
    _, content = snap.wait_for_snapshot_ready(config.namespace, run.snapshot_name)
    return Checkpoint(run, content, source.spec.node_name, observations)


def stored_files(config: k8s.E2EConfig, store: Store, node: str, *, bounded: bool = False) -> set[str]:
    """The files that the store holds."""
    if store.pvc is None:
        return set(stores.s3_objects(config, store.s3_bucket, store.s3_prefix,
                                     **({"request_timeout": k8s.REQUEST_TIMEOUT} if bounded else {})))
    directory = stores.store_directory(config, store.pvc)
    output = k8s.exec_payload(
        config.namespace,
        snap.checkpoint_agent_pod(config, node, **({"request_timeout": k8s.REQUEST_TIMEOUT} if bounded else {})),
        f"cd {shlex.quote(directory)} && find . -type f",
        container=snap.AGENT_CONTAINER,
    )
    return {line.strip() for line in output.splitlines() if line.strip()}


def restore_in_namespace(
    config: k8s.E2EConfig, saved: Checkpoint, namespace: str, *, node: str, owner: snap.OwnedPod | None = None
) -> None:
    """Restores from the PodSnapshot of the run's name in the namespace, and checks the state."""
    run = saved.run
    pod = snap.restore_pod(
        config=dataclasses.replace(config, namespace=namespace),
        run=run,
        gpu=False,
        source_node=node,
    )
    body = without_checkpoint_claim(pod)
    if owner is None:
        k8s.create_pod(body)
    else:
        owner.create(body)
    options = {"bounded": True, "uid": owner.uid} if owner is not None else {}
    snap.wait_for_restored_condition(namespace, run.restore_pod, "True", "RestoreSucceeded", **options)
    snap.wait_for_pod_ready(namespace, run.restore_pod, timeout=300, **options)
    snap.assert_restored_state(
        namespace,
        run.restore_pod,
        source_token=run.source_token,
        restore_token=run.restore_token,
        checkpoint_observations=saved.observations,
        gpu=False,
        **({"timeout": 60} if owner is not None else {}),
    )


def import_snapshot(
    config: k8s.E2EConfig, run: snap.TestRun, imports: Imports, store: Store, *, bounded: bool = False
) -> tuple[Checkpoint, str, dict[str, Any], str, set[str]]:
    """Bind retained data in the allowed namespace after deleting the source snapshot."""
    saved = take_snapshot(config, run, store, **({"bounded": True} if bounded else {}))
    artifacts = saved.content["status"]["storage"]["artifacts"]
    assert [item["containerName"] for item in artifacts] == [snap.CONTAINER]

    # The cluster forgets the snapshot. The store keeps the data.
    k8s.delete_pod(config.namespace, run.source_pod, **({"request_timeout": k8s.REQUEST_TIMEOUT} if bounded else {}))
    snap.wait_for_pod_deleted(config.namespace, run.source_pod, **({"bounded": True} if bounded else {}))
    delete_snapshot_and_content(config, saved)
    before = stored_files(config, store, saved.node, **({"bounded": True} if bounded else {}))
    assert any(saved.uid in path for path in before), "the store did not keep the snapshot"

    user_namespace = imports.namespace("user")
    shared = imports.shared_snapshot(
        "shared", store=store, artifacts=artifacts, allowed_namespaces=[user_namespace]
    )
    content_name = sharing.wait_for_shared_snapshot_ready(shared)["status"]["contentName"]
    content = get_content(content_name)
    imported_uid = content["metadata"]["uid"]
    assert imported_uid != saved.uid
    assert "source" not in content["spec"], "imported content names a source pod"
    assert "snapshotRef" not in content["spec"], "imported content names a PodSnapshot"
    binding = stores.content_binding(content)
    assert binding["snapshotStoreName"] == store.name
    assert binding["reclaimPolicy"] == "Retain"
    assert content["status"]["storage"]["artifacts"] == artifacts

    # A namespace that the SharedSnapshot allows binds to the imported content.
    sharing.create_podsnapshot_from(user_namespace, run.snapshot_name, shared)
    _, bound = snap.wait_for_snapshot_ready(user_namespace, run.snapshot_name)
    assert bound["metadata"]["name"] == content_name

    return saved, user_namespace, bound, shared, before


def import_and_restore(
    config: k8s.E2EConfig, run: snap.TestRun, imports: Imports, store: Store
) -> None:
    """Imports a snapshot that only the store holds, and restores it in another namespace."""
    api = client.CustomObjectsApi()
    saved, user_namespace, bound, shared, before = import_snapshot(config, run, imports, store)
    content_name = bound["metadata"]["name"]
    imported_uid = bound["metadata"]["uid"]

    # The namespace that took the snapshot has no grant, so it waits.
    sharing.create_podsnapshot_from(config.namespace, run.snapshot_name, shared)
    stores.wait_for_podsnapshot_reason(config.namespace, run.snapshot_name, "NamespaceNotAllowed")

    restore_in_namespace(config, saved, user_namespace, node=another_node(config, saved.node))

    waiting = snap.get_custom_object(api, config.namespace, run.snapshot_name, snap.PODSNAPSHOTS)
    assert not waiting.get("status", {}).get("boundSnapshotContentName")
    listed = get_content(content_name)["status"].get("boundPodSnapshots", [])
    assert [(item["namespace"], item["name"]) for item in listed] == [
        (user_namespace, run.snapshot_name)
    ]

    # The content stays while the SharedSnapshot names it, and goes with it.
    k8s.delete_pod(user_namespace, run.restore_pod)
    snap.wait_for_pod_deleted(user_namespace, run.restore_pod)
    for namespace in (user_namespace, config.namespace):
        snap.delete_podsnapshot(namespace, run.snapshot_name)
        snap.wait_for_custom_object_deleted(namespace, run.snapshot_name, snap.PODSNAPSHOTS)
    assert get_content(content_name)["metadata"].get("deletionTimestamp") is None
    sharing.delete_shared_snapshot(shared)
    snap.wait_for_custom_object_deleted(None, shared, sharing.SHAREDSNAPSHOTS)
    snap.wait_for_custom_object_deleted(None, content_name, snap.PODSNAPSHOTCONTENTS)

    # The import wrote no snapshot of its own, and its end removed no data.
    after = stored_files(config, store, saved.node)
    assert before <= after, f"the store lost files: {sorted(before - after)}"
    assert not [path for path in after if imported_uid in path], (
        "the store holds files of the imported content"
    )


@pytest.mark.cpu
@pytest.mark.snapshot_success
def test_an_imported_snapshot_restores_in_a_namespace_that_the_import_allows(
    config: k8s.E2EConfig,
    run: snap.TestRun,
    scope: StoreScope,
    imports: Imports,
) -> None:
    try:
        store = scope.pvc("imp", claim=config.extra_pvc_name, reclaim_policy="Retain")
        import_and_restore(config, run, imports, store)
    except Exception:
        snap.debug_dump(config, run)
        raise
