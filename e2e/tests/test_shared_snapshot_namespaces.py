# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""A snapshot of the cluster that a SharedSnapshot opens to another namespace.

The SharedSnapshot names the PodSnapshot that took the checkpoint. It is then a
user of the content, like a PodSnapshot: the content and its data stay until
the last user is deleted.

The test uses a store of its own, so it needs an install that binds new
contents to stores (``SNAPSHOT_E2E_MULTI_STORE=true``). It skips on any other
install.
"""

from __future__ import annotations

import pytest

from snapshot_e2e import k8s
from snapshot_e2e import lifecycle as snap
from snapshot_e2e import sharing
from snapshot_e2e import stores

from test_shared_snapshot_import import (  # noqa: F401  (the fixtures are used by name)
    Imports,
    imports,
    restore_in_namespace,
    take_snapshot,
)
from test_snapshot_stores import (  # noqa: F401  (the fixtures are used by name)
    StoreScope,
    another_node,
    get_content,
    multi_store,
    scope,
)


def delete_restore_pod(namespace: str, run: snap.TestRun) -> None:
    k8s.delete_pod(namespace, run.restore_pod)
    snap.wait_for_pod_deleted(namespace, run.restore_pod)


def delete_podsnapshot(namespace: str, run: snap.TestRun) -> None:
    snap.delete_podsnapshot(namespace, run.snapshot_name)
    snap.wait_for_custom_object_deleted(namespace, run.snapshot_name, snap.PODSNAPSHOTS)


@pytest.mark.cpu
@pytest.mark.snapshot_success
def test_a_shared_snapshot_restores_in_another_namespace_and_stays_for_its_last_user(
    config: k8s.E2EConfig,
    run: snap.TestRun,
    scope: StoreScope,
    imports: Imports,
) -> None:
    try:
        # The store deletes the data of content that is deleted.
        store = scope.pvc("shr", claim=config.extra_pvc_name)
        saved = take_snapshot(config, run, store)
        content_name = saved.content["metadata"]["name"]
        root = stores.artifact_root(config, store.pvc, saved.uid)
        k8s.delete_pod(config.namespace, run.source_pod)
        snap.wait_for_pod_deleted(config.namespace, run.source_pod)

        user_namespace = imports.namespace("user")
        shared = imports.share(
            "shared",
            namespace=config.namespace,
            snapshot=run.snapshot_name,
            allowed_namespaces=[user_namespace],
        )
        ready = sharing.wait_for_shared_snapshot_ready(shared)
        assert ready["status"]["contentName"] == content_name

        sharing.create_podsnapshot_from(user_namespace, run.snapshot_name, shared)
        _, bound = snap.wait_for_snapshot_ready(user_namespace, run.snapshot_name)
        assert bound["metadata"]["name"] == content_name
        node = another_node(config, saved.node)
        restore_in_namespace(config, saved, user_namespace, node=node)
        delete_restore_pod(user_namespace, run)

        # The PodSnapshot that took the checkpoint is deleted. The content has
        # other users, so it stays and a restore still works.
        delete_podsnapshot(config.namespace, run)
        assert get_content(content_name)["metadata"].get("deletionTimestamp") is None
        restore_in_namespace(config, saved, user_namespace, node=node)
        delete_restore_pod(user_namespace, run)

        # The SharedSnapshot is the last user. Its delete removes the content,
        # and the store removes the data.
        delete_podsnapshot(user_namespace, run)
        assert get_content(content_name)["metadata"].get("deletionTimestamp") is None
        assert stores.path_exists(config, saved.node, root)
        sharing.delete_shared_snapshot(shared)
        snap.wait_for_custom_object_deleted(None, shared, sharing.SHAREDSNAPSHOTS)
        snap.wait_for_custom_object_deleted(None, content_name, snap.PODSNAPSHOTCONTENTS)
        stores.wait_for_path(config, saved.node, root, present=False, timeout=120)
    except Exception:
        snap.debug_dump(config, run)
        raise
