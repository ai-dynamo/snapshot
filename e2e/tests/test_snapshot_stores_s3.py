# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Snapshot stores in S3 buckets next to a store on a claim.

The tests need Snapshot installed against the in-cluster S3 store
(``SNAPSHOT_E2E_STORAGE=s3``, see ``snapshot_e2e.s3``) with a second claim
(``SNAPSHOT_E2E_MULTI_STORE=true``). Each test creates its stores in prefixes
of the bucket of the default store, named after the test run. A store with its
own Secret has a copy of the credentials of the default store.
"""

from __future__ import annotations

import os

import pytest

from snapshot_e2e import k8s
from snapshot_e2e import lifecycle as snap
from snapshot_e2e import stores

from test_snapshot_stores import (  # noqa: F401  (the fixtures are used by name)
    StoreScope,
    another_node,
    assert_bound_to,
    checkpoint,
    delete_snapshot_and_content,
    multi_store,
    restore,
    scope,
)


@pytest.fixture(autouse=True)
def over_s3() -> None:
    if os.environ.get("SNAPSHOT_E2E_STORAGE") != "s3":
        pytest.skip("Snapshot is not installed against the S3 store: SNAPSHOT_E2E_STORAGE is not s3")


@pytest.mark.cpu
@pytest.mark.snapshot_success
def test_two_s3_stores_and_a_pvc_store_each_checkpoint_and_restore(
    config: k8s.E2EConfig,
    run: snap.TestRun,
    scope: StoreScope,
) -> None:
    # One S3 store uses the bucket and the Secret of the install, the other a bucket and a user of
    # its own, so the two restores need different sessions. Each restore runs on another node than
    # its checkpoint when the cluster has one.
    try:
        first_store = scope.s3("a")
        bucket, secret = scope.s3_account("creds")
        second_store = scope.s3("b", secret=secret, bucket=bucket)
        claim_store = scope.pvc("c", claim=config.extra_pvc_name)
        ready = {
            store.name: stores.get_store(store.name)
            for store in (first_store, second_store, claim_store)
        }
        assert len({value["status"]["storeID"] for value in ready.values()}) == 3

        taken = [
            (checkpoint(config, run, first_store.name), first_store),
            (checkpoint(config, scope.run("b"), second_store.name), second_store),
            (checkpoint(config, scope.run("c"), claim_store.name), claim_store),
        ]
        for saved, store in taken:
            assert_bound_to(saved, store, ready[store.name])
            if store.pvc is None:
                artifacts = saved.content["status"]["storage"]["artifacts"]
                assert [item["containerName"] for item in artifacts] == [snap.CONTAINER]
                assert not stores.path_exists(
                    config, saved.node, f"{snap.AGENT_CHECKPOINT_DIR}/artifacts/{saved.uid}"
                ), "an S3 snapshot was written to the claim"
            else:
                root = stores.artifact_root(config, store.pvc, saved.uid)
                assert stores.path_exists(config, saved.node, f"{root}/.origin")

        for saved, _ in taken:
            restore(config, saved, node=another_node(config, saved.node))

        # A deletion removes the data of a snapshot from each store, the default one or not.
        for saved, _ in taken:
            delete_snapshot_and_content(config, saved)
        for saved, store in taken:
            if store.pvc is None:
                stores.wait_for_s3_prefix_empty(
                    config, store.s3_bucket, f"{store.s3_prefix}/artifacts/{saved.uid}"
                )
            else:
                stores.wait_for_path(
                    config,
                    saved.node,
                    stores.artifact_root(config, store.pvc, saved.uid),
                    present=False,
                    timeout=120,
                )
    except Exception:
        snap.debug_dump(config, run)
        raise


@pytest.mark.skip(
    reason="Two stores with different addressing restore through separate sessions only once the "
    "native engine takes the addressing per session. Until then PageBroker refuses the restore, "
    "and a readback of the spec proves nothing. Turn this into a restore test then."
)
@pytest.mark.cpu
@pytest.mark.snapshot_success
def test_s3_stores_with_different_addressing_are_ready(
    config: k8s.E2EConfig,
    run: snap.TestRun,
    scope: StoreScope,
) -> None:
    try:
        path_style = scope.s3("path", addressing="path")
        virtual = scope.s3("virtual", addressing="virtual")

        specs = {
            store.name: stores.get_store(store.name) for store in (path_style, virtual)
        }
        assert specs[path_style.name]["spec"]["s3"]["addressing"] == "path"
        assert specs[virtual.name]["spec"]["s3"]["addressing"] == "virtual"
    except Exception:
        snap.debug_dump(config, run)
        raise
