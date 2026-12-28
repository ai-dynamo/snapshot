# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Import of a snapshot from an S3 store with a SharedSnapshot.

The test needs Snapshot installed against the in-cluster S3 store
(``SNAPSHOT_E2E_STORAGE=s3``, see ``snapshot_e2e.s3``) with store binding on
(``SNAPSHOT_E2E_MULTI_STORE=true``). Its store is a prefix of the bucket of the
default store, named after the test run.
"""

from __future__ import annotations

import os

import pytest

from snapshot_e2e import k8s
from snapshot_e2e import lifecycle as snap

from test_shared_snapshot_import import (  # noqa: F401  (the fixtures are used by name)
    Imports,
    import_and_restore,
    imports,
)
from test_snapshot_stores import (  # noqa: F401  (the fixtures are used by name)
    StoreScope,
    multi_store,
    scope,
)


@pytest.fixture(autouse=True)
def over_s3() -> None:
    if os.environ.get("SNAPSHOT_E2E_STORAGE") != "s3":
        pytest.skip("Snapshot is not installed against the S3 store: SNAPSHOT_E2E_STORAGE is not s3")


@pytest.mark.cpu
@pytest.mark.snapshot_success
def test_an_imported_s3_snapshot_restores_in_a_namespace_that_the_import_allows(
    config: k8s.E2EConfig,
    run: snap.TestRun,
    scope: StoreScope,
    imports: Imports,
) -> None:
    try:
        store = scope.s3("imp", reclaim_policy="Retain")
        import_and_restore(config, run, imports, store)
    except Exception:
        snap.debug_dump(config, run)
        raise
