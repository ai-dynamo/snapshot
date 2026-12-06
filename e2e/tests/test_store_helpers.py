# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Cluster-free checks of the snapshot store helpers and the multi-store install."""

from __future__ import annotations

import ast
import json
import re
from pathlib import Path

import pytest
import yaml

from snapshot_e2e import k8s
from snapshot_e2e import stores
from snapshot_e2e.infra import setup


CONFIG = k8s.E2EConfig("ns", "snapshot", "snapshot-pvc", None)


def test_a_pvc_store_names_its_claim_and_directory() -> None:
    body = stores.pvc_store("a", claim="claim", sub_path="dir", reclaim_policy="Retain")

    assert body["kind"] == "SnapshotStore"
    assert body["spec"] == {
        "pvc": {"claimName": "claim", "subPath": "dir"},
        "reclaimPolicy": "Retain",
    }


def test_a_pvc_store_lists_its_namespaces_only_when_asked() -> None:
    assert "allowedNamespaces" not in stores.pvc_store("a", claim="c")["spec"]
    assert stores.pvc_store("a", claim="c", allowed_namespaces=["x"])["spec"][
        "allowedNamespaces"
    ] == {"from": "List", "names": ["x"]}


def test_an_s3_store_allows_http_only_for_an_http_endpoint() -> None:
    plain = stores.s3_store("a", endpoint="http://10.0.0.1:9000", region="r", bucket="bkt")
    secure = stores.s3_store(
        "a", endpoint="https://s3.example.com", region="r", bucket="bkt", secret="creds"
    )

    assert plain["spec"]["s3"]["allowHTTP"] is True
    assert secure["spec"]["s3"]["allowHTTP"] is False
    assert secure["spec"]["s3"]["credentialsSecretRef"] == {"name": "creds"}
    assert "prefix" not in secure["spec"]["s3"]


def test_the_default_claim_is_mounted_at_the_checkpoint_directory() -> None:
    assert stores.store_directory(CONFIG, {"claimName": "snapshot-pvc"}) == "/checkpoints"
    assert (
        stores.store_directory(CONFIG, {"claimName": "snapshot-pvc", "subPath": "a"})
        == "/checkpoints/a"
    )


def test_a_listed_claim_is_mounted_below_the_claims_directory() -> None:
    pvc = {"claimName": "snapshot-pvc-extra", "subPath": "a"}

    assert stores.store_directory(CONFIG, pvc) == "/checkpoints/.claims/snapshot-pvc-extra/a"
    assert (
        stores.artifact_root(CONFIG, pvc, "uid-1")
        == "/checkpoints/.claims/snapshot-pvc-extra/a/artifacts/uid-1"
    )


def test_an_origin_record_names_the_cluster() -> None:
    record = json.loads(stores.origin_record("cluster-1"))

    assert record["version"] == 1
    assert record["clusterID"] == "cluster-1"


def test_the_multi_store_install_lists_the_claim_and_binds_contents() -> None:
    assert setup.multi_store_overrides("snapshot-pvc-extra") == [
        "storage.pvc.claimNames={snapshot-pvc-extra}",
        "operator.bindNewContents=true",
        "pageBroker.artifactAddressing=true",
    ]


@pytest.mark.parametrize("value,expected", [("true", True), ("false", False), ("", False)])
def test_the_installer_reads_the_multi_store_switch(monkeypatch, value, expected) -> None:
    monkeypatch.setenv("SNAPSHOT_E2E_MULTI_STORE", value)

    assert setup.parse_args([]).multi_store is expected
    assert k8s.E2EConfig.from_env().multi_store is expected


def test_the_extra_claim_name_defaults_and_follows_the_environment(monkeypatch) -> None:
    monkeypatch.delenv("SNAPSHOT_E2E_EXTRA_PVC_NAME", raising=False)
    assert setup.parse_args([]).extra_pvc_name == "snapshot-pvc-extra"
    assert k8s.E2EConfig.from_env().extra_pvc_name == "snapshot-pvc-extra"

    monkeypatch.setenv("SNAPSHOT_E2E_EXTRA_PVC_NAME", "other")
    assert setup.parse_args([]).extra_pvc_name == "other"
    assert k8s.E2EConfig.from_env().extra_pvc_name == "other"


def test_the_install_creates_the_extra_claim_only_for_multi_store(monkeypatch) -> None:
    monkeypatch.setenv("SNAPSHOT_E2E_CPU_ONLY", "false")
    monkeypatch.setattr(setup.preflight, "load_config", lambda *args: None)
    monkeypatch.setattr(setup, "ensure_target_namespace", lambda *args: None)
    monkeypatch.setattr(
        setup, "ensure_snapshot_release_can_own_cluster_resources", lambda *args: None
    )
    for flag, expected in (("--multi-store", ["snapshot-pvc", "snapshot-pvc-extra"]), (None, ["snapshot-pvc"])):
        claims: list[str] = []
        installs: list[dict] = []
        monkeypatch.setattr(setup, "ensure_checkpoint_pvc", lambda **kw: claims.append(kw["name"]))
        monkeypatch.setattr(setup, "install_snapshot_chart", lambda **kw: installs.append(kw))
        args = setup.parse_args(["--snapshot-tag", "t", "--mode", "direct", *([flag] if flag else [])])
        setup.setup_snapshot_install(args, setup.setup_context(args))

        assert claims == expected
        assert ("operator.bindNewContents=true" in installs[0]["helm_overrides"]) is bool(flag)


ROOT = Path(__file__).resolve().parents[2]
WORKFLOWS = ROOT / ".github" / "workflows"


def function_names(tests: Path) -> set[str]:
    return {
        node.name
        for node in ast.walk(ast.parse(tests.read_text(encoding="utf-8")))
        if isinstance(node, ast.FunctionDef) and node.name.startswith("test_")
    }


def defined_tests() -> set[str]:
    names: set[str] = set()
    for path in (ROOT / "e2e" / "tests").glob("test_*.py"):
        names |= function_names(path)
    return names


def step_script(workflow: Path, job: str, step: str) -> str:
    jobs = yaml.safe_load(workflow.read_text(encoding="utf-8"))["jobs"]
    return next(item["run"] for item in jobs[job]["steps"] if item.get("name") == step)


def test_the_cpu_workflow_requires_tests_that_exist() -> None:
    script = step_script(WORKFLOWS / "e2e-cpu.yaml", "cpu-e2e", "Run CPU checkpoint/restore tests")
    required = {
        name
        for value in re.findall(r'_required_tests="([^"]+)"', script)
        for name in value.split(",")
    }

    assert {
        "test_two_pvc_stores_each_hold_and_restore_their_snapshots",
        "test_the_default_store_moves_and_old_content_stays",
    } <= required
    assert required <= defined_tests()


def test_the_s3_job_requires_tests_that_exist() -> None:
    script = step_script(WORKFLOWS / "e2e.yaml", "e2e-s3-stores", "Run snapshot store tests over S3")
    required = set(re.search(r'REQUIRED_TESTS="([^"]+)"', script).group(1).split(","))

    assert required == {
        "test_two_s3_stores_and_a_pvc_store_each_checkpoint_and_restore",
        "test_s3_stores_with_different_addressing_are_ready",
    }
    assert required <= defined_tests()
