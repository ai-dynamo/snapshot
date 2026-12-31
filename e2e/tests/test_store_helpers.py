# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Cluster-free checks of the snapshot store helpers and the multi-store install."""

from __future__ import annotations

import ast
import json
import re
from pathlib import Path
from types import SimpleNamespace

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
    # The claim names default only when the environment of the developer does not set them.
    monkeypatch.delenv("SNAPSHOT_E2E_PVC_NAME", raising=False)
    monkeypatch.delenv("SNAPSHOT_E2E_EXTRA_PVC_NAME", raising=False)
    monkeypatch.setenv("SNAPSHOT_E2E_CPU_ONLY", "false")
    monkeypatch.delenv("SNAPSHOT_E2E_MULTI_STORE", raising=False)
    monkeypatch.setattr(setup.preflight, "load_config", lambda *args: None)
    monkeypatch.setattr(setup, "ensure_target_namespace", lambda *args: None)
    monkeypatch.setattr(
        setup, "ensure_snapshot_release_can_own_cluster_resources", lambda *args: None
    )
    monkeypatch.setattr(setup, "wait_for_pvc_bound", lambda *args, **kw: None)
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


def test_the_cpu_store_job_requires_every_store_test() -> None:
    script = step_script(WORKFLOWS / "e2e-cpu-stores.yaml", "stores", "Run snapshot store tests")
    required = {
        name
        for value in re.findall(r'_required_tests="([^"]+)"', script)
        for name in value.split(",")
    }

    tests = ROOT / "e2e" / "tests"
    files = (
        "test_snapshot_stores.py",
        "test_shared_snapshot_import.py",
        "test_shared_snapshot_namespaces.py",
    )
    assert required == {name for file in files for name in function_names(tests / file)}


@pytest.mark.parametrize("manual", [False, True])
def test_the_s3_job_requires_tests_that_exist(manual) -> None:
    name = "Qualify all snapshot store tests over S3" if manual else "Run snapshot store tests over S3"
    script = step_script(WORKFLOWS / "e2e.yaml", "e2e-s3-stores", name)
    required = set(re.search(r'REQUIRED_TESTS="([^"]+)"', script).group(1).split(","))
    store_cases = {
        "test_two_s3_stores_and_a_pvc_store_each_checkpoint_and_restore",
        "test_an_imported_s3_snapshot_restores_in_a_namespace_that_the_import_allows",
    }
    assert store_cases <= required
    assert required <= defined_tests()


def test_an_s3_store_keeps_the_key_of_its_secret() -> None:
    keyed = stores.s3_store(
        "a", endpoint="https://s3", region="r", bucket="b", secret="creds", secret_key="login"
    )
    plain = stores.s3_store("a", endpoint="https://s3", region="r", bucket="b", secret="creds")

    assert keyed["spec"]["s3"]["credentialsSecretRef"] == {"name": "creds", "key": "login"}
    assert plain["spec"]["s3"]["credentialsSecretRef"] == {"name": "creds"}


@pytest.fixture
def chart_env(monkeypatch, tmp_path):
    monkeypatch.setattr(setup.tempfile, "gettempdir", lambda: str(tmp_path))
    monkeypatch.delenv("SNAPSHOT_E2E_CHART_REF", raising=False)
    monkeypatch.delenv("SNAPSHOT_E2E_CHART_VERSION", raising=False)
    monkeypatch.delenv("SNAPSHOT_E2E_HELM_TIMEOUT", raising=False)


def test_a_value_change_upgrades_from_the_chart_that_setup_installed(chart_env) -> None:
    setup.record_installed_chart("ns", "snapshot", "oci://r/snapshot", "1.2.3")

    command = stores.helm_set_values_command(CONFIG, ["a=b"])

    assert command[:4] == ["helm", "upgrade", "snapshot", "oci://r/snapshot"]
    assert command[command.index("--version") + 1] == "1.2.3"
    assert command[-2:] == ["--set", "a=b"]


def test_a_value_change_falls_back_to_the_environment_without_a_record(
    chart_env, monkeypatch
) -> None:
    monkeypatch.setenv("SNAPSHOT_E2E_CHART_REF", "oci://env/chart")
    monkeypatch.setenv("SNAPSHOT_E2E_CHART_VERSION", "0.9.0")

    command = stores.helm_set_values_command(CONFIG, [])

    assert command[3] == "oci://env/chart"
    assert command[command.index("--version") + 1] == "0.9.0"
    assert stores.helm_set_values_command(CONFIG, [], chart="./c")[3] == "./c"


def test_an_explicit_chart_wins_over_the_record_and_the_environment(
    chart_env, monkeypatch
) -> None:
    setup.record_installed_chart("ns", "snapshot", "oci://r/snapshot", "1.2.3")
    monkeypatch.setenv("SNAPSHOT_E2E_CHART_REF", "oci://env/chart")
    monkeypatch.setenv("SNAPSHOT_E2E_CHART_VERSION", "0.9.0")

    command = stores.helm_set_values_command(CONFIG, [], chart="./charts/snapshot")

    assert command[3] == "./charts/snapshot"
    assert "--version" not in command


def test_the_install_records_its_chart(chart_env, monkeypatch) -> None:
    monkeypatch.setattr(setup, "run", lambda *args, **kw: None)

    setup.install_snapshot_chart(
        kubeconfig=None, namespace="ns", release="snapshot", image_tag="t",
        pvc_name="p", timeout="1m", chart="oci://r/snapshot", chart_version="2.0.0",
    )

    assert setup.installed_chart("ns", "snapshot") == ("oci://r/snapshot", "2.0.0")


def test_a_write_to_the_agent_passes_path_and_text_as_arguments() -> None:
    command = stores.write_command("/checkpoints/a b/.origin", "it's {}")

    assert command[0:2] == ["/bin/sh", "-c"]
    assert command[-2:] == ["/checkpoints/a b/.origin", "it's {}"]
    assert "it's" not in command[2]


def test_a_failed_write_raises(monkeypatch) -> None:
    monkeypatch.setattr(stores.lifecycle, "checkpoint_agent_pod", lambda config, node: "agent")

    def failing(*args, **kwargs):
        raise k8s.ExecFailed("exited with 1")

    monkeypatch.setattr(k8s, "exec_argv", failing)

    with pytest.raises(k8s.ExecFailed):
        stores.write_file(CONFIG, "node", "/checkpoints/.origin", "x")


class FakeClaims:
    def __init__(self, phases: list[str], mode: str | None = None) -> None:
        self.phases = phases
        self.mode = mode
        self.reads = 0

    def read_namespaced_persistent_volume_claim(self, name, namespace):
        phase = self.phases[min(self.reads, len(self.phases) - 1)]
        self.reads += 1
        return SimpleNamespace(
            spec=SimpleNamespace(storage_class_name="sc"), status=SimpleNamespace(phase=phase)
        )

    def read_storage_class(self, name):
        return SimpleNamespace(volume_binding_mode=self.mode)


def use_claims(monkeypatch, fake: FakeClaims) -> None:
    monkeypatch.setattr(setup.client, "CoreV1Api", lambda: fake)
    monkeypatch.setattr(setup.client, "StorageV1Api", lambda: fake)
    monkeypatch.setattr(setup.time, "sleep", lambda seconds: None)


def test_setup_waits_until_the_extra_claim_is_bound(monkeypatch) -> None:
    fake = FakeClaims(["Pending", "Pending", "Bound"], mode="Immediate")
    use_claims(monkeypatch, fake)

    setup.wait_for_pvc_bound("ns", "extra", "sc")

    assert fake.reads == 3


def test_setup_names_the_claim_and_phase_when_it_stays_pending(monkeypatch) -> None:
    use_claims(monkeypatch, FakeClaims(["Pending"], mode="Immediate"))

    with pytest.raises(setup.SetupError, match=r"ns/extra is not bound.*phase=Pending"):
        setup.wait_for_pvc_bound("ns", "extra", "sc", timeout_seconds=0)


def test_setup_refuses_a_pending_claim_of_a_class_that_binds_with_its_first_pod(monkeypatch) -> None:
    fake = FakeClaims(["Pending"], mode="WaitForFirstConsumer")
    use_claims(monkeypatch, fake)

    with pytest.raises(setup.SetupError, match=r"ns/extra is Pending.*sc.*immediate binding"):
        setup.wait_for_pvc_bound("ns", "extra", "sc")

    assert fake.reads == 1


def test_setup_accepts_a_bound_claim_of_a_class_that_binds_with_its_first_pod(monkeypatch) -> None:
    use_claims(monkeypatch, FakeClaims(["Bound"], mode="WaitForFirstConsumer"))

    setup.wait_for_pvc_bound("ns", "extra", "sc")


def test_the_s3_job_takes_ports_apart_from_the_framework_job_and_the_node_ports() -> None:
    def base(workflow: str, job: str, step: str) -> str:
        script = step_script(WORKFLOWS / workflow, job, step)
        return re.search(r"port=\$\(\((\d+) \+", script).group(1)

    s3 = base("e2e.yaml", "e2e-s3-stores", "Deploy the S3 store in the vCluster")
    frameworks = base("e2e-frameworks.yaml", next(
        name for name, job in yaml.safe_load((WORKFLOWS / "e2e-frameworks.yaml").read_text())["jobs"].items()
        if any(step.get("name") == "Deploy the S3 store in the vCluster" for step in job["steps"])
    ), "Deploy the S3 store in the vCluster")

    def span(base: str) -> range:
        # A run takes the pair base + 2 * (run ID % 5000) and the next port.
        return range(int(base), int(base) + 5000 * 2)

    node_ports = range(30000, 32768)
    s3_ports, framework_ports = span(s3), span(frameworks)

    assert s3_ports.stop <= framework_ports.start or framework_ports.stop <= s3_ports.start
    for ports in (s3_ports, framework_ports):
        assert ports.stop <= node_ports.start or node_ports.stop <= ports.start


def test_chart_records_of_two_clusters_stay_apart(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(setup.tempfile, "gettempdir", lambda: str(tmp_path))
    setup.record_installed_chart("ns", "snapshot", "oci://r/one", "1.0.0", "/kube/one")
    setup.record_installed_chart("ns", "snapshot", "oci://r/two", "2.0.0", "/kube/two")

    assert setup.installed_chart("ns", "snapshot", "/kube/one") == ("oci://r/one", "1.0.0")
    assert setup.installed_chart("ns", "snapshot", "/kube/two") == ("oci://r/two", "2.0.0")


def test_read_file_returns_a_json_file_as_written(monkeypatch) -> None:
    text = '{"version": 1, "clusterID": "c1"}'
    monkeypatch.setattr(stores.lifecycle, "checkpoint_agent_pod", lambda config, node: "agent")
    monkeypatch.setattr(
        stores.k8s,
        "exec_command",
        lambda namespace, pod, command, *, container=None, shell=None: f"{stores.k8s.PAYLOAD_MARKER}\n{text}",
    )

    assert stores.read_file(CONFIG, "node", "/x/.origin") == text


def test_workload_nodes_keep_only_the_nodes_that_the_selector_admits(monkeypatch) -> None:
    class Node:
        def __init__(self, name: str) -> None:
            self.metadata = type("Meta", (), {"name": name})()

    asked: list[str | None] = []

    class Core:
        def list_node(self, label_selector=None):
            asked.append(label_selector)
            return type("Nodes", (), {"items": [Node("gpu-a"), Node("gpu-c")]})()

    monkeypatch.setattr(stores.client, "CoreV1Api", Core)
    monkeypatch.setattr(stores, "agent_nodes", lambda config: ["gpu-a", "gpu-b", "gpu-c"])
    monkeypatch.setattr(
        stores.workloads, "workload_scheduling", lambda: {"nodeSelector": {"x": "true"}}
    )

    assert stores.workload_nodes(CONFIG) == ["gpu-a", "gpu-c"]
    assert asked == ["x=true"]


def test_path_exists_raises_on_an_answer_that_is_neither_present_nor_absent(monkeypatch) -> None:
    monkeypatch.setattr(stores.lifecycle, "checkpoint_agent_pod", lambda config, node: "agent")
    for output, expected in (("present", True), ("absent", False)):
        monkeypatch.setattr(
            stores.k8s,
            "exec_payload",
            lambda namespace, pod, command, *, container=None, output=output: output + "\n",
        )
        assert stores.path_exists(CONFIG, "node", "/x") is expected

    monkeypatch.setattr(stores.k8s, "exec_payload", lambda *args, **kwargs: "bash: broken\n")
    with pytest.raises(AssertionError, match="cannot tell"):
        stores.path_exists(CONFIG, "node", "/x")


def test_an_s3_account_is_created_with_arguments_and_not_in_the_script(monkeypatch) -> None:
    calls: list[list[str]] = []
    monkeypatch.setattr(stores, "s3_store_pod", lambda config: "minio")
    monkeypatch.setattr(
        stores.k8s,
        "exec_argv",
        lambda namespace, pod, argv, *, container=None, timeout=60: calls.append(argv) or "",
    )

    stores.create_s3_account(CONFIG, "bucket-b", "userb", "p; rm -rf /")

    script, *args = calls[0][2], *calls[0][3:]
    assert args == ["sh", "bucket-b", "userb", "p; rm -rf /"]
    assert "rm -rf" not in script and "bucket-b" not in script
    assert "admin policy attach" in script


def test_s3_objects_returns_the_keys_that_the_client_lists(monkeypatch) -> None:
    listing = (
        "[2026-12-07 10:00:00 UTC]    12B STANDARD artifacts/uid/.origin\n"
        "[2026-12-07 10:00:01 UTC]   1.2KiB STANDARD artifacts/uid/containers/main/index.json\n"
    )
    monkeypatch.setattr(stores, "s3_store_exec", lambda config, script, *args: listing)

    assert stores.s3_objects(CONFIG, "bucket", "prefix") == [
        "artifacts/uid/.origin",
        "artifacts/uid/containers/main/index.json",
    ]
    monkeypatch.setattr(stores, "s3_store_exec", lambda config, script, *args: "")
    assert stores.s3_objects(CONFIG, "bucket", "prefix") == []


@pytest.mark.parametrize("reset", [False, True])
def test_a_null_value_can_reset_defaults_without_losing_the_installed_chart(chart_env, monkeypatch, reset):
    setup.record_installed_chart("ns", "snapshot", "oci://r/snapshot", "1.2.3")
    calls = []
    monkeypatch.setattr(setup, "run", lambda command, **kwargs: calls.append(command))
    stores.helm_set_values(CONFIG, ["storage.nodeCache.maxSize=null"], reset_then_reuse_values=reset)
    command, = calls
    assert command[:4] == ["helm", "upgrade", "snapshot", "oci://r/snapshot"]
    assert command[command.index("--version") + 1] == "1.2.3"
    assert ("--reset-then-reuse-values" in command) == reset
    assert ("--reuse-values" in command) != reset
    assert command[-2:] == ["--set", "storage.nodeCache.maxSize=null"]



def test_a_byte_quantity_reaches_helm_as_a_string(chart_env, monkeypatch):
    calls = []
    monkeypatch.setattr(setup, "run", lambda command, **kwargs: calls.append(command))
    stores.helm_set_values(CONFIG, ["storage.nodeCache.enabled=true"],
                          string_assignments=["storage.nodeCache.maxSize=1119337"])
    command, = calls
    assert command[-4:] == ["--set", "storage.nodeCache.enabled=true",
                            "--set-string", "storage.nodeCache.maxSize=1119337"]


@pytest.mark.parametrize("bounded", [False, True])
@pytest.mark.parametrize("source_absent", [False, True])
def test_store_restore_keeps_prepare_start_and_completion_checks(monkeypatch, bounded, source_absent):
    import test_snapshot_stores as cases
    from snapshot_e2e import lifecycle as snap

    run = snap.TestRun("run", "job", "snapshot", "source", "restore", "image", "source-token", "restore-token")
    saved = cases.Checkpoint(run, {"metadata": {"uid": "content"}}, "node", 7)
    calls = []
    created = SimpleNamespace(metadata=SimpleNamespace(uid="restore-uid"))
    def delete(**kwargs):
        calls.append(("delete", kwargs))
        if source_absent:
            raise cases.ApiException(status=404)
    def read(**kwargs):
        calls.append(("read", kwargs))
        if kwargs["name"] == "source":
            raise cases.ApiException(status=404)
        return created
    def create(**kwargs):
        calls.append(("create", kwargs))
        body = kwargs["body"]
        assert body["metadata"]["name"] == "restore" and body["metadata"]["namespace"] == "ns"
        assert body["metadata"]["labels"] == run.labels
        assert body["spec"]["affinity"]["nodeAffinity"]["requiredDuringSchedulingIgnoredDuringExecution"]["nodeSelectorTerms"][0]["matchFields"][0]["values"] == ["target"]
        assert any(env["value"] == "restore-token" for env in body["spec"]["containers"][0]["env"])
        return created
    monkeypatch.setattr(k8s.client, "CoreV1Api", lambda: SimpleNamespace(
        delete_namespaced_pod=delete, read_namespaced_pod=read, create_namespaced_pod=create))
    def condition(namespace, name, status, reason, **kwargs):
        assert (namespace, name, status, reason) == ("ns", "restore", "True", "RestoreSucceeded")
        assert kwargs["uid"] == "restore-uid"
        calls.append(("condition", kwargs))
    monkeypatch.setattr(snap, "wait_for_restored_condition", condition)
    monkeypatch.setattr(snap, "wait_for_pod_ready", lambda *a, **kw: calls.append(("ready", kw)))
    monkeypatch.setattr(snap, "assert_restored_state", lambda *a, **kw: calls.append(("state", kw)))
    owner = snap.OwnedPod("ns", "restore", run.labels) if bounded else None
    cases.restore(CONFIG, saved, node="target", owner=owner)
    assert [name for name, _ in calls] == ["delete", "read", "create", "condition", "ready", "state", "read"]
    state = next(options for name, options in calls if name == "state")
    assert state["source_token"] == "source-token" and state["restore_token"] == "restore-token"
    assert state["checkpoint_observations"] == 7 and state["gpu"] is False
    for name, options in calls:
        if name in {"delete", "read", "create"}:
            assert options.get("_request_timeout") == ((5, 20) if bounded else None)
    if owner is not None:
        assert owner.uid == "restore-uid"


@pytest.mark.parametrize("reason", ["RestoreFailed", "RestoreIncompatible", "RestorePartiallySucceeded", None])
def test_store_restore_completion_rejects_terminal_failure(monkeypatch, reason):
    import test_snapshot_stores as cases
    from snapshot_e2e import lifecycle as snap
    run = snap.TestRun("run", "job", "snapshot", "source", "restore", "image", "source-token", "restore-token")
    saved = cases.Checkpoint(run, {"metadata": {"uid": "content"}}, "node", 7)
    conditions = [] if reason is None else [SimpleNamespace(type=snap.RESTORED_CONDITION,
                                                           status="False", reason=reason, message="failed")]
    pod = SimpleNamespace(metadata=SimpleNamespace(uid="ours"),
                          status=SimpleNamespace(phase="Failed" if reason is None else "Running", conditions=conditions))
    monkeypatch.setattr(k8s.client, "CoreV1Api", lambda: SimpleNamespace(read_namespaced_pod=lambda **kw: pod))
    monkeypatch.setattr(snap, "assert_restored_state", lambda *a, **kw: pytest.fail("must reject before state inspection"))
    with pytest.raises(AssertionError, match="terminal|ended"):
        cases.finish_restore(CONFIG, saved, uid="ours", bounded=True)


@pytest.mark.parametrize("bounded", [False, True])
def test_cache_checkpoint_bounds_source_creation_without_changing_other_callers(monkeypatch, bounded):
    import test_snapshot_stores as cases
    from snapshot_e2e import lifecycle as snap
    run = snap.TestRun("run", "job", "snapshot", "source", "restore", "image", "source-token", "restore-token")
    calls = []
    source = SimpleNamespace(metadata=SimpleNamespace(uid="source-uid"), spec=SimpleNamespace(node_name="node"))
    def create(**kwargs):
        calls.append(kwargs)
        return source
    monkeypatch.setattr(k8s.client, "CoreV1Api", lambda: SimpleNamespace(create_namespaced_pod=create))
    def ready(namespace, name, **kwargs):
        assert kwargs == ({"bounded": True} if bounded else {})
        return source
    monkeypatch.setattr(snap, "wait_for_pod_ready", ready)
    monkeypatch.setattr(snap, "wait_for_file", lambda *a: None)
    monkeypatch.setattr(snap, "wait_for_state_observations", lambda *a, **kw: 7)
    monkeypatch.setattr(snap, "create_podsnapshot", lambda *a, **kw: None)
    monkeypatch.setattr(snap, "wait_for_snapshot_ready", lambda *a: ({}, {"metadata": {"uid": "content"}}))
    saved = cases.checkpoint(CONFIG, run, bounded=bounded)
    assert saved.node == "node" and saved.observations == 7
    assert len(calls) == 1
    assert calls[0].get("_request_timeout") == ((5, 20) if bounded else None)
