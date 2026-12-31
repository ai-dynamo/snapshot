# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml
from kubernetes import client

from snapshot_e2e.upgrade import checks
from snapshot_e2e.upgrade import configs
from snapshot_e2e.upgrade import scenarios
from snapshot_e2e import k8s
from snapshot_e2e import lifecycle
from snapshot_e2e import workloads
from snapshot_e2e.upgrade.context import ScenarioState, Timings, UpgradeContext, UpgradeSettings


WORKFLOW = Path(__file__).resolve().parents[2] / ".github" / "workflows" / "e2e-upgrade.yaml"
ENV = (
    "SNAPSHOT_E2E_UPGRADE_FROM_TAG",
    "SNAPSHOT_E2E_SNAPSHOT_TAG",
    "SNAPSHOT_E2E_UPGRADE_CONFIG",
    "SNAPSHOT_E2E_UPGRADE_PROFILE",
    "SNAPSHOT_E2E_UPGRADE_SCENARIOS",
    "SNAPSHOT_E2E_MODE",
    "SNAPSHOT_E2E_HOST_NAMESPACE",
)


@pytest.fixture
def env(monkeypatch: pytest.MonkeyPatch) -> pytest.MonkeyPatch:
    for name in ENV:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("SNAPSHOT_E2E_UPGRADE_FROM_TAG", "v0.1.0")
    monkeypatch.setenv("SNAPSHOT_E2E_SNAPSHOT_TAG", "v0.0.0-g1a2b3c4d")
    return monkeypatch


def test_settings_default_to_the_basic_full_upgrade(env: pytest.MonkeyPatch) -> None:
    settings = UpgradeSettings.from_env()

    assert (settings.from_tag, settings.to_tag) == ("v0.1.0", "v0.0.0-g1a2b3c4d")
    assert (settings.config, settings.profile, settings.scenarios) == ("full", "basic", ())


@pytest.mark.parametrize(
    ("name", "value", "message"),
    [
        ("SNAPSHOT_E2E_UPGRADE_FROM_TAG", "", "UPGRADE_FROM_TAG is required"),
        ("SNAPSHOT_E2E_SNAPSHOT_TAG", "", "SNAPSHOT_TAG is required"),
        ("SNAPSHOT_E2E_SNAPSHOT_TAG", "v0.1.0", "same version"),
        ("SNAPSHOT_E2E_UPGRADE_PROFILE", "nightly", "UPGRADE_PROFILE"),
    ],
)
def test_settings_reject_invalid_environment(
    env: pytest.MonkeyPatch, name: str, value: str, message: str
) -> None:
    env.setenv(name, value)

    with pytest.raises(ValueError, match=message):
        UpgradeSettings.from_env()


def test_basic_profile_selects_basic_scenarios(env: pytest.MonkeyPatch) -> None:
    selected = scenarios.selected(UpgradeSettings.from_env())

    assert [scenario.name for scenario in selected] == [
        "restore-pre-upgrade-snapshot-gpu",
        "delete-pre-upgrade-snapshot",
        "default-store-after-upgrade",
        "pre-upgrade-snapshot-gets-origin",
    ]


def test_all_profile_includes_every_scenario(env: pytest.MonkeyPatch) -> None:
    env.setenv("SNAPSHOT_E2E_UPGRADE_PROFILE", "all")

    assert [scenario.name for scenario in scenarios.selected(UpgradeSettings.from_env())] == [
        "restore-pre-upgrade-snapshot-gpu",
        "delete-pre-upgrade-snapshot",
        "default-store-after-upgrade",
        "pre-upgrade-snapshot-gets-origin",
        "restore-pre-upgrade-snapshot-cpu",
        "restored-pod-survives-upgrade",
        "snapshotjob-in-flight",
        "snapshotjob-completed",
        "failed-restore-stays-failed",
        "compat-check-still-enforced",
        "named-store-after-upgrade",
        "old-agent-fails-closed-on-a-store",
    ]


def test_explicit_scenarios_override_the_profile(env: pytest.MonkeyPatch) -> None:
    env.setenv("SNAPSHOT_E2E_UPGRADE_SCENARIOS", "delete-pre-upgrade-snapshot")

    assert [s.name for s in scenarios.selected(UpgradeSettings.from_env())] == ["delete-pre-upgrade-snapshot"]


def test_explicit_scenarios_run_in_the_scenario_order(env: pytest.MonkeyPatch) -> None:
    env.setenv(
        "SNAPSHOT_E2E_UPGRADE_SCENARIOS",
        "named-store-after-upgrade,default-store-after-upgrade,delete-pre-upgrade-snapshot",
    )

    assert [s.name for s in scenarios.selected(UpgradeSettings.from_env())] == [
        "delete-pre-upgrade-snapshot",
        "default-store-after-upgrade",
        "named-store-after-upgrade",
    ]


def test_unknown_scenario_is_rejected(env: pytest.MonkeyPatch) -> None:
    env.setenv("SNAPSHOT_E2E_UPGRADE_SCENARIOS", "restore-everything")

    with pytest.raises(ValueError, match="unknown upgrade scenario"):
        scenarios.selected(UpgradeSettings.from_env())


def test_only_one_scenario_holds_a_gpu_at_a_time() -> None:
    gpu = [scenario.name for scenario in scenarios.SCENARIOS if getattr(scenario, "gpu", False)]

    assert gpu == ["restore-pre-upgrade-snapshot-gpu", "failed-restore-stays-failed"], (
        "a new GPU scenario must not hold a GPU pod across the upgrade while another scenario "
        "needs its node's GPU afterwards (restores are pinned to the checkpoint node); "
        "check that, then update this list"
    )


def test_scenario_names_and_run_prefixes_are_unique() -> None:
    names = [scenario.name for scenario in scenarios.SCENARIOS]
    prefixes = [scenario.run_prefix for scenario in scenarios.SCENARIOS]

    assert len(set(names)) == len(names)
    assert len(set(prefixes)) == len(prefixes)
    assert all(len(prefix) <= 24 for prefix in prefixes)


@pytest.mark.parametrize(
    ("name", "operator", "agent", "reset_then_reuse"),
    [
        ("full", "v0.0.0-g1a2b3c4d", "v0.0.0-g1a2b3c4d", False),
        ("reset-then-reuse-values", "v0.0.0-g1a2b3c4d", "v0.0.0-g1a2b3c4d", True),
        ("operator-first", "v0.0.0-g1a2b3c4d", "v0.1.0", False),
        ("agent-first", "v0.1.0", "v0.0.0-g1a2b3c4d", False),
    ],
)
def test_configs_say_which_version_each_component_runs_after_the_upgrade(
    env: pytest.MonkeyPatch, name: str, operator: str, agent: str, reset_then_reuse: bool
) -> None:
    settings = UpgradeSettings.from_env()
    config = configs.get(name)

    assert (config.operator_tag(settings), config.agent_tag(settings), config.reset_then_reuse_values) == (
        operator,
        agent,
        reset_then_reuse,
    )


@pytest.mark.parametrize(
    ("tag", "proxy"),
    [
        ("v0.1.0", False),
        ("v0.1.0-rc2", False),
        ("v0.2.0-rc.1", False),
        ("v0.2.0", False),
        ("v0.2.3", False),
        ("v0.3.0", True),
        ("v0.10.3", True),
        ("v1.0.0", True),
        ("v0.0.0-g1a2b3c4d", True),
        ("v0.0.0-feat-restore-proxy-on-g1a2b3c4d", True),
    ],
)
def test_restore_proxy_by_release(tag: str, proxy: bool) -> None:
    assert scenarios.has_restore_proxy(tag) is proxy


# TODO: Temporary until no upgrade test starts from a release before v0.4.0.
@pytest.mark.parametrize(
    ("tag", "restore_done"),
    [
        ("v0.3.0", "/snapshot-control/restore-complete"),
        ("v0.4.0-rc.1", "/tmp/snapshot-status/restore-complete"),
        ("v0.4.0", "/tmp/snapshot-status/restore-complete"),
        ("v0.0.0-g1a2b3c4d", "/tmp/snapshot-status/restore-complete"),
    ],
)
def test_restore_sentinels_move_to_the_container_with_0_4(tag: str, restore_done: str) -> None:
    assert scenarios.restore_done_path(tag) == restore_done


# TODO: Temporary until no upgrade test starts from a release before v0.4.0.
@pytest.mark.parametrize(
    ("tag", "source_ready"),
    [
        ("v0.3.0", "/snapshot-control/ready-for-snapshot"),
        ("v0.4.0-rc.1", "/tmp/snapshot-status/ready-for-snapshot"),
        ("v0.4.0", "/tmp/snapshot-status/ready-for-snapshot"),
        ("v0.0.0-g1a2b3c4d", "/tmp/snapshot-status/ready-for-snapshot"),
    ],
)
def test_ready_for_snapshot_moves_to_the_container_with_0_4(tag: str, source_ready: str) -> None:
    assert scenarios.source_ready_path(tag) == source_ready


@pytest.mark.parametrize(
    ("name", "upgraded", "agent"),
    [
        ("full", False, "v0.1.0"),
        ("full", True, "v0.0.0-g1a2b3c4d"),
        ("operator-first", True, "v0.1.0"),
        ("agent-first", True, "v0.0.0-g1a2b3c4d"),
    ],
)
def test_restoring_agent_follows_the_config(
    env: pytest.MonkeyPatch, name: str, upgraded: bool, agent: str
) -> None:
    env.setenv("SNAPSHOT_E2E_UPGRADE_CONFIG", name)
    ctx = UpgradeContext(config=SimpleNamespace(), settings=UpgradeSettings.from_env())

    assert scenarios.restoring_agent_tag(ctx, upgraded=upgraded) == agent


def test_manual_workflow_offers_every_config() -> None:
    workflow = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))
    inputs = workflow[True]["workflow_dispatch"]["inputs"]

    options = inputs["upgrade_config"]["options"]

    assert options[0] == inputs["upgrade_config"]["default"] == "default"
    assert sorted(options[1:]) == sorted(configs.CONFIGS)


def test_upgrade_installs_the_checked_out_chart() -> None:
    assert configs.CHART_DIR.is_absolute()
    assert (configs.CHART_DIR / "Chart.yaml").is_file()


def test_unknown_config_is_rejected() -> None:
    with pytest.raises(ValueError, match="unknown upgrade config"):
        configs.get("sideways")


@pytest.mark.parametrize(
    ("image", "tag"),
    [
        ("ghcr.io/ai-dynamo/snapshot/operator:v0.1.0", "v0.1.0"),
        ("localhost:5000/snapshot/agent:v0.0.0-g1a2b3c4d", "v0.0.0-g1a2b3c4d"),
        ("ghcr.io/ai-dynamo/snapshot/agent:v0.1.0@sha256:abc", "v0.1.0"),
    ],
)
def test_image_tag(image: str, tag: str) -> None:
    assert checks.image_tag(image) == tag


def crd(properties: dict) -> dict:
    return {
        "spec": {
            "versions": [
                {"name": "v1alpha1", "schema": {"openAPIV3Schema": {"properties": properties}}}
            ]
        }
    }


def test_missing_crd_fields_reports_fields_the_served_crd_lacks() -> None:
    expected = crd(
        {
            "status": {
                "properties": {
                    "source": {"properties": {"node": {"type": "object"}}},
                    "conditions": {"items": {"properties": {"type": {"type": "string"}}}},
                }
            }
        }
    )
    served = crd({"status": {"properties": {"conditions": {"items": {"properties": {"type": {}}}}}}})

    assert checks.missing_crd_fields(expected, served) == [
        "v1alpha1.status.source",
        "v1alpha1.status.source.node",
    ]
    assert checks.missing_crd_fields(served, expected) == []


def test_every_generated_crd_has_a_schema_to_compare() -> None:
    files = sorted(checks.CRD_DIR.glob("*.yaml"))

    assert [path.name for path in files] == [
        "nvidia.com_podgrouprestores.yaml",
        "nvidia.com_podgroupsnapshotcontents.yaml",
        "nvidia.com_podgroupsnapshots.yaml",
        "nvidia.com_podsnapshotcontents.yaml",
        "nvidia.com_podsnapshots.yaml",
        "nvidia.com_sharedsnapshots.yaml",
        "nvidia.com_snapshotcachepolicies.yaml",
        "nvidia.com_snapshotjobs.yaml",
        "nvidia.com_snapshotnodecaches.yaml",
        "nvidia.com_snapshotstores.yaml",
    ]
    for path in files:
        schemas = checks.crd_version_schemas(yaml.safe_load(Path(path).read_text(encoding="utf-8")))
        assert all(checks.schema_paths(schema) for schema in schemas.values()), path.name


def test_timings_summary_lists_each_phase(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    summary = tmp_path / "summary.md"
    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(summary))
    timings = Timings()
    with timings.phase("PreUpgrade restore-pre-upgrade-snapshot-gpu"):
        pass
    with pytest.raises(RuntimeError), timings.phase("Upgrade (full)"):
        raise RuntimeError("helm failed")
    with pytest.raises(pytest.skip.Exception), timings.phase("PostUpgrade compat-check-still-enforced"):
        pytest.skip("v0.1.0 does not record memory limits")

    timings.publish("Upgrade v0.1.0 → main")

    text = summary.read_text(encoding="utf-8")
    assert "### Upgrade v0.1.0 → main" in text
    assert "| PreUpgrade restore-pre-upgrade-snapshot-gpu | 0s | ok |" in text
    assert "| Upgrade (full) | 0s | failed |" in text
    assert "| PostUpgrade compat-check-still-enforced | 0s | skipped |" in text
    assert "| **Total** |" in text


def test_upgrade_reapplies_the_install_helm_overrides(env: pytest.MonkeyPatch) -> None:
    env.setenv("SNAPSHOT_E2E_HELM_SET", "image.agent.pullPolicy=IfNotPresent\nruntime.storageDir=/var/lib/k3s")
    calls = []
    env.setattr(configs.setup, "install_snapshot_chart", lambda **kwargs: calls.append(kwargs))
    config = k8s.E2EConfig(namespace="snapshot-e2e", release="snapshot", pvc_name="snapshot-pvc", kubeconfig=None)

    configs.get("full").apply(UpgradeContext(config=config, settings=UpgradeSettings.from_env()))

    assert calls[0]["helm_overrides"] == ["image.agent.pullPolicy=IfNotPresent", "runtime.storageDir=/var/lib/k3s"]


def test_upgrade_keeps_the_vcluster_to_its_own_pods(env: pytest.MonkeyPatch) -> None:
    env.setenv("SNAPSHOT_E2E_MODE", "vcluster")
    env.setenv("SNAPSHOT_E2E_HOST_NAMESPACE", "snapshot-e2e-upg")
    env.setenv("SNAPSHOT_E2E_HELM_SET", "image.agent.pullPolicy=IfNotPresent")
    calls = []
    env.setattr(configs.setup, "install_snapshot_chart", lambda **kwargs: calls.append(kwargs))
    config = k8s.E2EConfig(namespace="snapshot-e2e", release="snapshot", pvc_name="snapshot-pvc", kubeconfig=None)

    configs.get("full").apply(UpgradeContext(config=config, settings=UpgradeSettings.from_env()))

    assert calls[0]["helm_overrides"] == [
        "daemonset.nriHostNamespace=snapshot-e2e-upg",
        "image.agent.pullPolicy=IfNotPresent",
    ]


TO = "v0.0.0-g1a2b3c4d"


def agent_pod(agent: str, pagebroker: str | None) -> client.V1Pod:
    containers = [client.V1Container(name="agent", image=f"ghcr.io/ai-dynamo/snapshot/agent:{agent}")]
    if pagebroker:
        containers.append(
            client.V1Container(name="pagebroker", image=f"ghcr.io/ai-dynamo/snapshot/pagebroker:{pagebroker}")
        )
    return client.V1Pod(metadata=client.V1ObjectMeta(name="agent-x"), spec=client.V1PodSpec(containers=containers))


@pytest.mark.parametrize(
    ("deploys", "agent", "pagebroker", "problem"),
    [
        (True, TO, TO, None),
        (True, TO, None, "without pagebroker"),
        (True, TO, "v0.1.0", "runs pagebroker v0.1.0"),
        (False, TO, None, None),
        (False, TO, TO, "does not deploy"),
        (True, "v0.1.0", None, None),
        (False, "v0.1.0", "v0.1.0", None),
    ],
)
def test_pagebroker_matches_what_the_upgraded_chart_deploys(
    deploys: bool, agent: str, pagebroker: str | None, problem: str | None
) -> None:
    found = checks.pagebroker_problem(agent_pod(agent, pagebroker), TO, deploys)

    assert (found is None) if problem is None else (problem in found)


@pytest.mark.parametrize(("name", "kind"), [("agent-first", "deployments"), ("operator-first", "daemonsets")])
def test_held_rollouts_patch_with_strategic_merge(env: pytest.MonkeyPatch, name: str, kind: str) -> None:
    requests = []

    def call_api(self, resource_path, method, path_params=None, query_params=None, header_params=None, *args, **kwargs):
        requests.append((resource_path, method, (header_params or {}).get("Content-Type")))

    env.setattr(client.ApiClient, "call_api", call_api)
    env.setattr(checks, "operator_deployment", lambda ctx: client.V1Deployment(metadata=client.V1ObjectMeta(name="op")))
    env.setattr(checks, "agent_daemonset", lambda ctx: client.V1DaemonSet(metadata=client.V1ObjectMeta(name="agent")))
    env.setattr(configs.setup, "install_snapshot_chart", lambda **kwargs: None)
    config = k8s.E2EConfig(namespace="snapshot-e2e", release="snapshot", pvc_name="snapshot-pvc", kubeconfig=None)

    configs.get(name).apply(UpgradeContext(config=config, settings=UpgradeSettings.from_env()))

    assert [(method, content_type) for path, method, content_type in requests if kind in path] == [
        ("PATCH", "application/strategic-merge-patch+json")
    ]


@pytest.mark.parametrize(
    ("from_tag", "source_ready"),
    [("v0.3.0", workloads.LEGACY_SOURCE_READY), ("v0.4.0", workloads.SOURCE_READY)],
)
def test_in_flight_snapshotjob_waits_for_the_release_file_before_its_workload(
    env: pytest.MonkeyPatch, from_tag: str, source_ready: str
) -> None:
    env.setenv("SNAPSHOT_E2E_UPGRADE_FROM_TAG", from_tag)
    config = k8s.E2EConfig(namespace="snapshot-e2e", release="snapshot", pvc_name="snapshot-pvc", kubeconfig=None)
    ctx = UpgradeContext(config=config, settings=UpgradeSettings.from_env())
    state = ScenarioState(run=workloads.TestRun.new("upg-sj-inflight"))

    command = scenarios.gated_snapshotjob_template(ctx, state)["spec"]["containers"][0]["command"]

    assert command[:2] == ["/bin/bash", "-lc"]
    gate, workload = command[2].split("\n", 1)
    assert gate == f"while [ ! -f {scenarios.SNAPSHOTJOB_GATE} ]; do sleep 1; done"
    source = workloads.snapshotjob_source_command(state.run.image, False)
    assert workload == source.replace(workloads.SOURCE_READY, source_ready)


@pytest.mark.parametrize(("config", "applies"), [("full", True), ("agent-first", True), ("operator-first", False)])
def test_failed_restore_needs_a_restarted_agent(env: pytest.MonkeyPatch, config: str, applies: bool) -> None:
    env.setenv("SNAPSHOT_E2E_UPGRADE_CONFIG", config)
    ctx = UpgradeContext(
        config=k8s.E2EConfig(namespace="n", release="r", pvc_name="p", kubeconfig=None),
        settings=UpgradeSettings.from_env(),
    )

    assert scenarios.by_name("failed-restore-stays-failed").applies_to(ctx) is applies


@pytest.mark.parametrize("makes_progress", [False, True])
def test_surviving_pod_requires_progress_after_the_upgrade(
    env: pytest.MonkeyPatch, makes_progress: bool
) -> None:
    ctx = UpgradeContext(
        config=k8s.E2EConfig(namespace="n", release="r", pvc_name="p", kubeconfig=None),
        settings=UpgradeSettings.from_env(),
    )
    state = ScenarioState(
        run=workloads.TestRun.new("upg-survivor"), observations=10, restored_pod_uid="restored-uid"
    )
    pod = client.V1Pod(
        metadata=client.V1ObjectMeta(uid=state.restored_pod_uid),
        status=client.V1PodStatus(
            phase="Running",
            container_statuses=[
                client.V1ContainerStatus(name="main", image="test", image_id="test", ready=True, restart_count=0)
            ],
        ),
    )
    env.setattr(k8s, "read_pod", lambda namespace, name: pod)
    # The file grew from 10 to 30 while the other pre-upgrade scenarios ran.
    # Only the second case writes anything after the upgrade.
    counts = iter([30, 30, 31, 32] if makes_progress else [30])
    seen = []

    def observations(*args, **kwargs) -> int:
        value = next(counts, seen[-1] if seen else 30)
        seen.append(value)
        return value

    env.setattr(lifecycle, "matching_observation_count", observations)
    env.setattr(lifecycle, "observations_tail", lambda *args: "no new observations")
    elapsed = 0.0

    def sleep(seconds: float) -> None:
        nonlocal elapsed
        elapsed += 60

    env.setattr(
        lifecycle, "time", SimpleNamespace(monotonic=lambda: elapsed, sleep=sleep, strftime=lambda fmt: "test")
    )
    scenario = scenarios.by_name("restored-pod-survives-upgrade")
    if makes_progress:
        scenario.post_upgrade(ctx, state)
        assert seen[-1] == 32
    else:
        with pytest.raises(lifecycle.LifecycleTimeoutError, match="observations for source token"):
            scenario.post_upgrade(ctx, state)


def settings_for(env: pytest.MonkeyPatch, config: str, from_tag: str = "v0.3.0") -> UpgradeContext:
    env.setenv("SNAPSHOT_E2E_UPGRADE_CONFIG", config)
    env.setenv("SNAPSHOT_E2E_UPGRADE_FROM_TAG", from_tag)
    return UpgradeContext(
        config=k8s.E2EConfig(namespace="n", release="r", pvc_name="p", kubeconfig=None),
        settings=UpgradeSettings.from_env(),
    )


@pytest.mark.parametrize(
    ("config", "default_store", "named_store", "old_agent"),
    [
        ("full", True, True, False),
        ("reset-then-reuse-values", True, True, False),
        ("operator-first", True, False, True),
        ("agent-first", False, False, False),
    ],
)
def test_store_scenarios_apply_to_the_configs_that_can_run_them(
    env: pytest.MonkeyPatch, config: str, default_store: bool, named_store: bool, old_agent: bool
) -> None:
    ctx = settings_for(env, config)

    assert scenarios.by_name("default-store-after-upgrade").applies_to(ctx) is default_store
    assert scenarios.by_name("named-store-after-upgrade").applies_to(ctx) is named_store
    assert scenarios.by_name("old-agent-fails-closed-on-a-store").applies_to(ctx) is old_agent


@pytest.mark.parametrize(
    ("from_tag", "applies"),
    [("v0.1.0", False), ("v0.2.3", False), ("v0.3.0", True), ("v0.3.0-rc1", True), ("v0.0.0-gdeadbeef", True)],
)
def test_old_agent_scenario_needs_an_agent_that_checks_the_store(
    env: pytest.MonkeyPatch, from_tag: str, applies: bool
) -> None:
    ctx = settings_for(env, "operator-first", from_tag)

    assert scenarios.by_name("old-agent-fails-closed-on-a-store").applies_to(ctx) is applies


def test_the_scenarios_that_turn_on_binding_run_after_all_others() -> None:
    names = [scenario.name for scenario in scenarios.SCENARIOS]

    assert names[-2:] == ["named-store-after-upgrade", "old-agent-fails-closed-on-a-store"]


def default_store(claim: str = "p", sub_path: str = "", reclaim: str = "Delete") -> dict:
    pvc = {"claimName": claim, **({"subPath": sub_path} if sub_path else {})}
    return {"spec": {"pvc": pvc, "reclaimPolicy": reclaim}}


def run_default_store_scenario(
    env: pytest.MonkeyPatch, store: dict, args: list[str]
) -> None:
    ctx = settings_for(env, "full")
    env.setattr(scenarios.stores, "wait_for_store_ready", lambda name, timeout=0: store)
    env.setattr(checks, "operator_args", lambda ctx: args)
    scenarios.by_name("default-store-after-upgrade").post_upgrade(
        ctx, ScenarioState(run=workloads.TestRun.new("upg-default-store"))
    )


def test_default_store_matches_the_old_storage_values(env: pytest.MonkeyPatch) -> None:
    run_default_store_scenario(env, default_store(), ["--default-snapshot-store=default"])


@pytest.mark.parametrize(
    ("store", "args", "message"),
    [
        (default_store(claim="other"), ["--default-snapshot-store=default"], "names claim other"),
        (default_store(sub_path="below"), ["--default-snapshot-store=default"], "below"),
        (default_store(), [], "does not set the default store"),
        (default_store(), ["--default-snapshot-store=default", "--pvc-claim-names=x"], "pvc-claim-names"),
        (default_store(), ["--default-snapshot-store=default", "--bind-new-contents=true"], "bind-new-contents"),
    ],
)
def test_default_store_that_differs_from_the_old_values_fails(
    env: pytest.MonkeyPatch, store: dict, args: list[str], message: str
) -> None:
    with pytest.raises(AssertionError, match=message):
        run_default_store_scenario(env, store, args)


def test_operator_args_are_the_manager_containers() -> None:
    deployment = client.V1Deployment(
        spec=client.V1DeploymentSpec(
            selector=client.V1LabelSelector(),
            template=client.V1PodTemplateSpec(
                spec=client.V1PodSpec(
                    containers=[
                        client.V1Container(name="sidecar", args=["--x"]),
                        client.V1Container(name="manager", args=["--default-snapshot-store=default"]),
                    ]
                )
            ),
        )
    )
    ctx = UpgradeContext(
        config=k8s.E2EConfig(namespace="n", release="r", pvc_name="p", kubeconfig=None), settings=None
    )
    monkeypatch = pytest.MonkeyPatch()
    try:
        monkeypatch.setattr(checks, "operator_deployment", lambda ctx: deployment)
        assert checks.operator_args(ctx) == ["--default-snapshot-store=default"]
    finally:
        monkeypatch.undo()


def test_the_store_upgrades_use_the_chart_of_the_checkout(env: pytest.MonkeyPatch) -> None:
    env.setenv("SNAPSHOT_E2E_CHART_REF", "oci://published/chart")
    env.setenv("SNAPSHOT_E2E_CHART_VERSION", "0.1.0")
    commands = []
    env.setattr(scenarios.stores.setup, "run", lambda command, **kwargs: commands.append(command))

    scenarios.set_store_values(settings_for(env, "full"))

    assert commands[0][3] == str(configs.CHART_DIR)
    assert "--version" not in commands[0]


def refusal_context(env: pytest.MonkeyPatch, snapshots: list[dict]) -> UpgradeContext:
    ctx = settings_for(env, "operator-first")
    env.setattr(scenarios.client, "CustomObjectsApi", lambda: None)
    env.setattr(scenarios.time, "sleep", lambda seconds: None)
    clock = iter(range(0, 1000, 10))
    env.setattr(scenarios.time, "monotonic", lambda: next(clock))
    env.setattr(
        scenarios.lifecycle,
        "get_custom_object",
        lambda *args: snapshots.pop(0) if len(snapshots) > 1 else snapshots[0],
    )
    return ctx


def snapshot_with(*conditions: tuple[str, str, str], message: str = "") -> dict:
    return {
        "status": {
            "conditions": [
                {"type": t, "status": s, "reason": r, "message": message} for t, s, r in conditions
            ]
        }
    }


@pytest.mark.parametrize(
    "message",
    [
        "PageBroker STORE_MISMATCH: target belongs to another store",
        "PageBroker INVALID_REQUEST: configured I/O engine not found",
        "PageBroker INVALID_REQUEST: transfer engine does not support artifacts",
    ],
)
def test_the_old_agent_scenario_returns_the_refusal(env: pytest.MonkeyPatch, message: str) -> None:
    ctx = refusal_context(
        env, [snapshot_with(), snapshot_with(("Failed", "True", "BrokerRejected"), message=message)]
    )

    assert scenarios.wait_for_refusal(ctx, "snap", "store", seconds=100) == message


@pytest.mark.parametrize(
    ("reason", "message"),
    [
        ("CheckpointFailed", "PageBroker STORAGE_ERROR: disk error"),
        ("BrokerRejected", "PageBroker ACCESS_DENIED: denied"),
        ("CheckpointFailed", "PageBroker STORE_MISMATCH: wrong reason"),
    ],
)
def test_the_old_agent_scenario_rejects_a_failure_of_another_cause(
    env: pytest.MonkeyPatch, reason: str, message: str
) -> None:
    ctx = refusal_context(env, [snapshot_with(("Failed", "True", reason), message=message)])

    with pytest.raises(AssertionError, match="another cause"):
        scenarios.wait_for_refusal(ctx, "snap", "store", seconds=50)


def test_the_old_agent_scenario_fails_when_the_request_stays_pending(
    env: pytest.MonkeyPatch,
) -> None:
    ctx = refusal_context(env, [snapshot_with()])

    with pytest.raises(AssertionError, match="did not refuse"):
        scenarios.wait_for_refusal(ctx, "snap", "store", seconds=50)


def test_the_old_agent_scenario_fails_when_the_checkpoint_succeeds(
    env: pytest.MonkeyPatch,
) -> None:
    ctx = refusal_context(env, [snapshot_with(("Ready", "True", "Done"))])

    with pytest.raises(AssertionError, match="took a checkpoint"):
        scenarios.wait_for_refusal(ctx, "snap", "store", seconds=50)
