# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Upgrade scenarios: state created before the upgrade and checked after it."""

from __future__ import annotations

import json
import time
from dataclasses import dataclass
from datetime import datetime

import pytest
from kubernetes import client
from packaging.version import Version

from snapshot_e2e import k8s
from snapshot_e2e import lifecycle
from snapshot_e2e import stores
from snapshot_e2e import workloads
from snapshot_e2e.upgrade import checks
from snapshot_e2e.upgrade import configs
from snapshot_e2e.upgrade.context import ScenarioState, UpgradeContext, UpgradeSettings
from snapshot_e2e.workloads import TestRun


BASIC = frozenset({"basic", "all"})
ALL_ONLY = frozenset({"all"})
RESTORE_COMPAT_UNCHECKED = "RestoreCompatibilityUnchecked"
SNAPSHOTJOB_GATE = "/tmp/e2e-upgrade-release"
SNAPSHOTJOB_DEADLINE_SECONDS = 7200
CAPTURE_MEMORY_LIMIT = "4Gi"
SMALLER_MEMORY_LIMIT = "1Gi"


@dataclass(frozen=True)
class UpgradeScenario:
    name: str
    run_prefix: str
    profiles: frozenset[str]

    def applies_to(self, ctx: UpgradeContext) -> bool:
        return True

    def pre_upgrade(self, ctx: UpgradeContext, state: ScenarioState) -> None:
        raise NotImplementedError

    def post_upgrade(self, ctx: UpgradeContext, state: ScenarioState) -> None:
        raise NotImplementedError

    def cleanup(self, ctx: UpgradeContext, state: ScenarioState) -> None:
        lifecycle.cleanup(ctx.config, state.run)

    def debug(self, ctx: UpgradeContext, state: ScenarioState) -> None:
        lifecycle.debug_dump(ctx.config, state.run)


def create_ready_source(
    ctx: UpgradeContext, state: ScenarioState, *, gpu: bool, memory_limit: str | None = None
) -> client.V1Pod:
    k8s.create_pod(lifecycle.source_pod(config=ctx.config, run=state.run, gpu=gpu, memory_limit=memory_limit))
    pod = lifecycle.wait_for_pod_ready(ctx.config.namespace, state.run.source_pod)
    lifecycle.wait_for_file(ctx.config.namespace, state.run.source_pod, lifecycle.SOURCE_READY)
    state.node = pod.spec.node_name
    return pod


def take_snapshot(ctx: UpgradeContext, state: ScenarioState, source: client.V1Pod) -> None:
    run = state.run
    lifecycle.create_podsnapshot(ctx.config.namespace, run.snapshot_name, run.source_pod, source.metadata.uid)
    lifecycle.wait_for_snapshot_ready(ctx.config.namespace, run.snapshot_name)
    state.snapshot = ctx.record_snapshot(run.snapshot_name, state.node)


def event_reasons(namespace: str, name: str, *, since: datetime | None = None) -> set[str]:
    return {
        event.reason
        for event in k8s.list_events(namespace)
        if event.involved_object
        and event.involved_object.name == name
        and (since is None or lifecycle.event_time(event) >= since)
    }


def delete_source(ctx: UpgradeContext, state: ScenarioState) -> None:
    k8s.delete_pod(ctx.config.namespace, state.run.source_pod)
    lifecycle.wait_for_pod_deleted(ctx.config.namespace, state.run.source_pod)


# The first release whose agent restores through the restore proxy.
RESTORE_PROXY_RELEASE = (0, 3)


def has_feature(agent_tag: str, release: tuple[int, int]) -> bool:
    """Whether the agent at agent_tag has a feature that shipped in release.

    Dev builds (v0.0.0-...) come from this tree, so they have it. Release
    candidates count as their release.
    """
    if agent_tag.startswith("v0.0.0-"):
        return True
    return Version(agent_tag.removeprefix("v")).release >= release


def has_restore_proxy(agent_tag: str) -> bool:
    """Whether the agent at agent_tag restores through the restore proxy."""
    return has_feature(agent_tag, RESTORE_PROXY_RELEASE)


# The first release whose sentinels are in the container's own filesystem, not
# on the control volume: the agent writes restore-complete there, and the
# operator probes ready-for-snapshot there.
# TODO: Temporary until no upgrade test starts from a release before v0.4.0,
# which is after v0.6.0 while the tests start from the last three minor
# releases. Then delete this, restore_done_path, source_ready_path and their
# tests, workloads.LEGACY_RESTORE_DONE, workloads.LEGACY_SOURCE_READY, and the
# restore_done parameters and arguments.
SENTINEL_DIR_RELEASE = (0, 4)


def restore_done_path(agent_tag: str) -> str:
    """Where the agent at agent_tag writes restore-complete."""
    if has_feature(agent_tag, SENTINEL_DIR_RELEASE):
        return workloads.RESTORE_DONE
    return workloads.LEGACY_RESTORE_DONE


def source_ready_path(tag: str) -> str:
    """Where the operator at tag probes ready-for-snapshot."""
    if has_feature(tag, SENTINEL_DIR_RELEASE):
        return workloads.SOURCE_READY
    return workloads.LEGACY_SOURCE_READY


# Agents before this release don't record the security labels of a
# checkpointed process. A newer agent needs them to restore into a container
# under an LSM profile, such as AppArmor, so on such a node it refuses an older
# checkpoint under its lsm-labels check. Elsewhere the checkpoint restores.
# restore_succeeded is the one place the scenarios allow for that.
LSM_LABELS_RELEASE = (0, 3)


def restore_succeeded(namespace: str, pod_name: str, *, checkpointed_by: str) -> bool:
    """Waits for the restore of pod_name to end, and returns whether it succeeded.

    It returns False only for the expected lsm-labels refusal described above.
    Any other refusal or failure fails the test.
    """
    # A dev build may come from a main commit older than the check.
    if not checkpointed_by.startswith("v0.0.0-") and has_feature(checkpointed_by, LSM_LABELS_RELEASE):
        lifecycle.wait_for_restored_condition(namespace, pod_name, "True", "RestoreSucceeded")
        return True

    def check() -> bool | None:
        restored = lifecycle.pod_condition(k8s.read_pod(namespace, pod_name), lifecycle.RESTORED_CONDITION)
        if restored is None:
            return None
        if restored.status == "True" and restored.reason == "RestoreSucceeded":
            return True
        if restored.reason == "RestoreIncompatible":
            assert "lsm-labels" in (restored.message or ""), (
                f"restore of {namespace}/{pod_name} refused for a reason other than lsm-labels: {restored.message}"
            )
            return False
        if restored.reason in {"RestoreFailed", "RestorePartiallySucceeded"}:
            raise AssertionError(
                f"restore reached unexpected terminal condition for {namespace}/{pod_name}: "
                f"{restored.reason}: {restored.message}"
            )
        return None

    succeeded = lifecycle.wait_for(
        f"nvidia.com/Restored=True/RestoreSucceeded, or an lsm-labels refusal, on {namespace}/{pod_name}",
        check,
        timeout=600,
    )
    if not succeeded:
        print(
            f"the agent refused a checkpoint from {checkpointed_by} under lsm-labels, as expected on this node",
            flush=True,
        )
    return succeeded


def restoring_agent_tag(ctx: UpgradeContext, *, upgraded: bool) -> str:
    if not upgraded:
        return ctx.settings.from_tag
    return configs.get(ctx.settings.config).agent_tag(ctx.settings)


def restore_from_snapshot(
    ctx: UpgradeContext,
    state: ScenarioState,
    *,
    gpu: bool,
    upgraded: bool,
    snapshot_name: str | None = None,
) -> client.V1Pod | None:
    """Restores the scenario's checkpoint and checks the restored state.

    Returns None when the restore was refused as expected; see restore_succeeded.
    """
    namespace = ctx.config.namespace
    run = state.run
    agent_tag = restoring_agent_tag(ctx, upgraded=upgraded)
    # TODO: Temporary until no upgrade test starts from a release before v0.4.0.
    restore_done = restore_done_path(agent_tag)
    delete_source(ctx, state)
    k8s.create_pod(
        lifecycle.restore_pod(
            config=ctx.config,
            run=run,
            gpu=gpu,
            source_node=state.node,
            snapshot_name=snapshot_name,
            restore_done=restore_done,
        )
    )
    if not restore_succeeded(namespace, run.restore_pod, checkpointed_by=ctx.settings.from_tag):
        return None
    pod = lifecycle.wait_for_pod_ready(namespace, run.restore_pod, timeout=300)
    lifecycle.assert_restored_state(
        namespace,
        run.restore_pod,
        source_token=run.source_token,
        restore_token=run.restore_token,
        checkpoint_observations=state.observations,
        gpu=gpu,
        proxy=has_restore_proxy(agent_tag),
        restore_done=restore_done,
    )
    return pod


@dataclass(frozen=True)
class RestorePreUpgradeSnapshot(UpgradeScenario):
    gpu: bool = True

    def pre_upgrade(self, ctx: UpgradeContext, state: ScenarioState) -> None:
        source = create_ready_source(ctx, state, gpu=self.gpu)
        state.observations = lifecycle.wait_for_state_observations(
            ctx.config.namespace, state.run.source_pod, state.run.source_token, gpu=self.gpu, minimum=2
        )
        take_snapshot(ctx, state, source)

    def post_upgrade(self, ctx: UpgradeContext, state: ScenarioState) -> None:
        recorded = state.snapshot
        manifest = lifecycle.checkpoint_artifact_manifest(ctx.config, recorded.node, recorded.content_uid)
        assert f"contentUID: {recorded.content_uid}" in manifest
        assert "containerName: main" in manifest

        restore_from_snapshot(ctx, state, gpu=self.gpu, upgraded=True)
        reasons = event_reasons(ctx.config.namespace, state.run.restore_pod)
        assert RESTORE_COMPAT_UNCHECKED not in reasons, (
            f"the restore skipped its compatibility checks: events {sorted(reasons)}"
        )


@dataclass(frozen=True)
class RestoredPodSurvivesUpgrade(UpgradeScenario):
    gpu: bool = False

    def pre_upgrade(self, ctx: UpgradeContext, state: ScenarioState) -> None:
        source = create_ready_source(ctx, state, gpu=self.gpu)
        state.observations = lifecycle.wait_for_state_observations(
            ctx.config.namespace, state.run.source_pod, state.run.source_token, gpu=self.gpu, minimum=2
        )
        take_snapshot(ctx, state, source)
        restored = restore_from_snapshot(ctx, state, gpu=self.gpu, upgraded=False)
        state.restored_pod_uid = restored.metadata.uid

    def post_upgrade(self, ctx: UpgradeContext, state: ScenarioState) -> None:
        namespace = ctx.config.namespace
        run = state.run
        pod = k8s.read_pod(namespace, run.restore_pod)
        assert pod.metadata.uid == state.restored_pod_uid, "the restored pod was replaced during the upgrade"
        assert pod.status.phase == "Running", f"the restored pod is {pod.status.phase}"
        restarts = {status.name: status.restart_count for status in pod.status.container_statuses or []}
        assert not any(restarts.values()), f"the restored pod restarted during the upgrade: {restarts}"
        # Earlier observations may have accumulated while other scenarios were
        # preparing. Require fresh progress after the rollout has completed.
        baseline = lifecycle.matching_observation_count(namespace, run.restore_pod, run.source_token, gpu=self.gpu)
        lifecycle.wait_for_state_observations(
            namespace, run.restore_pod, run.source_token, gpu=self.gpu, minimum=baseline + 2
        )


@dataclass(frozen=True)
class DeletePreUpgradeSnapshot(UpgradeScenario):
    def pre_upgrade(self, ctx: UpgradeContext, state: ScenarioState) -> None:
        take_snapshot(ctx, state, create_ready_source(ctx, state, gpu=False))

    def post_upgrade(self, ctx: UpgradeContext, state: ScenarioState) -> None:
        recorded = state.snapshot
        lifecycle.delete_podsnapshot(ctx.config.namespace, recorded.name)
        lifecycle.wait_for_custom_object_deleted(ctx.config.namespace, recorded.name, lifecycle.PODSNAPSHOTS)
        lifecycle.wait_for_custom_object_deleted(None, recorded.content_name, lifecycle.PODSNAPSHOTCONTENTS)
        lifecycle.wait_for_artifact_root_absent(ctx.config, recorded.node, recorded.content_uid)


def gated_snapshotjob_template(ctx: UpgradeContext, state: ScenarioState) -> dict:
    template = workloads.snapshotjob_pod_template(config=ctx.config, run=state.run, gpu=False)
    container = template["spec"]["containers"][0]
    *shell, script = container["command"]
    # The source Pod keeps the readiness probe of the operator before the upgrade.
    script = script.replace(workloads.SOURCE_READY, source_ready_path(ctx.settings.from_tag))
    container["command"] = [*shell, f"while [ ! -f {SNAPSHOTJOB_GATE} ]; do sleep 1; done\n{script}"]
    return template


def assert_snapshotjob_completed(snapshotjob: dict) -> None:
    completed = lifecycle.condition(snapshotjob, "Completed")
    assert completed and completed.get("status") == "True" and completed.get("reason") == "JobCompleted", completed
    captured = lifecycle.condition(snapshotjob, "Captured")
    assert captured and captured.get("reason") == "CaptureCompleted", captured


def get_snapshotjob(ctx: UpgradeContext, name: str) -> dict:
    return lifecycle.get_custom_object(client.CustomObjectsApi(), ctx.config.namespace, name, lifecycle.SNAPSHOTJOBS)


@dataclass(frozen=True)
class SnapshotJobScenario(UpgradeScenario):
    def cleanup(self, ctx: UpgradeContext, state: ScenarioState) -> None:
        lifecycle.cleanup_snapshotjob(ctx.config, state.run)

    def debug(self, ctx: UpgradeContext, state: ScenarioState) -> None:
        lifecycle.debug_dump_snapshotjob(ctx.config, state.run)


@dataclass(frozen=True)
class SnapshotJobInFlight(SnapshotJobScenario):
    def pre_upgrade(self, ctx: UpgradeContext, state: ScenarioState) -> None:
        namespace = ctx.config.namespace
        name = state.run.snapshotjob_name
        lifecycle.create_snapshotjob(
            namespace,
            name,
            gated_snapshotjob_template(ctx, state),
            active_deadline_seconds=SNAPSHOTJOB_DEADLINE_SECONDS,
        )
        source = lifecycle.wait_for_job_source_pod(namespace, name)
        lifecycle.wait_for(
            f"SnapshotJob {name} source pod running",
            lambda: True if k8s.read_pod(namespace, source.metadata.name).status.phase == "Running" else None,
            300,
        )
        state.extra["source_pod"] = source.metadata.name
        snapshotjob = get_snapshotjob(ctx, name)
        for condition_type in ("Completed", "Failed"):
            condition = lifecycle.condition(snapshotjob, condition_type)
            assert not condition or condition.get("status") != "True", (
                f"SnapshotJob {name} finished before the upgrade: {condition}"
            )

    def post_upgrade(self, ctx: UpgradeContext, state: ScenarioState) -> None:
        namespace = ctx.config.namespace
        name = state.run.snapshotjob_name
        k8s.exec_command(namespace, state.extra["source_pod"], f"touch {SNAPSHOTJOB_GATE}")
        snapshotjob = lifecycle.wait_for_condition(
            namespace, name, plural=lifecycle.SNAPSHOTJOBS, condition_type="Completed", timeout=600
        )
        assert_snapshotjob_completed(snapshotjob)
        _, content = lifecycle.wait_for_snapshot_ready(namespace, snapshotjob["status"]["podSnapshotName"], timeout=120)
        manifest = lifecycle.checkpoint_artifact_manifest(
            ctx.config, content["spec"]["source"]["nodeName"], content["metadata"]["uid"]
        )
        assert f"podName: {state.extra['source_pod']}" in manifest


@dataclass(frozen=True)
class SnapshotJobCompleted(SnapshotJobScenario):
    def pre_upgrade(self, ctx: UpgradeContext, state: ScenarioState) -> None:
        namespace = ctx.config.namespace
        name = state.run.snapshotjob_name
        lifecycle.create_snapshotjob(
            namespace, name, workloads.snapshotjob_pod_template(config=ctx.config, run=state.run, gpu=False)
        )
        snapshotjob = lifecycle.wait_for_condition(
            namespace, name, plural=lifecycle.SNAPSHOTJOBS, condition_type="Completed", timeout=600
        )
        assert_snapshotjob_completed(snapshotjob)
        lifecycle.wait_for_snapshot_ready(namespace, snapshotjob["status"]["podSnapshotName"], timeout=120)
        state.snapshot = ctx.record_snapshot(snapshotjob["status"]["podSnapshotName"])
        state.node = state.snapshot.node
        state.observations = 1
        state.extra["completed_at"] = snapshotjob["status"]["completedAt"]

    def post_upgrade(self, ctx: UpgradeContext, state: ScenarioState) -> None:
        namespace = ctx.config.namespace
        name = state.run.snapshotjob_name
        snapshotjob = get_snapshotjob(ctx, name)
        assert_snapshotjob_completed(snapshotjob)
        assert snapshotjob["status"]["completedAt"] == state.extra["completed_at"], "the SnapshotJob completed again"
        assert k8s.read_job(namespace, name) is None, "the upgrade re-created the SnapshotJob's source Job"
        assert not k8s.list_job_pods(namespace, name), "the upgrade re-ran the SnapshotJob's source pod"
        restore_from_snapshot(ctx, state, gpu=False, upgraded=True, snapshot_name=state.snapshot.name)


@dataclass(frozen=True)
class FailedRestoreStaysFailed(UpgradeScenario):
    gpu: bool = True

    def applies_to(self, ctx: UpgradeContext) -> bool:
        return not configs.get(ctx.settings.config).hold_agent

    def pre_upgrade(self, ctx: UpgradeContext, state: ScenarioState) -> None:
        namespace = ctx.config.namespace
        run = state.run
        take_snapshot(ctx, state, create_ready_source(ctx, state, gpu=self.gpu))
        delete_source(ctx, state)
        k8s.create_pod(lifecycle.restore_pod(config=ctx.config, run=run, gpu=False, source_node=state.node))
        lifecycle.wait_for_restored_condition(namespace, run.restore_pod, "False", "RestoreFailed")

    def post_upgrade(self, ctx: UpgradeContext, state: ScenarioState) -> None:
        namespace = ctx.config.namespace
        run = state.run
        lifecycle.wait_for(
            f"RestoreAlreadyFailed on {run.restore_pod} from the upgraded agent",
            lambda: True
            if "RestoreAlreadyFailed" in event_reasons(namespace, run.restore_pod, since=ctx.upgrade_started)
            else None,
            180,
        )
        restored = lifecycle.pod_condition(k8s.read_pod(namespace, run.restore_pod), lifecycle.RESTORED_CONDITION)
        assert restored and restored.status == "False" and restored.reason == "RestoreFailed", (
            f"the failed restore changed state after the upgrade: {lifecycle.condition_summary(restored)}"
        )
        retried = event_reasons(namespace, run.restore_pod, since=ctx.upgrade_started) & {
            "RestoreRequested",
            "RestoreSucceeded",
        }
        assert not retried, f"the upgraded agent retried a failed restore: {sorted(retried)}"


@dataclass(frozen=True)
class CompatCheckStillEnforced(UpgradeScenario):
    def pre_upgrade(self, ctx: UpgradeContext, state: ScenarioState) -> None:
        take_snapshot(ctx, state, create_ready_source(ctx, state, gpu=False, memory_limit=CAPTURE_MEMORY_LIMIT))
        manifest = lifecycle.checkpoint_manifest(ctx.config, state.node, state.snapshot.content_uid)
        state.extra["records_memory_limit"] = "memoryLimit" in (manifest.get("k8s") or {})

    def post_upgrade(self, ctx: UpgradeContext, state: ScenarioState) -> None:
        if not state.extra["records_memory_limit"]:
            pytest.skip(f"{ctx.settings.from_tag} does not record memory limits in its snapshots")
        namespace = ctx.config.namespace
        run = state.run
        delete_source(ctx, state)
        k8s.create_pod(
            lifecycle.restore_pod(
                config=ctx.config, run=run, gpu=False, source_node=state.node, memory_limit=SMALLER_MEMORY_LIMIT
            )
        )
        pod = lifecycle.wait_for_restored_condition(namespace, run.restore_pod, "False", "RestoreIncompatible")
        refusal = lifecycle.pod_condition(pod, lifecycle.RESTORED_CONDITION)
        assert "memory-limit" in refusal.message, refusal.message


# The first release whose agent and PageBroker refuse a checkpoint for a store
# other than the one they started with.
STORE_MISMATCH_RELEASE = (0, 3)
DEFAULT_ARTIFACT_ROOT = f"{lifecycle.AGENT_CHECKPOINT_DIR}/artifacts"
STORE_VALUES = ["operator.bindNewContents=true", "pageBroker.artifactAddressing=true"]
OLD_AGENT_WAIT_SECONDS = 120
# The agent reports a request that its PageBroker cannot serve for a store as
# BrokerRejected. A broker with a store identity answers STORE_MISMATCH; a
# filesystem broker without one answers that it has no engine for artifacts, or
# that its engine does not support them.
STORE_REFUSAL_REASON = "BrokerRejected"
STORE_REFUSAL_MESSAGES = (
    "PageBroker STORE_MISMATCH",
    "configured I/O engine not found",
    "transfer engine does not support artifacts",
)


def wait_for_agents(ctx: UpgradeContext, replaced: set[str] | None = None) -> None:
    """Waits until the agent DaemonSets are ready.

    `replaced` holds the UIDs of agent pods that were deleted. The wait needs them gone and every
    agent pod running with ready containers, because the counts of the DaemonSet can still
    describe the deleted pods.
    """
    replaced = replaced or set()

    def ready() -> bool | None:
        pods = k8s.list_snapshot_pods(ctx.config.namespace, ctx.config.release, "snapshot-agent")
        if any(pod.metadata.uid in replaced for pod in pods):
            return None
        if replaced and not pods:
            return None
        for pod in pods:
            statuses = pod.status.container_statuses or []
            if pod.status.phase != "Running" or not statuses or not all(s.ready for s in statuses):
                return None
        daemonsets = k8s.list_snapshot_daemonsets(ctx.config.namespace, ctx.config.release, "snapshot-agent")
        return True if all(k8s.daemonset_ready(daemonset) for daemonset in daemonsets) else None

    lifecycle.wait_for("the agent DaemonSet ready", ready, ctx.settings.ready_timeout_seconds)


def set_store_values(ctx: UpgradeContext) -> None:
    """Upgrades from the chart under test, whatever the environment names."""
    stores.helm_set_values(ctx.config, STORE_VALUES, chart=str(configs.CHART_DIR))


def enable_store_binding(ctx: UpgradeContext) -> None:
    """Turns on store binding and artifact addressing, once the new components run."""
    set_store_values(ctx)
    stores.wait_for_operator_rollout(ctx.config)
    wait_for_agents(ctx)


def create_named_store(ctx: UpgradeContext, state: ScenarioState) -> dict:
    """A store in its own directory of the default claim, which the operator and agents mount."""
    name = f"{state.run.suffix}-named"
    stores.create_store(stores.pvc_store(name, claim=ctx.config.pvc_name, sub_path=name))
    state.extra["store"] = name
    return stores.wait_for_store_ready(name, timeout=180)


def remove_named_store(ctx: UpgradeContext, state: ScenarioState) -> None:
    name = state.extra.get("store")
    if not name:
        return
    stores.delete_store(name)
    try:
        stores.wait_for_store_gone(name, timeout=120)
    except AssertionError as exc:
        print(f"cleanup warning: {exc}")
    nodes = stores.agent_nodes(ctx.config)
    if nodes:
        stores.remove_tree(ctx.config, nodes[0], f"{lifecycle.AGENT_CHECKPOINT_DIR}/{name}")


@dataclass(frozen=True)
class DefaultStoreAfterUpgrade(UpgradeScenario):
    """The operator creates the default store from the storage values of the old install."""

    def applies_to(self, ctx: UpgradeContext) -> bool:
        return not configs.get(ctx.settings.config).hold_operator

    def pre_upgrade(self, ctx: UpgradeContext, state: ScenarioState) -> None:
        pass

    def post_upgrade(self, ctx: UpgradeContext, state: ScenarioState) -> None:
        name = ctx.config.default_store_name
        store = stores.wait_for_store_ready(name, timeout=180)
        pvc = store["spec"].get("pvc")
        assert pvc is not None, f"the default store {name} is not a PVC store: {store['spec']}"
        assert pvc["claimName"] == ctx.config.pvc_name, f"the default store names claim {pvc['claimName']}"
        assert not pvc.get("subPath"), f"the default store is below {pvc['subPath']}, not at the claim root"
        assert store["spec"].get("reclaimPolicy", "Delete") == "Delete"
        args = checks.operator_args(ctx)
        assert f"--default-snapshot-store={name}" in args, f"the operator does not set the default store {name}: {args}"
        # A release upgraded with its old values keeps the new defaults.
        assert not any(arg.startswith("--pvc-claim-names") for arg in args), args
        assert "--bind-new-contents=true" not in args, args

    def cleanup(self, ctx: UpgradeContext, state: ScenarioState) -> None:
        pass

    def debug(self, ctx: UpgradeContext, state: ScenarioState) -> None:
        print(f"default store: {stores.get_store(ctx.config.default_store_name)}")


@dataclass(frozen=True)
class PreUpgradeSnapshotGetsOrigin(UpgradeScenario):
    """A snapshot from before the upgrade gets `.origin`, restores, and is kept by `.retained`."""

    def applies_to(self, ctx: UpgradeContext) -> bool:
        # Only the operator writes `.origin` for a snapshot that exists already.
        return not configs.get(ctx.settings.config).hold_operator

    def pre_upgrade(self, ctx: UpgradeContext, state: ScenarioState) -> None:
        source = create_ready_source(ctx, state, gpu=False)
        state.observations = lifecycle.wait_for_state_observations(
            ctx.config.namespace, state.run.source_pod, state.run.source_token, gpu=False, minimum=2
        )
        take_snapshot(ctx, state, source)

    def post_upgrade(self, ctx: UpgradeContext, state: ScenarioState) -> None:
        recorded = state.snapshot
        config = ctx.config
        root = f"{DEFAULT_ARTIFACT_ROOT}/{recorded.content_uid}"
        stores.wait_for_path(config, recorded.node, f"{root}/{stores.ORIGIN_MARKER}", present=True)
        origin = json.loads(stores.read_file(config, recorded.node, f"{root}/{stores.ORIGIN_MARKER}"))
        assert origin["clusterID"] == stores.cluster_id(), origin
        assert (origin["namespace"], origin["name"]) == (config.namespace, recorded.name), origin

        restore_from_snapshot(ctx, state, gpu=False, upgraded=True)

        # The file that an administrator creates by hand keeps the directory.
        stores.write_file(config, recorded.node, f"{root}/{stores.RETAINED_MARKER}", "{}")
        k8s.delete_pod(config.namespace, state.run.restore_pod)
        lifecycle.delete_podsnapshot(config.namespace, recorded.name)
        lifecycle.wait_for_custom_object_deleted(config.namespace, recorded.name, lifecycle.PODSNAPSHOTS)
        lifecycle.wait_for_custom_object_deleted(None, recorded.content_name, lifecycle.PODSNAPSHOTCONTENTS)
        stores.wait_for_object_event("PodSnapshotContent", recorded.content_name, "SnapshotsRetained")
        stores.hold_path(
            config,
            recorded.node,
            f"{root}/containers/{lifecycle.CONTAINER}/manifest.yaml",
            seconds=6 * stores.SWEEP_INTERVAL_SECONDS,
        )

    def cleanup(self, ctx: UpgradeContext, state: ScenarioState) -> None:
        super().cleanup(ctx, state)
        if state.snapshot:
            stores.remove_tree(
                ctx.config, state.snapshot.node, f"{DEFAULT_ARTIFACT_ROOT}/{state.snapshot.content_uid}"
            )


def checkpoint_to_store(ctx: UpgradeContext, run: TestRun, store_name: str) -> tuple[str, int]:
    """Asks for a checkpoint of a fresh source pod in the store; returns its node and observations."""
    scratch = ScenarioState(run=run)
    source = create_ready_source(ctx, scratch, gpu=False)
    observations = lifecycle.wait_for_state_observations(
        ctx.config.namespace, run.source_pod, run.source_token, gpu=False, minimum=2
    )
    lifecycle.create_podsnapshot(
        ctx.config.namespace, run.snapshot_name, run.source_pod, source.metadata.uid, store_name=store_name
    )
    return scratch.node, observations


@dataclass(frozen=True)
class NamedStoreAfterUpgrade(UpgradeScenario):
    """After a full upgrade, a second store takes a snapshot that restores."""

    def applies_to(self, ctx: UpgradeContext) -> bool:
        config = configs.get(ctx.settings.config)
        return not config.hold_operator and not config.hold_agent

    def pre_upgrade(self, ctx: UpgradeContext, state: ScenarioState) -> None:
        pass

    def post_upgrade(self, ctx: UpgradeContext, state: ScenarioState) -> None:
        namespace = ctx.config.namespace
        run = state.run
        enable_store_binding(ctx)
        ready = create_named_store(ctx, state)
        _, observations = checkpoint_to_store(ctx, run, state.extra["store"])
        _, content = lifecycle.wait_for_snapshot_ready(namespace, run.snapshot_name)
        binding = stores.content_binding(content)
        assert binding["snapshotStoreName"] == state.extra["store"], binding
        assert binding["storeID"] == ready["status"]["storeID"], binding
        node = content["spec"]["source"]["nodeName"]
        root = f"{lifecycle.AGENT_CHECKPOINT_DIR}/{state.extra['store']}/artifacts/{content['metadata']['uid']}"
        assert stores.path_exists(ctx.config, node, f"{root}/containers/{lifecycle.CONTAINER}/manifest.yaml")

        delete_source(ctx, state)
        k8s.create_pod(lifecycle.restore_pod(config=ctx.config, run=run, gpu=False, source_node=node))
        lifecycle.wait_for_restored_condition(namespace, run.restore_pod, "True", "RestoreSucceeded")
        lifecycle.wait_for_pod_ready(namespace, run.restore_pod, timeout=300)
        lifecycle.assert_restored_state(
            namespace,
            run.restore_pod,
            source_token=run.source_token,
            restore_token=run.restore_token,
            checkpoint_observations=observations,
            gpu=False,
            proxy=has_restore_proxy(restoring_agent_tag(ctx, upgraded=True)),
        )

    def cleanup(self, ctx: UpgradeContext, state: ScenarioState) -> None:
        super().cleanup(ctx, state)
        remove_named_store(ctx, state)


def wait_for_refusal(
    ctx: UpgradeContext, snapshot_name: str, store: str, *, seconds: int = OLD_AGENT_WAIT_SECONDS, poll: int = 5
) -> str:
    """The Failed message of the PodSnapshot; fails when the failure is not a store refusal or the deadline passes."""
    namespace = ctx.config.namespace
    api = client.CustomObjectsApi()
    deadline = time.monotonic() + seconds
    while True:
        snapshot = lifecycle.get_custom_object(api, namespace, snapshot_name, lifecycle.PODSNAPSHOTS)
        ready = lifecycle.condition(snapshot, "Ready")
        assert not (ready and ready.get("status") == "True"), (
            f"the agent of {ctx.settings.from_tag} took a checkpoint for store {store}"
        )
        failed = lifecycle.condition(snapshot, "Failed")
        if failed and failed.get("status") == "True":
            reason = failed.get("reason") or ""
            message = failed.get("message") or ""
            assert reason == STORE_REFUSAL_REASON and any(text in message for text in STORE_REFUSAL_MESSAGES), (
                f"the checkpoint for store {store} failed for another cause: reason={reason!r} message={message!r}"
            )
            return message
        assert time.monotonic() < deadline, (
            f"the agent of {ctx.settings.from_tag} did not refuse the checkpoint for store {store} "
            f"within {seconds}s"
        )
        time.sleep(poll)


@dataclass(frozen=True)
class OldAgentFailsClosedOnAStore(UpgradeScenario):
    """An agent held back refuses a checkpoint for a store; after it rolls, a new attempt works."""

    def applies_to(self, ctx: UpgradeContext) -> bool:
        config = configs.get(ctx.settings.config)
        return config.hold_agent and has_feature(ctx.settings.from_tag, STORE_MISMATCH_RELEASE)

    def pre_upgrade(self, ctx: UpgradeContext, state: ScenarioState) -> None:
        pass

    def post_upgrade(self, ctx: UpgradeContext, state: ScenarioState) -> None:
        namespace = ctx.config.namespace
        run = state.run
        set_store_values(ctx)
        stores.wait_for_operator_rollout(ctx.config)
        create_named_store(ctx, state)
        name = state.extra["store"]

        node, _ = checkpoint_to_store(ctx, run, name)
        message = wait_for_refusal(ctx, run.snapshot_name, name)
        print(f"the held-back agent refused the store: {message}", flush=True)
        content_uid = lifecycle.bound_content_uid(ctx.config, run.snapshot_name)
        assert content_uid, f"the PodSnapshot {run.snapshot_name} has no bound content after the refusal"
        assert not lifecycle.artifact_root_exists(ctx.config, node, content_uid), (
            "the old agent wrote the checkpoint of a named store into the default store"
        )

        # A new attempt after the node runs the new agent.
        lifecycle.delete_podsnapshot(namespace, run.snapshot_name)
        lifecycle.wait_for_custom_object_deleted(namespace, run.snapshot_name, lifecycle.PODSNAPSHOTS)
        k8s.delete_pod(namespace, run.source_pod)
        lifecycle.wait_for_pod_deleted(namespace, run.source_pod)
        old_agents = k8s.list_snapshot_pods(namespace, ctx.config.release, "snapshot-agent")
        for pod in old_agents:
            k8s.delete_pod(namespace, pod.metadata.name)
        wait_for_agents(ctx, replaced={pod.metadata.uid for pod in old_agents})
        retry = TestRun.new("upg-old-agent-retry")
        state.extra["retry"] = retry
        checkpoint_to_store(ctx, retry, name)
        _, content = lifecycle.wait_for_snapshot_ready(namespace, retry.snapshot_name)
        assert stores.content_binding(content)["snapshotStoreName"] == name

    def cleanup(self, ctx: UpgradeContext, state: ScenarioState) -> None:
        super().cleanup(ctx, state)
        retry = state.extra.get("retry")
        if retry:
            lifecycle.cleanup(ctx.config, retry)
        remove_named_store(ctx, state)


SCENARIOS: tuple[UpgradeScenario, ...] = (
    RestorePreUpgradeSnapshot("restore-pre-upgrade-snapshot-gpu", "upg-restore-gpu", BASIC, gpu=True),
    DeletePreUpgradeSnapshot("delete-pre-upgrade-snapshot", "upg-delete", BASIC),
    DefaultStoreAfterUpgrade("default-store-after-upgrade", "upg-default-store", BASIC),
    PreUpgradeSnapshotGetsOrigin("pre-upgrade-snapshot-gets-origin", "upg-origin", BASIC),
    RestorePreUpgradeSnapshot("restore-pre-upgrade-snapshot-cpu", "upg-restore-cpu", ALL_ONLY, gpu=False),
    RestoredPodSurvivesUpgrade("restored-pod-survives-upgrade", "upg-restored-pod", ALL_ONLY),
    SnapshotJobInFlight("snapshotjob-in-flight", "upg-sj-inflight", ALL_ONLY),
    SnapshotJobCompleted("snapshotjob-completed", "upg-sj-done", ALL_ONLY),
    FailedRestoreStaysFailed("failed-restore-stays-failed", "upg-failed-restore", ALL_ONLY),
    CompatCheckStillEnforced("compat-check-still-enforced", "upg-compat", ALL_ONLY),
    # These turn on store binding, so they run after every other scenario.
    NamedStoreAfterUpgrade("named-store-after-upgrade", "upg-named-store", ALL_ONLY),
    OldAgentFailsClosedOnAStore("old-agent-fails-closed-on-a-store", "upg-old-agent", ALL_ONLY),
)


def by_name(name: str) -> UpgradeScenario:
    for scenario in SCENARIOS:
        if scenario.name == name:
            return scenario
    raise ValueError(f"unknown upgrade scenario {name!r}; expected one of {[s.name for s in SCENARIOS]}")


def selected(settings: UpgradeSettings) -> list[UpgradeScenario]:
    if settings.scenarios:
        chosen = {by_name(name).name for name in settings.scenarios}
        return [scenario for scenario in SCENARIOS if scenario.name in chosen]
    return [scenario for scenario in SCENARIOS if settings.profile in scenario.profiles]
