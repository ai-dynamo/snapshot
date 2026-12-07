# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Snapshot stores on claims: one store per claim directory, bound to each snapshot.

The tests need an install that lists a second claim and binds new contents to
stores (``SNAPSHOT_E2E_MULTI_STORE=true``, set by the installer's
``--multi-store``). They skip on any other install. Each test creates its own
stores, named after the run and on their own directories, so tests can run side
by side. The tests that change chart values or wait for the sweep are
``serial``.
"""

from __future__ import annotations

import json
import os
import time
import uuid
from dataclasses import dataclass, field
from typing import Any

import pytest
from kubernetes import client
from kubernetes.client import ApiException

from snapshot_e2e import k8s
from snapshot_e2e import lifecycle as snap
from snapshot_e2e import stores

from test_snapshot_lifecycle import create_ready_source


OTHER_CLUSTER_ID = "00000000-0000-4000-8000-0000000000c1"
UNMOUNTABLE_CLASS = "snapshot-e2e-unmountable"
MERGE_PATCH = "application/merge-patch+json"


@dataclass(frozen=True)
class Store:
    name: str
    pvc: dict[str, Any] | None = None


@dataclass(frozen=True)
class Checkpoint:
    run: snap.TestRun
    content: dict[str, Any]
    node: str
    observations: int

    @property
    def uid(self) -> str:
        return self.content["metadata"]["uid"]


@dataclass
class StoreScope:
    config: k8s.E2EConfig
    suffix: str
    created: list[str] = field(default_factory=list)
    runs: list[snap.TestRun] = field(default_factory=list)
    directories: list[str] = field(default_factory=list)
    secrets: list[str] = field(default_factory=list)
    config_maps: list[str] = field(default_factory=list)

    def pvc(
        self,
        label: str,
        *,
        claim: str,
        reclaim_policy: str | None = None,
        allowed_namespaces: list[str] | None = None,
    ) -> Store:
        """Creates a store on its own directory of the claim and waits for it."""
        name = f"{self.suffix}-{label}"
        body = stores.pvc_store(
            name,
            claim=claim,
            sub_path=name,
            reclaim_policy=reclaim_policy,
            allowed_namespaces=allowed_namespaces,
        )
        stores.create_store(body)
        self.created.append(name)
        store = Store(name, body["spec"]["pvc"])
        self.directories.append(stores.store_directory(self.config, store.pvc))
        stores.wait_for_store_ready(name)
        return store

    def s3(
        self,
        label: str,
        *,
        secret: str | None = None,
        addressing: str | None = None,
        ca_bundle_config_map: str | None = None,
        wait: bool = True,
    ) -> Store:
        """Creates a store in its own prefix of the bucket of the default S3 store."""
        base = stores.get_store(self.config.default_store_name)["spec"]["s3"]
        name = f"{self.suffix}-{label}"
        reference = base.get("credentialsSecretRef") or {}
        body = stores.s3_store(
            name,
            endpoint=base["endpoint"],
            region=base["region"],
            bucket=base["bucket"],
            prefix="/".join(part for part in (base.get("prefix", ""), name) if part),
            secret=secret or reference.get("name"),
            # A Secret of the caller's own keeps the default key.
            secret_key=None if secret else reference.get("key"),
            addressing=addressing or base.get("addressing", "path"),
            ca_bundle_config_map=ca_bundle_config_map,
        )
        stores.create_store(body)
        self.created.append(name)
        if wait:
            stores.wait_for_store_ready(name)
        return Store(name)

    def secret_copy(self, label: str) -> str:
        """A Secret with the credentials of the default S3 store, under another name."""
        base = stores.get_store(self.config.default_store_name)["spec"]["s3"]["credentialsSecretRef"]
        core = client.CoreV1Api()
        source = core.read_namespaced_secret(base["name"], self.config.namespace)
        key = base.get("key", "credentials")
        name = f"{self.suffix}-{label}"
        core.create_namespaced_secret(
            self.config.namespace,
            client.V1Secret(
                metadata=client.V1ObjectMeta(name=name),
                # The derived store reads the key that the CRD defaults.
            data={"credentials": source.data[key]},
            ),
        )
        self.secrets.append(name)
        return name

    def config_map(self, label: str, data: dict[str, str]) -> str:
        name = f"{self.suffix}-{label}"
        client.CoreV1Api().create_namespaced_config_map(
            self.config.namespace,
            client.V1ConfigMap(metadata=client.V1ObjectMeta(name=name), data=data),
        )
        self.config_maps.append(name)
        return name

    def run(self, label: str) -> snap.TestRun:
        value = snap.TestRun.new(f"{self.suffix[:14]}-{label}")
        self.runs.append(value)
        return value


@pytest.fixture
def multi_store(config: k8s.E2EConfig) -> None:
    # The workflows that install with --multi-store list these tests as
    # required, so a skip there fails the job.
    if not config.multi_store:
        pytest.skip("the install lists no second claim: SNAPSHOT_E2E_MULTI_STORE is off")


@pytest.fixture
def scope(config: k8s.E2EConfig, run: snap.TestRun, multi_store: None):
    value = StoreScope(config, run.suffix)
    yield value
    nodes = stores.agent_nodes(config)
    for extra in value.runs:
        snap.cleanup(config, extra)
    snap.cleanup(config, run)
    for name in value.created:
        stores.delete_store(name)
    for name in value.created:
        try:
            stores.wait_for_store_gone(name, timeout=120)
        except AssertionError as exc:
            print(f"cleanup warning: {exc}")
    if nodes:
        for directory in value.directories:
            stores.remove_tree(config, nodes[0], directory)
    core = client.CoreV1Api()
    for name in value.secrets:
        ignore_missing(lambda: core.delete_namespaced_secret(name, config.namespace))
    for name in value.config_maps:
        ignore_missing(lambda: core.delete_namespaced_config_map(name, config.namespace))


def ignore_missing(delete) -> None:
    try:
        delete()
    except ApiException as exc:
        if exc.status != 404:
            raise


def checkpoint(
    config: k8s.E2EConfig, run: snap.TestRun, store_name: str | None = None
) -> Checkpoint:
    source, node = create_ready_source(config, run, gpu=False)
    observations = snap.wait_for_state_observations(
        config.namespace, run.source_pod, run.source_token, gpu=False, minimum=2
    )
    snap.create_podsnapshot(
        config.namespace,
        run.snapshot_name,
        run.source_pod,
        source.metadata.uid,
        store_name=store_name,
    )
    _, content = snap.wait_for_snapshot_ready(config.namespace, run.snapshot_name)
    return Checkpoint(run, content, node, observations)


def restore(config: k8s.E2EConfig, saved: Checkpoint, *, node: str | None = None) -> None:
    """Restores the checkpoint, on node when given, and checks the state."""
    run = saved.run
    k8s.delete_pod(config.namespace, run.source_pod)
    snap.wait_for_pod_deleted(config.namespace, run.source_pod)
    k8s.create_pod(
        snap.restore_pod(config=config, run=run, gpu=False, source_node=node or saved.node)
    )
    snap.wait_for_restored_condition(
        config.namespace, run.restore_pod, "True", "RestoreSucceeded"
    )
    snap.wait_for_pod_ready(config.namespace, run.restore_pod, timeout=300)
    snap.assert_restored_state(
        config.namespace,
        run.restore_pod,
        source_token=run.source_token,
        restore_token=run.restore_token,
        checkpoint_observations=saved.observations,
        gpu=False,
    )


def another_node(config: k8s.E2EConfig, node: str) -> str:
    others = [name for name in stores.workload_nodes(config) if name != node]
    return others[0] if others else node


def assert_bound_to(saved: Checkpoint, store: Store, ready: dict[str, Any]) -> None:
    binding = stores.content_binding(saved.content)
    assert binding["snapshotStoreName"] == store.name
    assert binding["storeID"] == ready["status"]["storeID"]
    labels = saved.content["metadata"].get("labels", {})
    assert labels.get("nvidia.com/snapshot-store") == store.name


def delete_snapshot_and_content(config: k8s.E2EConfig, saved: Checkpoint) -> None:
    name = saved.content["metadata"]["name"]
    snap.delete_podsnapshot(config.namespace, saved.run.snapshot_name)
    snap.wait_for_custom_object_deleted(
        config.namespace, saved.run.snapshot_name, snap.PODSNAPSHOTS
    )
    snap.wait_for_custom_object_deleted(None, name, snap.PODSNAPSHOTCONTENTS)


def get_content(name: str) -> dict[str, Any]:
    return snap.get_custom_object(client.CustomObjectsApi(), None, name, snap.PODSNAPSHOTCONTENTS)


@pytest.mark.cpu
@pytest.mark.snapshot_success
def test_two_pvc_stores_each_hold_and_restore_their_snapshots(
    config: k8s.E2EConfig,
    run: snap.TestRun,
    scope: StoreScope,
) -> None:
    # The second store is on a listed claim, so its restore reads the snapshot
    # in place from the claim mounted below .claims. On a cluster with more
    # than one node, that restore runs on another node than the checkpoint.
    try:
        first_store = scope.pvc("a", claim=config.pvc_name)
        second_store = scope.pvc("b", claim=config.extra_pvc_name)
        first_ready = stores.get_store(first_store.name)
        second_ready = stores.get_store(second_store.name)
        assert first_ready["status"]["storeID"] != second_ready["status"]["storeID"]

        second_run = scope.run("second")
        first = checkpoint(config, run, first_store.name)
        second = checkpoint(config, second_run, second_store.name)
        cluster = stores.cluster_id()

        for saved, store, ready, other in (
            (first, first_store, first_ready, second_store),
            (second, second_store, second_ready, first_store),
        ):
            assert_bound_to(saved, store, ready)
            root = stores.artifact_root(config, store.pvc, saved.uid)
            manifest = f"{root}/containers/{snap.CONTAINER}/manifest.yaml"
            assert stores.path_exists(config, saved.node, manifest)
            origin = json.loads(stores.read_file(config, saved.node, f"{root}/.origin"))
            assert origin["clusterID"] == cluster
            assert not stores.path_exists(
                config, saved.node, stores.artifact_root(config, other.pvc, saved.uid)
            )

        restore(config, first)
        restore(config, second, node=another_node(config, second.node))
    except Exception:
        snap.debug_dump(config, run)
        raise


@pytest.mark.cpu
@pytest.mark.snapshot_success
def test_a_store_ends_only_after_its_content_is_gone(
    config: k8s.E2EConfig,
    run: snap.TestRun,
    scope: StoreScope,
) -> None:
    try:
        store = scope.pvc("s", claim=config.extra_pvc_name)
        saved = checkpoint(config, run, store.name)

        stores.delete_store(store.name)
        terminating = stores.wait_for_store_reason(store.name, "StoreTerminating")
        assert "PodSnapshotContent" in stores.ready_condition(terminating)["message"]
        stores.wait_for_object_event("SnapshotStore", store.name, "StoreTerminating")
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            assert stores.get_store(store.name) is not None, "the store ended with content"
            time.sleep(5)

        delete_snapshot_and_content(config, saved)
        stores.wait_for_store_gone(store.name)
    except Exception:
        snap.debug_dump(config, run)
        raise


@pytest.mark.cpu
@pytest.mark.serial  # restarts the operator with another default store
@pytest.mark.snapshot_success
def test_the_default_store_moves_and_old_content_stays(
    config: k8s.E2EConfig,
    run: snap.TestRun,
    scope: StoreScope,
) -> None:
    moved = False
    try:
        store = scope.pvc("d", claim=config.extra_pvc_name)
        ready = stores.get_store(store.name)
        first = checkpoint(config, run)
        old_binding = stores.content_binding(first.content)
        assert old_binding["snapshotStoreName"] == config.default_store_name

        moved = True
        stores.helm_set_values(config, [f"storage.defaultStoreName={store.name}"])
        stores.wait_for_operator_rollout(config)
        second = checkpoint(config, scope.run("moved"))
        assert_bound_to(second, store, ready)

        assert stores.content_binding(get_content(first.content["metadata"]["name"])) == old_binding
        restore(config, first)
        restore(config, second)
    except Exception:
        snap.debug_dump(config, run)
        raise
    finally:
        if moved:
            stores.helm_set_values(
                config, [f"storage.defaultStoreName={config.default_store_name}"]
            )
            stores.wait_for_operator_rollout(config)


@pytest.mark.cpu
@pytest.mark.snapshot_success
def test_a_store_holds_back_a_request_from_a_namespace_it_does_not_list(
    config: k8s.E2EConfig,
    run: snap.TestRun,
    scope: StoreScope,
) -> None:
    try:
        store = scope.pvc(
            "ns",
            claim=config.extra_pvc_name,
            allowed_namespaces=[f"not-{config.namespace}"],
        )
        ready = stores.get_store(store.name)
        source, _ = create_ready_source(config, run, gpu=False)
        snap.create_podsnapshot(
            config.namespace,
            run.snapshot_name,
            run.source_pod,
            source.metadata.uid,
            store_name=store.name,
        )
        stores.wait_for_podsnapshot_reason(
            config.namespace, run.snapshot_name, "NamespaceNotAllowed"
        )
        time.sleep(15)
        waiting = snap.get_custom_object(
            client.CustomObjectsApi(), config.namespace, run.snapshot_name, snap.PODSNAPSHOTS
        )
        assert not waiting["status"].get("boundSnapshotContentName")

        client.CustomObjectsApi().patch_cluster_custom_object(
            snap.GROUP,
            snap.VERSION,
            stores.SNAPSHOTSTORES,
            store.name,
            {"spec": {"allowedNamespaces": {"from": "List", "names": [config.namespace]}}},
            _content_type=MERGE_PATCH,
        )
        _, content = snap.wait_for_snapshot_ready(config.namespace, run.snapshot_name)
        binding = stores.content_binding(content)
        assert binding["snapshotStoreName"] == store.name
        assert binding["storeID"] == ready["status"]["storeID"]
    except Exception:
        snap.debug_dump(config, run)
        raise


@pytest.mark.cpu
@pytest.mark.snapshot_success
def test_retain_keeps_the_directory_after_the_content_is_deleted(
    config: k8s.E2EConfig,
    run: snap.TestRun,
    scope: StoreScope,
) -> None:
    try:
        store = scope.pvc("keep", claim=config.extra_pvc_name, reclaim_policy="Retain")
        saved = checkpoint(config, run, store.name)
        assert stores.content_binding(saved.content)["reclaimPolicy"] == "Retain"
        root = stores.artifact_root(config, store.pvc, saved.uid)

        delete_snapshot_and_content(config, saved)
        stores.wait_for_path(config, saved.node, f"{root}/{stores.RETAINED_MARKER}", present=True)
        stores.wait_for_object_event(
            "PodSnapshotContent", saved.content["metadata"]["name"], "SnapshotsRetained"
        )
        stores.hold_path(
            config,
            saved.node,
            f"{root}/containers/{snap.CONTAINER}/manifest.yaml",
            seconds=6 * stores.SWEEP_INTERVAL_SECONDS,
        )
    except Exception:
        snap.debug_dump(config, run)
        raise


@pytest.mark.cpu
@pytest.mark.serial  # waits on the operator's node-wide sweep
@pytest.mark.snapshot_success
def test_a_directory_of_another_cluster_survives_content_deletion_and_the_sweep(
    config: k8s.E2EConfig,
    run: snap.TestRun,
    scope: StoreScope,
) -> None:
    try:
        store = scope.pvc("other", claim=config.extra_pvc_name)
        saved = checkpoint(config, run, store.name)
        node = saved.node
        directory = stores.store_directory(config, store.pvc)
        root = stores.artifact_root(config, store.pvc, saved.uid)
        manifest = f"{root}/containers/{snap.CONTAINER}/manifest.yaml"
        foreign = stores.origin_record(OTHER_CLUSTER_ID)
        stores.write_file(config, node, f"{root}/{stores.ORIGIN_MARKER}", foreign)

        # A directory with no content that names this cluster is the control:
        # when the sweep removes it, the sweep has run past the other one.
        own = f"{directory}/artifacts/{uuid.uuid4()}"
        stores.write_file(
            config, node, f"{own}/{stores.ORIGIN_MARKER}", stores.origin_record(stores.cluster_id())
        )
        lonely = f"{directory}/artifacts/{uuid.uuid4()}"
        stores.write_file(config, node, f"{lonely}/{stores.ORIGIN_MARKER}", foreign)

        delete_snapshot_and_content(config, saved)
        stores.wait_for_object_event(
            "PodSnapshotContent",
            saved.content["metadata"]["name"],
            "OtherClusterSnapshotsSkipped",
        )
        stores.wait_for_path(config, node, own, present=False, timeout=90)
        time.sleep(3 * stores.SWEEP_INTERVAL_SECONDS)
        assert stores.path_exists(config, node, manifest)
        assert stores.read_file(config, node, f"{root}/{stores.ORIGIN_MARKER}") == foreign
        assert stores.path_exists(config, node, lonely)
    except Exception:
        snap.debug_dump(config, run)
        raise


@pytest.mark.cpu
@pytest.mark.serial  # restarts the operator with binding off
@pytest.mark.snapshot_failure
def test_a_request_for_another_store_waits_while_binding_is_off(
    config: k8s.E2EConfig,
    run: snap.TestRun,
    scope: StoreScope,
) -> None:
    off = False
    try:
        store = scope.pvc("off", claim=config.extra_pvc_name)
        source, _ = create_ready_source(config, run, gpu=False)
        off = True
        stores.helm_set_values(config, ["operator.bindNewContents=false"])
        stores.wait_for_operator_rollout(config)

        snap.create_podsnapshot(
            config.namespace,
            run.snapshot_name,
            run.source_pod,
            source.metadata.uid,
            store_name=store.name,
        )
        waiting = stores.wait_for_podsnapshot_reason(
            config.namespace, run.snapshot_name, "StoreNotReady"
        )
        assert not waiting["status"].get("boundSnapshotContentName")

        stores.helm_set_values(config, ["operator.bindNewContents=true"])
        off = False
        stores.wait_for_operator_rollout(config)
        _, content = snap.wait_for_snapshot_ready(config.namespace, run.snapshot_name)
        assert stores.content_binding(content)["snapshotStoreName"] == store.name
    except Exception:
        snap.debug_dump(config, run)
        raise
    finally:
        if off:
            stores.helm_set_values(config, ["operator.bindNewContents=true"])
            stores.wait_for_operator_rollout(config)


def unmountable_claim(config: k8s.E2EConfig, name: str) -> None:
    """A bound claim whose volume the kubelet cannot mount: the host path is absent."""
    core = client.CoreV1Api()
    core.create_persistent_volume(
        {
            "apiVersion": "v1",
            "kind": "PersistentVolume",
            "metadata": {"name": name},
            "spec": {
                "capacity": {"storage": "1Mi"},
                "accessModes": [config.pvc_access_mode],
                "storageClassName": UNMOUNTABLE_CLASS,
                "persistentVolumeReclaimPolicy": "Retain",
                "claimRef": {"namespace": config.namespace, "name": name},
                "hostPath": {"path": f"/snapshot-e2e-absent/{name}", "type": "Directory"},
            },
        }
    )
    core.create_namespaced_persistent_volume_claim(
        config.namespace,
        {
            "apiVersion": "v1",
            "kind": "PersistentVolumeClaim",
            "metadata": {"name": name},
            "spec": {
                "accessModes": [config.pvc_access_mode],
                "storageClassName": UNMOUNTABLE_CLASS,
                "volumeName": name,
                "resources": {"requests": {"storage": "1Mi"}},
            },
        },
    )
    snap.wait_for(
        f"claim {name} Bound",
        lambda: True if k8s.read_pvc(config.namespace, name).status.phase == "Bound" else None,
        60,
    )


def remove_unmountable_claim(config: k8s.E2EConfig, name: str) -> None:
    core = client.CoreV1Api()
    for delete in (
        lambda: core.delete_namespaced_persistent_volume_claim(name, config.namespace),
        lambda: core.delete_persistent_volume(name),
    ):
        try:
            delete()
        except ApiException as exc:
            if exc.status != 404:
                raise


def agent_pods_with_claim(config: k8s.E2EConfig, claim: str) -> list[client.V1Pod]:
    return [
        pod
        for pod in k8s.list_snapshot_pods(config.namespace, config.release, "snapshot-agent")
        if any(
            volume.persistent_volume_claim and volume.persistent_volume_claim.claim_name == claim
            for volume in pod.spec.volumes or []
        )
    ]


@pytest.mark.cpu
@pytest.mark.serial  # rolls the agent DaemonSet
@pytest.mark.snapshot_failure
def test_an_agent_rollout_stops_at_the_first_pod_when_a_listed_claim_cannot_mount(
    config: k8s.E2EConfig,
    run: snap.TestRun,
    scope: StoreScope,
) -> None:
    if os.environ.get("SNAPSHOT_E2E_MODE") == "vcluster":
        pytest.skip(
            "the vCluster syncs tenant volumes to the host only with a model cache, "
            "so the claim of this test cannot fail to mount"
        )
    bad = f"{run.suffix}-bad"[:63]
    listed = f"storage.pvc.claimNames={{{config.extra_pvc_name}}}"
    changed = False
    try:
        unmountable_claim(config, bad)
        changed = True
        stores.helm_set_values(
            config, [f"storage.pvc.claimNames={{{config.extra_pvc_name},{bad}}}"]
        )
        snap.wait_for(
            "an agent pod that lists the claim",
            lambda: True if agent_pods_with_claim(config, bad) else None,
            120,
        )
        deadline = time.monotonic() + 45
        while time.monotonic() < deadline:
            updated = agent_pods_with_claim(config, bad)
            assert len(updated) <= 1, f"the rollout went past the first pod: {len(updated)}"
            assert not any(k8s.pod_containers_ready(pod) for pod in updated)
            time.sleep(5)
    except Exception:
        snap.debug_dump(config, run)
        raise
    finally:
        if changed:
            stores.helm_set_values(config, [listed])
            snap.wait_for(
                "the agent DaemonSet ready",
                lambda: True
                if all(
                    k8s.daemonset_ready(ds)
                    for ds in k8s.list_snapshot_daemonsets(
                        config.namespace, config.release, "snapshot-agent"
                    )
                )
                else None,
                300,
            )
        remove_unmountable_claim(config, bad)


@pytest.mark.cpu
@pytest.mark.snapshot_failure
def test_an_s3_store_whose_ca_bundle_differs_from_the_startup_bundle_is_refused(
    config: k8s.E2EConfig,
    run: snap.TestRun,
    scope: StoreScope,
) -> None:
    # The check runs before the store is contacted, so the endpoint is an
    # address that nothing serves and the bundle is a placeholder.
    bundle = scope.config_map("ca", {"ca.crt": "placeholder, not a certificate"})
    body = stores.s3_store(
        f"{run.suffix}-ca",
        endpoint="http://192.0.2.1:9000",
        region="us-east-1",
        bucket="e2e-ca-bundle",
        ca_bundle_config_map=bundle,
    )
    stores.create_store(body)
    scope.created.append(body["metadata"]["name"])

    store = stores.wait_for_store_reason(body["metadata"]["name"], "RestoreSettingsMismatch")

    message = stores.ready_condition(store)["message"]
    assert "CA bundle" in message and "PageBroker" in message, message
