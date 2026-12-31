# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Policy-managed copies on disposable releases, with release and node cleanup."""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from datetime import datetime
import json
import os
import re
import shlex
import subprocess
import threading
import uuid

from kubernetes import client, watch
from kubernetes.client import ApiException
from kubernetes.utils.quantity import parse_quantity
from urllib3.exceptions import ProtocolError, ReadTimeoutError
import yaml

from snapshot_e2e import k8s, lifecycle as snap, stores
from snapshot_e2e.workloads import TestRun
from snapshot_e2e.infra.setup import SetupError

POLICIES = "snapshotcachepolicies"
CACHES = "snapshotnodecaches"
REQUEST_TIMEOUT = k8s.REQUEST_TIMEOUT


def cache_object(node: str, *, deadline: float | None = None) -> dict | None:
    try:
        return client.CustomObjectsApi().get_cluster_custom_object(
            snap.GROUP, snap.VERSION, CACHES, node, _request_timeout=k8s.api_timeout(deadline)
        )
    except ApiException as exc:
        if exc.status == 404:
            return None
        raise


def _copy(obj: dict | None, section: str, uid: str) -> dict | None:
    matches = [entry for entry in (obj or {}).get(section, {}).get("snapshots", [])
               if entry["contentUID"] == uid]
    assert len(matches) <= 1, (section, uid, matches)
    return matches[0] if matches else None


def row_for(obj: dict | None, uid: str) -> dict | None:
    return _copy(obj, "status", uid)


def selection(obj: dict | None, uid: str) -> dict | None:
    return _copy(obj, "spec", uid)


def selected(obj: dict | None, uid: str) -> bool:
    return selection(obj, uid) is not None


def granted(obj: dict | None, uid: str) -> bool:
    source = (obj or {}).get("spec", {}).get("source") or {}
    return source.get("contentUID") == uid


def untracked(obj: dict | None, uid: str) -> bool:
    return not selected(obj, uid) and not row_for(obj, uid) and not granted(obj, uid)


def check_accounting(obj: dict, limit: str) -> None:
    status = obj["status"]
    sizes = [parse_quantity(row["size"]) for row in status.get("snapshots", [])
             if row["state"] in {"Ready", "Removing"}]
    assert all(size > 0 for size in sizes), sizes
    assert parse_quantity(status["used"]) == sum(sizes), status
    assert parse_quantity(status["maxSize"]) == parse_quantity(limit), status


def check_identity(row: dict, expected: str) -> None:
    if row["state"] == "Removing" and not row.get("artifactUID"):
        # Withdrawal can find a managed copy after the source lookup failed.
        return
    if row["state"] in {"Filling", "Ready", "Removing"} or row.get("reason") == "Missing":
        assert row.get("artifactUID") == expected, (row, expected)
    elif row["state"] == "Pending" and row.get("artifactUID"):
        assert row["artifactUID"] == expected and not row.get("attempts"), row


def event_count(node: str, cache_uid: str, content_uid: str, reason: str) -> int:
    selector = f"involvedObject.uid={cache_uid},reason={reason}"
    events = client.CoreV1Api().list_event_for_all_namespaces(
        field_selector=selector, _request_timeout=REQUEST_TIMEOUT
    ).items
    return sum(max(e.count or 1, getattr(e.series, "count", 0) or 0)
               for e in events if e.involved_object.name == node and content_uid in (e.message or ""))


CACHE_SOURCE = "Restoring from the node cache"
STORE_SOURCE = "Restoring from the snapshot store: "
REMOVING_SOURCE = STORE_SOURCE + "the copy on this node is being removed"
ABSENT_SOURCE = STORE_SOURCE + "this node holds no copy"


def assert_restore_source(
    owner: snap.OwnedPod, node: str, expected: str, *, deadline: float | None = None
) -> None:
    """Check all reported attempts for the Pod created by this test."""
    core = client.CoreV1Api()

    def observed():
        if not owner.uid:
            return None
        try:
            pod = core.read_namespaced_pod(owner.name, owner.namespace, _request_timeout=k8s.api_timeout(deadline))
        except ApiException as exc:
            if exc.status == 404:
                return None
            raise
        assert pod.metadata.uid == owner.uid, f"restore Pod {owner.name} was replaced"
        if not pod.spec.node_name:
            return None
        assert pod.spec.node_name == node, (owner.uid, pod.spec.node_name, node)
        selector = f"involvedObject.uid={owner.uid},reason=RestoreSourceSelected"
        events = core.list_namespaced_event(
            owner.namespace, field_selector=selector, _request_timeout=k8s.api_timeout(deadline)
        ).items
        return sorted({event.message or "" for event in events}) or None

    step = f"restore source for {owner.namespace}/{owner.name}"
    messages = snap.wait_for(step, observed, snap.time_left(deadline, 120, step), poll_interval=1)
    assert messages == [expected], (owner.uid, expected, messages)


def assert_restore_pending(owner: snap.OwnedPod, *, deadline: float) -> None:
    assert owner.uid, "restore Pod was not created"
    pod = k8s.read_pod(owner.namespace, owner.name, request_timeout=k8s.api_timeout(deadline),
                       expected_uid=owner.uid)
    restored = snap.pod_condition(pod, snap.RESTORED_CONDITION)
    terminal = {"RestoreSucceeded", "RestorePartiallySucceeded", "RestoreFailed", "RestoreIncompatible"}
    assert pod.status.phase not in snap.TERMINAL_POD_PHASES, "first restore Pod ended inside the gate"
    assert not restored or (restored.status != "True" and restored.reason not in terminal), (
        "first restore reached a terminal outcome inside the gate", restored
    )


def _empty_caches() -> list[dict]:
    api = client.CustomObjectsApi()
    existing = api.list_cluster_custom_object(
        snap.GROUP, snap.VERSION, POLICIES, _request_timeout=REQUEST_TIMEOUT
    )["items"]
    if existing:
        raise AssertionError("policy tests require a cluster without existing cache policies")
    caches = api.list_cluster_custom_object(
        snap.GROUP, snap.VERSION, CACHES, _request_timeout=REQUEST_TIMEOUT
    )["items"]
    if any(c.get("spec", {}).get("snapshots") or c.get("status", {}).get("snapshots")
           or c.get("spec", {}).get("source") for c in caches):
        raise AssertionError("policy tests cannot reuse existing managed copies")
    return caches


@dataclass
class CacheRelease:
    config: k8s.E2EConfig
    backend: str
    nodes: list[str]
    root: str = ""
    revision: int = 0
    original_values: dict = field(default_factory=dict, repr=False)
    max_size: str | None = "1Gi"
    max_fills: int = 1
    changed: bool = False

    def helm(self, *args: str) -> str:
        env = os.environ.copy()
        if self.config.kubeconfig:
            env["KUBECONFIG"] = self.config.kubeconfig
        # Values can contain credentials. Capture them privately and never print them.
        result = subprocess.run(
            ["helm", *args, "--namespace", self.config.namespace],
            env=env, check=True, capture_output=True, text=True, timeout=480,
        )
        return result.stdout

    def open(self) -> None:
        if not k8s.bool_env("SNAPSHOT_E2E_DISPOSABLE_RELEASE"):
            raise AssertionError("policy tests require an explicitly disposable Helm release")
        # Refuse existing work before enabling management on the shared release.
        _empty_caches()
        self.original_values = json.loads(self.helm("get", "values", self.config.release, "--all", "--output", "json")) or {}
        if self.original_values.get("storage", {}).get("type") != self.backend:
            raise AssertionError("installed storage backend does not match this test")
        history = json.loads(self.helm("history", self.config.release, "--output", "json"))
        assert history[-1]["status"] == "deployed", "requires a healthy deployed release"
        self.revision = int(history[-1]["revision"])
        self.root = f"/var/lib/snapshot-e2e-cache-{uuid.uuid4().hex}"
        self.configure(size="1Gi")

    def configure(self, *, size: str | None) -> None:
        old = {p.metadata.uid for p in k8s.list_snapshot_pods(
            self.config.namespace, self.config.release, "snapshot-agent", request_timeout=REQUEST_TIMEOUT
        )}
        self.changed = True
        # --reuse-values coalesces against the previous effective defaults and
        # can restore a non-null size after Helm removes the explicit null.
        assignments = [
            "storage.nodeCache.enabled=true",
            f"storage.nodeCache.path={self.root}",
            "storage.nodeCache.createIfMissing=true",
            f"storage.nodeCache.maxStoreFills={self.max_fills}",
        ]
        quantity = f"storage.nodeCache.maxSize={size if size is not None else 'null'}"
        recovering = self.max_size is None
        # A lost reply or failed verification leaves the effective size unknown.
        # Cleanup and the next test must re-enable and verify the default.
        self.max_size = None
        if size is None:
            assignments.append(quantity)
        try:
            stores.helm_set_values(
                self.config, assignments, reset_then_reuse_values=size is None,
                string_assignments=[quantity] if size is not None else None,
            )
        except SetupError as exc:
            # Keep the safe command failure while excluding subprocess frames
            # whose environment can contain this installation's credentials.
            raise AssertionError(str(exc)) from None
        # A repeated enable may leave the Pod template unchanged.
        self.wait_rollouts(set() if recovering else old)
        self.verify_settings(enabled=True, size=size, path=self.root)
        operators = k8s.list_snapshot_pods(self.config.namespace, self.config.release, "operator", request_timeout=REQUEST_TIMEOUT)
        assert operators, "operator rollout produced no Pods"
        flag = f"--node-cache-max-store-fills={self.max_fills}"
        for pod in operators:
            if not pod.metadata.deletion_timestamp:
                args = [arg for container in pod.spec.containers for arg in (container.args or [])]
                assert (flag in args) == bool(size), "operator managed-fill setting differs"

        self.max_size = size

    def wait_rollouts(self, old: set[str]) -> None:
        stores.wait_for_operator_rollout(self.config, timeout=300, request_timeout=REQUEST_TIMEOUT)

        def ready():
            daemonsets = k8s.list_snapshot_daemonsets(self.config.namespace, self.config.release, "snapshot-agent", request_timeout=REQUEST_TIMEOUT)
            pods = k8s.list_snapshot_pods(self.config.namespace, self.config.release, "snapshot-agent", request_timeout=REQUEST_TIMEOUT)
            if len(daemonsets) != 1:
                return None
            ds = daemonsets[0]
            status = ds.status
            if (status.observed_generation or 0) < (ds.metadata.generation or 0):
                return None
            desired = status.desired_number_scheduled or 0
            if desired == 0 or status.updated_number_scheduled != desired or status.number_ready != desired:
                return None
            checksums = {k: v for k, v in (ds.spec.template.metadata.annotations or {}).items() if "checksum" in k}
            for node in self.nodes:
                candidates = [p for p in pods if p.spec.node_name == node and not p.metadata.deletion_timestamp]
                if len(candidates) != 1:
                    return None
                p = candidates[0]
                if p.metadata.uid in old or p.status.phase != "Running":
                    return None
                if not p.status.container_statuses or not all(c.ready for c in p.status.container_statuses):
                    return None
                if any((p.metadata.annotations or {}).get(k) != v for k, v in checksums.items()):
                    return None
            return True

        snap.wait_for("updated ready agents on policy test nodes", ready, 360,
                      detail=lambda: str([(p.metadata.name, p.spec.node_name, p.status.phase)
                                          for p in k8s.list_snapshot_pods(self.config.namespace, self.config.release, "snapshot-agent", request_timeout=REQUEST_TIMEOUT)]))

    def verify_settings(self, *, enabled: bool, size: str | None, path: str | None) -> None:
        for node in self.nodes:
            name = snap.checkpoint_agent_pod(self.config, node, request_timeout=REQUEST_TIMEOUT)
            settings = yaml.safe_load(k8s.exec_argv(
                self.config.namespace, name, ["cat", "/etc/snapshot/config.yaml"], container="agent"
            ))["storage"]
            assert bool(settings.get("nodeCacheEnabled")) == enabled
            actual = settings.get("nodeCacheMaxSize")
            assert (parse_quantity(actual) if actual else None) == (parse_quantity(size) if size else None)
            pod = k8s.read_pod(self.config.namespace, name, request_timeout=REQUEST_TIMEOUT)
            broker = next(c for c in pod.spec.containers if c.name == "pagebroker")
            assert "--manage-node-cache" not in (broker.args or [])
            for container in (broker, next(c for c in pod.spec.containers if c.name == "agent")):
                mount = next((m for m in container.volume_mounts or [] if m.name == "node-cache"), None)
                assert (mount is not None) == enabled
                if mount:
                    assert bool(mount.read_only) == (container.name == "agent" or size is None)
            volume = next((v for v in pod.spec.volumes if v.name == "node-cache"), None)
            assert (volume.host_path.path if volume and volume.host_path else None) == (path if enabled else None)

    def _verify_original(self) -> None:
        values = json.loads(self.helm("get", "values", self.config.release, "--all", "--output", "json")) or {}
        if values != self.original_values:
            raise AssertionError("Helm values differ after rollback")
        settings = self.original_values.get("storage", {}).get("nodeCache", {})
        enabled = bool(settings.get("enabled"))
        self.verify_settings(enabled=enabled, size=settings.get("maxSize") if enabled else None,
                             path=settings.get("path"))

    def close(self) -> None:
        errors: list[Exception] = []
        if self.changed and self.revision:
            _attempt(errors, self.helm, "rollback", self.config.release, str(self.revision), "--wait", "--timeout", "6m")
            # A rollback may leave the Pod template unchanged. Readiness and
            # checksum checks still apply when the Pods keep their UIDs.
            _attempt(errors, self.wait_rollouts, set())
            _attempt(errors, self._verify_original)
        if errors:
            raise AssertionError("node-cache release cleanup failed: " + "; ".join(str(e) for e in errors))


def _attempt(errors: list[Exception], action, *args, **kwargs) -> None:
    try:
        action(*args, **kwargs)
    except Exception as exc:
        errors.append(exc)


@dataclass
class ManagedCache:
    release: CacheRelease
    run: TestRun
    policies: set[str] = field(default_factory=set)
    artifacts: set[str] = field(default_factory=set)
    copies: dict[str, str] = field(default_factory=dict)
    manual: set[str] = field(default_factory=set)
    temporary_paths: set[str] = field(default_factory=set)
    helpers: list[snap.OwnedPod] = field(default_factory=list)
    restores: list[snap.OwnedPod] = field(default_factory=list)
    extra_runs: list[TestRun] = field(default_factory=list)
    original_caches: set[str] = field(default_factory=set)
    original_labels: dict[str, str | None] = field(default_factory=dict)

    @property
    def config(self) -> k8s.E2EConfig:
        return self.release.config

    @property
    def nodes(self) -> list[str]:
        return self.release.nodes

    @property
    def backend(self) -> str:
        return self.release.backend

    @property
    def root(self) -> str:
        return self.release.root

    @property
    def max_size(self) -> str | None:
        return self.release.max_size

    @property
    def max_fills(self) -> int:
        return self.release.max_fills

    @property
    def original_values(self) -> dict:
        return self.release.original_values

    @property
    def label(self) -> str:
        return f"snapshot-e2e.nvidia.com/cache-{self.run.suffix[-6:]}"

    def configure(self, *, size: str | None) -> None:
        self.release.configure(size=size)

    def open(self) -> None:
        caches = _empty_caches()
        self.original_caches = {c["metadata"]["uid"] for c in caches}
        core = client.CoreV1Api()
        for node in self.nodes:
            labels = core.read_node(node, _request_timeout=REQUEST_TIMEOUT).metadata.labels or {}
            self.original_labels[node] = labels.get(self.label)
        if self.max_size != "1Gi":
            self.configure(size="1Gi")

    def choose_nodes(self, chosen: list[str], *, deadline: float | None = None) -> None:
        assert set(chosen) <= set(self.nodes)
        for node in self.nodes:
            client.CoreV1Api().patch_node(
                node, {"metadata": {"labels": {self.label: "true" if node in chosen else None}}},
                _request_timeout=k8s.api_timeout(deadline),
            )

    def policy(self, snapshots: list[tuple[str, str]], *, name: str | None = None, deadline: float | None = None) -> str:
        name = name or f"cache-{self.run.suffix}-{len(self.policies)}"
        for namespace, snapshot in snapshots:
            api = client.CustomObjectsApi()
            binding = api.get_namespaced_custom_object(snap.GROUP, snap.VERSION, namespace, snap.PODSNAPSHOTS, snapshot, _request_timeout=k8s.api_timeout(deadline))
            content = api.get_cluster_custom_object(snap.GROUP, snap.VERSION, snap.PODSNAPSHOTCONTENTS, binding["status"]["boundSnapshotContentName"], _request_timeout=k8s.api_timeout(deadline))
            uid = content["metadata"]["uid"]
            source_uid = uid
            if not content["spec"].get("source"):
                handle = content["status"]["storage"]["artifacts"][0]["artifactHandle"].split("/")
                assert len(handle) == 4 and handle[0] == "artifacts" and handle[2] == "containers"
                source_uid = handle[1]
            assert re.fullmatch(r"[A-Za-z0-9_.-]{1,36}", uid) and uid not in {".", ".."}
            self.copies[uid] = source_uid
            self.artifacts.add(uid)
        self.policies.add(name)  # Register before the create, including uncertain replies.
        body = {"apiVersion": f"{snap.GROUP}/{snap.VERSION}", "kind": "SnapshotCachePolicy",
                "metadata": {"name": name, "labels": self.run.labels}, "spec": {"nodeSelector": {self.label: "true"},
                "snapshots": [{"namespace": namespace, "name": snapshot} for namespace, snapshot in snapshots]}}
        client.CustomObjectsApi().create_cluster_custom_object(
            snap.GROUP, snap.VERSION, POLICIES, body, _request_timeout=k8s.api_timeout(deadline)
        )
        return name

    def withdraw(self, policy: str, *, deadline: float | None = None) -> None:
        api = client.CustomObjectsApi()
        try:
            obj = api.get_cluster_custom_object(snap.GROUP, snap.VERSION, POLICIES, policy, _request_timeout=k8s.api_timeout(deadline))
            if any(obj["metadata"].get("labels", {}).get(k) != v for k, v in self.run.labels.items()):
                raise AssertionError(f"refusing to withdraw policy {policy} owned by another run")
            api.delete_cluster_custom_object(
                snap.GROUP, snap.VERSION, POLICIES, policy,
                body=client.V1DeleteOptions(preconditions=client.V1Preconditions(uid=obj["metadata"]["uid"])),
                _request_timeout=k8s.api_timeout(deadline),
            )
        except ApiException as exc:
            if exc.status != 404:
                raise

    def track_restore(self, run: TestRun, namespace: str | None = None) -> snap.OwnedPod:
        owner = snap.OwnedPod(namespace or self.config.namespace, run.restore_pod, run.labels)
        self.restores.append(owner)
        return owner

    def track_helper(self, run: TestRun) -> snap.OwnedPod:
        owner = snap.OwnedPod(self.config.namespace, f"{run.suffix}-copy", run.labels)
        self.helpers.append(owner)
        return owner

    def wait_row(
        self, node: str, uid: str, state: str, *, reason: str | None = None, timeout: float = 360, deadline: float | None = None
    ) -> tuple[dict, dict]:
        def check():
            obj = cache_object(node, deadline=deadline)
            row = row_for(obj, uid)
            if row and row.get("state") == state and (reason is None or row.get("reason") == reason):
                assert row.get("lastTransitionTime"), row
                # policy() derives the expected source UID from the content before selection.
                expected = self.copies[uid]
                entry = selection(obj, uid)
                if entry is not None:
                    assert entry.get("artifactUID") == expected, (entry, expected)
                check_identity(row, expected)
                if state in {"Ready", "Failed"} and granted(obj, uid):
                    return None
                return obj, row
            return None
        return snap.wait_for(f"{node} copy {uid} {state}/{reason or ''}", check, snap.time_left(deadline, timeout, "cache row"),
                             detail=lambda: str(cache_object(node, deadline=deadline)), poll_interval=1)

    def wait_untracked(self, node: str, uid: str) -> None:
        snap.wait_for(f"{node} no longer tracks {uid}",
                      lambda: True if untracked(cache_object(node), uid) else None,
                      360, detail=lambda: str(cache_object(node)))

    def reset_ready_copy(self, node: str, uid: str, policy: str, cache_uid: str) -> None:
        """Exercise the administrator reset only on this run's exclusive cache."""
        assert node in self.nodes and cache_uid not in self.original_caches
        assert policy in self.policies and uid in self.copies
        api = client.CustomObjectsApi()
        current = api.get_cluster_custom_object(
            snap.GROUP, snap.VERSION, POLICIES, policy, _request_timeout=REQUEST_TIMEOUT
        )
        assert all(current["metadata"]["labels"].get(k) == v for k, v in self.run.labels.items())
        obj = cache_object(node)
        assert obj and obj["metadata"]["uid"] == cache_uid and not obj["metadata"].get("deletionTimestamp")
        spec = obj["spec"]
        assert not spec.get("source") and not spec.get("unlistedSnapshotCount")
        assert len(spec["snapshots"]) == len(obj["status"]["snapshots"]) == 1
        entry = selection(obj, uid)
        assert entry and entry["policies"] == [policy] and not entry.get("unlistedPolicyCount")
        row = row_for(obj, uid)
        assert row and row["state"] == "Ready" and entry["artifactUID"] == row["artifactUID"] == self.copies[uid]
        pre = client.V1Preconditions(uid=cache_uid, resource_version=obj["metadata"]["resourceVersion"])
        api.delete_cluster_custom_object(
            snap.GROUP, snap.VERSION, CACHES, node, body=client.V1DeleteOptions(preconditions=pre),
            _request_timeout=REQUEST_TIMEOUT,
        )

        def replaced():
            current = cache_object(node)
            return current if current and current["metadata"]["uid"] != cache_uid else None

        snap.wait_for(f"{node} cache recreated", replaced, 180)

    def script(self, node: str, script: str, *, deadline: float | None = None) -> None:
        helper = TestRun.new("cache-inspect")
        snap.run_node_cache_pod(
            self.config, helper, node, script, owner=self.track_helper(helper),
            mount_store=self.backend == "pvc", expected_root=self.root, deadline=deadline,
        )

    def publication(
        self, node: str, content_uid: str, *, present: bool, deadline: float | None = None
    ) -> None:
        assert content_uid in self.artifacts
        root = shlex.quote(f"/local/artifacts/{content_uid}")
        detached = shlex.quote(f"/local/.delete/{content_uid}")
        if present:
            self.script(node, f"test -d {root}; test ! -L {root}; test -f {root}/.snapshot-managed",
                        deadline=deadline)
            return
        # A successful delete must leave no private staging directory either.
        self.script(node, f"""
            for i in {{1..120}}; do
                if [ ! -e {root} ] && [ ! -L {root} ] && [ ! -e {detached} ] && [ ! -L {detached} ] &&
                   ! compgen -G '/local/.fill/{content_uid}.*' >/dev/null; then exit 0; fi
                sleep 1
            done
            ls -ld {root} {detached} /local/.fill/{content_uid}.* 2>/dev/null || true
            exit 1
        """)

    def _remove_residue(self, node: str, uid: str) -> None:
        # Only the isolated run's known directories can be removed after a failed test.
        assert uid in self.artifacts
        self.script(node, f"""
            test ! -L /local/artifacts
            test ! -L /local/.delete
            test ! -L /local/.fill
            rm -rf -- {shlex.quote('/local/artifacts/' + uid)} {shlex.quote('/local/.delete/' + uid)}
            if [ -d /local/.fill ]; then
                find /local/.fill -mindepth 1 -maxdepth 1 -name {shlex.quote(uid + '.*')} -exec rm -rf -- {{}} +
            fi
            rm -f -- {shlex.quote('/local/manual-' + uid + '.sha256')}
        """)

    def _delete_restores(self, errors: list[Exception]) -> None:
        for pod in self.restores:
            _attempt(errors, pod.delete)

    def _withdraw_and_wait(self, errors: list[Exception]) -> None:
        if not self.release.changed:
            return
        # Re-enable the same root before withdrawing policies in a disable case.
        if self.max_size is None:
            _attempt(errors, self.configure, size="1Gi")
            for node in self.nodes:
                for uid in self.copies:
                    def recover(node=node, uid=uid):
                        if selected(cache_object(node), uid):
                            self.wait_row(node, uid, "Ready")
                    _attempt(errors, recover)
        for policy in self.policies:
            _attempt(errors, self.withdraw, policy)
        for node in self.nodes:
            for uid in self.copies:
                _attempt(errors, self.wait_untracked, node, uid)

    def _clean_nodes(self, errors: list[Exception]) -> None:
        if self.release.changed:
            for node in self.nodes:
                for uid in self.artifacts - self.manual:
                    _attempt(errors, self.publication, node, uid, present=False)
                for uid in self.artifacts:
                    _attempt(errors, self._remove_residue, node, uid)
            if self.temporary_paths:
                paths = " ".join(shlex.quote(path) for path in self.temporary_paths)
                for node in self.nodes:
                    _attempt(errors, self.script, node, f"rm -rf -- {paths}")
        for extra in self.extra_runs:
            _attempt(errors, snap.cleanup, self.config, extra, bounded=True)
        for node, value in self.original_labels.items():
            _attempt(errors, lambda node=node, value=value: client.CoreV1Api().patch_node(
                node, {"metadata": {"labels": {self.label: value}}}, _request_timeout=REQUEST_TIMEOUT))
        for pod in self.helpers:
            _attempt(errors, pod.delete)

    def close(self) -> None:
        errors: list[Exception] = []
        self._delete_restores(errors)
        self._withdraw_and_wait(errors)
        self._clean_nodes(errors)
        if errors:
            raise AssertionError("node-cache cleanup failed: " + "; ".join(str(e) for e in errors))


def check_retained(before: dict, after: dict, uid: str) -> None:
    assert before["metadata"]["uid"] == after["metadata"]["uid"]
    assert selected(after, uid) and not granted(after, uid), after
    previous, current = row_for(before, uid), row_for(after, uid)
    assert current and current["state"] == "Ready", current
    for key in ("artifactUID", "size", "lastTransitionTime"):
        assert current[key] == previous[key], (key, previous, current)


@dataclass
class GrantEvidence:
    """Only combine transitions observed on one node cache object."""

    uid: str
    source: str | None = None
    waiting: bool = False
    waited: bool = False
    attempts: tuple[str, ...] = ()
    released_failure: str | None = None
    ready: bool = False
    failed: bool = False
    released: bool = False
    gone: bool = False
    policies: tuple[str, ...] = ()

    @property
    def admitted(self) -> bool:
        return bool(self.attempts)


class GrantWatch:
    """Observe every grant from a collection list RV; a watch gap fails the test."""
    def __init__(self, content_uid: str, limit: int, *, keep_ready=None):
        listing = client.CustomObjectsApi().list_cluster_custom_object(
            snap.GROUP, snap.VERSION, CACHES, _request_timeout=REQUEST_TIMEOUT)
        self.rv = listing["metadata"]["resourceVersion"]
        self.uid, self.limit = content_uid, limit
        self.current: dict[str, GrantEvidence] = {}
        self.keep_ready = keep_ready
        self.errors: list[Exception] = []
        self.lock = threading.Lock()
        self.stopped = threading.Event()
        self.watch = watch.Watch()
        for obj in listing["items"]:
            self.accept("ADDED", obj)
        self.thread = threading.Thread(target=self.run, daemon=True)

    def accept(self, kind: str, obj: dict) -> None:
        name, uid = obj["metadata"]["name"], obj["metadata"]["uid"]
        with self.lock:
            old = self.current.get(name)
            if kind == "DELETED" and (old is None or old.uid != uid):
                return
            if old is None or old.uid != uid:
                self.current[name] = GrantEvidence(uid)
            evidence = self.current[name]
            if kind == "DELETED":
                evidence.gone = True
                evidence.waiting = False
                evidence.source = None
            else:
                self._observe(evidence, obj)
            if self.keep_ready and name == self.keep_ready["metadata"]["name"]:
                check_retained(self.keep_ready, obj, self.uid)
                assert not evidence.gone, f"{name} lost its selected copy"
            holders = sum(item.source is not None for item in self.current.values())
            if holders > self.limit:
                raise AssertionError(f"observed {holders} simultaneous Store grants, limit {self.limit}")
            if any(item.source == self.uid for item in self.current.values()):
                for item in self.current.values():
                    item.waited |= item.waiting

    def _observe(self, evidence: GrantEvidence, obj: dict) -> None:
        source = obj.get("spec", {}).get("source")
        if source:
            assert obj.get("status", {}).get("initialized"), f"grant before initialization: {source}"
            assert source.get("grantUID"), source
            assert source["from"] == "Store" and selected(obj, source["contentUID"]), source
            assert datetime.fromisoformat(source["grantedAt"].replace("Z", "+00:00")).tzinfo, source
        entry = selection(obj, self.uid)
        row = row_for(obj, self.uid) or {}
        state = row.get("state")
        if row:
            assert row.get("lastTransitionTime"), row
            if entry:
                check_identity(row, entry["artifactUID"])
        evidence.source = source["contentUID"] if source else None
        evidence.policies = tuple(entry["policies"]) if entry else ()
        evidence.waiting = bool(entry and not source and state in {None, "Pending"})
        claimed = obj.get("status", {}).get("lastGrantUID")
        if state == "Filling" and evidence.source == self.uid:
            assert claimed == source["grantUID"], (claimed, source)
            assert claimed != evidence.released_failure, f"reused failed grant {claimed}"
            if not evidence.attempts or evidence.attempts[-1] != claimed:
                evidence.attempts += (claimed,)
        if state == "Pending" and row.get("attempts") and not source and evidence.admitted:
            assert claimed == evidence.attempts[-1], (claimed, evidence)
            evidence.released_failure = claimed
        evidence.ready |= state == "Ready"
        evidence.failed |= state == "Failed" or bool(row.get("attempts"))
        evidence.released = bool(evidence.admitted and claimed == evidence.attempts[-1]
                                 and entry and state == "Ready" and not source)
        if state == "Removing":
            assert evidence.source != self.uid, f"grant while removing: {row}"

    def run(self) -> None:
        try:
            while not self.stopped.is_set():
                for event in self.watch.stream(
                    client.CustomObjectsApi().list_cluster_custom_object, snap.GROUP, snap.VERSION, CACHES,
                    resource_version=self.rv, timeout_seconds=10, allow_watch_bookmarks=True,
                    _request_timeout=REQUEST_TIMEOUT,
                ):
                    if event["type"] == "ERROR":
                        raise AssertionError(f"node-cache watch gap: {event['object'].get('code')}")
                    obj = event["object"]
                    self.rv = obj["metadata"]["resourceVersion"]
                    if event["type"] != "BOOKMARK":
                        self.accept(event["type"], obj)
                    if self.stopped.is_set():
                        break
        except (ProtocolError, ReadTimeoutError) as exc:
            # Closing a requested watch can interrupt its next HTTP chunk. An
            # active-stream transport error remains a failed observation.
            if not self.stopped.is_set():
                self.errors.append(exc)
        except Exception as exc:
            self.errors.append(exc)

    def __enter__(self):
        self.thread.start()
        return self

    def evidence(self) -> dict[str, GrantEvidence]:
        if self.errors:
            raise self.errors[0]
        with self.lock:
            return {name: replace(item) for name, item in self.current.items()}

    def wait(self, node, description, predicate, *, timeout=90):
        def check():
            item = self.evidence().get(node)
            return item if item and predicate(item) else None

        return snap.wait_for(f"{node}: {description}", check, timeout, poll_interval=0.5,
                             detail=lambda: str(self.evidence()))

    def __exit__(self, kind, primary, traceback):
        self.stopped.set()
        self.watch.stop()
        self.thread.join(25)
        error = AssertionError("node-cache watch did not stop") if self.thread.is_alive() else (self.errors[0] if self.errors else None)
        if error:
            if primary is None:
                raise error
            primary.add_note(f"node-cache watch also failed: {error}")
