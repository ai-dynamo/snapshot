# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Policy-managed copies on disposable releases, with release and node cleanup."""

from __future__ import annotations

from dataclasses import dataclass, field
import json
import os
import re
from pathlib import Path
import shlex
import subprocess
import sys
import tempfile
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
REQUEST_TIMEOUT = (5, 20)


def cache_object(node: str) -> dict | None:
    try:
        return client.CustomObjectsApi().get_cluster_custom_object(
            snap.GROUP, snap.VERSION, CACHES, node, _request_timeout=REQUEST_TIMEOUT
        )
    except ApiException as exc:
        if exc.status == 404:
            return None
        raise


def row_for(obj: dict | None, uid: str) -> dict | None:
    return next((r for r in (obj or {}).get("status", {}).get("snapshots", [])
                 if r["contentUID"] == uid), None)


def selected(obj: dict | None, uid: str) -> bool:
    return any(r["contentUID"] == uid for r in (obj or {}).get("spec", {}).get("snapshots", []))


def event_count(node: str, cache_uid: str, content_uid: str, reason: str) -> int:
    selector = f"involvedObject.uid={cache_uid},reason={reason}"
    events = client.CoreV1Api().list_event_for_all_namespaces(
        field_selector=selector, _request_timeout=REQUEST_TIMEOUT
    ).items
    return sum(max(e.count or 1, getattr(e.series, "count", 0) or 0)
               for e in events if e.involved_object.name == node and content_uid in (e.message or ""))


def restore_source(config: k8s.E2EConfig, pod_name: str) -> str:
    def existing():
        try:
            return k8s.read_pod(config.namespace, pod_name)
        except ApiException as exc:
            if exc.status == 404:
                return None
            raise
    pod = snap.wait_for(f"restore Pod {pod_name}", existing, 90)
    selector = f"involvedObject.uid={pod.metadata.uid},reason=RestoreSourceSelected"

    def observed():
        events = client.CoreV1Api().list_namespaced_event(
            config.namespace, field_selector=selector, _request_timeout=REQUEST_TIMEOUT
        ).items
        return events[0].message if events else None

    return snap.wait_for(f"restore source for Pod UID {pod.metadata.uid}", observed, 120)


@dataclass
class ManagedCache:
    config: k8s.E2EConfig
    run: TestRun
    nodes: list[str]
    backend: str
    root: str = ""
    policies: set[str] = field(default_factory=set)
    artifacts: set[str] = field(default_factory=set)
    copies: dict[str, str] = field(default_factory=dict)
    manual: set[str] = field(default_factory=set)
    temporary_paths: set[str] = field(default_factory=set)
    helpers: list[tuple[str, dict[str, str]]] = field(default_factory=list)
    restores: list[tuple[str, dict[str, str]]] = field(default_factory=list)
    extra_runs: list[TestRun] = field(default_factory=list)
    original_labels: dict[str, str | None] = field(default_factory=dict)
    revision: int = 0
    changed: bool = False
    max_size: str | None = "1Gi"
    max_fills: int = 1
    original_values: dict = field(default_factory=dict, repr=False)
    private: tempfile.TemporaryDirectory | None = field(default=None, repr=False)

    @property
    def label(self) -> str:
        return f"snapshot-e2e.nvidia.com/cache-{self.run.suffix[-6:]}"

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
        api = client.CustomObjectsApi()
        existing = api.list_cluster_custom_object(
            snap.GROUP, snap.VERSION, POLICIES, _request_timeout=REQUEST_TIMEOUT
        )["items"]
        if existing:
            raise AssertionError("policy tests require a cluster without existing cache policies")
        caches = api.list_cluster_custom_object(
            snap.GROUP, snap.VERSION, CACHES, _request_timeout=REQUEST_TIMEOUT
        )["items"]
        if any(c.get("spec", {}).get("snapshots") or c.get("status", {}).get("snapshots") for c in caches):
            raise AssertionError("policy tests cannot reuse existing managed copies")
        self.original_values = json.loads(self.helm("get", "values", self.config.release, "--all", "--output", "json")) or {}
        if self.original_values.get("storage", {}).get("type") != self.backend:
            raise AssertionError("installed storage backend does not match this test")
        history = json.loads(self.helm("history", self.config.release, "--output", "json"))
        assert history[-1]["status"] == "deployed", "requires a healthy deployed release"
        self.revision = int(history[-1]["revision"])
        self.private = tempfile.TemporaryDirectory(prefix="snapshot-cache-values-")
        path = Path(self.private.name) / "values.json"
        with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as saved:
            json.dump(self.original_values, saved)
        self.root = f"/var/lib/snapshot-e2e-cache-{uuid.uuid4().hex}"
        core = client.CoreV1Api()
        for node in self.nodes:
            labels = core.read_node(node, _request_timeout=REQUEST_TIMEOUT).metadata.labels or {}
            self.original_labels[node] = labels.get(self.label)
        self.configure(size=self.max_size)

    def configure(self, *, size: str | None) -> None:
        old = {p.metadata.uid for p in k8s.list_snapshot_pods(
            self.config.namespace, self.config.release, "snapshot-agent"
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
        self.max_size = size
        self.wait_rollouts(old)
        self.verify_settings(enabled=True, size=size, path=self.root)
        operators = k8s.list_snapshot_pods(self.config.namespace, self.config.release, "operator")
        assert operators, "operator rollout produced no Pods"
        flag = f"--node-cache-max-store-fills={self.max_fills}"
        for pod in operators:
            if not pod.metadata.deletion_timestamp:
                args = [arg for container in pod.spec.containers for arg in (container.args or [])]
                assert (flag in args) == bool(size), "operator managed-fill setting differs"

    def wait_rollouts(self, old: set[str]) -> None:
        stores.wait_for_operator_rollout(self.config, timeout=300)

        def ready():
            daemonsets = k8s.list_snapshot_daemonsets(self.config.namespace, self.config.release, "snapshot-agent")
            pods = k8s.list_snapshot_pods(self.config.namespace, self.config.release, "snapshot-agent")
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
                                          for p in k8s.list_snapshot_pods(self.config.namespace, self.config.release, "snapshot-agent")]))

    def verify_settings(self, *, enabled: bool, size: str | None, path: str | None) -> None:
        for node in self.nodes:
            name = snap.checkpoint_agent_pod(self.config, node)
            settings = yaml.safe_load(k8s.exec_argv(
                self.config.namespace, name, ["cat", "/etc/snapshot/config.yaml"], container="agent"
            ))["storage"]
            assert bool(settings.get("nodeCacheEnabled")) == enabled
            actual = settings.get("nodeCacheMaxSize")
            assert (parse_quantity(actual) if actual else None) == (parse_quantity(size) if size else None)
            pod = k8s.read_pod(self.config.namespace, name)
            broker = next(c for c in pod.spec.containers if c.name == "pagebroker")
            assert ("--manage-node-cache" in (broker.args or [])) == bool(enabled and size)
            volume = next((v for v in pod.spec.volumes if v.name == "node-cache"), None)
            assert (volume.host_path.path if volume and volume.host_path else None) == (path if enabled else None)

    def choose_nodes(self, chosen: list[str]) -> None:
        assert set(chosen) <= set(self.nodes)
        for node in self.nodes:
            client.CoreV1Api().patch_node(
                node, {"metadata": {"labels": {self.label: "true" if node in chosen else None}}},
                _request_timeout=REQUEST_TIMEOUT,
            )

    def policy(self, snapshots: list[tuple[str, str]], *, name: str | None = None) -> str:
        name = name or f"cache-{self.run.suffix}-{len(self.policies)}"
        for namespace, snapshot in snapshots:
            api = client.CustomObjectsApi()
            binding = api.get_namespaced_custom_object(snap.GROUP, snap.VERSION, namespace, snap.PODSNAPSHOTS, snapshot, _request_timeout=REQUEST_TIMEOUT)
            content = api.get_cluster_custom_object(snap.GROUP, snap.VERSION, snap.PODSNAPSHOTCONTENTS, binding["status"]["boundSnapshotContentName"], _request_timeout=REQUEST_TIMEOUT)
            uid = content["metadata"]["uid"]
            physical = uid
            if not content["spec"].get("source"):
                handle = content["status"]["storage"]["artifacts"][0]["artifactHandle"].split("/")
                assert len(handle) == 4 and handle[0] == "artifacts" and handle[2] == "containers"
                physical = handle[1]
            assert re.fullmatch(r"[A-Za-z0-9_.-]{1,36}", physical) and physical not in {".", ".."}
            self.copies[uid] = physical
            self.artifacts.add(physical)
        self.policies.add(name)  # Register before the create, including uncertain replies.
        body = {"apiVersion": f"{snap.GROUP}/{snap.VERSION}", "kind": "SnapshotCachePolicy",
                "metadata": {"name": name, "labels": self.run.labels}, "spec": {"nodeSelector": {self.label: "true"},
                "snapshots": [{"namespace": namespace, "name": snapshot} for namespace, snapshot in snapshots]}}
        client.CustomObjectsApi().create_cluster_custom_object(
            snap.GROUP, snap.VERSION, POLICIES, body, _request_timeout=REQUEST_TIMEOUT
        )
        return name

    def withdraw(self, policy: str) -> None:
        api = client.CustomObjectsApi()
        try:
            obj = api.get_cluster_custom_object(snap.GROUP, snap.VERSION, POLICIES, policy, _request_timeout=REQUEST_TIMEOUT)
            if any(obj["metadata"].get("labels", {}).get(k) != v for k, v in self.run.labels.items()):
                raise AssertionError(f"refusing to withdraw policy {policy} owned by another run")
            api.delete_cluster_custom_object(
                snap.GROUP, snap.VERSION, POLICIES, policy,
                body=client.V1DeleteOptions(preconditions=client.V1Preconditions(uid=obj["metadata"]["uid"])),
                _request_timeout=REQUEST_TIMEOUT,
            )
        except ApiException as exc:
            if exc.status != 404:
                raise

    def delete_owned_pod(self, name: str, labels: dict[str, str]) -> None:
        core = client.CoreV1Api()
        try:
            pod = core.read_namespaced_pod(name, self.config.namespace, _request_timeout=REQUEST_TIMEOUT)
            if any((pod.metadata.labels or {}).get(k) != v for k, v in labels.items()):
                raise AssertionError(f"refusing to delete Pod {name} owned by another run")
            core.delete_namespaced_pod(name, self.config.namespace,
                body=client.V1DeleteOptions(preconditions=client.V1Preconditions(uid=pod.metadata.uid)),
                _request_timeout=REQUEST_TIMEOUT)
        except ApiException as exc:
            if exc.status == 404:
                return
            raise
        snap.wait_for_pod_deleted(self.config.namespace, name)

    def wait_row(self, node: str, uid: str, state: str, *, reason: str | None = None, timeout: int = 360) -> tuple[dict, dict]:
        def check():
            obj = cache_object(node)
            row = row_for(obj, uid)
            if row and row.get("state") == state and (reason is None or row.get("reason") == reason):
                # policy() derives the expected directory from the content before selection.
                expected = self.copies[uid]
                entry = next((s for s in obj.get("spec", {}).get("snapshots", [])
                              if s["contentUID"] == uid), None)
                if entry is not None:
                    assert entry.get("artifactUID") == expected, (entry, expected)
                if state in {"Filling", "Ready", "Removing"} or row.get("reason") == "Missing":
                    assert row.get("artifactUID") == expected, (row, expected)
                return obj, row
            return None
        return snap.wait_for(f"{node} copy {uid} {state}/{reason or ''}", check, timeout,
                             detail=lambda: str(cache_object(node)))

    def wait_untracked(self, node: str, uid: str) -> None:
        snap.wait_for(f"{node} no longer tracks {uid}",
                      lambda: True if row_for(cache_object(node), uid) is None else None,
                      360, detail=lambda: str(cache_object(node)))

    def script(self, node: str, script: str, *, timeout: int = 180) -> None:
        if snap.node_cache_host_path(self.config) != self.root:
            raise AssertionError("inspection refuses a different cache root")
        helper = TestRun.new("cache-inspect")
        name = f"{helper.suffix}-copy"
        labels = helper.labels if self.backend == "pvc" else self.run.labels
        self.helpers.append((name, labels))
        if self.backend == "pvc":
            snap.run_node_cache_pod(self.config, helper, node, script, timeout=timeout)
            return
        # S3 installs need no checkpoint PVC for a cache inspection.
        body = {"apiVersion": "v1", "kind": "Pod", "metadata": {
            "name": name, "namespace": self.config.namespace, "labels": self.run.labels},
            "spec": {"nodeName": node, "restartPolicy": "Never", "containers": [{
                "name": "copy", "image": self.run.image, "imagePullPolicy": "IfNotPresent",
                "command": ["/bin/bash", "-ec", script], "securityContext": {"runAsUser": 0},
                "volumeMounts": [{"name": "local", "mountPath": "/local"}]}],
                "volumes": [{"name": "local", "hostPath": {"path": self.root, "type": "Directory"}}]}}
        try:
            k8s.create_pod(body)
            phase = snap.wait_for(f"cache inspection {name}", lambda: (
                p if (p := k8s.read_pod(self.config.namespace, name).status.phase) in snap.TERMINAL_POD_PHASES else None), timeout)
            if phase != "Succeeded":
                raise AssertionError(f"cache inspection {name}: {k8s.pod_logs(self.config.namespace, name)}")
        finally:
            primary = sys.exception()
            try:
                self.delete_owned_pod(name, labels)
            except Exception as cleanup:
                if primary is None:
                    raise
                primary.add_note(f"cache inspection Pod cleanup also failed: {cleanup}")

    def publication(self, node: str, physical_uid: str, *, present: bool) -> None:
        assert physical_uid in self.artifacts
        root, detached = (shlex.quote(f"/local/{directory}/{physical_uid}") for directory in ("artifacts", ".delete"))
        if present:
            self.script(node, f"test -d {root}; test ! -L {root}; test -f {root}/.snapshot-managed")
        else:
            self.script(node, f"for i in {{1..120}}; do if [ ! -e {root} ] && [ ! -L {root} ] && [ ! -e {detached} ] && [ ! -L {detached} ]; then exit 0; fi; sleep 1; done; ls -ld {root} {detached} 2>/dev/null; exit 1")

    def close(self) -> None:
        errors: list[Exception] = []
        def attempt(call):
            try:
                call()
            except Exception as exc:
                errors.append(exc)
        try:
            for name, labels in self.restores:
                attempt(lambda name=name, labels=labels: self.delete_owned_pod(name, labels))
            if self.changed:
                # Re-enable the same root before withdrawing policies in a disable case.
                if self.max_size is None:
                    attempt(lambda: self.configure(size="1Gi"))
                    for node in self.nodes:
                        for uid in self.copies:
                            def recover(node=node, uid=uid):
                                if selected(cache_object(node), uid):
                                    self.wait_row(node, uid, "Ready")
                            attempt(recover)
                for policy in self.policies:
                    attempt(lambda policy=policy: self.withdraw(policy))
                for node in self.nodes:
                    for uid in self.copies:
                        attempt(lambda node=node, uid=uid: self.wait_untracked(node, uid))
                    for uid in self.artifacts - self.manual:
                        attempt(lambda node=node, uid=uid: self.publication(node, uid, present=False))
                    # Only the isolated run's known UIDs can be cleaned after a failed test.
                    for uid in self.artifacts:
                        paths = " ".join(shlex.quote(f"/local/{directory}/{uid}") for directory in ("artifacts", ".delete"))
                        attempt(lambda node=node, paths=paths, uid=uid: self.script(node, f"test ! -L /local/artifacts; test ! -L /local/.delete; test ! -L /local/.fill; rm -rf -- {paths}; if [ -d /local/.fill ]; then find /local/.fill -mindepth 1 -maxdepth 1 -name {shlex.quote(uid + '.*')} -exec rm -rf -- {{}} +; fi; rm -f -- /local/manual-{shlex.quote(uid)}.sha256"))
                if self.temporary_paths:
                    paths = " ".join(shlex.quote(path) for path in self.temporary_paths)
                    for node in self.nodes:
                        attempt(lambda node=node, paths=paths: self.script(node, f"rm -rf -- {paths}"))
            for extra in self.extra_runs:
                attempt(lambda extra=extra: snap.cleanup(self.config, extra))
            for node, value in self.original_labels.items():
                attempt(lambda node=node, value=value: client.CoreV1Api().patch_node(
                    node, {"metadata": {"labels": {self.label: value}}}, _request_timeout=REQUEST_TIMEOUT))
        finally:
            if self.changed and self.revision:
                old = set()
                try:
                    old = {p.metadata.uid for p in k8s.list_snapshot_pods(self.config.namespace, self.config.release, "snapshot-agent")}
                except Exception as exc:
                    errors.append(exc)
                attempt(lambda: self.helm("rollback", self.config.release, str(self.revision), "--wait", "--timeout", "6m"))
                attempt(lambda: self.wait_rollouts(old))
                def verify_original():
                    values = json.loads(self.helm("get", "values", self.config.release, "--all", "--output", "json")) or {}
                    if values != self.original_values:
                        raise AssertionError("Helm values differ after rollback")
                    settings = self.original_values.get("storage", {}).get("nodeCache", {})
                    self.verify_settings(enabled=bool(settings.get("enabled")), size=settings.get("maxSize") if settings.get("enabled") else None, path=settings.get("path"))
                attempt(verify_original)
            for name, labels in self.helpers:
                attempt(lambda name=name, labels=labels: self.delete_owned_pod(name, labels))
            if self.private:
                self.private.cleanup()
        if errors:
            raise AssertionError("node-cache cleanup failed: " + "; ".join(str(e) for e in errors))


class GrantWatch:
    """Observe every grant from a collection list RV; a watch gap fails the test."""
    def __init__(self, content_uid: str, limit: int):
        listing = client.CustomObjectsApi().list_cluster_custom_object(
            snap.GROUP, snap.VERSION, CACHES, _request_timeout=REQUEST_TIMEOUT)
        self.rv = listing["metadata"]["resourceVersion"]
        self.uid, self.limit = content_uid, limit
        self.current: dict[str, dict] = {}
        self.granted: set[str] = set()
        self.completed: set[str] = set()
        self.filling: set[str] = set()
        self.waiters: set[str] = set()
        self.errors: list[Exception] = []
        self.lock = threading.Lock()
        self.stopped = threading.Event()
        self.watch = watch.Watch()
        for obj in listing["items"]:
            self.accept("ADDED", obj)
        self.thread = threading.Thread(target=self.run, daemon=True)

    def accept(self, kind: str, obj: dict) -> None:
        with self.lock:
            key = obj["metadata"]["uid"]
            if kind == "DELETED":
                self.current.pop(key, None)
            else:
                name = obj["metadata"]["name"]
                for old in [k for k, v in self.current.items() if v["name"] == name and k != key]:
                    del self.current[old]
                row = row_for(obj, self.uid)
                source = obj.get("spec", {}).get("source")
                self.current[key] = {"name": name, "source": source, "selected": selected(obj, self.uid), "waiting": selected(obj, self.uid) and (row is None or row.get("state") == "Pending")}
                if source and source.get("contentUID") == self.uid:
                    self.granted.add(name)
                if selected(obj, self.uid) and row and row.get("state") == "Ready":
                    self.completed.add(name)
                if row and row.get("state") == "Filling":
                    self.filling.add(name)
            sources = [v for v in self.current.values() if v["source"] and v["source"].get("from") == "Store"]
            if len(sources) > self.limit:
                raise AssertionError(f"observed {len(sources)} simultaneous Store grants, limit {self.limit}")
            if sources:
                self.waiters.update(v["name"] for v in self.current.values() if v["waiting"] and not v["source"])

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

    def evidence(self) -> tuple[set[str], set[str], set[str], set[str]]:
        if self.errors:
            raise self.errors[0]
        with self.lock:
            return tuple(set(v) for v in (self.granted, self.completed, self.waiters, self.filling))

    def __exit__(self, kind, primary, traceback):
        self.stopped.set()
        self.watch.stop()
        self.thread.join(25)
        error = AssertionError("node-cache watch did not stop") if self.thread.is_alive() else (self.errors[0] if self.errors else None)
        if error:
            if primary is None:
                raise error
            primary.add_note(f"node-cache watch also failed: {error}")
