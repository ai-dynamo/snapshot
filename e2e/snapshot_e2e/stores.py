# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Helpers for SnapshotStore objects and the directories on the claims they name."""

from __future__ import annotations

import json
import os
import shlex
import time
from typing import Any

from kubernetes import client
from kubernetes.client import ApiException

from snapshot_e2e import k8s
from snapshot_e2e import lifecycle
from snapshot_e2e import workloads
from snapshot_e2e.infra import setup


SNAPSHOTSTORES = "snapshotstores"
CLAIMS_DIRECTORY = ".claims"
ORIGIN_MARKER = ".origin"
RETAINED_MARKER = ".retained"
ORIGIN_VERSION = 1
# How often the operator scans the stores. The E2E install sets it.
SWEEP_INTERVAL_SECONDS = 5


def store_body(name: str, spec: dict[str, Any]) -> dict[str, Any]:
    return {
        "apiVersion": f"{lifecycle.GROUP}/{lifecycle.VERSION}",
        "kind": "SnapshotStore",
        "metadata": {"name": name},
        "spec": spec,
    }


def pvc_store(
    name: str,
    *,
    claim: str,
    sub_path: str = "",
    reclaim_policy: str | None = None,
    allowed_namespaces: list[str] | None = None,
) -> dict[str, Any]:
    pvc: dict[str, Any] = {"claimName": claim}
    if sub_path:
        pvc["subPath"] = sub_path
    spec: dict[str, Any] = {"pvc": pvc}
    if reclaim_policy:
        spec["reclaimPolicy"] = reclaim_policy
    if allowed_namespaces is not None:
        spec["allowedNamespaces"] = {"from": "List", "names": allowed_namespaces}
    return store_body(name, spec)


def s3_store(
    name: str,
    *,
    endpoint: str,
    region: str,
    bucket: str,
    prefix: str = "",
    secret: str | None = None,
    secret_key: str | None = None,
    addressing: str = "path",
    ca_bundle_config_map: str | None = None,
    reclaim_policy: str | None = None,
) -> dict[str, Any]:
    s3: dict[str, Any] = {
        "endpoint": endpoint,
        "region": region,
        "bucket": bucket,
        "addressing": addressing,
        "allowHTTP": endpoint.startswith("http://"),
    }
    if prefix:
        s3["prefix"] = prefix
    if secret:
        s3["credentialsSecretRef"] = {"name": secret}
        if secret_key:
            s3["credentialsSecretRef"]["key"] = secret_key
    if ca_bundle_config_map:
        s3["caBundleConfigMapRef"] = {"name": ca_bundle_config_map}
    spec: dict[str, Any] = {"s3": s3}
    if reclaim_policy:
        spec["reclaimPolicy"] = reclaim_policy
    return store_body(name, spec)


def create_store(body: dict[str, Any]) -> dict[str, Any]:
    return client.CustomObjectsApi().create_cluster_custom_object(
        lifecycle.GROUP, lifecycle.VERSION, SNAPSHOTSTORES, body
    )


def get_store(name: str) -> dict[str, Any] | None:
    try:
        return lifecycle.get_custom_object(
            client.CustomObjectsApi(), None, name, SNAPSHOTSTORES
        )
    except ApiException as exc:
        if exc.status == 404:
            return None
        raise


def delete_store(name: str) -> None:
    try:
        client.CustomObjectsApi().delete_cluster_custom_object(
            lifecycle.GROUP, lifecycle.VERSION, SNAPSHOTSTORES, name
        )
    except ApiException as exc:
        if exc.status != 404:
            raise


def patch_store_spec(name: str, spec: dict[str, Any]) -> None:
    client.CustomObjectsApi().patch_cluster_custom_object(
        lifecycle.GROUP, lifecycle.VERSION, SNAPSHOTSTORES, name, {"spec": spec}
    )


def ready_condition(store: dict[str, Any]) -> dict[str, Any] | None:
    return lifecycle.condition(store, "Ready")


def wait_for_store_ready(name: str, timeout: int = 120) -> dict[str, Any]:
    def check() -> dict[str, Any] | None:
        store = get_store(name)
        ready = ready_condition(store) if store else None
        if ready and ready.get("status") == "True" and store["status"].get("storeID"):
            return store
        return None

    return lifecycle.wait_for(
        f"SnapshotStore {name} Ready=True",
        check,
        timeout,
        detail=lambda: f"conditions={(get_store(name) or {}).get('status', {}).get('conditions')}",
    )


def wait_for_store_reason(name: str, reason: str, timeout: int = 120) -> dict[str, Any]:
    """Waits for Ready=False with the reason on the store."""

    def check() -> dict[str, Any] | None:
        store = get_store(name)
        ready = ready_condition(store) if store else None
        if ready and ready.get("status") == "False" and ready.get("reason") == reason:
            return store
        return None

    return lifecycle.wait_for(
        f"SnapshotStore {name} Ready=False/{reason}",
        check,
        timeout,
        detail=lambda: f"conditions={(get_store(name) or {}).get('status', {}).get('conditions')}",
    )


def wait_for_store_gone(name: str, timeout: int = 180) -> None:
    lifecycle.wait_for(
        f"SnapshotStore {name} deleted",
        lambda: True if get_store(name) is None else None,
        timeout,
        detail=lambda: f"conditions={(get_store(name) or {}).get('status', {}).get('conditions')}",
    )


def wait_for_podsnapshot_reason(
    namespace: str, name: str, reason: str, timeout: int = 120
) -> dict[str, Any]:
    """Waits for Ready=False with the reason on a PodSnapshot that is not bound."""
    api = client.CustomObjectsApi()

    def check() -> dict[str, Any] | None:
        snapshot = lifecycle.get_custom_object(api, namespace, name, lifecycle.PODSNAPSHOTS)
        ready = lifecycle.condition(snapshot, "Ready")
        if ready and ready.get("status") == "False" and ready.get("reason") == reason:
            return snapshot
        return None

    return lifecycle.wait_for(
        f"PodSnapshot {namespace}/{name} Ready=False/{reason}",
        check,
        timeout,
        detail=lambda: "conditions="
        + str(
            lifecycle.get_custom_object(api, namespace, name, lifecycle.PODSNAPSHOTS)
            .get("status", {})
            .get("conditions")
        ),
    )


def content_binding(content: dict[str, Any]) -> dict[str, Any]:
    """The store a PodSnapshotContent is bound to, from its spec."""
    binding = content["spec"].get("storage")
    assert binding, f"{content['metadata']['name']} records no store"
    return binding


def object_events(kind: str, name: str, reason: str) -> list[client.CoreV1Event]:
    """Events of one object in any namespace; a cluster-scoped object's are in default."""
    selector = f"involvedObject.kind={kind},involvedObject.name={name},reason={reason}"
    return client.CoreV1Api().list_event_for_all_namespaces(field_selector=selector).items


def wait_for_object_event(kind: str, name: str, reason: str, timeout: int = 120) -> None:
    lifecycle.wait_for(
        f"{kind} {name} event {reason}",
        lambda: True if object_events(kind, name, reason) else None,
        timeout,
    )


def cluster_id() -> str:
    """The identity the operator writes into `.origin`: the UID of kube-system."""
    return k8s.read_namespace("kube-system").metadata.uid


def origin_record(cluster: str, namespace: str = "e2e", name: str = "e2e") -> str:
    return json.dumps(
        {
            "version": ORIGIN_VERSION,
            "clusterID": cluster,
            "time": "2026-01-01T00:00:00Z",
            "namespace": namespace,
            "name": name,
        }
    )


def store_directory(config: k8s.E2EConfig, pvc: dict[str, Any]) -> str:
    """The directory of a PVC store in the agent's container."""
    claim = pvc["claimName"]
    mount = (
        lifecycle.AGENT_CHECKPOINT_DIR
        if claim == config.pvc_name
        else f"{lifecycle.AGENT_CHECKPOINT_DIR}/{CLAIMS_DIRECTORY}/{claim}"
    )
    sub_path = pvc.get("subPath", "")
    return f"{mount}/{sub_path}" if sub_path else mount


def artifact_root(config: k8s.E2EConfig, pvc: dict[str, Any], content_uid: str) -> str:
    return f"{store_directory(config, pvc)}/artifacts/{content_uid}"


def agent_exec(config: k8s.E2EConfig, node: str, command: str) -> str:
    return k8s.exec_command(
        config.namespace,
        lifecycle.checkpoint_agent_pod(config, node),
        command,
        container=lifecycle.AGENT_CONTAINER,
    )


def path_exists(config: k8s.E2EConfig, node: str, path: str) -> bool:
    """Says whether the path exists. Any answer but present or absent raises."""
    output = k8s.exec_payload(
        config.namespace,
        lifecycle.checkpoint_agent_pod(config, node),
        f"if test -e {shlex.quote(path)}; then echo present; else echo absent; fi",
        container=lifecycle.AGENT_CONTAINER,
    ).strip()
    if output not in ("present", "absent"):
        raise AssertionError(f"cannot tell whether {path} exists: {output!r}")
    return output == "present"


def read_file(config: k8s.E2EConfig, node: str, path: str) -> str:
    # The exec client turns output that is a whole JSON document into a Python dict, so the file
    # is read behind the payload marker, which keeps the text as it is.
    return k8s.exec_payload(
        config.namespace,
        lifecycle.checkpoint_agent_pod(config, node),
        f"cat {shlex.quote(path)}",
        container=lifecycle.AGENT_CONTAINER,
    )


def write_command(path: str, text: str) -> list[str]:
    script = 'mkdir -p "$(dirname "$1")" && printf "%s" "$2" > "$1"'
    return ["/bin/sh", "-c", script, "write", path, text]


def write_file(config: k8s.E2EConfig, node: str, path: str, text: str) -> None:
    """Writes the file and raises when the command exits with a failure."""
    k8s.exec_argv(
        config.namespace,
        lifecycle.checkpoint_agent_pod(config, node),
        write_command(path, text),
        container=lifecycle.AGENT_CONTAINER,
    )


def remove_tree(config: k8s.E2EConfig, node: str, path: str) -> None:
    agent_exec(config, node, f"rm -rf {shlex.quote(path)}")


def wait_for_path(
    config: k8s.E2EConfig, node: str, path: str, *, present: bool, timeout: int = 180
) -> None:
    state = "present" if present else "absent"
    lifecycle.wait_for(
        f"{path} {state}",
        lambda: True if path_exists(config, node, path) == present else None,
        timeout,
    )


def hold_path(
    config: k8s.E2EConfig, node: str, path: str, *, seconds: int, interval: int = 5
) -> None:
    """Fails when the path disappears within the window."""
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        assert path_exists(config, node, path), f"{path} was removed"
        time.sleep(interval)


def agent_nodes(config: k8s.E2EConfig, *, request_timeout=None) -> list[str]:
    pods = k8s.list_snapshot_pods(config.namespace, config.release, "snapshot-agent",
                                  **({"request_timeout": request_timeout} if request_timeout is not None else {}))
    return sorted({pod.spec.node_name for pod in pods if pod.spec.node_name})


def workload_nodes(config: k8s.E2EConfig, *, request_timeout=None) -> list[str]:
    """The agent nodes that a workload pod can run on.

    A workload pod carries the node selector of `workload_scheduling`, so a node that the selector
    excludes cannot take a restore pod, even when an agent runs on it.
    """
    selector = workloads.workload_scheduling().get("nodeSelector", {})
    label_selector = ",".join(f"{key}={value}" for key, value in selector.items()) or None
    allowed = {
        node.metadata.name
        for node in client.CoreV1Api().list_node(label_selector=label_selector,
                                                   **({"_request_timeout": request_timeout} if request_timeout is not None else {})).items
    }
    return [name for name in agent_nodes(config, **({"request_timeout": request_timeout} if request_timeout is not None else {})) if name in allowed]


def helm_set_values_command(
    config: k8s.E2EConfig,
    assignments: list[str],
    *,
    chart: str | None = None,
    chart_version: str | None = None,
    reset_then_reuse_values: bool = False,
    string_assignments: list[str] | None = None,
) -> list[str]:
    """The upgrade command: the given chart, else the chart that setup installed."""
    if chart is None:
        recorded = setup.installed_chart(config.namespace, config.release, config.kubeconfig)
        if recorded:
            chart, chart_version = recorded
        else:
            chart = os.environ.get("SNAPSHOT_E2E_CHART_REF") or setup.DEFAULT_CHART
            chart_version = os.environ.get("SNAPSHOT_E2E_CHART_VERSION") or None
    command = [
        "helm",
        "upgrade",
        config.release,
        chart,
        "--namespace",
        config.namespace,
        "--reset-then-reuse-values" if reset_then_reuse_values else "--reuse-values",
        "--timeout",
        os.environ.get("SNAPSHOT_E2E_HELM_TIMEOUT", setup.DEFAULT_HELM_TIMEOUT),
    ]
    if chart_version:
        command += ["--version", chart_version]
    for assignment in assignments:
        command += ["--set", assignment]
    for assignment in string_assignments or []:
        command += ["--set-string", assignment]
    return command


def helm_set_values(
    config: k8s.E2EConfig,
    assignments: list[str],
    *,
    chart: str | None = None,
    chart_version: str | None = None,
    reset_then_reuse_values: bool = False,
    string_assignments: list[str] | None = None,
) -> None:
    """Changes chart values of the installed release and keeps all others."""
    command = helm_set_values_command(
        config, assignments, chart=chart, chart_version=chart_version,
        reset_then_reuse_values=reset_then_reuse_values, string_assignments=string_assignments,
    )
    env = os.environ.copy()
    if config.kubeconfig:
        env["KUBECONFIG"] = config.kubeconfig
    setup.run(command, env=env)


def wait_for_operator_rollout(config: k8s.E2EConfig, timeout: int = 180, *, request_timeout=None) -> None:
    selector = k8s.snapshot_selector(config.release, "operator")

    def rolled_out() -> bool | None:
        deployments = client.AppsV1Api().list_namespaced_deployment(
            config.namespace, label_selector=selector,
            **({"_request_timeout": request_timeout} if request_timeout is not None else {})
        ).items
        pods = client.CoreV1Api().list_namespaced_pod(
            config.namespace, label_selector=selector,
            **({"_request_timeout": request_timeout} if request_timeout is not None else {})
        ).items
        if len(deployments) != 1:
            return None
        deployment = deployments[0]
        desired = deployment.spec.replicas or 1
        status = deployment.status
        if (
            (status.observed_generation or 0) >= (deployment.metadata.generation or 0)
            and (status.updated_replicas or 0) >= desired
            and (status.available_replicas or 0) >= desired
            and len(pods) == desired
        ):
            return True
        return None

    lifecycle.wait_for("the operator rollout", rolled_out, timeout)


S3_STORE_LABEL = "app.kubernetes.io/name=snapshot-s3"
S3_STORE_CONTAINER = "store"
MINIO_CLIENT = "/opt/bitnami/minio-client/bin/mc"
# The login of the store is in its environment, so no secret passes through the test.
MINIO_ALIAS = (
    f'{MINIO_CLIENT} alias set e2e "http://127.0.0.1:${{MINIO_API_PORT_NUMBER}}" '
    '"$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null'
)


def s3_store_pod(config: k8s.E2EConfig, *, request_timeout=None) -> str:
    pods = client.CoreV1Api().list_namespaced_pod(
        config.namespace, label_selector=S3_STORE_LABEL,
        **({"_request_timeout": request_timeout} if request_timeout is not None else {})
    ).items
    for pod in pods:
        if pod.status.phase == "Running":
            return pod.metadata.name
    raise LookupError(f"no running S3 store pod in {config.namespace}")


def s3_store_exec(config: k8s.E2EConfig, script: str, *args: str, request_timeout=None) -> str:
    """Runs a shell script in the S3 store pod, with the alias `e2e` for its client set.

    The arguments are $1, $2 and so on, so a value never becomes part of the script.
    """
    return k8s.exec_argv(
        config.namespace,
        s3_store_pod(config, **({"request_timeout": request_timeout} if request_timeout is not None else {})),
        ["/bin/sh", "-c", f"set -e; {MINIO_ALIAS}; {script}", "sh", *args],
        container=S3_STORE_CONTAINER,
    )


def create_s3_account(config: k8s.E2EConfig, bucket: str, user: str, password: str) -> None:
    """Creates a bucket and a user of its own, with read and write access to all buckets."""
    s3_store_exec(
        config,
        f'{MINIO_CLIENT} mb --ignore-existing "e2e/$1" >/dev/null; '
        f'{MINIO_CLIENT} admin user add e2e "$2" "$3" >/dev/null; '
        f'{MINIO_CLIENT} admin policy attach e2e readwrite --user "$2" >/dev/null',
        bucket,
        user,
        password,
    )


def remove_s3_account(config: k8s.E2EConfig, user: str) -> None:
    s3_store_exec(config, f'{MINIO_CLIENT} admin user rm e2e "$1" >/dev/null || true', user)


def s3_objects(config: k8s.E2EConfig, bucket: str, prefix: str, *, request_timeout=None) -> list[str]:
    """The keys below the prefix of a bucket of the S3 store."""
    output = s3_store_exec(
        config, f'{MINIO_CLIENT} ls --recursive "e2e/$1/$2" 2>/dev/null || true', bucket, prefix,
        **({"request_timeout": request_timeout} if request_timeout is not None else {})
    )
    return [line.split()[-1] for line in output.splitlines() if line.strip()]


def wait_for_s3_prefix_empty(
    config: k8s.E2EConfig, bucket: str, prefix: str, *, timeout: int = 120
) -> None:
    lifecycle.wait_for(
        f"no object below {bucket}/{prefix}",
        lambda: True if not s3_objects(config, bucket, prefix) else None,
        timeout,
    )
