# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Kubernetes helpers shared by Snapshot e2e tests."""

from __future__ import annotations

import os
import sys
import time
from dataclasses import dataclass
from typing import Any, Callable, Iterator

from kubernetes import client
from kubernetes import watch
from kubernetes.client import ApiException
from kubernetes.stream import stream
from urllib3.exceptions import ReadTimeoutError
from websocket import WebSocketBadStatusException

from snapshot_e2e.infra.preflight import load_config


SNAPSHOT_LABEL = "app.kubernetes.io/name=snapshot"


def bool_env(name: str) -> bool:
    value = os.environ.get(name, "false")
    if value not in ("", "false", "true"):
        raise ValueError(f"{name} must be true or false")
    return value == "true"


def cpu_only_mode() -> bool:
    return bool_env("SNAPSHOT_E2E_CPU_ONLY")


def require_single_cpu_node() -> None:
    nodes = client.CoreV1Api().list_node().items
    if len(nodes) != 1:
        raise ValueError("CPU-only E2E requires exactly one Kubernetes node")
    node = nodes[0]
    ready = any(
        c.type == "Ready" and c.status == "True" for c in node.status.conditions or []
    )
    if node.spec.unschedulable or not ready:
        raise ValueError("CPU-only E2E requires a ready, schedulable node")
    # CPU workloads declare no tolerations for blocking node taints. A Ready
    # node can still leave every source/restore pod Pending.
    blocking = [
        f"{taint.key}={taint.value or ''}:{taint.effect}"
        for taint in node.spec.taints or []
        if taint.effect in ("NoSchedule", "NoExecute")
    ]
    if blocking:
        raise ValueError(f"CPU-only E2E node has blocking taints: {', '.join(blocking)}")


@dataclass(frozen=True)
class E2EConfig:
    namespace: str
    release: str
    pvc_name: str
    kubeconfig: str | None
    cpu_only: bool = False
    # Set when the install lists a second claim and binds new contents to stores.
    multi_store: bool = False
    extra_pvc_name: str = "snapshot-pvc-extra"
    default_store_name: str = "default"

    @property
    def pvc_access_mode(self) -> str:
        return "ReadWriteOnce" if self.cpu_only else "ReadWriteMany"

    @classmethod
    def from_env(cls) -> "E2EConfig":
        mode = os.environ.get("SNAPSHOT_E2E_MODE", "direct")
        cpu_only = cpu_only_mode()
        if cpu_only and mode != "direct":
            raise ValueError("CPU-only E2E requires direct mode")
        if mode == "vcluster":
            kubeconfig = os.environ.get(
                "SNAPSHOT_E2E_TARGET_KUBECONFIG"
            ) or os.environ.get("KUBECONFIG")
        else:
            kubeconfig = os.environ.get("KUBECONFIG")

        return cls(
            namespace=os.environ.get("SNAPSHOT_E2E_TEST_NAMESPACE", "snapshot-e2e"),
            release=os.environ.get("SNAPSHOT_E2E_SNAPSHOT_RELEASE", "snapshot"),
            pvc_name=os.environ.get("SNAPSHOT_E2E_PVC_NAME", "snapshot-pvc"),
            kubeconfig=kubeconfig,
            cpu_only=cpu_only,
            multi_store=bool_env("SNAPSHOT_E2E_MULTI_STORE"),
            extra_pvc_name=os.environ.get(
                "SNAPSHOT_E2E_EXTRA_PVC_NAME", "snapshot-pvc-extra"
            ),
            default_store_name=os.environ.get("SNAPSHOT_E2E_DEFAULT_STORE_NAME", "default"),
        )


def configure(config: E2EConfig) -> None:
    load_config(config.kubeconfig, None)
    if config.cpu_only:
        require_single_cpu_node()


def read_namespace(name: str) -> client.V1Namespace:
    return client.CoreV1Api().read_namespace(name)


def read_pvc(namespace: str, name: str) -> client.V1PersistentVolumeClaim:
    return client.CoreV1Api().read_namespaced_persistent_volume_claim(name, namespace)


def read_storage_class(name: str) -> client.V1StorageClass:
    return client.StorageV1Api().read_storage_class(name)


def read_crd(name: str) -> client.V1CustomResourceDefinition:
    return client.ApiextensionsV1Api().read_custom_resource_definition(name)


def read_node(name: str) -> client.V1Node:
    return client.CoreV1Api().read_node(name)


def list_events(
    namespace: str,
    *,
    field_selector: dict[str, str] | None = None,
) -> list[client.CoreV1Event]:
    kwargs: dict[str, Any] = {}
    if field_selector:
        kwargs["field_selector"] = ",".join(
            f"{key}={value}" for key, value in sorted(field_selector.items())
        )
    return client.CoreV1Api().list_namespaced_event(namespace, **kwargs).items


def create_pod(body: dict[str, Any]) -> client.V1Pod:
    return client.CoreV1Api().create_namespaced_pod(
        namespace=body["metadata"]["namespace"],
        body=body,
    )


def apply_configmap(namespace: str, body: dict[str, Any]) -> client.V1ConfigMap:
    """Create the ConfigMap, replacing it in place if it already exists.

    A prior run in the same namespace (a local re-run, a retried CI job) can
    leave a stale ConfigMap with the same name; replace rather than error, so
    the test always deploys against the current app.py.
    """
    api = client.CoreV1Api()
    name = body["metadata"]["name"]
    try:
        return api.create_namespaced_config_map(namespace=namespace, body=body)
    except ApiException as exc:
        if exc.status != 409:
            raise
        existing = api.read_namespaced_config_map(name=name, namespace=namespace)
        body["metadata"]["resourceVersion"] = existing.metadata.resource_version
        return api.replace_namespaced_config_map(name=name, namespace=namespace, body=body)


def read_pod(namespace: str, name: str) -> client.V1Pod:
    return client.CoreV1Api().read_namespaced_pod(name=name, namespace=namespace)


# JOB_NAME_LABEL is the label the batch/v1 Job controller stamps on every pod
# it creates (batch.kubernetes.io/job-name). A SnapshotJob's source pod name
# is not predictable (the Job controller appends a random suffix to the Job's
# own name), so this is how the source pod is found.
JOB_NAME_LABEL = "batch.kubernetes.io/job-name"


def list_job_pods(namespace: str, job_name: str) -> list[client.V1Pod]:
    return client.CoreV1Api().list_namespaced_pod(
        namespace=namespace,
        label_selector=f"{JOB_NAME_LABEL}={job_name}",
    ).items


def read_job(namespace: str, name: str) -> client.V1Job | None:
    """Reads the source batch/v1 Job, or None if it is gone.

    The Job's own status is what the SnapshotJob completion gate reads
    (`jobComplete`), so it is the first thing to inspect when Completed never
    flips despite a successful capture.
    """
    try:
        return client.BatchV1Api().read_namespaced_job(name=name, namespace=namespace)
    except ApiException as exc:
        if exc.status == 404:
            return None
        raise


def restart_snapshot_operator(
    namespace: str,
    release: str,
    timeout: int = 180,
    *,
    after_rollout: Callable[[], Any] | None = None,
) -> None:
    """Restart the operator and optionally observe a specific reconciliation.

    ``after_rollout`` runs only after the replacement pod is ready. Callers
    that need restart safety must pass the SnapshotJob acknowledgment here,
    rather than relying on rollout completion alone.
    """
    deployments = client.AppsV1Api().list_namespaced_deployment(
        namespace, label_selector=snapshot_selector(release, "operator")
    ).items
    if len(deployments) != 1:
        names = [deployment.metadata.name for deployment in deployments]
        raise AssertionError(f"expected one Snapshot operator deployment, found {names}")
    deployment = deployments[0]
    name = deployment.metadata.name
    client.AppsV1Api().patch_namespaced_deployment(
        name,
        namespace,
        {"spec": {"template": {"metadata": {"annotations": {
            "snapshot-e2e.nvidia.com/restarted-at": str(time.time_ns())
        }}}}},
    )
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        current = client.AppsV1Api().read_namespaced_deployment(name, namespace)
        pods = client.CoreV1Api().list_namespaced_pod(
            namespace, label_selector=snapshot_selector(release, "operator")
        ).items
        desired = current.spec.replicas or 1
        status = current.status
        if (
            (status.observed_generation or 0) >= (current.metadata.generation or 0)
            and (status.updated_replicas or 0) >= desired
            and (status.available_replicas or 0) >= desired
            and (status.replicas or 0) == desired
            and len(pods) == desired
            and all(pod.metadata.deletion_timestamp is None for pod in pods)
        ):
            if after_rollout is not None:
                after_rollout()
            return
        time.sleep(1)
    raise AssertionError(f"Snapshot operator deployment {namespace}/{name} did not roll out")


def snapshot_operator_test_hook_enabled(namespace: str, release: str) -> bool:
    """Return whether the deployment supplies the E2E hook input."""
    deployments = client.AppsV1Api().list_namespaced_deployment(
        namespace, label_selector=snapshot_selector(release, "operator")
    ).items
    if len(deployments) != 1:
        raise AssertionError(f"expected one Snapshot operator deployment, found {len(deployments)}")
    for container in deployments[0].spec.template.spec.containers or []:
        for env in container.env or []:
            if (
                env.name == "SNAPSHOT_E2E_TEST_FAIL_CAPTURE_SOURCE_ANNOTATION"
                and env.value
            ):
                return True
    return False


def create_job(body: dict[str, Any]) -> client.V1Job:
    return client.BatchV1Api().create_namespaced_job(
        namespace=body["metadata"]["namespace"],
        body=body,
    )


def delete_job(namespace: str, name: str) -> bool:
    try:
        client.BatchV1Api().delete_namespaced_job(
            name=name,
            namespace=namespace,
            propagation_policy="Background",
        )
        return True
    except ApiException as exc:
        if exc.status == 404:
            return False
        raise


def delete_pod(namespace: str, name: str) -> bool:
    try:
        client.CoreV1Api().delete_namespaced_pod(name=name, namespace=namespace)
        return True
    except ApiException as exc:
        if exc.status == 404:
            return False
        raise


def watch_pod(
    namespace: str, name: str, resource_version: str, timeout: int
) -> Iterator[dict[str, Any]]:
    """Yield the Pod's watch events after resource_version, for timeout seconds."""
    # timeout_seconds only asks the server to end the watch. The client read
    # timeout also ends it if the connection stalls, so the wait stays bounded.
    try:
        yield from watch.Watch().stream(
            client.CoreV1Api().list_namespaced_pod,
            namespace=namespace,
            field_selector=f"metadata.name={name}",
            resource_version=resource_version,
            timeout_seconds=timeout,
            _request_timeout=timeout + 10,
        )
    except ReadTimeoutError:
        return


def pod_logs(
    namespace: str,
    name: str,
    *,
    tail_lines: int | None = 120,
    container: str | None = None,
) -> str:
    try:
        return client.CoreV1Api().read_namespaced_pod_log(
            name=name,
            namespace=namespace,
            tail_lines=tail_lines,
            container=container,
            _preload_content=True,
        )
    except ApiException as exc:
        return f"<logs unavailable: {api_error_detail(exc)}>"


def exec_command(
    namespace: str,
    pod: str,
    command: str,
    *,
    container: str | None = None,
) -> str:
    """Run a command in a Pod and return what it wrote to stdout and stderr.

    An exec that the API server could not pass on to the node is asked for
    again, EXEC_DIAL_ATTEMPTS times in all. No other failure is repeated,
    because only that one shows that the command did not start.
    """
    # An exec can run while an earlier failure is handled. That failure is
    # then the context of a new one and says nothing about this exec.
    earlier = sys.exception()
    for attempt in range(1, EXEC_DIAL_ATTEMPTS + 1):
        try:
            return stream(
                client.CoreV1Api().connect_get_namespaced_pod_exec,
                pod,
                namespace,
                command=["/bin/bash", "-lc", command],
                container=container,
                stderr=True,
                stdin=False,
                stdout=True,
                tty=False,
            )
        except Exception as exc:
            dial_error = exec_dial_failure(exc, earlier=earlier)
            if dial_error is None or attempt == EXEC_DIAL_ATTEMPTS:
                raise
            print(
                f"[{time.strftime('%H:%M:%S')}] exec in {namespace}/{pod} did not reach "
                f"the node (attempt {attempt} of {EXEC_DIAL_ATTEMPTS}): {dial_error}",
                flush=True,
            )
            time.sleep(EXEC_DIAL_RETRY_SECONDS)
    raise AssertionError("unreachable")


class ExecFailed(RuntimeError):
    """A command in a container ended with a non-zero status."""


def exec_argv(
    namespace: str,
    pod: str,
    argv: list[str],
    *,
    container: str | None = None,
    timeout: int = 60,
) -> str:
    """Runs argv without a shell and raises ExecFailed on a non-zero exit status."""
    channel = stream(
        client.CoreV1Api().connect_get_namespaced_pod_exec,
        pod,
        namespace,
        command=argv,
        container=container,
        stderr=True,
        stdin=False,
        stdout=True,
        tty=False,
        _preload_content=False,
    )
    output = ""
    deadline = time.monotonic() + timeout
    try:
        while channel.is_open() and time.monotonic() < deadline:
            channel.update(timeout=1)
            if channel.peek_stdout():
                output += channel.read_stdout()
            if channel.peek_stderr():
                output += channel.read_stderr()
        if channel.is_open():
            raise ExecFailed(f"{argv!r} in {namespace}/{pod} did not finish in {timeout}s")
        status = channel.returncode
    finally:
        channel.close()
    if status != 0:
        raise ExecFailed(f"{argv!r} in {namespace}/{pod} exited with {status}: {output.strip()}")
    return output


PAYLOAD_MARKER = "e2e-payload-follows"


def exec_payload(
    namespace: str,
    pod: str,
    command: str,
    *,
    container: str | None = None,
) -> str:
    """Exec output with whatever the login shell printed first dropped.

    exec_command merges stderr into the stream, so a container whose profile
    writes anything breaks every caller that parses the result rather than
    matching a substring in it.
    """
    output = exec_command(
        namespace, pod, f"echo {PAYLOAD_MARKER}; {command}", container=container
    )
    _, marker, payload = output.partition(PAYLOAD_MARKER)
    if not marker:
        raise AssertionError(f"exec output carried no payload marker: {output!r}")
    return payload.lstrip("\n")


# How many times in all exec_command asks for an exec that did not reach the
# node, and how long it waits before it asks again.
EXEC_DIAL_ATTEMPTS = 3
EXEC_DIAL_RETRY_SECONDS = 2.0


def exec_dial_failure(
    exc: BaseException, *, earlier: BaseException | None = None
) -> str | None:
    """The API server's dial error, if an exec failed before its command was sent.

    An exec is a connection upgrade that the API server proxies towards the
    node. The proxy answers the handshake with "error dialing backend" when it
    could not open its own connection, and it sends the request only on an open
    connection. So this answer shows that the command did not start, and a
    second exec cannot run it twice.

    Returns None for every other failure: its command may have run. Also None
    when the failure is `earlier`, one that was already being handled before
    this exec started.
    """
    # The client raises a failed exec as an ApiException with status 0. It
    # then fails with an AttributeError while it decodes the body that this
    # exception does not have.
    error = exc.__context__ if isinstance(exc, AttributeError) else exc
    if error is earlier or not isinstance(error, ApiException) or error.status != 0:
        return None
    # The client raises that ApiException while it handles the websocket error
    # of the handshake, which has the status and the body of the answer.
    handshake = error.__cause__ or error.__context__
    if not isinstance(handshake, WebSocketBadStatusException) or handshake.status_code != 500:
        return None
    body = handshake.resp_body
    if not isinstance(body, bytes) or not body.startswith(b"error dialing backend: "):
        return None
    return body.decode(errors="replace").strip()


def snapshot_custom_resource_api_is_accessible(namespace: str) -> None:
    api = client.CustomObjectsApi()
    api.list_namespaced_custom_object(
        group="nvidia.com",
        version="v1alpha1",
        namespace=namespace,
        plural="podsnapshots",
    )
    api.list_cluster_custom_object(
        group="nvidia.com",
        version="v1alpha1",
        plural="podsnapshotcontents",
    )


def list_snapshot_daemonsets(
    namespace: str,
    release: str,
    component: str,
) -> list[client.V1DaemonSet]:
    return client.AppsV1Api().list_namespaced_daemon_set(
        namespace=namespace,
        label_selector=snapshot_selector(release, component),
    ).items


def list_snapshot_pods(
    namespace: str,
    release: str,
    component: str,
) -> list[client.V1Pod]:
    return client.CoreV1Api().list_namespaced_pod(
        namespace=namespace,
        label_selector=snapshot_selector(release, component),
    ).items


def snapshot_selector(release: str, component: str) -> str:
    return ",".join(
        [
            SNAPSHOT_LABEL,
            f"app.kubernetes.io/instance={release}",
            f"app.kubernetes.io/component={component}",
        ]
    )


def pod_containers_ready(pod: client.V1Pod) -> bool:
    statuses = list(pod.status.container_statuses or [])
    return bool(statuses) and all(status.ready for status in statuses)


def pod_readiness_detail(pod: client.V1Pod) -> str:
    statuses = [
        f"{status.name}:{status.ready}"
        for status in pod.status.container_statuses or []
    ]
    return (
        f"{pod.metadata.name} phase={pod.status.phase} "
        f"node={pod.spec.node_name or '<none>'} "
        f"containers={','.join(statuses) or '<none>'}"
    )


def daemonset_ready(daemonset: client.V1DaemonSet) -> bool:
    if not daemonset_observed(daemonset):
        return False
    status = daemonset.status
    desired = status.desired_number_scheduled or 0
    ready = status.number_ready or 0
    updated = status.updated_number_scheduled or 0
    return desired > 0 and ready >= desired and updated >= desired


def daemonset_scheduled(daemonset: client.V1DaemonSet) -> bool:
    if not daemonset_observed(daemonset):
        return False
    status = daemonset.status
    desired = status.desired_number_scheduled or 0
    current = status.current_number_scheduled or 0
    updated = status.updated_number_scheduled or 0
    return desired > 0 and current >= desired and updated >= desired


def daemonset_observed(daemonset: client.V1DaemonSet) -> bool:
    observed = daemonset.status.observed_generation or 0
    generation = daemonset.metadata.generation or 0
    return observed >= generation


def daemonset_readiness_detail(daemonset: client.V1DaemonSet) -> str:
    status = daemonset.status
    desired = status.desired_number_scheduled or 0
    current = status.current_number_scheduled or 0
    ready = status.number_ready or 0
    updated = status.updated_number_scheduled or 0
    available = status.number_available or 0
    selector = daemonset.spec.template.spec.node_selector or {}
    return (
        f"{daemonset.metadata.name} desired={desired} current={current} ready={ready} "
        f"updated={updated} available={available} nodeSelector={selector}"
    )


def api_error_detail(exc: ApiException) -> str:
    return f"status={exc.status}, reason={exc.reason}, body={exc.body}"


def pod_status_writers(pod: client.V1Pod) -> list[str]:
    writers = []
    for entry in pod.metadata.managed_fields or []:
        status = (entry.fields_v1 or {}).get("f:status") or {}
        fields = sorted(key.removeprefix("f:") for key in status)
        if not fields:
            continue
        conditions = sorted(
            key.split('"type":"', 1)[-1].rstrip('"}')
            for key in (status.get("f:conditions") or {})
            if key.startswith("k:")
        )
        writers.append(
            f"{entry.manager} {entry.operation} subresource={entry.subresource} at={entry.time} "
            f"status={fields} conditions={conditions}"
        )
    return writers


def status_sync_errors(namespace: str) -> list[client.CoreV1Event]:
    return [
        event
        for event in list_events(namespace, field_selector={"type": "Warning"})
        if event.reason == "SyncError"
    ]
