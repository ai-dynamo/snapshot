# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Small helpers for Snapshot functional e2e tests."""

from __future__ import annotations

import json
import os
import shlex
import sys
from dataclasses import dataclass
import time
import uuid
from datetime import datetime, timezone
from typing import Any, Callable

import yaml
from kubernetes import client
from kubernetes.client import ApiException

from snapshot_e2e import k8s
from snapshot_e2e.workloads import CHECKPOINT_DIR
from snapshot_e2e.workloads import CHECKPOINT_READY
from snapshot_e2e.workloads import CONTAINER
from snapshot_e2e.workloads import CONTROL_DIR
from snapshot_e2e.workloads import CUDA_HOLD
from snapshot_e2e.workloads import EXIT_REQUEST
from snapshot_e2e.workloads import FILE_TOKEN
from snapshot_e2e.workloads import HOOKS_PORT
from snapshot_e2e.workloads import HOOKS_PORT_NAME
from snapshot_e2e.workloads import HOOKS_RESUME_PATH
from snapshot_e2e.workloads import HOOKS_STATUS_PATH
from snapshot_e2e.workloads import OBSERVATIONS
from snapshot_e2e.workloads import RELEASE_MARKER
from snapshot_e2e.workloads import RESTORE_DONE
from snapshot_e2e.workloads import RESTORE_PROXY
from snapshot_e2e.workloads import RESTORE_TOKEN_ENV
from snapshot_e2e.workloads import SENTINEL_DIR
from snapshot_e2e.workloads import SIGTERM_EXIT
from snapshot_e2e.workloads import SOURCE_READY
from snapshot_e2e.workloads import TestRun
from snapshot_e2e.workloads import add_release_dir
from snapshot_e2e.workloads import multi_restore_pod
from snapshot_e2e.workloads import restore_pod
from snapshot_e2e.workloads import restore_proxy
from snapshot_e2e.workloads import source_pod


GROUP = "nvidia.com"
VERSION = "v1alpha1"
RESTORED_CONDITION = f"{GROUP}/Restored"
RESTORE_RETRY_LIMIT_ANNOTATION = f"{GROUP}/restore-retry-limit"
RESTORE_RETRY_STATUS_ANNOTATION = f"{GROUP}/restore-retry-status"
PODSNAPSHOTS = "podsnapshots"
PODSNAPSHOTCONTENTS = "podsnapshotcontents"
SNAPSHOTJOBS = "snapshotjobs"
PROGRESS_INTERVAL_SECONDS = 30
TERMINAL_POD_PHASES = {"Failed", "Succeeded"}
AGENT_CHECKPOINT_DIR = "/checkpoints"
AGENT_CONTAINER = "agent"
# In the agent container, outside every artifact.
INTACT_IMAGE_DIR = "/tmp"
# /proc in the restored container. Tests point it elsewhere.
PROC_ROOT = "/proc"


class LifecycleTimeoutError(AssertionError, TimeoutError):
    """A lifecycle wait exhausted its budget before the awaited state appeared."""


def _read_restore_pod(namespace, name, *, bounded=False, deadline=None, uid=None):
    options = {"request_timeout": k8s.api_timeout(deadline)} if bounded else {}
    if uid is not None:
        options["expected_uid"] = uid
    return k8s.read_pod(namespace, name, **options)


def wait_for_pod_deleted(namespace: str, name: str, timeout: int = 180, *, bounded=False, deadline=None) -> None:
    def gone() -> bool | None:
        try:
            _read_restore_pod(namespace, name, bounded=bounded, deadline=deadline)
        except ApiException as exc:
            if exc.status == 404:
                return True
            raise
        return None

    def detail() -> str:
        try:
            pod = _read_restore_pod(namespace, name, bounded=bounded, deadline=deadline)
        except ApiException as exc:
            return f"api_error={k8s.api_error_detail(exc)}"
        return f"phase={pod.status.phase} node={pod.spec.node_name or '<none>'}"

    wait_for(f"pod {namespace}/{name} deleted", gone, time_left(deadline, timeout, "Pod wait"), detail=detail)


def create_podsnapshot(
    namespace: str,
    name: str,
    pod_name: str,
    pod_uid: str,
    container: str = CONTAINER,
    *,
    containers: list[dict[str, Any]] | None = None,
    retry_limit: int | None = None,
    store_name: str | None = None,
) -> dict[str, Any]:
    body = {
        "apiVersion": f"{GROUP}/{VERSION}",
        "kind": "PodSnapshot",
        "metadata": {"name": name, "namespace": namespace},
        "spec": {
            "source": {
                "podRef": {
                    "name": pod_name,
                    "uid": pod_uid,
                    "containers": [container],
                }
            }
        },
    }
    if containers is not None:
        body["spec"]["containers"] = containers
    if retry_limit is not None:
        body["spec"]["checkpointRetryLimit"] = retry_limit
    if store_name:
        body["spec"]["snapshotStoreName"] = store_name
    return client.CustomObjectsApi().create_namespaced_custom_object(
        GROUP,
        VERSION,
        namespace,
        PODSNAPSHOTS,
        body,
    )


def delete_podsnapshot(namespace: str, name: str) -> None:
    try:
        client.CustomObjectsApi().delete_namespaced_custom_object(
            GROUP, VERSION, namespace, PODSNAPSHOTS, name
        )
    except ApiException as exc:
        if exc.status != 404:
            raise


def delete_podsnapshotcontent(name: str) -> None:
    try:
        client.CustomObjectsApi().delete_cluster_custom_object(
            GROUP, VERSION, PODSNAPSHOTCONTENTS, name
        )
    except ApiException as exc:
        if exc.status != 404:
            raise


def wait_for_custom_object_deleted(
    namespace: str | None,
    name: str,
    plural: str,
    timeout: int = 180,
) -> None:
    api = client.CustomObjectsApi()

    def gone() -> bool | None:
        try:
            get_custom_object(api, namespace, name, plural)
        except ApiException as exc:
            if exc.status == 404:
                return True
            raise
        return None

    wait_for(f"{plural}/{name} deleted", gone, timeout)


def create_snapshotjob(
    namespace: str,
    name: str,
    pod_template: dict[str, Any],
    *,
    target_containers: list[str] | None = None,
    active_deadline_seconds: int | None = None,
    non_target_artifacts: dict[str, Any] | None = None,
    containers: list[dict[str, Any]] | None = None,
    retry_limit: int | None = None,
) -> dict[str, Any]:
    spec: dict[str, Any] = {
        "podTemplate": pod_template,
        "podSnapshotTemplate": {"targetContainers": target_containers or [CONTAINER]},
    }
    if containers is not None:
        spec["podSnapshotTemplate"]["containers"] = containers
    if retry_limit is not None:
        spec["podSnapshotTemplate"]["checkpointRetryLimit"] = retry_limit
    if active_deadline_seconds is not None:
        spec["activeDeadlineSeconds"] = active_deadline_seconds
    if non_target_artifacts is not None:
        spec["nonTargetArtifacts"] = non_target_artifacts
    body = {
        "apiVersion": f"{GROUP}/{VERSION}",
        "kind": "SnapshotJob",
        "metadata": {"name": name, "namespace": namespace},
        "spec": spec,
    }
    return client.CustomObjectsApi().create_namespaced_custom_object(
        GROUP,
        VERSION,
        namespace,
        SNAPSHOTJOBS,
        body,
    )


def wait_for_job_source_pod(namespace: str, job_name: str, timeout: int = 300) -> client.V1Pod:
    """Waits for the batch/v1 Job's pod to exist and returns it, by name unknown
    in advance (the Job controller appends a random suffix to job_name).
    """

    def found() -> client.V1Pod | None:
        pods = k8s.list_job_pods(namespace, job_name)
        return pods[0] if pods else None

    def detail() -> str:
        return f"pods={[p.metadata.name for p in k8s.list_job_pods(namespace, job_name)]}"

    return wait_for(f"pod for Job {namespace}/{job_name}", found, timeout, detail=detail)


def wait_for_container_running(
    namespace: str,
    name: str,
    container: str = CONTAINER,
    timeout: int = 600,
) -> client.V1Pod:
    """Wait for one container to be Running without requiring pod readiness."""

    def running() -> client.V1Pod | None:
        pod = k8s.read_pod(namespace, name)
        for status in pod.status.container_statuses or []:
            if status.name != container:
                continue
            if status.state and status.state.running:
                return pod
            if status.state and status.state.terminated:
                raise AssertionError(
                    f"pod {namespace}/{name} container {container} terminated "
                    f"with exit code {status.state.terminated.exit_code}"
                )
        if pod.status.phase in TERMINAL_POD_PHASES:
            raise AssertionError(
                f"pod {namespace}/{name} reached phase {pod.status.phase} before "
                f"container {container} became Running"
            )
        return None

    def detail() -> str:
        try:
            pod = k8s.read_pod(namespace, name)
        except ApiException as exc:
            return f"api_error={k8s.api_error_detail(exc)}"
        statuses = [
            f"{status.name}:{'running' if status.state and status.state.running else 'not-running'}"
            for status in pod.status.container_statuses or []
        ]
        return f"phase={pod.status.phase} containers={statuses}"

    return wait_for(
        f"pod {namespace}/{name} container {container} Running",
        running,
        timeout,
        detail=detail,
    )


def wait_for_pod_ready(namespace: str, name: str, timeout: int = 600, *, bounded=False, deadline=None, uid=None) -> client.V1Pod:
    def ready() -> client.V1Pod | None:
        pod = _read_restore_pod(namespace, name, bounded=bounded, deadline=deadline, uid=uid)
        if k8s.pod_containers_ready(pod):
            return pod
        if pod.status.phase in TERMINAL_POD_PHASES:
            raise AssertionError(
                f"pod {namespace}/{name} reached phase {pod.status.phase} before Ready"
            )
        return None

    def detail() -> str:
        try:
            pod = _read_restore_pod(namespace, name, bounded=bounded, deadline=deadline, uid=uid)
        except ApiException as exc:
            return f"api_error={k8s.api_error_detail(exc)}"
        return k8s.pod_readiness_detail(pod)

    return wait_for(f"pod {namespace}/{name} Ready", ready, time_left(deadline, timeout, "Pod wait"), detail=detail)


def container_exit_code(pod: Any, container: str) -> int | None:
    """The container's exit code, or None while it has not ended."""
    for status in (pod.status and pod.status.container_statuses) or []:
        if status.name == container and status.state and status.state.terminated:
            return status.state.terminated.exit_code
    return None


def wait_for_container_exit(
    namespace: str, name: str, container: str = CONTAINER, timeout: int = 120
) -> int:
    """Wait for a container to end, and return its exit code."""

    def exited() -> int | None:
        return container_exit_code(k8s.read_pod(namespace, name), container)

    return wait_for(
        f"container {container} of pod {namespace}/{name} to exit",
        exited,
        timeout,
        poll_interval=2,
    )


def delete_pod_and_wait_for_exit(
    namespace: str, name: str, container: str = CONTAINER, timeout: int = 120
) -> int:
    """Delete a Pod, and return the exit code its container ended with.

    The Pod is removed soon after its containers stop, so polling can miss the
    final status. kubelet posts that status before it removes the Pod, so a
    watch started before the delete sees it.
    """
    resource_version = k8s.read_pod(namespace, name).metadata.resource_version
    k8s.delete_pod(namespace, name)
    seen = "no events"
    for event in k8s.watch_pod(namespace, name, resource_version, timeout):
        pod = event["object"]
        code = container_exit_code(pod, container)
        if code is not None:
            return code
        seen = f"last event {event['type']}, phase={pod.status.phase if pod.status else None}"
        if event["type"] == "DELETED":
            break
    raise AssertionError(
        f"pod {namespace}/{name} went away or timed out without an exit code "
        f"for container {container} ({seen})"
    )


def file_present(
    namespace: str,
    pod: str,
    path: str,
    *,
    container: str = CONTAINER,
) -> bool:
    # Require a stdout marker because exec does not expose remote exit status,
    # and look for it rather than match on it: exec returns stderr too, and a
    # login shell is free to write to it.
    marker = "__snapshot_e2e_file_present__"
    command = f"[[ -f {shlex.quote(path)} ]] && printf '%s' {shlex.quote(marker)}"
    return marker in k8s.exec_command(namespace, pod, command, container=container)


def wait_for_file(
    namespace: str,
    pod: str,
    path: str,
    timeout: int = 180,
    *,
    container: str = CONTAINER,
) -> None:
    last_error: str | None = None

    def exists() -> bool | None:
        nonlocal last_error
        try:
            present = file_present(namespace, pod, path, container=container)
            last_error = None
            return True if present else None
        except Exception as exc:
            last_error = f"{type(exc).__name__}: {exc}"
            return None

    def detail() -> str:
        return f"last_error={last_error}" if last_error else "file not observed yet"

    wait_for(f"{namespace}/{pod}:{path}", exists, timeout, detail=detail)


def _parse_outcome_marker(output: str, marker: str) -> tuple[str, str] | None:
    """Return (kind, body) for the last outcome marker in exec output.

    exec_command runs a login shell with stderr merged, so anything the
    container's profile prints lands before the marker; only the text from the
    last marker onwards is the sentinel.
    """
    marker_at = output.rfind(marker)
    if marker_at < 0:
        return None
    tail = output[marker_at:]
    body = tail.split("\n", 1)[1] if "\n" in tail else ""
    for kind in ("error", "ready"):
        if tail.startswith(f"{marker}:{kind}"):
            return kind, body
    return None


def wait_for_restore_outcome(
    namespace: str,
    pod: str,
    *,
    ready_file: str,
    error_file: str,
    timeout: int,
) -> str:
    """Waits for the restored program's success sentinel, failing fast on its
    error sentinel. Returns the ready file's content.

    The restored process writes one of the two files; anything else it prints
    goes to the source container's stdout, which no longer exists. Polling for
    the ready file alone turns every post-restore exception into a timeout.
    """
    marker = "__snapshot_e2e_outcome__"
    last_error: str | None = None

    def outcome() -> str | None:
        nonlocal last_error
        try:
            output = k8s.exec_command(
                namespace,
                pod,
                f"if [[ -f {shlex.quote(error_file)} ]]; then printf '%s:error\\n' {shlex.quote(marker)}; "
                f"cat {shlex.quote(error_file)}; "
                f"elif [[ -f {shlex.quote(ready_file)} ]]; then printf '%s:ready\\n' {shlex.quote(marker)}; "
                f"cat {shlex.quote(ready_file)}; fi",
            )
            last_error = None
        except Exception as exc:
            last_error = f"{type(exc).__name__}: {exc}"
            return None
        parsed = _parse_outcome_marker(output, marker)
        if parsed is None:
            return None
        kind, body = parsed
        if kind == "error":
            raise AssertionError(
                f"restored program in {namespace}/{pod} failed after restore "
                f"({error_file}):\n{body}"
            )
        return body

    def detail() -> str:
        return f"last_error={last_error}" if last_error else "neither sentinel observed yet"

    return wait_for(
        f"{namespace}/{pod} restore outcome ({ready_file} or {error_file})",
        outcome,
        timeout,
        detail=detail,
    )


def wait_for_restore_traffic_ready(
    namespace: str,
    pod_name: str,
    *,
    ready_file: str | None,
    error_file: str | None,
    timeout: int,
    on_restore_succeeded: Callable[[], None] | None = None,
    on_traffic_ready: Callable[[], None] | None = None,
    poll_interval: float = 1.0,
) -> tuple[client.V1Pod, str]:
    """Observes restore completion and traffic readiness in one tight loop.

    Waiting for the pod condition and then starting a separate sentinel wait
    can add two independent polling delays to the reported duration. This
    waiter records each boundary the first time it is seen, still requires
    both success signals, and fails fast on either restore or workload errors.

    The sentinel exec starts only after ``nvidia.com/Restored`` reports
    ``RestoreSucceeded``. The agent restores the checkpointed process tree
    into the placeholder's PID namespace with its original PIDs, and an exec
    session in that namespace during the restore could occupy one of them.
    The poll interval bounds the delay this adds to the traffic boundary.

    Without a ready_file, the restored Pod's readiness is the traffic signal
    and the returned text is empty.
    """
    marker = "__snapshot_e2e_outcome__"
    restored_pod: client.V1Pod | None = None
    ready_text: str | None = None
    last_exec_error: str | None = None

    def check() -> tuple[client.V1Pod, str] | None:
        nonlocal restored_pod, ready_text, last_exec_error
        pod = k8s.read_pod(namespace, pod_name)
        if pod.status.phase in TERMINAL_POD_PHASES:
            raise AssertionError(
                f"pod {namespace}/{pod_name} reached phase {pod.status.phase} "
                "before restore and traffic readiness"
            )
        restored = pod_condition(pod, "nvidia.com/Restored")
        if restored and restored.status == "True" and restored.reason == "RestoreSucceeded":
            if restored_pod is None and on_restore_succeeded is not None:
                on_restore_succeeded()
            restored_pod = pod
        else:
            terminal_reasons = {
                "RestoreSucceeded",
                "RestorePartiallySucceeded",
                "RestoreFailed",
            }
            if restored and restored.reason in terminal_reasons:
                raise AssertionError(
                    f"restore reached unexpected terminal condition for "
                    f"{namespace}/{pod_name}: {restored.reason}: {restored.message}"
                )

        if restored_pod is not None and ready_text is None and ready_file is None:
            if k8s.pod_containers_ready(pod):
                ready_text = ""
                if on_traffic_ready is not None:
                    on_traffic_ready()
        elif restored_pod is not None and ready_text is None:
            try:
                output = k8s.exec_command(
                    namespace,
                    pod_name,
                    f"if [[ -f {shlex.quote(error_file)} ]]; then printf '%s:error\\n' {shlex.quote(marker)}; "
                    f"cat {shlex.quote(error_file)}; "
                    f"elif [[ -f {shlex.quote(ready_file)} ]]; then printf '%s:ready\\n' {shlex.quote(marker)}; "
                    f"cat {shlex.quote(ready_file)}; fi",
                )
                last_exec_error = None
            except Exception as exc:  # transient while the restored process settles
                last_exec_error = f"{type(exc).__name__}: {exc}"
            else:
                parsed = _parse_outcome_marker(output, marker)
                if parsed is not None:
                    kind, body = parsed
                    if kind == "error":
                        raise AssertionError(
                            f"restored program in {namespace}/{pod_name} failed after "
                            f"restore ({error_file}):\n{body}"
                        )
                    ready_text = body
                    if on_traffic_ready is not None:
                        on_traffic_ready()

        if restored_pod is not None and ready_text is not None:
            return restored_pod, ready_text
        return None

    def detail() -> str:
        try:
            pod = k8s.read_pod(namespace, pod_name)
            restored = pod_condition(pod, "nvidia.com/Restored")
            condition_detail = condition_summary(restored)
        except ApiException as exc:
            condition_detail = f"api_error={k8s.api_error_detail(exc)}"
        sentinel = "ready" if ready_text is not None else "not ready"
        exec_detail = f" last_exec_error={last_exec_error}" if last_exec_error else ""
        return f"nvidia.com/Restored={condition_detail} sentinel={sentinel}{exec_detail}"

    return wait_for(
        f"restore and traffic readiness on {namespace}/{pod_name}",
        check,
        timeout,
        detail=detail,
        poll_interval=poll_interval,
    )


def matching_observation_count(
    namespace: str,
    pod: str,
    token: str,
    *,
    gpu: bool,
) -> int:
    expected_gpu = token if gpu else "disabled"
    command = (
        f"test -f {OBSERVATIONS} || {{ echo 0; exit 0; }}; "
        f"grep -F {shlex.quote('cpu=' + token)} {OBSERVATIONS} | "
        f"grep -F {shlex.quote('file=' + token)} | "
        f"grep -F {shlex.quote('gpu=' + expected_gpu)} | "
        "wc -l"
    )
    output = k8s.exec_command(namespace, pod, command)
    return int(output.strip() or "0")


def wait_for_state_observations(
    namespace: str,
    pod: str,
    token: str,
    *,
    gpu: bool,
    minimum: int,
    timeout: int = 180,
) -> int:
    def check() -> int | None:
        count = matching_observation_count(namespace, pod, token, gpu=gpu)
        return count if count >= minimum else None

    return wait_for(
        f"{namespace}/{pod} observations for source token >= {minimum}",
        check,
        timeout,
        detail=lambda: observations_tail(namespace, pod),
    )


def observations_tail(namespace: str, pod: str) -> str:
    return k8s.exec_command(
        namespace,
        pod,
        f"test -f {OBSERVATIONS} && tail -5 {OBSERVATIONS} || echo '<no observations>'",
    ).strip()


def wait_for_snapshot_ready(
    namespace: str,
    name: str,
    timeout: int = 600,
) -> tuple[dict[str, Any], dict[str, Any]]:
    snap = wait_for_condition(
        namespace,
        name,
        plural=PODSNAPSHOTS,
        condition_type="Ready",
        timeout=timeout,
    )
    content_name = snap.get("status", {}).get("boundSnapshotContentName")
    if not content_name:
        raise AssertionError(f"PodSnapshot {namespace}/{name} is Ready without bound content")
    content = wait_for_condition(
        None,
        content_name,
        plural=PODSNAPSHOTCONTENTS,
        condition_type="Ready",
        timeout=timeout,
    )
    return snap, content


def wait_for_snapshot_failed(
    namespace: str,
    name: str,
    timeout: int = 300,
) -> tuple[dict[str, Any], dict[str, Any] | None]:
    snap = wait_for_condition(
        namespace,
        name,
        plural=PODSNAPSHOTS,
        condition_type="Failed",
        timeout=timeout,
    )
    content_name = snap.get("status", {}).get("boundSnapshotContentName")
    content = None
    if content_name:
        content = wait_for_condition(
            None,
            content_name,
            plural=PODSNAPSHOTCONTENTS,
            condition_type="Failed",
            timeout=timeout,
        )
    return snap, content


def wait_for_condition(
    namespace: str | None,
    name: str,
    *,
    plural: str,
    condition_type: str,
    timeout: int,
) -> dict[str, Any]:
    api = client.CustomObjectsApi()

    def check() -> dict[str, Any] | None:
        obj = get_custom_object(api, namespace, name, plural)
        cond = condition(obj, condition_type)
        if cond and cond.get("status") == "True":
            return obj
        failed = condition(obj, "Failed")
        if condition_type != "Failed" and failed and failed.get("status") == "True":
            raise AssertionError(f"{plural}/{name} failed: {failed}")
        return None

    def detail() -> str:
        try:
            obj = get_custom_object(api, namespace, name, plural)
        except ApiException as exc:
            return f"api_error={k8s.api_error_detail(exc)}"
        return f"conditions={obj.get('status', {}).get('conditions', [])}"

    return wait_for(
        f"{plural}/{name} {condition_type}=True",
        check,
        timeout,
        detail=detail,
    )


def wait_for_status_field(
    namespace: str | None,
    name: str,
    *,
    plural: str,
    field: str,
    timeout: int = 120,
) -> dict[str, Any]:
    """Waits for a non-empty scalar field in the object's status and returns the object."""
    api = client.CustomObjectsApi()

    def check() -> dict[str, Any] | None:
        obj = get_custom_object(api, namespace, name, plural)
        if obj.get("status", {}).get(field):
            return obj
        return None

    def detail() -> str:
        try:
            obj = get_custom_object(api, namespace, name, plural)
        except ApiException as exc:
            return f"api_error={k8s.api_error_detail(exc)}"
        return f"status={obj.get('status', {})}"

    return wait_for(f"{plural}/{name} status.{field} set", check, timeout, detail=detail)


def wait_for_snapshotjob_reconcile_ack(
    namespace: str,
    name: str,
    *,
    token: str,
    timeout: int = 120,
) -> None:
    """Wait for the E2E-only controller acknowledgment event."""

    def check() -> bool | None:
        for event in k8s.list_events(
            namespace,
            field_selector={
                "involvedObject.kind": "SnapshotJob",
                "involvedObject.name": name,
                "reason": "SnapshotJobReconciled",
            },
        ):
            if token in (event.message or ""):
                return True
        return None

    return wait_for(
        f"SnapshotJob/{name} reconciliation acknowledgment {token}",
        check,
        timeout,
    )


def acknowledge_snapshotjob_reconcile(
    namespace: str,
    name: str,
    *,
    timeout: int = 120,
) -> str:
    """Request and wait for one E2E-only reconcile after an operator restart."""
    token = uuid.uuid4().hex
    client.CustomObjectsApi().patch_namespaced_custom_object(
        GROUP,
        VERSION,
        namespace,
        SNAPSHOTJOBS,
        name,
        {"metadata": {"annotations": {"snapshot-e2e.nvidia.com/reconcile-ack": token}}},
    )
    wait_for_snapshotjob_reconcile_ack(namespace, name, token=token, timeout=timeout)
    return token


def assert_snapshotjob_failure_vector(
    sj: dict[str, Any],
    *,
    allowed_reasons: set[str],
) -> str:
    """Asserts the invariant parts of a terminal failure vector and returns the reason.

    Every failure path backfills all four conditions, `Completed` never flips
    `True`, and `completedAt` is stamped. Where the exact reason is a genuine
    race (e.g. the Job controller vs. the capture pipeline observing the same
    dead workload), callers pass the allowed reason set instead of pinning one.
    """
    failed = condition(sj, "Failed")
    assert failed and failed.get("status") == "True", f"Failed condition: {failed}"
    reason = failed.get("reason")
    assert reason in allowed_reasons, f"reason {reason!r} not in {sorted(allowed_reasons)}"
    for condition_type in ("Running", "Captured", "Completed"):
        cond = condition(sj, condition_type)
        assert cond is not None, f"{condition_type} must be present on a terminal object"
        assert cond.get("status") == "False", f"{condition_type} must be False: {cond}"
    assert sj["status"]["completedAt"]
    return reason


def get_custom_object(
    api: client.CustomObjectsApi,
    namespace: str | None,
    name: str,
    plural: str,
) -> dict[str, Any]:
    if namespace:
        return api.get_namespaced_custom_object(GROUP, VERSION, namespace, plural, name)
    return api.get_cluster_custom_object(GROUP, VERSION, plural, name)


def condition(obj: dict[str, Any], condition_type: str) -> dict[str, Any] | None:
    for item in obj.get("status", {}).get("conditions", []) or []:
        if item.get("type") == condition_type:
            return item
    return None


def wait_for_restored_condition(
    namespace: str,
    pod_name: str,
    status: str,
    reason: str,
    timeout: int = 600,
    *,
    bounded=False,
    deadline=None,
    uid=None,
) -> client.V1Pod:
    def check() -> client.V1Pod | None:
        pod = _read_restore_pod(namespace, pod_name, bounded=bounded, deadline=deadline, uid=uid)
        restored = pod_condition(pod, RESTORED_CONDITION)
        if restored and restored.status == status and restored.reason == reason:
            return pod
        terminal_reasons = {"RestoreSucceeded", "RestorePartiallySucceeded", "RestoreFailed", "RestoreIncompatible"}
        if restored and restored.reason in terminal_reasons and restored.reason != reason:
            raise AssertionError(
                f"restore reached unexpected terminal condition for "
                f"{namespace}/{pod_name}: {restored.reason}: {restored.message}"
            )
        if pod.status.phase in TERMINAL_POD_PHASES:
            raise AssertionError(f"restore Pod {namespace}/{pod_name} ended before the expected condition")
        return None

    def detail() -> str:
        try:
            pod = _read_restore_pod(namespace, pod_name, bounded=bounded, deadline=deadline, uid=uid)
        except ApiException as exc:
            return f"api_error={k8s.api_error_detail(exc)}"
        restored = pod_condition(pod, RESTORED_CONDITION)
        return f"{RESTORED_CONDITION}={condition_summary(restored)}"

    return wait_for(
        f"nvidia.com/Restored={status}/{reason} on {namespace}/{pod_name}",
        check,
        time_left(deadline, timeout, "restore condition"),
        detail=detail,
    )


def wait_for_pod_event(
    namespace: str,
    pod_name: str,
    reason: str,
    *,
    pod_uid: str | None = None,
    timeout: int = 600,
    poll_interval: float = 1.0,
) -> client.CoreV1Event:
    """Waits for a named event on one pod.

    Benchmark callers use a shorter poll than the ordinary lifecycle waits so
    observing an agent event adds at most one second to the timing boundary.
    The server-side field selector keeps that poll cheap in a busy namespace;
    the UID guard avoids matching an event from a re-created pod with the
    same name.
    """
    selector = {"involvedObject.name": pod_name, "reason": reason}
    if pod_uid:
        selector["involvedObject.uid"] = pod_uid

    def matching_event() -> client.CoreV1Event | None:
        for event in reversed(k8s.list_events(namespace, field_selector=selector)):
            involved = event.involved_object
            if not involved or involved.name != pod_name or event.reason != reason:
                continue
            if pod_uid and str(involved.uid or "") != pod_uid:
                continue
            return event
        return None

    def detail() -> str:
        reasons = [
            event.reason
            for event in k8s.list_events(
                namespace, field_selector={"involvedObject.name": pod_name}
            )
        ]
        return f"observed_reasons={reasons[-10:]}"

    return wait_for(
        f"event {reason} on pod {namespace}/{pod_name}",
        matching_event,
        timeout,
        detail=detail,
        poll_interval=poll_interval,
    )


def pod_event_timestamp(event: client.CoreV1Event) -> datetime:
    """Returns the best available occurrence timestamp for a Kubernetes event."""
    candidates = (
        getattr(event, "event_time", None),
        getattr(event, "last_timestamp", None),
        getattr(event, "first_timestamp", None),
        getattr(getattr(event, "metadata", None), "creation_timestamp", None),
    )
    for value in candidates:
        if isinstance(value, datetime):
            if value.tzinfo is None:
                value = value.replace(tzinfo=timezone.utc)
            return value.astimezone(timezone.utc)
    raise ValueError("Kubernetes event has no timestamp")


def pod_condition(pod: client.V1Pod, condition_type: str) -> client.V1PodCondition | None:
    for item in pod.status.conditions or []:
        if item.type == condition_type:
            return item
    return None


def condition_summary(cond: object) -> str:
    """One-line, human-readable rendering of a Kubernetes condition.

    The client's model objects repr as multi-line dicts with ``datetime``
    objects, which is unreadable in a wait loop's progress line. Works for
    typed models (``V1PodCondition``, ``V1JobCondition``) and for the plain
    dicts custom objects return.
    """
    if cond is None:
        return "<unset>"
    if isinstance(cond, dict):
        get = cond.get
    else:
        get = lambda key, default=None: getattr(cond, key, default)
    at = get("last_transition_time") or get("lastTransitionTime")
    if hasattr(at, "isoformat"):
        at = at.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    parts = [f"status={get('status')}", f"reason={get('reason')}"]
    if get("message"):
        parts.append(f"message={get('message')!r}")
    if at:
        parts.append(f"at={at}")
    return " ".join(parts)


def conditions_summary(conds: object) -> str:
    if not conds:
        return "[]"
    return "[" + "; ".join(
        f"{(c.get('type') if isinstance(c, dict) else getattr(c, 'type', None))}: {condition_summary(c)}"
        for c in conds
    ) + "]"


def wait_for_restore_past_the_gate(
    namespace: str,
    pod_name: str,
    timeout: int = 600,
) -> client.V1Pod:
    """Wait for any reason the agent only records once the gate has let the restore through.

    RestoreInProgress is transient, so waiting for it alone is a race a fast
    restore wins. A restore refused at the gate never reaches any of these.
    """
    past = (
        "RestoreInProgress",
        "RestoreSucceeded",
        "RestorePartiallySucceeded",
        "RestoreFailed",
    )

    def check() -> client.V1Pod | None:
        pod = k8s.read_pod(namespace, pod_name)
        restored = pod_condition(pod, RESTORED_CONDITION)
        return pod if restored and restored.reason in past else None

    def detail() -> str:
        try:
            pod = k8s.read_pod(namespace, pod_name)
        except ApiException as exc:
            return f"api_error={k8s.api_error_detail(exc)}"
        restored = pod_condition(pod, RESTORED_CONDITION)
        return f"{RESTORED_CONDITION}={restored.reason if restored else '<unset>'}"

    return wait_for(
        f"restore past the gate on {namespace}/{pod_name}",
        check,
        timeout,
        detail=detail,
    )


def checkpoint_artifact_manifest(
    config: k8s.E2EConfig, node: str, content_uid: str
) -> str:
    return k8s.exec_payload(
        config.namespace,
        checkpoint_agent_pod(config, node),
        f"cat {checkpoint_artifact_path(content_uid)}/manifest.yaml",
        container=AGENT_CONTAINER,
    )


def checkpoint_manifest(
    config: k8s.E2EConfig, node: str, content_uid: str
) -> dict[str, Any]:
    """The manifest as the agent will read it back, rather than as text."""
    return yaml.safe_load(checkpoint_artifact_manifest(config, node, content_uid))


def record_cpu_feature(
    config: k8s.E2EConfig, node: str, content_uid: str, feature: str
) -> None:
    """Add an instruction set to the ones the checkpoint says its source CPU had.

    Edits the text rather than re-serializing it, so every other field reaches
    the agent exactly as the agent wrote it.
    """
    lines = checkpoint_artifact_manifest(config, node, content_uid).splitlines(keepends=True)
    key = next((i for i, line in enumerate(lines) if line.strip() == "cpuFeatures:"), None)
    if key is None or key + 1 == len(lines):
        raise AssertionError(f"checkpoint {content_uid} recorded no CPU features")
    item = lines[key + 1]
    lines.insert(key + 1, f"{item[: len(item) - len(item.lstrip())]}- {feature}\n")
    k8s.exec_command(
        config.namespace,
        checkpoint_agent_pod(config, node),
        f"printf '%s' {shlex.quote(''.join(lines))} > "
        f"{checkpoint_artifact_path(content_uid)}/manifest.yaml",
        container=AGENT_CONTAINER,
    )
    recorded = checkpoint_manifest(config, node, content_uid)["host"]["cpuFeatures"]
    if feature not in recorded:
        raise AssertionError(f"checkpoint {content_uid} still records {recorded!r}")


def runtime_image_id(config: k8s.E2EConfig, node: str, container_id: str) -> str:
    """The optional CRI ContainerStatus.image_id that the agent records.

    Older runtimes, including containerd 1.7, never populate this field. The
    agent treats it as unknown and omits it from the checkpoint; waiting will
    not make it appear. Do not substitute imageRef or an image-service lookup,
    which would test a different source of identity than the agent uses.
    """
    runtime_id = container_id.split("://", 1)[-1]
    output = k8s.exec_payload(
        config.namespace,
        checkpoint_agent_pod(config, node),
        f"nsenter -t 1 -m -- crictl inspect {shlex.quote(runtime_id)}",
        container=AGENT_CONTAINER,
    )
    # exec merges stderr into the stream, and a node without /etc/crictl.yaml
    # (k3s) makes crictl warn that it is guessing the runtime endpoint. Decode
    # from the first brace rather than the first byte so that warning, which
    # says nothing about the container, does not read as a missing status.
    start = output.find("{")
    if start < 0:
        raise AssertionError(f"crictl printed no JSON for {container_id!r}: {output!r}")
    status = json.loads(output[start:]).get("status")
    if not isinstance(status, dict) or not status:
        raise AssertionError(f"runtime reported no container status for {container_id!r}")
    return (status.get("imageId") or "").strip()


def node_cpu_flags(config: k8s.E2EConfig, node: str) -> list[set[str]]:
    """The flags each processor on the node reports in its /proc/cpuinfo, on
    its flags line on x86_64 and its Features line on arm64."""
    output = k8s.exec_payload(
        config.namespace,
        checkpoint_agent_pod(config, node),
        "nsenter -t 1 -m -- grep -E '^(flags|Features)' /proc/cpuinfo",
        container=AGENT_CONTAINER,
    )
    processors = [
        set(line.partition(":")[2].split())
        for line in output.splitlines()
        if line.startswith(("flags", "Features"))
    ]
    if not processors:
        raise AssertionError(f"{node} reported no CPU flags: {output!r}")
    return processors


def visible_gpus(namespace: str, pod: str) -> list[dict[str, str]]:
    """The GPUs a pod can see, as nvidia-smi inside that pod reports them.

    The same query the agent runs, so a test comparing the two is comparing what
    the machine says against what the artifact recorded, not two spellings of it.
    """
    output = k8s.exec_payload(
        namespace,
        pod,
        "nvidia-smi --query-gpu=gpu_uuid,name,driver_version --format=csv,noheader",
    )
    gpus = []
    for line in output.strip().splitlines():
        fields = [field.strip() for field in line.split(",")]
        if len(fields) != 3:
            raise AssertionError(f"unexpected nvidia-smi row {line!r}")
        gpus.append({"uuid": fields[0], "name": fields[1], "driver": fields[2]})
    return gpus


def checkpoint_artifact_listing(
    config: k8s.E2EConfig, node: str, content_uid: str
) -> str:
    return k8s.exec_command(
        config.namespace,
        checkpoint_agent_pod(config, node),
        f"cd {checkpoint_artifact_path(content_uid)} && "
        "find . -maxdepth 1 -type f -print | sort && "
        "tar -tf rootfs-diff.tar | sort",
        container=AGENT_CONTAINER,
    )


def checkpoint_rootfs_file(
    config: k8s.E2EConfig,
    node: str,
    content_uid: str,
    path: str,
) -> str:
    return k8s.exec_command(
        config.namespace,
        checkpoint_agent_pod(config, node),
        f"cd {checkpoint_artifact_path(content_uid)} && "
        f"tar -xOf rootfs-diff.tar {path}",
        container=AGENT_CONTAINER,
    )


def corrupt_checkpoint_image(
    config: k8s.E2EConfig,
    node: str,
    content_uid: str,
    image: str = "inventory.img",
) -> None:
    """Overwrite one file of a captured artifact with junk.

    The default is the CRIU inventory, which CRIU reads first to find every
    other image, so a restore fails on it rather than part way through
    replaying a process. The file is replaced rather than removed because a
    missing image and an unreadable one are different failures, and the
    unreadable one is the one a half-written or bit-rotted artifact produces.
    The manifest, which the agent reads before it changes the container, fails
    an attempt that leaves the container untouched.

    The original is kept in the agent container, outside the artifact, for
    repair_checkpoint_image.
    """
    path = f"{checkpoint_artifact_path(content_uid)}/{shlex.quote(image)}"
    k8s.exec_command(
        config.namespace,
        checkpoint_agent_pod(config, node),
        f"cp -p {path} {intact_image_path(content_uid, image)}; "
        f"printf 'not-a-criu-image' > {path}",
        container=AGENT_CONTAINER,
    )


def repair_checkpoint_image(
    config: k8s.E2EConfig,
    node: str,
    content_uid: str,
    image: str = "inventory.img",
) -> None:
    """Put back the image corrupt_checkpoint_image damaged."""
    marker = "__snapshot_checkpoint_image_repaired__"
    output = k8s.exec_command(
        config.namespace,
        checkpoint_agent_pod(config, node),
        f"mv {intact_image_path(content_uid, image)} "
        f"{checkpoint_artifact_path(content_uid)}/{shlex.quote(image)} && printf '%s' {marker}",
        container=AGENT_CONTAINER,
    )
    assert output == marker, f"repairing {image} of {content_uid} failed: {output}"


def intact_image_path(content_uid: str, image: str) -> str:
    return shlex.quote(f"{INTACT_IMAGE_DIR}/snapshot-e2e-intact-{content_uid}-{image}")


def restore_retry_status(pod: client.V1Pod) -> dict[str, Any]:
    """The node agent's nvidia.com/restore-retry-status, by destination."""
    raw = (pod.metadata.annotations or {}).get(RESTORE_RETRY_STATUS_ANNOTATION)
    assert raw, (
        f"{pod.metadata.namespace}/{pod.metadata.name} has no {RESTORE_RETRY_STATUS_ANNOTATION}"
    )
    return json.loads(raw)


def checkpoint_artifact_path(content_uid: str) -> str:
    return shlex.quote(
        f"{AGENT_CHECKPOINT_DIR}/artifacts/{content_uid}/containers/{CONTAINER}"
    )


def checkpoint_artifact_root(content_uid: str) -> str:
    return shlex.quote(f"{AGENT_CHECKPOINT_DIR}/artifacts/{content_uid}")


def artifact_root_exists(config: k8s.E2EConfig, node: str, content_uid: str) -> bool:
    marker = "__snapshot_artifact_root_exists__"
    output = k8s.exec_command(
        config.namespace,
        checkpoint_agent_pod(config, node),
        f"test -d {checkpoint_artifact_root(content_uid)} && printf '%s' {marker}",
        container=AGENT_CONTAINER,
    )
    return output == marker


def wait_for_artifact_root_absent(
    config: k8s.E2EConfig,
    node: str,
    content_uid: str,
    timeout: int = 180,
) -> None:
    wait_for(
        f"artifact root for {content_uid} removed",
        lambda: True if not artifact_root_exists(config, node, content_uid) else None,
        timeout,
    )


def create_artifact_staging_file(
    config: k8s.E2EConfig,
    node: str,
    content_uid: str,
    *,
    origin_cluster_id: str | None = None,
) -> None:
    """Creates a partial file in a content directory.

    With `origin_cluster_id`, the directory also gets an `.origin` of that
    cluster, as the operator writes at binding. The sweep deletes only a
    directory with such a record.
    """
    root = checkpoint_artifact_root(content_uid)
    command = f"mkdir -p {root}/.tmp && printf orphan > {root}/.tmp/partial"
    if origin_cluster_id:
        record = json.dumps(
            {
                "version": 1,
                "clusterID": origin_cluster_id,
                "time": datetime.now(timezone.utc).isoformat(),
                "namespace": config.namespace,
                "name": "e2e-orphan",
            }
        )
        command += f" && printf %s {shlex.quote(record)} > {root}/.origin"
    k8s.exec_command(
        config.namespace,
        checkpoint_agent_pod(config, node),
        command,
        container=AGENT_CONTAINER,
    )


def cluster_id() -> str:
    """The cluster ID that the operator and the agent write in `.origin`: the UID of `kube-system`."""
    return client.CoreV1Api().read_namespace("kube-system").metadata.uid


NODE_CACHE_VOLUME = "node-cache"


def node_cache_host_path(config: k8s.E2EConfig, *, request_timeout=None) -> str | None:
    """The node directory the chart mounts as the node cache, or None when off.

    Read from the agent DaemonSet, so a test follows the install it runs against.
    """
    for daemonset in k8s.list_snapshot_daemonsets(
        config.namespace, config.release, "snapshot-agent",
        **({"request_timeout": request_timeout} if request_timeout is not None else {})
    ):
        for volume in daemonset.spec.template.spec.volumes or []:
            if volume.name == NODE_CACHE_VOLUME and volume.host_path:
                return volume.host_path.path
    return None


def time_left(deadline: float | None, limit: int, step: str) -> float:
    if deadline is None:
        return limit
    left = deadline - time.monotonic()
    if left <= 0:
        raise LifecycleTimeoutError(f"deadline expired before {step}")
    return min(limit, left)


@dataclass
class OwnedPod:
    """Remember the created UID so cleanup cannot delete a replacement Pod."""

    namespace: str
    name: str
    labels: dict[str, str]
    uid: str | None = None

    def create(self, body: dict, *, deadline: float | None = None) -> str:
        assert body["metadata"]["name"] == self.name and body["metadata"]["namespace"] == self.namespace
        assert self.labels and all(body["metadata"].get("labels", {}).get(k) == v for k, v in self.labels.items())
        self.uid = k8s.create_pod(body, request_timeout=k8s.api_timeout(deadline)).metadata.uid
        return self.uid

    def delete(self, *, deadline: float | None = None) -> None:
        core = client.CoreV1Api()
        try:
            pod = core.read_namespaced_pod(self.name, self.namespace, _request_timeout=k8s.api_timeout(deadline))
            meta = pod.metadata
            if not self.labels or any((meta.labels or {}).get(k) != v for k, v in self.labels.items()):
                raise AssertionError(f"refusing to delete Pod {self.name} owned by another run")
            if self.uid and self.uid != meta.uid:
                raise AssertionError(f"refusing to delete replacement Pod {self.name}")
            # A create can succeed even if its reply was lost.
            self.uid = meta.uid
            core.delete_namespaced_pod(
                self.name, self.namespace,
                body=client.V1DeleteOptions(preconditions=client.V1Preconditions(uid=self.uid)),
                _request_timeout=k8s.api_timeout(deadline),
            )
        except ApiException as exc:
            if exc.status == 404:
                return
            raise
        wait_for_pod_deleted(self.namespace, self.name, time_left(deadline, 180, "inspection Pod deletion"),
                             bounded=True, deadline=deadline)


def run_node_cache_pod(
    config: k8s.E2EConfig,
    run: TestRun,
    node: str,
    script: str,
    *,
    timeout: int = 180,
    deadline: float | None = None,
    owner: OwnedPod | None = None,
    mount_store: bool = True,
    expected_root: str | None = None,
) -> None:
    """Run a cache helper. Only PVC installations can mount the store."""
    host_path = node_cache_host_path(config, request_timeout=k8s.api_timeout(deadline))
    if expected_root is not None and host_path != expected_root:
        raise AssertionError("inspection refuses a different cache root")
    if host_path is None:
        raise AssertionError("the node cache is not enabled in this install")
    owner = owner or OwnedPod(config.namespace, f"{run.suffix}-copy", run.labels)
    mounts = [{"name": "local", "mountPath": "/local"}]
    volumes = [{"name": "local", "hostPath": {"path": host_path, "type": "Directory"}}]
    if mount_store:
        mounts.append({"name": "store", "mountPath": "/store", "readOnly": True})
        volumes.append({"name": "store", "persistentVolumeClaim": {"claimName": config.pvc_name}})
    body = {
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {"name": owner.name, "namespace": config.namespace, "labels": run.labels},
        "spec": {
            "nodeName": node,
            "restartPolicy": "Never",
            "containers": [{
                "name": "copy",
                "image": run.image,
                "imagePullPolicy": "IfNotPresent",
                "command": ["/bin/bash", "-ec", script],
                "securityContext": {"runAsUser": 0},
                "volumeMounts": mounts,
            }],
            "volumes": volumes,
        },
    }

    def finished() -> str | None:
        pod = k8s.read_pod(owner.namespace, owner.name, request_timeout=k8s.api_timeout(deadline))
        assert pod.metadata.uid == owner.uid, f"cache helper {owner.name} was replaced"
        return pod.status.phase if pod.status.phase in TERMINAL_POD_PHASES else None

    try:
        owner.create(body, deadline=deadline)
        step = f"node cache pod {config.namespace}/{owner.name}"
        phase = wait_for(step, finished, time_left(deadline, timeout, step), poll_interval=1)
        if phase != "Succeeded":
            raise AssertionError(f"{step} ended {phase}: {k8s.pod_logs(config.namespace, owner.name, request_timeout=k8s.api_timeout(deadline))}")
    finally:
        primary = sys.exception()
        try:
            owner.delete(deadline=deadline)
        except Exception as cleanup:
            if primary is None:
                raise
            primary.add_note(f"cache Pod cleanup also failed: {cleanup}")


def place_node_cache_copy(
    config: k8s.E2EConfig,
    run: TestRun,
    node: str,
    content_uid: str,
    *,
    manifest_content_uid: str | None = None,
    owner: OwnedPod | None = None,
    expected_root: str | None = None,
) -> None:
    """Place a copy of one checkpoint in the node cache, as the guide says to.

    ``manifest_content_uid`` makes the copy belong to another checkpoint.
    """
    source = f"/store/artifacts/{content_uid}/containers/{CONTAINER}"
    parent = f"/local/artifacts/{content_uid}/containers"
    incoming = f"/local/.incoming-{content_uid}-{CONTAINER}"
    steps = [
        f"rm -rf {shlex.quote(incoming)}",
        f"cp -a {shlex.quote(source)} {shlex.quote(incoming)}",
    ]
    if manifest_content_uid is not None:
        steps.append(
            f"sed -i s/{shlex.quote(content_uid)}/{shlex.quote(manifest_content_uid)}/g "
            f"{shlex.quote(incoming)}/manifest.yaml"
        )
    steps += [
        f"mkdir -p {shlex.quote(parent)}",
        # -T fails instead of moving the copy into one that is already there.
        f"mv -T {shlex.quote(incoming)} {shlex.quote(parent)}/{CONTAINER}",
    ]
    run_node_cache_pod(config, run, node, " && ".join(steps), owner=owner, expected_root=expected_root)


def remove_node_cache_copy(
    config: k8s.E2EConfig,
    run: TestRun,
    node: str,
    content_uid: str,
) -> None:
    """Remove a checkpoint's copy from the node cache, in the guide's two steps."""
    copy = shlex.quote(f"/local/artifacts/{content_uid}")
    removing = shlex.quote(f"/local/.removing-{content_uid}")
    incoming = shlex.quote(f"/local/.incoming-{content_uid}-{CONTAINER}")
    run_node_cache_pod(
        config,
        run,
        node,
        f"if [ -d {copy} ]; then mv {copy} {removing}; fi && rm -rf {removing} {incoming}",
    )


# Where the chart mounts the memory-backed staging volume in both containers.
STAGING_DIR = "/pagebroker/staging"
STAGING_FILLER = f"{STAGING_DIR}/e2e-filler"


def fill_staging(config: k8s.E2EConfig, node: str, *, leave_bytes: int) -> str:
    """Fills the node's staging volume, leaving ``leave_bytes`` free.

    Staging is memory-backed and shared by every capture on the node, so a test
    that does this must run alone. The chart caps the volume below the writing
    container's memory limit precisely so filling it reports ENOSPC rather than
    killing the agent, which is what makes this usable as a fault.
    """
    return k8s.exec_command(
        config.namespace,
        checkpoint_agent_pod(config, node),
        "set -eu; "
        f"avail=$(df -B1 --output=avail {STAGING_DIR} | tail -1); "
        f"size=$((avail - {leave_bytes})); "
        '[ "$size" -gt 0 ] || { echo "staging already fuller than the test wants" >&2; exit 1; }; '
        f"fallocate -l $size {STAGING_FILLER} 2>/dev/null || "
        f"dd if=/dev/zero of={STAGING_FILLER} bs=1M count=$((size / 1048576)) status=none; "
        f"df -B1 --output=avail {STAGING_DIR} | tail -1",
        container=AGENT_CONTAINER,
    )


def drain_staging(config: k8s.E2EConfig, node: str) -> None:
    """Removes the filler. Safe to call when there is none."""
    k8s.exec_command(
        config.namespace,
        checkpoint_agent_pod(config, node),
        f"rm -f {STAGING_FILLER}",
        container=AGENT_CONTAINER,
    )


def agent_startup_log(config: k8s.E2EConfig, node: str) -> str:
    """The agent's own startup line, which records what it will run with."""
    return k8s.pod_logs(
        config.namespace,
        checkpoint_agent_pod(config, node),
        container=AGENT_CONTAINER,
        tail_lines=None,
    )


def host_monitoring_agents(config: k8s.E2EConfig, node: str) -> str:
    """Host-level monitoring agents (Datadog, DCGM) running on ``node``.

    The snapshot agent is privileged with hostPID, so ``ps`` inside it lists
    the node's processes, including agents that live in other clusters'
    namespaces (the CI vcluster cannot see the host cluster's ``datadog``
    namespace). Datadog's GPU monitoring attaches to GPU processes via
    system-probe and NVML, which is a candidate interferer for CRIU/CUDA
    checkpoint and restore; record whether it is present on every run so a
    flaky failure can be correlated with it.
    """
    agent = checkpoint_agent_pod(config, node)
    return k8s.exec_command(
        config.namespace,
        agent,
        "ps -eo pid,ppid,user,comm,args --no-headers 2>/dev/null "
        "| grep -iE 'datadog|dd-agent|system-probe|process-agent|trace-agent|security-agent|dcgm' "
        "| grep -vE 'grep -iE' "
        "|| echo '<no datadog/dcgm processes on host>'",
        container=AGENT_CONTAINER,
    )


def checkpoint_agent_pod(config: k8s.E2EConfig, node: str, *, request_timeout=None) -> str:
    agents = [
        pod
        for pod in k8s.list_snapshot_pods(
            config.namespace, config.release, "snapshot-agent",
            **({"request_timeout": request_timeout} if request_timeout is not None else {})
        )
        if pod.spec.node_name == node
    ]
    if len(agents) != 1:
        raise AssertionError(
            f"expected one snapshot agent on node {node!r}, found {len(agents)}"
        )
    return agents[0].metadata.name


# What the agent logs at start: its NRI plugin registered, or the agent
# restores without the restore proxy.
PROXY_REGISTERED_LOG = "Registered with the container runtime"
PROXY_FALLBACK_LOG = "Restoring without the restore proxy"


def restart_agent(config: k8s.E2EConfig, node: str, timeout: int = 300, *, request_timeout=None) -> None:
    """Delete the agent pod on node, and wait until its replacement has started.

    The wait ends when the new agent logs whether its restore proxy registered,
    so a container created next gets the proxy where the node supports it.
    """
    options = {"request_timeout": request_timeout} if request_timeout is not None else {}
    old = [
        pod.metadata.uid
        for pod in k8s.list_snapshot_pods(config.namespace, config.release, "snapshot-agent", **options)
        if pod.spec.node_name == node
    ]
    k8s.delete_pod(config.namespace, checkpoint_agent_pod(config, node, **options), **options)

    def started() -> bool | None:
        agents = [
            pod
            for pod in k8s.list_snapshot_pods(config.namespace, config.release, "snapshot-agent", **options)
            if pod.spec.node_name == node
        ]
        if len(agents) != 1 or agents[0].metadata.uid in old:
            return None
        agent = agents[0]
        statuses = agent.status.container_statuses or []
        if agent.status.phase != "Running" or not statuses or not all(s.ready for s in statuses):
            return None
        log = k8s.pod_logs(config.namespace, agent.metadata.name, tail_lines=None, container=AGENT_CONTAINER, **options)
        return True if PROXY_REGISTERED_LOG in log or PROXY_FALLBACK_LOG in log else None

    wait_for(f"the snapshot agent on node {node} to start again", started, timeout)


def restore_proxy_on(config: k8s.E2EConfig, node: str) -> bool:
    """Whether restores on node run through the restore proxy.

    SNAPSHOT_E2E_RESTORE_PROXY=auto asks the node's agent, for clusters whose
    nodes may or may not support the proxy. Any other value is restore_proxy().
    """
    if os.environ.get("SNAPSHOT_E2E_RESTORE_PROXY") != "auto":
        return restore_proxy()
    agent = checkpoint_agent_pod(config, node)
    # The whole log: the lines are from the agent's start.
    log = k8s.pod_logs(config.namespace, agent, tail_lines=None, container=AGENT_CONTAINER)
    if PROXY_REGISTERED_LOG in log:
        return True
    if PROXY_FALLBACK_LOG in log:
        return False
    raise AssertionError(
        f"agent {agent} logged neither {PROXY_REGISTERED_LOG!r} nor {PROXY_FALLBACK_LOG!r}"
    )


def assert_restored_state(
    namespace: str,
    pod: str,
    *,
    source_token: str,
    restore_token: str,
    checkpoint_observations: int,
    gpu: bool,
    container: str | None = None,
    proxy: bool = True,
    # TODO: Temporary until no upgrade test starts from a release before v0.4.0.
    restore_done: str | None = None,
    timeout: float | None = None,
) -> str:
    """Check the restored workload's state, inside the restored container.

    With proxy, also check that the restore proxy is PID 1, and that
    restore-complete names the restored workload. Agents from before the
    proxy, in upgrade tests, and nodes without it restore without it.
    restore_done is where the restoring agent writes restore-complete, which
    moved in 0.4.
    """
    restore_done = restore_done or RESTORE_DONE
    proxy = proxy and restore_proxy()
    expected_gpu = source_token if gpu else "disabled"
    # The restored process: the CUDA program, or the CPU loop, whose script
    # names the observations file.
    restored_command = CUDA_HOLD if gpu else OBSERVATIONS
    success_marker = "__snapshot_restored_state_verified__"
    # The proxy's own arguments follow it ("-- <container command>"), so only
    # the first word of PID 1's command line is compared.
    proxy_checks = f"""
    IFS= read -r -d '' pid_1_program < {PROC_ROOT}/1/cmdline
    test "$pid_1_program" = {RESTORE_PROXY}
    restored_pid="$(sed -n 's/^pid=//p' {restore_done})"
    test -n "$restored_pid"
    tr '\\0' ' ' < "{PROC_ROOT}/$restored_pid/cmdline" | grep -qF {shlex.quote(restored_command)}
    """
    command = f"""
    set -euo pipefail
    source_token={shlex.quote(source_token)}
    restore_token={shlex.quote(restore_token)}
    expected_gpu={shlex.quote(expected_gpu)}
    test -f {restore_done}
    {proxy_checks if proxy else ""}
    test "$(cat {FILE_TOKEN})" = "$source_token"
    grep -F "cpu=$source_token" {OBSERVATIONS}
    grep -F "file=$source_token" {OBSERVATIONS}
    grep -F "gpu=$expected_gpu" {OBSERVATIONS}
    if grep -F "$restore_token" {OBSERVATIONS}; then
      echo "restore token appeared in restored observations"
      exit 1
    fi
    before=$(awk '/^observation / {{count++}} END {{print count+0}}' {OBSERVATIONS})
    after=$before
    for ((attempt=0; attempt<12; attempt++)); do
      sleep 1
      after=$(awk '/^observation / {{count++}} END {{print count+0}}' {OBSERVATIONS})
      if test "$after" -gt "$before"; then
        break
      fi
    done
    echo "source_token=$source_token restore_token=$restore_token checkpoint_observations={checkpoint_observations} before=$before after=$after"
    test "$before" -ge "{checkpoint_observations}"
    test "$after" -gt "$before"
    echo {success_marker}
    """
    if timeout is None:
        output = k8s.exec_command(namespace, pod, command, container=container)
    else:
        output = k8s.exec_argv(namespace, pod, ["/bin/bash", "-lc", command], container=container, timeout=timeout)
    # The preloaded Kubernetes exec stream returns output even when the remote
    # shell exits nonzero. Only this final marker proves every assertion ran.
    assert success_marker in output.splitlines(), (
        f"restored state check failed for {namespace}/{pod}:\n{output}"
    )
    return output


def assert_restored_workload_mounts(
    namespace: str,
    pod: str,
    *,
    container: str | None = None,
    empty_dir: str | None = None,
) -> None:
    """Check the restored workload's mount table, not the container's.

    The agent mounts securityfs for CRIU while it restores, and the restored
    workload must not see it. The workload runs in a PID namespace nested in
    the container's, and must see a procfs of that namespace, with /proc/sys
    still read-only. With empty_dir, the workload must also still have its own
    empty mount at that path.
    """
    success_marker = "__snapshot_restored_mounts_verified__"
    # Each read is its own assignment, so set -e stops the script when the
    # read fails. A failing read inside an if or a test would not.
    empty_dir_checks = f"""
    printf '%s\\n' "$mounts" | awk -v path={shlex.quote(empty_dir or "")} \\
      '$5 == path {{ found = 1 }} END {{ exit !found }}'
    entries="$(ls -A {PROC_ROOT}/$restored_pid/root{empty_dir})"
    test -z "$entries"
    """
    command = f"""
    set -euo pipefail
    restored_pid="$(sed -n 's/^pid=//p' {RESTORE_DONE})"
    test -n "$restored_pid"
    mounts="$(cat {PROC_ROOT}/$restored_pid/mountinfo)"
    if printf '%s\\n' "$mounts" | grep -F " - securityfs "; then
      echo "the restored workload sees securityfs"
      exit 1
    fi
    # Look the workload up in its own /proc by the PID it has in its own
    # namespace, as software such as UCX does with getpid(). The entry must be
    # the workload itself, so its start time (stat field 22) must match.
    inner_pid="$(awk '/^NSpid:/ {{print $NF}}' {PROC_ROOT}/$restored_pid/status)"
    started="$(sed 's/.*) //' {PROC_ROOT}/$restored_pid/stat | cut -d' ' -f20)"
    seen="$(sed 's/.*) //' {PROC_ROOT}/$restored_pid/root/proc/$inner_pid/stat | cut -d' ' -f20)"
    test -n "$started"
    test "$seen" = "$started"
    printf '%s\\n' "$mounts" | awk \\
      '$5 == "/proc/sys" && $6 ~ /^ro(,|$)/ && / - proc / {{ found = 1 }} END {{ exit !found }}'
    {empty_dir_checks if empty_dir else ""}
    echo {success_marker}
    """
    output = k8s.exec_command(namespace, pod, command, container=container)
    # As in assert_restored_state, only the final marker proves every check ran.
    assert success_marker in output.splitlines(), (
        f"restored mount check failed for {namespace}/{pod}:\n{output}"
    )


def debug_dump(config: k8s.E2EConfig, run: TestRun) -> None:
    print("\n--- snapshot e2e debug ---")
    print(f"namespace={config.namespace} test={run.suffix}")
    core = client.CoreV1Api()
    pods = core.list_namespaced_pod(
        config.namespace, label_selector=f"snapshot-e2e-test={run.suffix}"
    ).items
    for pod in pods:
        print(f"pod {pod.metadata.name} phase={pod.status.phase} node={pod.spec.node_name}")
        print(f"annotations={pod.metadata.annotations or {}}")
        print(
            "conditions="
            + str(
                [
                    (c.type, c.status, c.reason, c.message)
                    for c in pod.status.conditions or []
                ]
            )
        )
        print(k8s.pod_logs(config.namespace, pod.metadata.name, tail_lines=80))
    print_custom_objects(config, run)
    print_snapshot_controller_logs(config)
    _dump_section("pod status writers", lambda: print_pod_status_writers(pods))
    _dump_section("status sync errors", lambda: print_status_sync_errors(config.namespace))
    events = core.list_namespaced_event(config.namespace).items
    for event in events[-30:]:
        involved = event.involved_object
        if involved and involved.name in {run.source_pod, run.restore_pod, run.snapshot_name}:
            print(f"event {event.reason}: {event.message}")
    print("--- end debug ---\n")


def print_custom_objects(config: k8s.E2EConfig, run: TestRun) -> None:
    api = client.CustomObjectsApi()
    try:
        snap = api.get_namespaced_custom_object(
            GROUP, VERSION, config.namespace, PODSNAPSHOTS, run.snapshot_name
        )
        print(f"PodSnapshot conditions={snap.get('status', {}).get('conditions', [])}")
        content_name = snap.get("status", {}).get("boundSnapshotContentName")
        if content_name:
            content = api.get_cluster_custom_object(
                GROUP, VERSION, PODSNAPSHOTCONTENTS, content_name
            )
            print(
                "PodSnapshotContent "
                f"{content_name} conditions={content.get('status', {}).get('conditions', [])}"
            )
    except ApiException as exc:
        print(f"Snapshot CR debug unavailable: {k8s.api_error_detail(exc)}")


def print_snapshot_controller_logs(config: k8s.E2EConfig) -> None:
    core = client.CoreV1Api()
    try:
        pods = core.list_namespaced_pod(
            config.namespace, label_selector="app.kubernetes.io/name=snapshot"
        ).items
    except ApiException as exc:
        print(f"Snapshot controller logs unavailable: {k8s.api_error_detail(exc)}")
        return
    for pod in pods[:8]:
        print(f"snapshot pod {pod.metadata.name} phase={pod.status.phase}")
        for container in pod.spec.containers:
            print(f"--- container {container.name} ---")
            print(
                k8s.pod_logs(
                    config.namespace,
                    pod.metadata.name,
                    tail_lines=50,
                    container=container.name,
                )
            )


def cleanup(config: k8s.E2EConfig, run: TestRun, *, bounded: bool = False) -> None:
    api = client.CustomObjectsApi()
    options = {"request_timeout": k8s.REQUEST_TIMEOUT} if bounded else {}
    api_options = {"_request_timeout": k8s.REQUEST_TIMEOUT} if bounded else {}
    for pod_name in (run.restore_pod, run.source_pod):
        if k8s.delete_pod(config.namespace, pod_name, **options):
            try:
                wait_for_pod_deleted(config.namespace, pod_name, **({"bounded": True} if bounded else {}))
            except AssertionError as exc:
                print(f"cleanup warning: {exc}")
    try:
        api.delete_namespaced_custom_object(
            GROUP,
            VERSION,
            config.namespace,
            PODSNAPSHOTS,
            run.snapshot_name,
            **api_options,
        )
    except ApiException as exc:
        if exc.status != 404:
            raise

    contents = api.list_cluster_custom_object(GROUP, VERSION, PODSNAPSHOTCONTENTS, **api_options)
    for item in contents.get("items", []):
        ref = item.get("spec", {}).get("snapshotRef", {})
        if ref.get("namespace") == config.namespace and ref.get("name") == run.snapshot_name:
            try:
                api.delete_cluster_custom_object(
                    GROUP,
                    VERSION,
                    PODSNAPSHOTCONTENTS,
                    item["metadata"]["name"],
                    **api_options,
                )
            except ApiException as exc:
                if exc.status != 404:
                    raise


def cleanup_snapshotjob(config: k8s.E2EConfig, run: TestRun) -> None:
    """Cleanup for a SnapshotJob-driven test run.

    Deleting the SnapshotJob cascades to its source Job (controller
    ownerReference) and that Job's pod. The PodSnapshot it produces
    deliberately carries no ownerReference (artifacts must outlive the
    SnapshotJob), so it — and its bound PodSnapshotContent — need the same
    explicit cleanup as the plain PodSnapshot flow. The SnapshotJob's own name
    and its produced PodSnapshot's name are both run.snapshotjob_name: buildSourceJob
    passes CheckpointID: sj.Name, and buildPodSnapshot names the PodSnapshot
    after the SnapshotJob.
    """
    api = client.CustomObjectsApi()
    if k8s.delete_pod(config.namespace, run.restore_pod):
        try:
            wait_for_pod_deleted(config.namespace, run.restore_pod)
        except AssertionError as exc:
            print(f"cleanup warning: {exc}")

    try:
        api.delete_namespaced_custom_object(
            GROUP,
            VERSION,
            config.namespace,
            SNAPSHOTJOBS,
            run.snapshotjob_name,
        )
    except ApiException as exc:
        if exc.status != 404:
            raise

    try:
        api.delete_namespaced_custom_object(
            GROUP,
            VERSION,
            config.namespace,
            PODSNAPSHOTS,
            run.snapshotjob_name,
        )
    except ApiException as exc:
        if exc.status != 404:
            raise

    contents = api.list_cluster_custom_object(GROUP, VERSION, PODSNAPSHOTCONTENTS)
    for item in contents.get("items", []):
        ref = item.get("spec", {}).get("snapshotRef", {})
        if ref.get("namespace") == config.namespace and ref.get("name") == run.snapshotjob_name:
            try:
                api.delete_cluster_custom_object(
                    GROUP,
                    VERSION,
                    PODSNAPSHOTCONTENTS,
                    item["metadata"]["name"],
                )
            except ApiException as exc:
                if exc.status != 404:
                    raise


def debug_dump_snapshotjob(config: k8s.E2EConfig, run: TestRun) -> None:
    print("\n--- snapshotjob e2e debug ---")
    print(f"namespace={config.namespace} test={run.suffix}")
    core = client.CoreV1Api()
    # Union of both selectors: the e2e label comes from the caller's pod
    # template, the job-name label from the Job controller. Relying on the
    # e2e label alone has already produced dumps with no pods at all, which
    # hides the single most useful signal (the source container's log).
    pods = {
        pod.metadata.name: pod
        for pod in core.list_namespaced_pod(
            config.namespace, label_selector=f"snapshot-e2e-test={run.suffix}"
        ).items
    }
    for pod in k8s.list_job_pods(config.namespace, run.snapshotjob_name):
        pods.setdefault(pod.metadata.name, pod)
    if not pods:
        print("no pods matched either the e2e label or the job-name label")
    for name, pod in pods.items():
        print(f"pod {name} phase={pod.status.phase} node={pod.spec.node_name}")
        print(f"annotations={pod.metadata.annotations or {}}")
        print(f"labels={pod.metadata.labels or {}}")
        print(f"deletionTimestamp={pod.metadata.deletion_timestamp}")
        # phase alone cannot distinguish "target exited 0, Job should be
        # complete" from "target still running" — the exit codes can.
        for cs in (pod.status.container_statuses or []):
            print(f"  container {cs.name} ready={cs.ready} state={cs.state}")
        print(f"control dir: {snapshot_control_listing(config.namespace, name)}")
        print(k8s.pod_logs(config.namespace, name, tail_lines=80))
    # The source Job's own status is what the completion gate reads.
    job = k8s.read_job(config.namespace, run.snapshotjob_name)
    if job is None:
        print(f"source Job {run.snapshotjob_name} not found")
    else:
        print(
            f"source Job {job.metadata.name} active={job.status.active} "
            f"succeeded={job.status.succeeded} failed={job.status.failed} "
            f"startTime={job.status.start_time} conditions={conditions_summary(job.status.conditions)}"
        )
    api = client.CustomObjectsApi()
    try:
        sj = api.get_namespaced_custom_object(
            GROUP, VERSION, config.namespace, SNAPSHOTJOBS, run.snapshotjob_name
        )
        print(f"SnapshotJob status={sj.get('status', {})}")
    except ApiException as exc:
        if exc.status != 404:
            print(f"SnapshotJob debug unavailable: {k8s.api_error_detail(exc)}")
    print_custom_objects_named(config, run.snapshotjob_name)
    print_snapshot_controller_logs(config)
    _dump_section("pod status writers", lambda: print_pod_status_writers(list(pods.values())))
    _dump_section("status sync errors", lambda: print_status_sync_errors(config.namespace))
    events = core.list_namespaced_event(config.namespace).items
    # Job-generated pods are named <snapshotjob_name>-<suffix>, so an exact-name
    # filter silently drops every pod-level event (container termination in
    # particular) and keeps only the Job's own.
    for event in events[-40:]:
        involved = event.involved_object
        if not involved or not involved.name:
            continue
        if involved.name.startswith(run.snapshotjob_name) or involved.name in {
            run.source_pod,
            run.restore_pod,
        }:
            print(f"event {involved.kind}/{involved.name} {event.reason}: {event.message}")
    print("--- end debug ---\n")


def ensure_pvc(body: dict[str, Any]) -> None:
    """Creates the PVC if it does not exist; an existing claim is left as is.

    Framework model caches are meant to outlive a test run so later runs skip
    the download, so this is create-if-missing rather than create-or-replace.
    """
    namespace = body["metadata"]["namespace"]
    name = body["metadata"]["name"]
    try:
        client.CoreV1Api().create_namespaced_persistent_volume_claim(namespace, body)
        print(f"created PVC {namespace}/{name}")
    except ApiException as exc:
        if exc.status != 409:
            raise
        print(f"PVC {namespace}/{name} already exists")


def ensure_pv(body: dict[str, Any]) -> None:
    """Creates the cluster-scoped PersistentVolume if it does not exist.

    An existing PV must describe the same NFS export: the name is fixed and the
    reclaim policy is Retain, so on a reused cluster a changed
    SNAPSHOT_E2E_MODEL_CACHE_SERVER/PATH would otherwise keep mounting the old
    export silently. Replacing a Retain PV is the operator's decision, not the
    test's, so mismatch fails loudly instead.
    """
    name = body["metadata"]["name"]
    api = client.CoreV1Api()
    try:
        api.create_persistent_volume(body)
        print(f"created PV {name}")
    except ApiException as exc:
        if exc.status != 409:
            raise
        existing = api.read_persistent_volume(name)
        wanted = body["spec"]["nfs"]
        actual = {"server": existing.spec.nfs.server, "path": existing.spec.nfs.path} if existing.spec.nfs else None
        if actual != wanted:
            raise AssertionError(
                f"PV {name} already exists with nfs={actual}, but the configured shared model "
                f"cache is nfs={wanted}; delete the PV or point SNAPSHOT_E2E_MODEL_CACHE_* at it"
            )
        print(f"PV {name} already exists with the configured export")


def debug_dump_framework(
    config: k8s.E2EConfig,
    run: TestRun,
    *,
    source_node: str | None = None,
    image: str | None = None,
) -> None:
    """Failure dump for a framework workload run.

    Framework programs log the framework's own diagnostics (engine load, CUDA
    errors, sleep/wake failures) and the agent logs the CRIU/cuda-checkpoint
    side; a failure is only actionable with both. Logs are kept long because
    framework startup output easily exceeds the generic dump's 80 lines.
    """
    print("\n--- framework e2e debug ---")
    print(f"namespace={config.namespace} test={run.suffix} framework_image={image or '<unknown>'}")
    # Every section is isolated: the caller re-raises the original test
    # failure after this returns, so nothing here may raise, and one section
    # failing (a pod deleted mid-dump, an apiserver hiccup) must not hide the
    # others.
    _dump_section("pods", lambda: _dump_framework_pods(config, run))
    _dump_section("custom objects", lambda: print_custom_objects(config, run))
    _dump_section("controller logs", lambda: print_snapshot_controller_logs(config))
    if source_node:
        _dump_section(
            "agent diagnostics", lambda: _dump_agent_diagnostics(config, run, source_node)
        )
    _dump_section("events", lambda: _dump_run_events(config, run))
    _dump_section(
        "pod status writers",
        lambda: print_pod_status_writers(
            client.CoreV1Api()
            .list_namespaced_pod(config.namespace, label_selector=f"snapshot-e2e-test={run.suffix}")
            .items
        ),
    )
    _dump_section("status sync errors", lambda: print_status_sync_errors(config.namespace))
    print("--- end debug ---\n")


def print_pod_status_writers(pods: list[client.V1Pod]) -> None:
    for pod in pods:
        conditions = {c.type: c.status for c in pod.status.conditions or []}
        print(f"status writers of pod {pod.metadata.name} (conditions {conditions}):")
        for writer in k8s.pod_status_writers(pod) or ["<no managedFields touching status>"]:
            print(f"  {writer}")


def print_status_sync_errors(namespace: str, limit: int = 20) -> None:
    errors = sorted(k8s.status_sync_errors(namespace), key=event_time)[-limit:]
    if not errors:
        print("no SyncError events")
    for event in errors:
        involved = event.involved_object
        print(
            f"SyncError x{event.count or 1} {involved.kind}/{involved.name} "
            f"last={event_time(event)}: {event.message}"
        )


def _dump_section(title: str, dump: Callable[[], None]) -> None:
    try:
        dump()
    except Exception as exc:  # noqa: BLE001 - debug helper must never mask the real failure
        print(f"{title} unavailable: {type(exc).__name__}: {exc}")


def _dump_framework_pods(config: k8s.E2EConfig, run: TestRun) -> None:
    pods = client.CoreV1Api().list_namespaced_pod(
        config.namespace, label_selector=f"snapshot-e2e-test={run.suffix}"
    ).items
    if not pods:
        print("no pods matched the e2e label")
    for pod in pods:
        name = pod.metadata.name
        print(f"pod {name} phase={pod.status.phase} node={pod.spec.node_name}")
        print(f"images={[c.image for c in pod.spec.containers]}")
        print(f"annotations={pod.metadata.annotations or {}}")
        print(f"conditions={[(c.type, c.status, c.reason) for c in pod.status.conditions or []]}")
        for cs in list(pod.status.init_container_statuses or []) + list(
            pod.status.container_statuses or []
        ):
            print(f"  container {cs.name} ready={cs.ready} restarts={cs.restart_count} state={cs.state}")
        print(f"control dir: {snapshot_control_listing(config.namespace, name, CONTAINER)}")
        # The restored process tree is invisible in the container log; its
        # process list, listening sockets, and any error sentinel are the only
        # in-pod evidence of what it is doing.
        _dump_section(f"runtime state {name}", lambda name=name: _dump_pod_runtime_state(config, name))
        for container in pod.spec.containers:
            _dump_section(
                f"logs {name}/{container.name}",
                lambda name=name, container=container.name: _dump_pod_logs(config, name, container),
            )


def _dump_pod_runtime_state(config: k8s.E2EConfig, name: str) -> None:
    print(f"--- processes / sockets / error sentinels in {name} ---")
    print(pod_runtime_state(config.namespace, name, CONTAINER))


def _dump_pod_logs(config: k8s.E2EConfig, name: str, container: str) -> None:
    print(f"--- logs {name}/{container} (tail 400) ---")
    print(k8s.pod_logs(config.namespace, name, tail_lines=400, container=container))


def _dump_agent_diagnostics(config: k8s.E2EConfig, run: TestRun, source_node: str) -> None:
    agent = checkpoint_agent_pod(config, source_node)
    _dump_section("agent logs", lambda: _dump_agent_logs(config, agent, source_node))
    _dump_section("nvidia-smi", lambda: _dump_nvidia_smi(config, agent, source_node))
    _dump_section("host monitoring agents", lambda: _dump_host_monitoring(config, source_node))
    _dump_section("kernel log", lambda: _dump_kernel_log(config, agent, source_node))
    _dump_section("checkpoint artifact", lambda: _dump_checkpoint_artifact(config, run, agent, source_node))


def _dump_agent_logs(config: k8s.E2EConfig, agent: str, source_node: str) -> None:
    print(f"--- agent {agent} on {source_node} (tail 200) ---")
    print(
        k8s.pod_logs(
            config.namespace, agent, tail_lines=200, container=AGENT_CONTAINER
        )
    )


def _dump_nvidia_smi(config: k8s.E2EConfig, agent: str, source_node: str) -> None:
    print(f"--- nvidia-smi on {source_node} ---")
    print(
        k8s.exec_command(
            config.namespace,
            agent,
            "nvidia-smi 2>&1 || true",
            container=AGENT_CONTAINER,
        )
    )


def _dump_host_monitoring(config: k8s.E2EConfig, source_node: str) -> None:
    print(f"--- host monitoring agents (datadog/dcgm) on {source_node} ---")
    print(host_monitoring_agents(config, source_node))


def _dump_kernel_log(config: k8s.E2EConfig, agent: str, source_node: str) -> None:
    # A CRIU crash ("criu swrk failed: signal: segmentation fault") leaves
    # no restore.log behind; the kernel's trap line is then the only
    # record of where it died. The agent is privileged with hostPID, so
    # its dmesg is the node's.
    # Also match memory-pressure kills: a task in the seized tree dying with
    # SIGKILL mid-dump is either the OOM killer (visible here) or a userspace
    # killer (not visible here); the two need different investigations.
    print(f"--- kernel log (criu/segfault/oom) on {source_node} ---")
    print(
        k8s.exec_command(
            config.namespace,
            agent,
            "dmesg -T 2>/dev/null "
            "| grep -iE 'criu|segfault|traps|nsrestore|cuda|out of memory|killed process|oom|memory cgroup' "
            "| tail -40 || echo '<dmesg unavailable>'",
            container=AGENT_CONTAINER,
        )
    )


def _dump_checkpoint_artifact(
    config: k8s.E2EConfig, run: TestRun, agent: str, source_node: str
) -> None:
    content_uid = bound_content_uid(config, run.snapshot_name)
    if not content_uid:
        print("no bound PodSnapshotContent; nothing to list")
        return
    root = checkpoint_artifact_root(content_uid)
    print(f"--- checkpoint artifact {content_uid} on {source_node} ---")
    print(
        k8s.exec_command(
            config.namespace,
            agent,
            f"ls -la {root}/containers/* 2>&1 | grep -vE ' (core|pagemap|pages|fdinfo|ids|mm|sigacts|fs|tty-info|reg-files|inventory|pstree|files|cgroup|seccomp|timens|utsns|ipcns|netns|mnt|rseq|fanotify|inotify|tls|stats)-?[0-9]*\\.img' 2>&1; "
            # The diff is applied into the placeholder's rootfs while
            # the placeholder and then CRIU run from it. Anything under
            # a library or binary path here is a candidate for
            # corrupting code that is already mapped.
            f"for t in {root}/containers/*/rootfs-diff.tar; do "
            "  if [ -f \"$t\" ]; then echo \"== $t: $(tar -tf \"$t\" | wc -l) entries; libraries/binaries:\"; "
            "    tar -tf \"$t\" | grep -E '(^|/)(usr/)?(lib|lib64|bin|sbin)/|\\.so(\\.|$)' | head -40; "
            "    echo '   top-level dirs:'; tar -tf \"$t\" | cut -d/ -f1-2 | sort | uniq -c | sort -rn | head -12; fi; "
            "done; "
            # A failed checkpoint never leaves .tmp/, so its dump.log lives
            # there; the agent log only carries a truncated tail of it.
            f"for f in {root}/containers/*/restore.log {root}/containers/*/dump.log {root}/.tmp/*/dump.log; do "
            "  if [ -f \"$f\" ]; then echo \"== $f (errors, then tail 60)\"; "
            "    grep -E 'Error \\(|Warn  \\(' \"$f\" | tail -20; tail -60 \"$f\"; fi; "
            "done",
            container=AGENT_CONTAINER,
        )
    )


def _dump_run_events(config: k8s.E2EConfig, run: TestRun) -> None:
    # Filter first, then order by time: the API returns events unordered, and
    # in a namespace shared with the controllers the run's events need not be
    # in any tail of the raw list.
    names = {run.source_pod, run.restore_pod, run.snapshot_name}
    events = [
        event
        for event in client.CoreV1Api().list_namespaced_event(config.namespace).items
        if event.involved_object and event.involved_object.name in names
    ]
    events.sort(key=event_time)
    for event in events[-60:]:
        involved = event.involved_object
        print(f"event {involved.kind}/{involved.name} {event.reason}: {event.message}")

def event_time(event: client.CoreV1Event) -> datetime:
    return (
        event.last_timestamp
        or event.event_time
        or event.metadata.creation_timestamp
        or datetime.min.replace(tzinfo=timezone.utc)
    )

def bound_content_uid(config: k8s.E2EConfig, snapshot_name: str) -> str | None:
    """UID of the PodSnapshotContent bound to the run's PodSnapshot, if any."""
    api = client.CustomObjectsApi()
    try:
        snap = api.get_namespaced_custom_object(
            GROUP, VERSION, config.namespace, PODSNAPSHOTS, snapshot_name
        )
        content_name = snap.get("status", {}).get("boundSnapshotContentName")
        if not content_name:
            return None
        content = api.get_cluster_custom_object(GROUP, VERSION, PODSNAPSHOTCONTENTS, content_name)
        return content["metadata"]["uid"]
    except ApiException:
        return None


def pod_runtime_state(namespace: str, pod: str, container: str | None = None) -> str:
    """Process list, listening TCP sockets, and control-dir error sentinels, best-effort."""
    command = (
        "ps -eo pid,ppid,stat,etime,rss,cmd --sort=pid 2>/dev/null | cut -c1-200 | head -60 "
        "|| echo '<ps unavailable>'; "
        "echo '-- listening (/proc/net/tcp, hex ports) --'; "
        "awk 'NR>1 && $4==\"0A\" {print $2}' /proc/net/tcp /proc/net/tcp6 2>/dev/null | sort -u; "
        # Where each thread of the engine processes is blocked in the kernel:
        # a stuck CUDA driver ioctl, a futex, or a socket read tell very
        # different stories, and none of them reach the container log.
        "echo '-- kernel wait channels (pid/tid state wchan) --'; "
        "for p in $(ps -eo pid,cmd --sort=pid 2>/dev/null | awk 'NR>1 && ($2 ~ /python|sglang|vllm|trtllm/) {print $1}' | head -8); do "
        "  for t in /proc/$p/task/*; do "
        "    printf '%s/%s %s %s\\n' \"$p\" \"$(basename $t)\" \"$(awk '{print $3}' $t/stat 2>/dev/null)\" \"$(cat $t/wchan 2>/dev/null)\"; "
        "  done; "
        "done | sort | uniq -c | sort -rn | head -40; "
        # Python stacks of every Python process (the guide images ship py-spy):
        # the only way to see where a restored program blocks.
        "echo '-- py-spy dumps --'; "
        "if command -v py-spy >/dev/null 2>&1; then "
        "  for p in $(ps -eo pid,cmd --sort=pid 2>/dev/null | awk 'NR>1 && $2 ~ /python/ {print $1}' | head -6); do "
        "    echo \"== pid $p\"; timeout 20 py-spy dump --pid $p --nonblocking 2>&1 | head -60; "
        "  done; "
        "else echo '<py-spy not installed>'; fi; "
        "echo '-- nvidia-smi --'; "
        "nvidia-smi --query-gpu=utilization.gpu,memory.used,memory.total --format=csv 2>&1 | head -3; "
        "nvidia-smi --query-compute-apps=pid,used_memory --format=csv 2>&1 | head -6; "
        f"for f in {CONTROL_DIR}/*-restore-progress {CONTROL_DIR}/*-restore-error; do "
        "  if [ -f \"$f\" ]; then echo \"-- $f --\"; cat \"$f\"; fi; "
        "done"
    )
    try:
        return k8s.exec_command(namespace, pod, command, container=container).strip()
    except Exception as exc:  # noqa: BLE001 - debug helper must never mask the real failure
        return f"<unavailable: {type(exc).__name__}: {exc}>"


def snapshot_control_listing(namespace: str, pod: str, container: str | None = None) -> str:
    """Lists the control volume and the sentinel directory, best-effort.

    Shows whether ready-for-snapshot was written (the quiesce hinge for the
    capture). The snapshot-complete sentinel no longer exists: the capture
    terminates the source process instead of releasing it.
    """
    try:
        return k8s.exec_command(
            namespace, pod, f"ls -la {CONTROL_DIR} {SENTINEL_DIR} 2>&1", container=container
        ).strip()
    except Exception as exc:  # noqa: BLE001 - debug helper must never mask the real failure
        return f"<unavailable: {type(exc).__name__}: {exc}>"


def print_custom_objects_named(config: k8s.E2EConfig, snapshot_name: str) -> None:
    api = client.CustomObjectsApi()
    try:
        snap = api.get_namespaced_custom_object(
            GROUP, VERSION, config.namespace, PODSNAPSHOTS, snapshot_name
        )
        print(f"PodSnapshot conditions={snap.get('status', {}).get('conditions', [])}")
        content_name = snap.get("status", {}).get("boundSnapshotContentName")
        if content_name:
            content = api.get_cluster_custom_object(
                GROUP, VERSION, PODSNAPSHOTCONTENTS, content_name
            )
            print(
                "PodSnapshotContent "
                f"{content_name} conditions={content.get('status', {}).get('conditions', [])}"
            )
    except ApiException as exc:
        if exc.status != 404:
            print(f"Snapshot CR debug unavailable: {k8s.api_error_detail(exc)}")


def wait_for(
    description: str,
    fn: Any,
    timeout: int,
    *,
    detail: Callable[[], str] | None = None,
    poll_interval: float = 5.0,
) -> Any:
    start = time.monotonic()
    deadline = time.monotonic() + timeout
    last_report = 0.0
    last_detail = ""
    while time.monotonic() < deadline:
        result = fn()
        if result is not None:
            return result
        now = time.monotonic()
        if last_report == 0.0 or now - last_report >= PROGRESS_INTERVAL_SECONDS:
            last_detail = detail() if detail else ""
            suffix = f": {last_detail}" if last_detail else ""
            elapsed = now - start
            print(
                f"[{time.strftime('%H:%M:%S')}] waiting for {description} "
                f"({elapsed:.0f}s/{timeout}s){suffix}",
                flush=True,
            )
            last_report = now
        time.sleep(poll_interval)
    suffix = f": {last_detail}" if last_detail else ""
    raise LifecycleTimeoutError(f"timed out waiting for {description}{suffix}")
