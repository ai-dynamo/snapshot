# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import time

import pytest
from kubernetes.client import ApiException

from snapshot_e2e import k8s


@pytest.mark.environment
def test_snapshot_e2e_environment_is_ready() -> None:
    config = k8s.E2EConfig.from_env()
    k8s.configure(config)

    try:
        namespace = k8s.read_namespace(config.namespace)
    except ApiException as exc:
        pytest.fail(
            f"Snapshot e2e namespace {config.namespace!r} is not readable: "
            f"{k8s.api_error_detail(exc)}"
        )
    assert namespace.status.phase == "Active"

    for crd_name in ("podsnapshots.nvidia.com", "podsnapshotcontents.nvidia.com"):
        try:
            crd = k8s.read_crd(crd_name)
        except ApiException as exc:
            pytest.fail(f"CRD {crd_name!r} is not readable: {k8s.api_error_detail(exc)}")
        served_versions = [version.name for version in crd.spec.versions if version.served]
        assert "v1alpha1" in served_versions

    try:
        k8s.snapshot_custom_resource_api_is_accessible(config.namespace)
    except ApiException as exc:
        pytest.fail(f"Snapshot custom resource API is not accessible: {k8s.api_error_detail(exc)}")

    try:
        pvc = k8s.read_pvc(config.namespace, config.pvc_name)
    except ApiException as exc:
        pytest.fail(
            f"Snapshot checkpoint PVC {config.namespace}/{config.pvc_name} "
            f"is not readable: {k8s.api_error_detail(exc)}"
        )
    assert pvc.status.phase != "Lost"
    if config.pvc_access_mode == "ReadWriteOnce":
        assert pvc.spec.access_modes == ["ReadWriteOnce"]
    else:
        # Match the GPU installer's existing contract for pre-existing claims.
        assert "ReadWriteMany" in pvc.spec.access_modes

    operators = k8s.list_snapshot_pods(
        config.namespace,
        config.release,
        "operator",
    )
    assert operators, "Snapshot operator pod was not found"
    not_ready = [
        k8s.pod_readiness_detail(pod)
        for pod in operators
        if not k8s.pod_containers_ready(pod)
    ]
    assert not not_ready, "Snapshot operator pod is not ready: " + "; ".join(not_ready)

    agents = k8s.list_snapshot_daemonsets(
        config.namespace,
        config.release,
        "snapshot-agent",
    )
    assert agents, "Snapshot agent daemonset was not found"
    not_ready = [
        k8s.daemonset_readiness_detail(daemonset)
        for daemonset in agents
        if not k8s.daemonset_scheduled(daemonset)
    ]
    assert not not_ready, "Snapshot agent daemonset did not schedule pods: " + "; ".join(not_ready)

    agent_pods = k8s.list_snapshot_pods(
        config.namespace,
        config.release,
        "snapshot-agent",
    )
    assert agent_pods, "Snapshot agent pod was not found"
    not_ready = [
        k8s.pod_readiness_detail(pod)
        for pod in agent_pods
        if not k8s.pod_containers_ready(pod)
    ]
    assert not not_ready, "Snapshot agent pod is not ready: " + "; ".join(not_ready)


POD_CONDITION_TIMEOUT_SECONDS = 60


@pytest.mark.environment
def test_snapshot_pods_report_the_ready_condition() -> None:
    config = k8s.E2EConfig.from_env()
    k8s.configure(config)
    deadline = time.monotonic() + POD_CONDITION_TIMEOUT_SECONDS
    while True:
        pods = [
            pod
            for component in ("operator", "snapshot-agent")
            for pod in k8s.list_snapshot_pods(config.namespace, config.release, component)
        ]
        missing = [
            f"{pod.metadata.name} conditions="
            f"{ {c.type: c.status for c in pod.status.conditions or []} }"
            for pod in pods
            if not any(c.type == "Ready" and c.status == "True" for c in pod.status.conditions or [])
        ]
        if pods and not missing:
            return
        if time.monotonic() >= deadline:
            break
        time.sleep(5)
    assert pods, "no Snapshot operator or agent pods were found"
    pytest.fail(
        "Snapshot pods run but do not report Ready=True; the target cluster is not syncing pod "
        "conditions (for example a virtual cluster's status sync), which stalls Deployment "
        "rollouts and restore conditions: " + "; ".join(missing)
    )

