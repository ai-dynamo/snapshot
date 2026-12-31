# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Choose the source node and the measured node for `compare`.

Both options run on the measured node, so hardware does not explain the
difference between them. The source node only takes the checkpoint.
"""

from __future__ import annotations

from dataclasses import dataclass

from kubernetes import client
from snapshot_e2e import k8s

GPU_RESOURCE = "nvidia.com/gpu"
GPU_PRODUCT_LABEL = "nvidia.com/gpu.product"
DRIVER_LABELS = (
    "nvidia.com/cuda.driver-version.full",
    "nvidia.com/cuda.driver-version.major",
)
NO_PAIR_WARNING = (
    "No second GPU node passed the checks. "
    "The cold start and the restore ran on the source node."
)


@dataclass(frozen=True)
class NodeChoice:
    source: str
    measured: str
    chosen_by: str
    warnings: tuple[str, ...] = ()


def _tolerated(taint, tolerations):
    for toleration in tolerations:
        if toleration.get("effect") and toleration["effect"] != taint.effect:
            continue
        if toleration.get("operator", "Equal") == "Exists":
            if not toleration.get("key") or toleration["key"] == taint.key:
                return True
        elif toleration.get("key") == taint.key and (
            toleration.get("value") or ""
        ) == (taint.value or ""):
            return True
    return False


def _pod_gpus(pod):
    def limit(container):
        limits = (container.resources and container.resources.limits) or {}
        return int(limits.get(GPU_RESOURCE, 0))

    running = sum(limit(c) for c in pod.spec.containers or [])
    init = max((limit(c) for c in pod.spec.init_containers or []), default=0)
    return max(running, init)


def _hardware(node):
    labels = node.metadata.labels or {}
    driver = next((labels[k] for k in DRIVER_LABELS if labels.get(k)), None)
    return labels.get(GPU_PRODUCT_LABEL), driver


def _problem(node, agents, used, gpus, tolerations):
    """Why `node` cannot run the comparison, or None when it can."""
    conditions = (node.status and node.status.conditions) or []
    if not any(c.type == "Ready" and c.status == "True" for c in conditions):
        return "not Ready"
    if node.spec and node.spec.unschedulable:
        return "unschedulable"
    for taint in (node.spec and node.spec.taints) or []:
        if taint.effect in ("NoSchedule", "NoExecute") and not _tolerated(
            taint, tolerations
        ):
            return f"taint {taint.key}:{taint.effect} is not tolerated"
    name = node.metadata.name
    if name not in agents:
        return "no ready snapshot-agent pod"
    allocatable = int(((node.status and node.status.allocatable) or {}).get(GPU_RESOURCE, 0))
    free = allocatable - used.get(name, 0)
    if free < gpus:
        return f"{free} free GPUs, needs {gpus}"
    return None


def check_resource(resource: str, names: list[str]) -> None:
    """Fails when one of the nodes does not offer `resource`. Without this
    check, a Pod that requests it stays Pending until the timeout."""
    api = client.CoreV1Api()
    missing = []
    for name in names:
        allocatable = api.read_node(name).status.allocatable or {}
        offered = sorted(key for key, count in allocatable.items() if count != "0")
        if resource not in offered:
            others = [key for key in offered if "rdma" in key.lower()]
            missing.append(f"{name} (has {', '.join(others) or 'no RDMA resource'})")
    if missing:
        raise RuntimeError(
            f"The ModelExpress options need RDMA. No {resource} on: "
            + "; ".join(missing)
            + ". If your cluster uses another name, pass it with --rdma-resource."
        )


def choose_nodes(
    *,
    snapshot_namespace: str,
    release: str,
    gpus: int,
    tolerations: list[dict] | None = None,
    source_node: str | None = None,
    measured_node: str | None = None,
) -> NodeChoice:
    agents = {
        pod.spec.node_name
        for pod in k8s.list_snapshot_pods(snapshot_namespace, release, "snapshot-agent")
        if pod.spec.node_name and k8s.pod_containers_ready(pod)
    }
    for flag in (source_node, measured_node):
        if flag and flag not in agents:
            raise RuntimeError(f"No ready snapshot-agent pod on node {flag}")
    if source_node and measured_node:
        return NodeChoice(source_node, measured_node, "flag")

    api = client.CoreV1Api()
    nodes = sorted(api.list_node().items, key=lambda n: n.metadata.name)
    used: dict[str, int] = {}
    for pod in api.list_pod_for_all_namespaces().items:
        if pod.spec.node_name and pod.status.phase not in ("Succeeded", "Failed"):
            used[pod.spec.node_name] = used.get(pod.spec.node_name, 0) + _pod_gpus(pod)
    problems = {
        node.metadata.name: _problem(node, agents, used, gpus, tolerations or [])
        for node in nodes
    }
    candidates = [n for n in nodes if problems[n.metadata.name] is None]

    fixed = source_node or measured_node
    if fixed:
        hardware = next(
            (_hardware(n) for n in nodes if n.metadata.name == fixed), (None, None)
        )
        other = next(
            (
                n.metadata.name
                for n in candidates
                if n.metadata.name != fixed
                and None not in hardware
                and _hardware(n) == hardware
            ),
            None,
        )
        warnings = () if other else (NO_PAIR_WARNING,)
        other = other or fixed
        if source_node:
            return NodeChoice(source_node, other, "mixed", warnings)
        return NodeChoice(other, measured_node, "mixed", warnings)

    if not candidates:
        detail = "; ".join(f"{name}: {why}" for name, why in problems.items())
        raise RuntimeError(
            f"No node can run the comparison with {gpus} GPUs. "
            + (detail or "The cluster has no nodes.")
        )
    for index, source in enumerate(candidates):
        hardware = _hardware(source)
        if None in hardware:
            continue
        for measured in candidates[index + 1 :]:
            if _hardware(measured) == hardware:
                return NodeChoice(source.metadata.name, measured.metadata.name, "tool")
    source = candidates[0].metadata.name
    return NodeChoice(source, source, "tool", (NO_PAIR_WARNING,))
