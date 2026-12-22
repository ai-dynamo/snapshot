# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Checkpoint a pod group and relocate both members on two CPU nodes."""

from __future__ import annotations

import os
import shlex
import subprocess
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
from kubernetes import client
from kubernetes.client import ApiException

from snapshot_e2e import group_tcp, k8s, lifecycle, workloads


GROUP_SNAPSHOTS = "podgroupsnapshots"
GROUP_CONTENTS = "podgroupsnapshotcontents"
GROUP_RESTORES = "podgrouprestores"
GROUP_LABEL = "snapshot-e2e-test"
MEMBER_LABEL = "snapshot-e2e.nvidia.com/member"
PROTOCOLS_ANNOTATION = "nvidia.com/snapshot-podgroup-protocols"
TIMEOUT = 180

pytestmark = [
    pytest.mark.pod_group,
    pytest.mark.skipif(
        not k8s.pod_groups_mode(),
        reason="requires a two-node Snapshot installation with pod groups enabled",
    ),
]


def group_nodes(config: k8s.E2EConfig) -> tuple[str, str]:
    agents = k8s.list_snapshot_pods(config.namespace, config.release, "snapshot-agent")
    coordinators = k8s.list_snapshot_pods(
        config.namespace, config.release, "snapshot-coordinator"
    )
    agents_by_node = {
        pod.spec.node_name: pod
        for pod in agents
        if k8s.pod_containers_ready(pod)
        and (pod.metadata.annotations or {}).get(PROTOCOLS_ANNOTATION)
    }
    coordinator_nodes = {
        pod.spec.node_name for pod in coordinators if k8s.pod_containers_ready(pod)
    }
    nodes = sorted(agents_by_node.keys() & coordinator_nodes)
    assert len(nodes) == 2, (
        f"expected two nodes with ready group agents and coordinators, got {nodes!r}"
    )
    # The coordinator CA volume is optional. Kubelet may project the bundle
    # after both DaemonSets report Ready.
    for node in nodes:
        lifecycle.wait_for_file(
            config.namespace,
            agents_by_node[node].metadata.name,
            "/etc/snapshot-coordinator/ca/ca.crt",
            timeout=TIMEOUT,
            container="agent",
        )
    return nodes[0], nodes[1]


def restore_attempt(
    api: client.CustomObjectsApi, namespace: str, snapshot: dict[str, Any]
) -> dict[str, Any] | None:
    name = snapshot["metadata"]["name"]
    items = api.list_namespaced_custom_object(
        lifecycle.GROUP,
        lifecycle.VERSION,
        namespace,
        GROUP_RESTORES,
        label_selector=f"nvidia.com/podgroupsnapshot={name}",
    )["items"]
    if not items:
        return None
    assert len(items) == 1, f"expected one restore attempt for {name}, got {len(items)}"
    attempt = items[0]
    assert attempt["spec"]["snapshotRef"]["uid"] == snapshot["metadata"]["uid"]
    return attempt


def create_group_snapshot(
    config: k8s.E2EConfig,
    run: workloads.TestRun,
    sources: list[client.V1Pod],
    *,
    deadline: int = TIMEOUT,
    template: dict[str, Any] | None = None,
) -> dict[str, Any]:
    members = [
        {
            "id": str(rank),
            "source": {
                "podRef": {
                    "name": pod.metadata.name,
                    "uid": pod.metadata.uid,
                    "containers": [workloads.CONTAINER],
                }
            },
        }
        for rank, pod in enumerate(sources)
    ]
    if template is not None:
        for member in members:
            member["podSnapshotTemplate"] = template
    return client.CustomObjectsApi().create_namespaced_custom_object(
        lifecycle.GROUP,
        lifecycle.VERSION,
        config.namespace,
        GROUP_SNAPSHOTS,
        {
            "apiVersion": f"{lifecycle.GROUP}/{lifecycle.VERSION}",
            "kind": "PodGroupSnapshot",
            "metadata": {"name": run.snapshot_name, "labels": run.labels},
            "spec": {"deadlineSeconds": deadline, "members": members},
        },
    )


def delete_group(config: k8s.E2EConfig, run: workloads.TestRun, *pods: str) -> None:
    namespace = config.namespace
    for pod in pods:
        if k8s.delete_pod(namespace, pod):
            lifecycle.wait_for_pod_deleted(namespace, pod)
    try:
        client.CustomObjectsApi().delete_namespaced_custom_object(
            lifecycle.GROUP, lifecycle.VERSION, namespace, GROUP_SNAPSHOTS, run.snapshot_name
        )
    except ApiException as exc:
        if exc.status != 404:
            raise
    lifecycle.wait_for_custom_object_deleted(namespace, run.snapshot_name, GROUP_SNAPSHOTS)


def group_members(run: workloads.TestRun) -> list[workloads.TestRun]:
    return [
        replace(
            run,
            source_pod=f"{run.source_pod}-{rank}",
            restore_pod=f"{run.restore_pod}-{rank}",
            source_token=f"{run.source_token}-{rank}",
            restore_token=f"{run.restore_token}-{rank}",
        )
        for rank in range(2)
    ]


def group_destination(
    config: k8s.E2EConfig, member: workloads.TestRun, rank: int, node: str,
) -> dict[str, Any]:
    pod = workloads.restore_pod(config=config, run=member, gpu=False)
    pod["spec"]["affinity"] = workloads.same_node_affinity(node)
    pod["spec"]["containers"][0]["startupProbe"]["failureThreshold"] = 2**31 - 1
    pod["metadata"]["labels"][MEMBER_LABEL] = str(rank)
    pod["metadata"]["annotations"] = {
        "nvidia.com/restore-from-group": member.snapshot_name,
        "nvidia.com/restore-group-labels": GROUP_LABEL,
        "nvidia.com/restore-member-label": MEMBER_LABEL,
    }
    return pod


def test_pod_group_restores_on_swapped_nodes(config: k8s.E2EConfig) -> None:
    namespace = config.namespace
    source_nodes = group_nodes(config)
    restore_nodes = source_nodes[::-1]
    run = workloads.TestRun.new("pod-group")
    ranks = group_members(run)
    api = client.CustomObjectsApi()
    try:
        for member, node in zip(ranks, source_nodes, strict=True):
            pod = workloads.source_pod(config=config, run=member, gpu=False)
            pod["spec"]["affinity"] = workloads.same_node_affinity(node)
            k8s.create_pod(pod)

        sources = [
            lifecycle.wait_for_pod_ready(namespace, member.source_pod, timeout=TIMEOUT)
            for member in ranks
        ]
        assert tuple(pod.spec.node_name for pod in sources) == source_nodes
        observations = [
            lifecycle.wait_for_state_observations(
                namespace, member.source_pod, member.source_token,
                gpu=False, minimum=1, timeout=TIMEOUT,
            )
            for member in ranks
        ]
        create_group_snapshot(config, run, sources)
        snapshot = lifecycle.wait_for_condition(
            namespace, run.snapshot_name, plural=GROUP_SNAPSHOTS,
            condition_type="Ready", timeout=TIMEOUT,
        )
        assert snapshot["status"]["checkpointedMembers"] == len(ranks)
        assert (lifecycle.condition(snapshot, "Admitted") or {}).get("reason") == "Committed"
        bound = snapshot["status"]["boundGroupContentRef"]
        content = lifecycle.wait_for_condition(
            None, bound["name"], plural=GROUP_CONTENTS,
            condition_type="Ready", timeout=TIMEOUT,
        )
        assert content["metadata"]["uid"] == bound["uid"]

        for rank, (member, node) in enumerate(zip(ranks, restore_nodes, strict=True)):
            k8s.create_pod(group_destination(config, member, rank, node))

        attempt = lifecycle.wait_for(
            f"the operator to create an attempt for {run.snapshot_name}",
            lambda: restore_attempt(api, namespace, snapshot),
            TIMEOUT,
        )
        attempt = lifecycle.wait_for_condition(
            namespace, attempt["metadata"]["name"], plural=GROUP_RESTORES,
            condition_type="Ready", timeout=TIMEOUT,
        )
        assert (lifecycle.condition(attempt, "Admitted") or {}).get("reason") == "Committed"
        assert attempt["status"]["releasedMembers"] == len(ranks)
        members = {member["id"]: member for member in attempt["status"]["members"]}
        for rank, (member, node, count) in enumerate(
            zip(ranks, restore_nodes, observations, strict=True)
        ):
            restored = lifecycle.wait_for_pod_ready(namespace, member.restore_pod, timeout=TIMEOUT)
            assert restored.spec.node_name == node
            assert restored.metadata.uid != sources[rank].metadata.uid
            assert members[str(rank)]["pod"]["uid"] == restored.metadata.uid
            assert members[str(rank)]["phase"] == "Released"
            assert lifecycle.pod_condition(restored, lifecycle.RESTORED_CONDITION).status == "True"
            release = k8s.exec_command(
                namespace, member.restore_pod,
                f"grep -Fx {shlex.quote('attempt=' + attempt['metadata']['uid'])} "
                f"{workloads.RESTORE_DONE}",
            )
            assert release.strip() == f"attempt={attempt['metadata']['uid']}"
            lifecycle.assert_restored_state(
                namespace, member.restore_pod, source_token=member.source_token,
                restore_token=member.restore_token, checkpoint_observations=count,
                gpu=False, proxy=lifecycle.restore_proxy_on(config, node),
            )
    finally:
        # Restore Pods go first so their attempts release the snapshot's hold.
        delete_group(
            config, run, *(member.restore_pod for member in ranks),
            *(member.source_pod for member in ranks),
        )


def add_sidecar(pod: dict[str, Any], image: str) -> None:
    # Only "main" belongs to the group. Its peer also connects to this
    # uncaptured process on the same Pod IP, on a different port.
    pod["spec"]["containers"].append({
        "name": "sidecar",
        "image": image,
        "imagePullPolicy": "IfNotPresent",
        "command": group_tcp.command("sidecar"),
        "startupProbe": {"tcpSocket": {"port": 7101}, "periodSeconds": 1},
    })


@pytest.mark.parametrize("fail_dump", [False, True], ids=["restore", "dump-failure"])
@pytest.mark.skipif(
    not k8s.bool_env("SNAPSHOT_E2E_PAUSE_CRIU"),
    reason="requires permission to pause CRIU in disposable k3d agents",
)
def test_pod_group_tcp(config: k8s.E2EConfig, fail_dump: bool) -> None:
    ns = config.namespace
    nodes = group_nodes(config)
    a, b = group_tcp.agents_for_test(config, nodes)
    run = workloads.TestRun.new("group-tcp")
    receiver, sender = group_members(run)
    try:
        pod = workloads.source_pod(config=config, run=receiver, gpu=False)
        pod["spec"]["affinity"] = workloads.same_node_affinity(nodes[0])
        pod["spec"]["containers"][0]["command"] = group_tcp.command("receiver")
        add_sidecar(pod, receiver.image)
        k8s.create_pod(pod)
        first = lifecycle.wait_for_pod_ready(ns, receiver.source_pod, timeout=TIMEOUT)
        lifecycle.wait_for_file(ns, receiver.source_pod, f"{workloads.CONTROL_DIR}/listening")

        pod = workloads.source_pod(config=config, run=sender, gpu=False)
        pod["spec"]["affinity"] = workloads.same_node_affinity(nodes[1])
        pod["spec"]["containers"][0]["command"] = group_tcp.command("sender", first.status.pod_ip)
        k8s.create_pod(pod)
        second = lifecycle.wait_for_pod_ready(ns, sender.source_pod, timeout=TIMEOUT)
        for rank in (receiver, sender):
            lifecycle.wait_for_file(ns, rank.source_pod, workloads.SOURCE_READY, timeout=30)

        # Both agents must have installed the ingress and egress links before
        # either dump. Let A finish its dump before B can proceed or fail.
        baseline = {agent: agent.links() for agent in (a, b)}
        with b.pause_criu(fail=fail_dump) as wait_b:
            with a.expect_log("CRIU dump completed"):
                with a.pause_criu() as wait_a:
                    create_group_snapshot(config, run, [first, second])
                    wait_a()
                    wait_b()
                    for agent in (a, b):
                        assert len(agent.links() - baseline[agent]) == 2
            lifecycle.wait_for_container_exit(ns, receiver.source_pod, timeout=30)
            assert len(b.links() - baseline[b]) == 2

        snapshot = lifecycle.wait_for_condition(
            ns, run.snapshot_name, plural=GROUP_SNAPSHOTS,
            condition_type="Failed" if fail_dump else "Ready", timeout=TIMEOUT,
        )
        assert (lifecycle.condition(snapshot, "Admitted") or {}).get("reason") == "Committed"
        lifecycle.wait_for_container_exit(ns, sender.source_pod, timeout=30)
        for agent in (a, b):
            lifecycle.wait_for(
                f"source filters to be removed on {agent.name}",
                lambda: True if agent.links() == baseline[agent] else None,
                30, poll_interval=0.5,
            )
        if fail_dump:
            failure = lifecycle.condition(snapshot, "Failed")
            assert failure["reason"] == "MemberFailed", failure
            return

        # After swapping nodes, B (the sender) restores first. Its saved
        # socket has a full send queue while A has no socket to receive it.
        with b.pause_criu(restore=True) as wait_receiver:
            with a.expect_log("CRIU post-restore: process restored"):
                pod = group_destination(config, receiver, 0, nodes[1])
                add_sidecar(pod, receiver.image)
                k8s.create_pod(pod)
                k8s.create_pod(group_destination(config, sender, 1, nodes[0]))
                wait_receiver()

        api = client.CustomObjectsApi()
        attempt = lifecycle.wait_for(
            "the group restore attempt", lambda: restore_attempt(api, ns, snapshot), TIMEOUT,
        )
        lifecycle.wait_for_condition(
            ns, attempt["metadata"]["name"], plural=GROUP_RESTORES,
            condition_type="Ready", timeout=TIMEOUT,
        )
        for rank, source in ((receiver, first), (sender, second)):
            restored = lifecycle.wait_for_pod_ready(ns, rank.restore_pod, timeout=TIMEOUT)
            assert restored.status.pod_ip != source.status.pod_ip
            lifecycle.wait_for_file(
                ns, rank.restore_pod, f"{workloads.CONTROL_DIR}/tcp-verified", timeout=60,
            )
    finally:
        delete_group(
            config, run, receiver.restore_pod, sender.restore_pod,
            receiver.source_pod, sender.source_pod,
        )


def projected_token(path: str, audience: str) -> dict[str, Any]:
    return {"serviceAccountToken": {
        "path": path, "audience": audience, "expirationSeconds": 600,
    }}


def run_coordinator_probe(
    config: k8s.E2EConfig, name: str, node: str, attempt: str, binary: Path,
) -> None:
    agent = next(
        pod for pod in k8s.list_snapshot_pods(config.namespace, config.release, "snapshot-agent")
        if pod.spec.node_name == node and k8s.pod_containers_ready(pod)
    )
    coordinator = next(
        pod for pod in k8s.list_snapshot_pods(
            config.namespace, config.release, "snapshot-coordinator"
        )
        if pod.spec.node_name == node and k8s.pod_containers_ready(pod)
    )
    volumes = {volume.name: volume for volume in agent.spec.volumes}
    audience = volumes["coordinator-token"].projected.sources[0].service_account_token.audience
    ca_volume = client.ApiClient().sanitize_for_serialization(volumes["coordinator-ca"])
    agent_container = next(c for c in agent.spec.containers if c.name == "agent")
    args = agent_container.args
    port = next(arg.split("=", 1)[1] for arg in args if arg.startswith("--coordinator-port="))
    server_name = next(
        arg.split("=", 1)[1] for arg in args if arg.startswith("--coordinator-server-name=")
    )
    k8s.create_pod({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {"namespace": config.namespace, "name": name},
        "spec": {
            "affinity": workloads.same_node_affinity(node),
            "serviceAccountName": agent.spec.service_account_name,
            "automountServiceAccountToken": False,
            "restartPolicy": "Never",
            "terminationGracePeriodSeconds": 1,
            "containers": [{
                "name": "probe",
                "image": agent_container.image,
                "command": ["sleep", "1200"],
                "securityContext": {"allowPrivilegeEscalation": False},
                "volumeMounts": [
                    {"name": "coordinator-ca", "mountPath": "/var/run/coordinator-ca", "readOnly": True},
                    {"name": "tokens", "mountPath": "/var/run/coordinator-tokens", "readOnly": True},
                ],
            }],
            "volumes": [
                ca_volume,
                {"name": "tokens", "projected": {"sources": [
                    projected_token("token", audience),
                    projected_token("wrong-audience", audience + "-wrong"),
                ]}},
            ],
        },
    })
    pod = lifecycle.wait_for_pod_ready(config.namespace, name, timeout=TIMEOUT)
    assert pod.spec.node_name == node
    kubectl = ["kubectl", "--namespace", config.namespace]
    if config.kubeconfig:
        kubectl += ["--kubeconfig", config.kubeconfig]
    with binary.open("rb") as program:
        subprocess.run(
            [*kubectl, "exec", "-i", name, "--", "sh", "-c",
             "cat >/tmp/coordinator.test && chmod 700 /tmp/coordinator.test"],
            stdin=program, check=True, timeout=90,
        )
    subprocess.run(
        [*kubectl, "exec", name, "--", "/tmp/coordinator.test",
         "-test.run=^TestKubernetesCoordinatorTokens$", "-test.v", "-test.timeout=12m",
         f"-coordinator={coordinator.status.pod_ip}:{port}", f"-server-name={server_name}",
         f"-attempt={attempt}"],
        check=True, timeout=750,
    )


def test_pod_group_coordinator_tokens(config: k8s.E2EConfig) -> None:
    binary = Path(os.environ["SNAPSHOT_E2E_COORDINATOR_TEST"])
    assert binary.is_file(), f"coordinator test binary does not exist: {binary}"
    nodes = group_nodes(config)
    run = workloads.TestRun.new("group-auth")
    ranks = [replace(run, source_pod=f"{run.source_pod}-{rank}") for rank in range(2)]
    probe = f"{run.source_pod}-probe"
    try:
        for member, node in zip(ranks, nodes, strict=True):
            pod = workloads.source_pod(config=config, run=member, gpu=False)
            pod["spec"]["affinity"] = workloads.same_node_affinity(node)
            k8s.create_pod(pod)
        sources = [
            lifecycle.wait_for_pod_ready(config.namespace, member.source_pod, timeout=TIMEOUT)
            for member in ranks
        ]
        assert tuple(pod.spec.node_name for pod in sources) == nodes
        # The agents wait on this probe before joining. The real coordinator
        # can authenticate both ranks without two agents using the same rank.
        snapshot = create_group_snapshot(
            config, run, sources, deadline=900,
            template={"containers": [{
                "name": workloads.CONTAINER,
                "checkpointReadinessProbe": {"file": {"path": workloads.CHECKPOINT_READY}},
            }]},
        )
        run_coordinator_probe(config, probe, nodes[0], snapshot["metadata"]["uid"], binary)
    finally:
        delete_group(config, run, probe, *(member.source_pod for member in ranks))
