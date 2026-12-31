# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

import contextlib
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from kubernetes import client

from snapshot_benchmarks import nodes
from snapshot_benchmarks.nodes import NO_PAIR_WARNING, NodeChoice, check_resource, choose_nodes

H100 = {
    "nvidia.com/gpu.product": "NVIDIA-H100-80GB-HBM3",
    "nvidia.com/cuda.driver-version.full": "580.95.05",
}


def node(name, labels=H100, gpus="8", ready=True, unschedulable=None, taints=None):
    return client.V1Node(
        metadata=client.V1ObjectMeta(name=name, labels=dict(labels)),
        spec=client.V1NodeSpec(unschedulable=unschedulable, taints=taints),
        status=client.V1NodeStatus(
            allocatable={"nvidia.com/gpu": gpus},
            conditions=[
                client.V1NodeCondition(type="Ready", status="True" if ready else "False")
            ],
        ),
    )


def pod(node_name, gpus, phase="Running", init_gpus=None, ready=True):
    def container(name, count):
        return client.V1Container(
            name=name,
            resources=client.V1ResourceRequirements(
                limits={"nvidia.com/gpu": str(count)} if count else None
            ),
        )

    return client.V1Pod(
        metadata=client.V1ObjectMeta(name=f"pod-{node_name}"),
        spec=client.V1PodSpec(
            node_name=node_name,
            containers=[container("main", gpus)],
            init_containers=[container("init", init_gpus)] if init_gpus else None,
        ),
        status=client.V1PodStatus(
            phase=phase,
            container_statuses=[
                client.V1ContainerStatus(
                    name="agent",
                    ready=ready,
                    image="agent:1",
                    image_id="",
                    restart_count=0,
                )
            ],
        ),
    )


@contextlib.contextmanager
def cluster(node_list, workload_pods=(), agent_nodes=None, unready_agents=()):
    if agent_nodes is None:
        agent_nodes = [n.metadata.name for n in node_list]
    agents = [pod(name, 0) for name in agent_nodes] + [
        pod(name, 0, ready=False) for name in unready_agents
    ]
    api = SimpleNamespace(
        list_node=lambda: SimpleNamespace(items=list(node_list)),
        list_pod_for_all_namespaces=lambda: SimpleNamespace(
            items=list(workload_pods) + agents
        ),
    )
    with (
        patch.object(nodes.client, "CoreV1Api", return_value=api),
        patch.object(
            nodes.k8s, "list_snapshot_pods", return_value=agents
        ) as list_agents,
    ):
        yield list_agents


def choose(**kwargs):
    kwargs.setdefault("gpus", 1)
    return choose_nodes(snapshot_namespace="snapshot", release="snapshot", **kwargs)


class CheckResourceTest(unittest.TestCase):
    def check(self, allocatable):
        def read_node(name):
            return client.V1Node(status=client.V1NodeStatus(allocatable=allocatable[name]))

        api = SimpleNamespace(read_node=read_node)
        with patch.object(nodes.client, "CoreV1Api", return_value=api):
            check_resource("rdma/shared_ib", list(allocatable))

    def test_every_node_offers_it(self):
        self.check({"a": {"rdma/shared_ib": "63"}, "b": {"rdma/shared_ib": "1k"}})

    def test_names_each_node_that_does_not_and_what_it_has(self):
        with self.assertRaises(RuntimeError) as raised:
            self.check(
                {
                    "a": {"rdma/shared_ib": "63"},
                    "b": {"rdma/shared_ib": "0", "cpu": "8"},
                    "c": {"rdma/ib": "8", "example.com/rdma_nic": "1", "rdma/off": "0"},
                    "d": None,
                }
            )
        self.assertEqual(
            str(raised.exception),
            "The ModelExpress options need RDMA. No rdma/shared_ib on: "
            "b (has no RDMA resource); c (has example.com/rdma_nic, rdma/ib); "
            "d (has no RDMA resource). "
            "If your cluster uses another name, pass it with --rdma-resource.",
        )


class ChooseNodesTest(unittest.TestCase):
    def test_first_matching_pair_by_name(self):
        other = dict(H100, **{"nvidia.com/gpu.product": "NVIDIA-B200"})
        with cluster([node("d"), node("c", other), node("b"), node("a", other)]) as agents:
            self.assertEqual(choose(), NodeChoice("a", "c", "tool"))
        agents.assert_called_once_with("snapshot", "snapshot", "snapshot-agent")

    def test_driver_must_match(self):
        newer = dict(H100, **{"nvidia.com/cuda.driver-version.full": "590.1.1"})
        with cluster([node("a"), node("b", newer), node("c")]):
            self.assertEqual(choose(), NodeChoice("a", "c", "tool"))

    def test_driver_major_when_full_is_missing(self):
        major = {
            "nvidia.com/gpu.product": "NVIDIA-H100-80GB-HBM3",
            "nvidia.com/cuda.driver-version.major": "580",
        }
        with cluster([node("a", major), node("b", major)]):
            self.assertEqual(choose(), NodeChoice("a", "b", "tool"))

    def test_no_pair_uses_the_source_node_with_a_warning(self):
        other = dict(H100, **{"nvidia.com/gpu.product": "NVIDIA-B200"})
        with cluster([node("a"), node("b", other)]):
            self.assertEqual(
                choose(), NodeChoice("a", "a", "tool", (NO_PAIR_WARNING,))
            )
        self.assertEqual(
            NO_PAIR_WARNING,
            "No second GPU node passed the checks. "
            "The cold start and the restore ran on the source node.",
        )

    def test_nodes_without_hardware_labels_do_not_pair(self):
        with cluster([node("a", {}), node("b", {})]):
            self.assertEqual(
                choose(), NodeChoice("a", "a", "tool", (NO_PAIR_WARNING,))
            )

    def test_taints_need_tolerations(self):
        taint = client.V1Taint(key="nvidia.com/gpu", value="true", effect="NoSchedule")
        soft = client.V1Taint(key="spot", value="yes", effect="PreferNoSchedule")
        node_list = [node("a", taints=[taint, soft]), node("b", taints=[taint]), node("c")]
        with cluster(node_list):
            self.assertEqual(
                choose(), NodeChoice("c", "c", "tool", (NO_PAIR_WARNING,))
            )
            for toleration in (
                dict(key="nvidia.com/gpu", operator="Equal", value="true", effect="NoSchedule"),
                dict(key="nvidia.com/gpu", operator="Exists"),
                dict(operator="Exists"),
            ):
                with self.subTest(toleration=toleration):
                    self.assertEqual(
                        choose(tolerations=[toleration]), NodeChoice("a", "b", "tool")
                    )
            wrong = dict(key="nvidia.com/gpu", operator="Equal", value="false", effect="NoSchedule")
            self.assertEqual(choose(tolerations=[wrong]).source, "c")

    def test_node_without_a_ready_agent_is_skipped(self):
        with cluster([node("a"), node("b"), node("c")], agent_nodes=["b"], unready_agents=["a"]):
            self.assertEqual(
                choose(), NodeChoice("b", "b", "tool", (NO_PAIR_WARNING,))
            )

    def test_free_gpus_count_only_live_pods(self):
        workload = [
            pod("a", 7),
            pod("b", 4),
            pod("b", 4, phase="Succeeded"),
            pod("b", 4, phase="Failed"),
            pod("c", 1, init_gpus=4),
        ]
        with cluster([node("a"), node("b"), node("c")], workload):
            self.assertEqual(choose(gpus=4), NodeChoice("b", "c", "tool"))
            self.assertEqual(choose(gpus=2), NodeChoice("b", "c", "tool"))

    def test_no_candidate_names_each_node_and_why(self):
        taint = client.V1Taint(key="dedicated", value="x", effect="NoExecute")
        node_list = [
            node("a", ready=False),
            node("b", unschedulable=True),
            node("c", taints=[taint]),
            node("d"),
            node("e", gpus="2"),
        ]
        with cluster(node_list, agent_nodes=["a", "b", "c", "e"]):
            with self.assertRaises(RuntimeError) as raised:
                choose(gpus=4)
        message = str(raised.exception)
        for expected in (
            "a: not Ready",
            "b: unschedulable",
            "c: taint dedicated:NoExecute is not tolerated",
            "d: no ready snapshot-agent pod",
            "e: 2 free GPUs, needs 4",
        ):
            self.assertIn(expected, message)

    def test_both_flags_are_used_as_given(self):
        with cluster([node("a"), node("b", {})], workload_pods=[pod("b", 8)]):
            self.assertEqual(
                choose(source_node="b", measured_node="a"), NodeChoice("b", "a", "flag")
            )

    def test_flagged_node_needs_a_ready_agent(self):
        with cluster([node("a"), node("b")], agent_nodes=["a"]):
            for flags in (dict(source_node="b"), dict(measured_node="b"),
                          dict(source_node="a", measured_node="b")):
                with self.subTest(flags=flags):
                    with self.assertRaisesRegex(RuntimeError, "snapshot-agent pod on node b"):
                        choose(**flags)

    def test_one_flag_pairs_with_a_matching_candidate(self):
        other = dict(H100, **{"nvidia.com/gpu.product": "NVIDIA-B200"})
        with cluster([node("a", other), node("b"), node("c")]):
            self.assertEqual(choose(source_node="c"), NodeChoice("c", "b", "mixed"))
            self.assertEqual(choose(measured_node="b"), NodeChoice("c", "b", "mixed"))
            self.assertEqual(
                choose(source_node="a"),
                NodeChoice("a", "a", "mixed", (NO_PAIR_WARNING,)),
            )


if __name__ == "__main__":
    unittest.main()
