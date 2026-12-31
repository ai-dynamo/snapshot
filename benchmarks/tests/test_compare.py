# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

import contextlib
import io
import json
import re
import socket
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from kubernetes import client

from snapshot_benchmarks import cli, compare, results
from snapshot_benchmarks.endpoint import EndpointUnavailable, PortForwardEndpoint
from snapshot_benchmarks.engines import ModelSpec
from snapshot_benchmarks.nodes import NodeChoice
from snapshot_benchmarks.run import CleanupError
from snapshot_benchmarks.schema import (
    AgentLogPhases,
    BenchmarkEnvironment,
    CompareAttempt,
    CompareCheckpoint,
    CompareOption,
    GpuIdentity,
)
from snapshot_benchmarks.servers import SERVERS
from snapshot_benchmarks.snapshot_storage import SnapshotStorage

SERVER = SERVERS["vllm"]
MODEL = ModelSpec("Qwen3 0.6B", "/hf-cache/Qwen3-0.6B")
GOOD = {"choices": [{"text": " Paris."}]}
WRONG = {"choices": [{"text": " Lyon."}]}


def config(**overrides):
    values = dict(
        workload_namespace="workloads",
        snapshot_namespace="snapshot",
        release="snapshot",
        kubeconfig=None,
        context="test-context",
        model_pvc="models",
    )
    values.update(overrides)
    return compare.CompareConfig(**values)


class FakeClock:
    """`sleep` and each request move the clock; nothing else does."""

    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds


def pod(
    name,
    *,
    node="node-b",
    phase="Running",
    scheduled=True,
    running=True,
    ready=True,
    restored=None,
):
    conditions = []
    if scheduled:
        conditions.append(client.V1PodCondition(type="PodScheduled", status="True"))
    if ready:
        conditions.append(client.V1PodCondition(type="Ready", status="True"))
    if restored:
        status, reason = restored
        conditions.append(
            client.V1PodCondition(type="nvidia.com/Restored", status=status, reason=reason)
        )
    state = client.V1ContainerState(
        running=client.V1ContainerStateRunning() if running else None
    )
    return client.V1Pod(
        metadata=client.V1ObjectMeta(name=name, namespace="workloads", uid=name + "-uid"),
        spec=client.V1PodSpec(node_name=node, containers=[client.V1Container(name="main")]),
        status=client.V1PodStatus(
            phase=phase,
            conditions=conditions,
            container_statuses=[
                client.V1ContainerStatus(
                    name="main", state=state, ready=ready, restart_count=0, image="i", image_id="i"
                )
            ],
        ),
    )


class ScriptedEndpoint:
    """Returns the scripted answers in order; each request takes 0.5 s."""

    def __init__(self, clock, answers):
        self.clock = clock
        self.answers = list(answers)
        self.calls = []

    def factory(self, namespace, pod_name, port):
        self.calls.append(("open", namespace, pod_name, port))
        return self

    def post_json(self, path, body, timeout):
        self.calls.append(("post", path, body))
        answer = self.answers.pop(0) if len(self.answers) > 1 else self.answers[0]
        # ("held", seconds, answer) is a request that takes `seconds`.
        if isinstance(answer, tuple) and answer[0] == "held":
            self.clock.sleep(answer[1])
            answer = answer[2]
        else:
            self.clock.sleep(0.5)
        if isinstance(answer, Exception):
            raise answer
        return answer


def time_start(pods, answers, *, timeout=60, require_restore=False):
    clock = FakeClock()
    endpoint = ScriptedEndpoint(clock, answers)
    reads = iter(pods)
    last = []

    def read_pod(namespace, name):
        last[:] = [next(reads, last[0] if last else None)]
        return last[0]

    with patch("snapshot_benchmarks.compare.k8s.read_pod", side_effect=read_pod):
        values = compare.time_start(
            "workloads",
            "bench-cold-x-1",
            SERVER,
            MODEL,
            timeout=timeout,
            require_restore=require_restore,
            endpoint_factory=endpoint.factory,
            clock=clock,
            sleep=lambda _: clock.sleep(1.0),
        )
    return values, endpoint


class ClockTests(unittest.TestCase):
    def test_clock_runs_from_scheduled_to_first_correct_answer(self):
        values, endpoint = time_start(
            [
                pod("p", scheduled=False, running=False, ready=False),
                pod("p", running=False, ready=False),
                pod("p", ready=False),
                pod("p", ready=False),
                pod("p"),
            ],
            [(503, None), (200, WRONG), (200, GOOD)],
        )
        # t=0 unscheduled; t=1 scheduled (start); t=2 running, 503; t=3.5 wrong
        # answer; t=5 Ready, correct answer returns at t=5.5.
        self.assertEqual(values["total_seconds"], 4.5)
        self.assertEqual(values["container_started_seconds"], 1.0)
        self.assertEqual(values["ready_seconds"], 4.0)
        self.assertEqual(values["poll_round_trip_seconds"], 0.5)
        self.assertEqual(values["poll_count"], 3)
        self.assertEqual(values["max_failed_poll_seconds"], 0.5)
        self.assertEqual(values["answer"], " Paris.")
        posts = [c for c in endpoint.calls if c[0] == "post"]
        self.assertEqual(len(posts), 3)
        self.assertEqual(posts[0][1:], SERVER.completion_request(MODEL))
        self.assertEqual(endpoint.calls[0], ("open", "workloads", "bench-cold-x-1", 8000))

    def test_longest_failed_poll_is_kept(self):
        values, _ = time_start(
            [pod("p")],
            [(200, WRONG), ("held", 60.0, EndpointUnavailable("dropped")), (503, None), (200, GOOD)],
            timeout=120,
        )
        self.assertEqual(values["max_failed_poll_seconds"], 60.0)
        self.assertEqual(values["poll_count"], 4)
        self.assertEqual(values["poll_round_trip_seconds"], 0.5)

    def test_answer_before_ready_leaves_ready_unset(self):
        values, _ = time_start([pod("p", ready=False)], [(200, GOOD)])
        self.assertEqual(values["max_failed_poll_seconds"], 0.0)
        self.assertEqual(values["total_seconds"], 0.5)
        self.assertEqual(values["container_started_seconds"], 0.0)
        self.assertIsNone(values["ready_seconds"])

    def test_unavailable_endpoint_and_bad_body_keep_polling(self):
        values, _ = time_start(
            [pod("p")],
            [EndpointUnavailable("no forward"), (200, None), (200, {"x": 1}), (200, GOOD)],
        )
        self.assertEqual(values["total_seconds"], 3 * 1.5 + 0.5)

    def test_no_correct_answer_times_out(self):
        with self.assertRaisesRegex(TimeoutError, "no correct answer in 5s"):
            time_start([pod("p")], [(200, WRONG)], timeout=5)

    def test_unscheduled_pod_times_out(self):
        with self.assertRaises(TimeoutError):
            time_start([pod("p", scheduled=False, running=False)], [(200, GOOD)], timeout=3)

    def test_terminal_pod_fails(self):
        with self.assertRaisesRegex(RuntimeError, "phase Failed"):
            time_start([pod("p", phase="Failed")], [(200, GOOD)])

    def test_restore_requires_restore_succeeded(self):
        values, _ = time_start(
            [pod("p", restored=("True", "RestoreSucceeded"))],
            [(200, GOOD)],
            require_restore=True,
        )
        self.assertEqual(values["total_seconds"], 0.5)
        for restored in (("False", "RestoreFailed"), ("True", "RestorePartiallySucceeded")):
            with self.assertRaisesRegex(RuntimeError, "not restored"):
                time_start([pod("p", restored=restored)], [(200, GOOD)], require_restore=True)

    def test_restored_condition_may_follow_the_answer(self):
        values, _ = time_start(
            [
                pod("p", ready=False),
                pod("p", ready=False, restored=("False", "RestoreInProgress")),
                pod("p", restored=("True", "RestoreSucceeded")),
            ],
            [(200, GOOD)],
            require_restore=True,
        )
        self.assertEqual(values["total_seconds"], 0.5)
        self.assertIsNone(values["ready_seconds"])

    def test_pending_reason_at_answer_then_success_passes(self):
        values, _ = time_start(
            [
                pod("p", restored=("False", "ContentPending")),
                pod("p", restored=("False", "SnapshotPending")),
                pod("p", restored=("Unknown", "PostRestoreCleanupPending")),
                pod("p", restored=("True", "RestoreSucceeded")),
            ],
            [(200, GOOD)],
            require_restore=True,
        )
        self.assertEqual(values["total_seconds"], 0.5)

    def test_final_failure_reasons_fail_and_other_reasons_wait(self):
        for reason in ("RestoreIncompatible", "StoreUnavailable"):
            with self.assertRaisesRegex(RuntimeError, reason):
                time_start(
                    [pod("p", restored=("False", reason))],
                    [(200, GOOD)],
                    require_restore=True,
                )
        # A reason this tool does not know is not a pass: it waits, then times out.
        with self.assertRaisesRegex(TimeoutError, "RestoreSucceeded"):
            time_start(
                [pod("p", restored=("True", "ColdStartRequested"))],
                [(200, GOOD)],
                timeout=4,
                require_restore=True,
            )

    def test_restore_without_condition_times_out(self):
        with self.assertRaisesRegex(TimeoutError, "RestoreSucceeded"):
            time_start([pod("p")], [(200, GOOD)], timeout=4, require_restore=True)


def manifest(name, **kwargs):
    return {"metadata": {"name": name}, "spec": kwargs}


@contextlib.contextmanager
def cluster(choice=NodeChoice("node-a", "node-b", "tool")):
    """Fakes the Kubernetes and worker-1 boundaries of `run_compare`."""
    events = []
    pods = {}
    stores_used = []
    clock = FakeClock()

    def create_pod(body):
        name = body["metadata"]["name"]
        events.append(("create", name, body["spec"].get("node")))
        restored = ("True", "RestoreSucceeded") if "restore" in name else None
        phase = "Succeeded" if "prepare" in name else "Running"
        pods[name] = pod(name, node=body["spec"].get("node"), phase=phase, restored=restored)
        return pods[name]

    def delete_pod(namespace, name):
        events.append(("delete", name))

    def create_podsnapshot(
        namespace, name, pod_name, uid, *, container, containers, store_name=None
    ):
        stores_used.append(store_name)
        events.append(("snapshot", name, pod_name, uid, container, containers))
        clock.sleep(1.0)
        return {}

    def ready(namespace, name, condition, *, timeout):
        return pods[name]

    def endpoint(namespace, name, port):
        return Mock(post_json=Mock(side_effect=lambda *a: (clock.sleep(2.0), (200, GOOD))[1]))

    snapshot = {"status": {"boundSnapshotContentName": "content"}}
    content = {"metadata": {"name": "content", "uid": "content-uid"}}
    report = dict(success=True, weights_bytes=1000, node_page_cache_dropped=True, resident_pages_after=0)
    boundaries = {
        "load_config": None,
        "_git_sha": "abc1234",
        "nodes.choose_nodes": choice,
        "nodes.check_resource": None,
        "compare_workload.prepare_configmap": lambda ns, name: manifest(name),
        "compare_workload.build_prepare_pod": lambda model, *, name, node, **kw: manifest(
            name,
            node=node,
            initContainers=[{"name": "model-weights"}],
            containers=[{"name": "drop-page-cache"}],
        ),
        "compare_workload.build_cold_start_pod": lambda s, m, *, name, node, **kw: manifest(
            name, node=node
        ),
        "compare_workload.build_source_pod": lambda s, m, *, name, node, **kw: manifest(
            name, node=node
        ),
        "compare_workload.build_restore_pod": lambda s, m, *, name, node, snapshot_name, **kw: manifest(
            name, node=node, snapshot=snapshot_name
        ),
        "compare_workload.prepare_report_container": lambda drop: "drop-page-cache",
        "compare_workload.parse_prepare_report": lambda text: dict(report),
        "k8s.create_pod": create_pod,
        "k8s.delete_pod": delete_pod,
        "k8s.read_pod": lambda namespace, name: pods[name],
        "k8s.pod_logs": "pod log",
        "lifecycle.wait_for": lambda description, fn, timeout, **kw: fn(),
        "lifecycle.wait_for_pod_deleted": None,
        "lifecycle.create_podsnapshot": create_podsnapshot,
        "lifecycle.wait_for_snapshot_ready": (snapshot, content),
        "lifecycle.delete_podsnapshot": None,
        "lifecycle.delete_podsnapshotcontent": None,
        "lifecycle.wait_for_custom_object_deleted": None,
        "metadata.collect_environment": BenchmarkEnvironment(),
        "metadata.storage_backend": ("fast", "csi.example.com"),
        "snapshot_storage.check_store": None,
        "snapshot_storage.find": SnapshotStorage(
            "pvc", store="default", claim="checkpoints", directory="/checkpoints"
        ),
        "lifecycle.checkpoint_agent_pod": "agent-pod",
        "metadata.collect_gpu_identity": GpuIdentity(gpu_product="GPU", gpu_driver_version="1"),
        "metadata.engine_version": "0.35.0",
        "measurement.checkpoint_measurement": (123456, 12.3),
        "measurement.agent_log": lambda cfg, node, path: path.write_text("agent log"),
        "_collect_agent_log_phases": AgentLogPhases(log_line_found=True, duration=3.0),
        "_wait_for_pod_condition": ready,
    }
    with contextlib.ExitStack() as stack:
        mocks = {}
        for name, value in boundaries.items():
            kwargs = dict(side_effect=value) if callable(value) else dict(return_value=value)
            mocks[name] = stack.enter_context(
                patch("snapshot_benchmarks.compare." + name, **kwargs)
            )
        mocks["api"] = stack.enter_context(
            patch("snapshot_benchmarks.compare.client.CoreV1Api")
        ).return_value
        mocks["events"] = events
        mocks["stores_used"] = stores_used
        mocks["pods"] = pods
        mocks["clock"] = clock
        mocks["endpoint"] = endpoint
        yield mocks


def run(mocks, tmp, cfg=None, **kwargs):
    return compare.run_compare(
        cfg or config(),
        SERVER,
        MODEL,
        image="vllm:test",
        evidence_dir=Path(tmp),
        run_id="abc123",
        progress=lambda _: None,
        endpoint_factory=mocks["endpoint"],
        clock=mocks["clock"],
        sleep=mocks["clock"].sleep,
        **kwargs,
    )


class RunCompareTests(unittest.TestCase):
    def test_storage_comes_from_the_finished_snapshot(self):
        with tempfile.TemporaryDirectory() as tmp, cluster() as mocks:
            result = run(mocks, tmp)
            self.assertEqual(mocks["stores_used"], [None])
            mocks["snapshot_storage.check_store"].assert_not_called()
            env = result.environment
            self.assertEqual((env.snapshot_store, env.snapshot_store_type), ("default", "pvc"))
            self.assertEqual((env.storage_class, env.weights_storage_class), ("fast", "fast"))
            kwargs = mocks["measurement.checkpoint_measurement"].call_args.kwargs
            self.assertEqual(kwargs["root"], "/checkpoints/artifacts/content-uid/containers/main")

    def test_named_s3_store(self):
        with tempfile.TemporaryDirectory() as tmp, cluster() as mocks:
            mocks["snapshot_storage.find"].return_value = SnapshotStorage("s3", store="bucket")
            mocks["measurement.checkpoint_measurement"].return_value = (None, 12.3)
            result = run(mocks, tmp, config(snapshot_store="bucket"))
            mocks["snapshot_storage.check_store"].assert_called_once_with("bucket")
            self.assertEqual(mocks["stores_used"], ["bucket"])
            self.assertFalse(mocks["measurement.checkpoint_measurement"].call_args.kwargs["files"])
            self.assertEqual(result.environment.snapshot_store_type, "s3")
            self.assertIsNone(result.environment.storage_class)
            self.assertIsNone(result.checkpoint.snapshot_bytes)

    def test_unusable_store_stops_before_the_first_pod(self):
        with tempfile.TemporaryDirectory() as tmp, cluster() as mocks:
            mocks["snapshot_storage.check_store"].side_effect = RuntimeError("not Ready")
            with self.assertRaisesRegex(RuntimeError, "not Ready"):
                run(mocks, tmp, config(snapshot_store="bucket"))
            self.assertEqual(mocks["events"], [])

    def test_order_of_operations_and_nodes(self):
        with tempfile.TemporaryDirectory() as tmp, cluster() as mocks:
            result = run(mocks, tmp, config(cold_start_count=2, restore_count=2))
            events = [e[:2] if e[0] != "snapshot" else e[:2] for e in mocks["events"]]
            self.assertEqual(
                events,
                [
                    ("create", "bench-prepare-abc123-1"),
                    ("delete", "bench-prepare-abc123-1"),
                    ("create", "bench-cold-abc123-1"),
                    ("delete", "bench-cold-abc123-1"),
                    ("create", "bench-prepare-abc123-2"),
                    ("delete", "bench-prepare-abc123-2"),
                    ("create", "bench-cold-abc123-2"),
                    ("delete", "bench-cold-abc123-2"),
                    ("create", "bench-source-abc123"),
                    ("snapshot", "bench-snapshot-abc123"),
                    ("delete", "bench-source-abc123"),
                    ("create", "bench-prepare-abc123-3"),
                    ("delete", "bench-prepare-abc123-3"),
                    ("create", "bench-restore-abc123-1"),
                    ("delete", "bench-restore-abc123-1"),
                    ("create", "bench-prepare-abc123-4"),
                    ("delete", "bench-prepare-abc123-4"),
                    ("create", "bench-restore-abc123-2"),
                    ("delete", "bench-restore-abc123-2"),
                ],
            )
            nodes = {e[1]: e[2] for e in mocks["events"] if e[0] == "create"}
            self.assertEqual(nodes.pop("bench-source-abc123"), "node-a")
            self.assertEqual(set(nodes.values()), {"node-b"})
            snapshot = next(e for e in mocks["events"] if e[0] == "snapshot")
            self.assertEqual(
                snapshot[2:],
                ("bench-source-abc123", "bench-source-abc123-uid", "main", SERVER.snapshot_containers()),
            )
            cold, restore = result.options
            self.assertEqual(cold.command, SERVER.cold_start_command(MODEL))
            self.assertEqual(restore.command, SERVER.source_command(MODEL))
            self.assertEqual([a.total_seconds for a in cold.attempts], [2.0, 2.0])
            self.assertIsNone(cold.attempts[0].agent_phases)
            self.assertEqual(restore.attempts[1].agent_phases.duration, 3.0)
            self.assertEqual(restore.attempts[1].pod, "bench-restore-abc123-2")
            self.assertTrue(restore.attempts[0].page_cache_dropped)
            self.assertEqual(result.checkpoint, CompareCheckpoint(12.3, 1.0, 123456))
            self.assertEqual(result.model.reported_weights_bytes, 1000)
            self.assertEqual(result.engine.version, "0.35.0")
            self.assertEqual(result.recommendation.option, "cold-start")
            folder = Path(tmp) / "abc123"
            for path in (
                "settings.json",
                "result.json",
                "source-manifest.json",
                "prepare-configmap.json",
                "cold-start-01/manifest.json",
                "cold-start-01/prepare-report.json",
                "restore-02/pod-final.json",
            ):
                self.assertTrue((folder / path).exists(), path)
            mocks["api"].delete_namespaced_config_map.assert_called_once_with(
                "bench-prepare-abc123", "workloads"
            )
            mocks["lifecycle.delete_podsnapshotcontent"].assert_called_once_with("content")
            mocks["_collect_agent_log_phases"].assert_called_with(
                unittest.mock.ANY,
                "node-b",
                restore_name="bench-restore-abc123-2",
                snapshot_name="bench-snapshot-abc123",
            )

    def test_multi_gpu_source_gets_the_source_node_agent_image(self):
        def agent(node, image):
            return client.V1Pod(
                spec=client.V1PodSpec(
                    node_name=node,
                    containers=[client.V1Container(name="agent", image=image)],
                )
            )

        agents = [agent("node-b", "agent:b"), agent("node-a", "agent:a")]
        with (
            tempfile.TemporaryDirectory() as tmp,
            cluster() as mocks,
            patch(
                "snapshot_benchmarks.compare.k8s.list_snapshot_pods",
                return_value=agents,
            ) as listed,
        ):
            compare.run_compare(
                config(options=("restore",)),
                SERVER,
                ModelSpec("Big", "/hf-cache/big", tp=2),
                image="vllm:test",
                evidence_dir=Path(tmp),
                run_id="abc123",
                progress=lambda _: None,
                endpoint_factory=mocks["endpoint"],
                clock=mocks["clock"],
                sleep=mocks["clock"].sleep,
            )
            listed.assert_called_once_with("snapshot", "snapshot", "snapshot-agent")
            kwargs = mocks["compare_workload.build_source_pod"].call_args.kwargs
            self.assertEqual(kwargs["agent_image"], "agent:a")
            self.assertEqual(mocks["nodes.choose_nodes"].call_args.kwargs["gpus"], 2)

    def test_cold_start_only_never_checkpoints(self):
        with tempfile.TemporaryDirectory() as tmp, cluster() as mocks:
            result = run(mocks, tmp, config(options=("cold-start",)))
            mocks["lifecycle.create_podsnapshot"].assert_not_called()
            mocks["lifecycle.delete_podsnapshot"].assert_not_called()
            self.assertIsNone(result.checkpoint)
            self.assertIsNone(result.recommendation)
            self.assertEqual([o.name for o in result.options], ["cold-start"])

    def test_restore_only_never_cold_starts(self):
        with tempfile.TemporaryDirectory() as tmp, cluster() as mocks:
            result = run(mocks, tmp, config(options=("restore",)))
            created = [e[1] for e in mocks["events"] if e[0] == "create"]
            self.assertFalse(any(name.startswith("bench-cold") for name in created))
            self.assertEqual([o.name for o in result.options], ["restore"])
            self.assertIsNone(result.recommendation)

    def test_failed_restore_keeps_evidence_and_deletes_only_created(self):
        with tempfile.TemporaryDirectory() as tmp, cluster() as mocks:
            original = mocks["k8s.create_pod"].side_effect

            def create(body):
                created = original(body)
                if "restore" in body["metadata"]["name"]:
                    created.status.conditions[-1].status = "False"
                    created.status.conditions[-1].reason = "RestoreFailed"
                return created

            mocks["k8s.create_pod"].side_effect = create
            with self.assertRaisesRegex(RuntimeError, "not restored"):
                run(mocks, tmp)
            folder = Path(tmp) / "abc123"
            failure = json.loads((folder / "failure.json").read_text())
            self.assertEqual(len(failure["partial_result"]["options"][0]["attempts"]), 1)
            self.assertEqual(failure["partial_result"]["options"][1]["attempts"], [])
            self.assertFalse((folder / "result.json").exists())
            self.assertTrue((folder / "restore-01/pod-failure.json").exists())
            self.assertEqual((folder / "restore-01/pod-failure.log").read_text(), "pod log")
            self.assertEqual((folder / "restore-01/agent.log").read_text(), "agent log")
            deleted = [e[1] for e in mocks["events"] if e[0] == "delete"]
            self.assertEqual(deleted[-1], "bench-restore-abc123-1")
            self.assertEqual(deleted.count("bench-source-abc123"), 1)
            mocks["lifecycle.delete_podsnapshot"].assert_called_once_with(
                "workloads", "bench-snapshot-abc123"
            )
            mocks["lifecycle.delete_podsnapshotcontent"].assert_called_once_with("content")

    def test_failure_before_checkpoint_deletes_no_snapshot(self):
        with tempfile.TemporaryDirectory() as tmp, cluster() as mocks:
            mocks["compare_workload.parse_prepare_report"].side_effect = ValueError("no report")
            with self.assertRaisesRegex(ValueError, "no report"):
                run(mocks, tmp)
            mocks["lifecycle.delete_podsnapshot"].assert_not_called()
            mocks["lifecycle.delete_podsnapshotcontent"].assert_not_called()
            deleted = [e[1] for e in mocks["events"] if e[0] == "delete"]
            self.assertEqual(deleted, ["bench-prepare-abc123-1"])
            mocks["api"].delete_namespaced_config_map.assert_called_once()

    def test_failed_delete_raises_cleanup_error(self):
        with tempfile.TemporaryDirectory() as tmp, cluster() as mocks:
            mocks["lifecycle.delete_podsnapshot"].side_effect = RuntimeError("api down")
            with self.assertRaisesRegex(CleanupError, "api down"):
                run(mocks, tmp)
            self.assertTrue((Path(tmp) / "abc123/cleanup-errors.json").exists())

    def test_keep_skips_final_cleanup(self):
        with tempfile.TemporaryDirectory() as tmp, cluster() as mocks:
            run(mocks, tmp, keep=True)
            mocks["lifecycle.delete_podsnapshot"].assert_not_called()
            mocks["api"].delete_namespaced_config_map.assert_not_called()

    def test_page_cache_must_be_dropped_unless_disabled(self):
        with tempfile.TemporaryDirectory() as tmp, cluster() as mocks:
            mocks["compare_workload.parse_prepare_report"].side_effect = lambda text: dict(
                success=True, weights_bytes=1000
            )
            with self.assertRaisesRegex(ValueError, "page-cache eviction"):
                run(mocks, tmp)
        with tempfile.TemporaryDirectory() as tmp, cluster() as mocks:
            mocks["compare_workload.parse_prepare_report"].side_effect = lambda text: dict(
                success=True, weights_bytes=1000
            )
            result = run(mocks, tmp, config(drop_page_cache=False))
            self.assertFalse(result.options[0].attempts[0].page_cache_dropped)

    def test_checkpoint_timeout_still_deletes_the_bound_content(self):
        bound = {"status": {"boundSnapshotContentName": "late-content"}}
        with (
            tempfile.TemporaryDirectory() as tmp,
            cluster() as mocks,
            patch("snapshot_benchmarks.compare.client.CustomObjectsApi"),
            patch(
                "snapshot_benchmarks.compare.lifecycle.get_custom_object",
                return_value=bound,
            ) as read,
        ):
            mocks["lifecycle.wait_for_snapshot_ready"].side_effect = TimeoutError(
                "content not Ready"
            )
            with self.assertRaisesRegex(TimeoutError, "content not Ready"):
                run(mocks, tmp, config(options=("restore",)))
            self.assertEqual(
                [c.args[1:] for c in read.call_args_list],
                [("workloads", "bench-snapshot-abc123", "podsnapshots")],
            )
            mocks["lifecycle.delete_podsnapshot"].assert_called_once_with(
                "workloads", "bench-snapshot-abc123"
            )
            mocks["lifecycle.delete_podsnapshotcontent"].assert_called_once_with(
                "late-content"
            )
            failure = json.loads((Path(tmp) / "abc123/failure.json").read_text())
            self.assertIsNone(failure["partial_result"]["checkpoint"])

    def test_failed_prepare_pod_keeps_its_pod_and_logs(self):
        with tempfile.TemporaryDirectory() as tmp, cluster() as mocks:
            original = mocks["k8s.create_pod"].side_effect

            def create(body):
                created = original(body)
                if "prepare" in body["metadata"]["name"]:
                    created.status.phase = "Failed"
                return created

            mocks["k8s.create_pod"].side_effect = create
            mocks["k8s.pod_logs"].side_effect = (
                lambda ns, name, *, tail_lines, container: f"{container} log"
            )
            with self.assertRaisesRegex(RuntimeError, "prepare pod .* failed"):
                run(mocks, tmp)
            attempt = Path(tmp) / "abc123/cold-start-01"
            pod_json = json.loads((attempt / "prepare-pod-failure.json").read_text())
            self.assertEqual(pod_json["metadata"]["name"], "bench-prepare-abc123-1")
            self.assertEqual(
                (attempt / "prepare-model-weights.log").read_text(), "model-weights log"
            )
            self.assertEqual(
                (attempt / "prepare-drop-page-cache.log").read_text(),
                "drop-page-cache log",
            )
            self.assertTrue((Path(tmp) / "abc123/failure.json").exists())
            deleted = [e[1] for e in mocks["events"] if e[0] == "delete"]
            self.assertEqual(deleted, ["bench-prepare-abc123-1"])

    def test_failure_before_nodes_are_chosen_is_recorded(self):
        for boundary in ("load_config", "nodes.choose_nodes"):
            with (
                self.subTest(boundary=boundary),
                tempfile.TemporaryDirectory() as tmp,
                cluster() as mocks,
            ):
                mocks[boundary].side_effect = RuntimeError("node-x has no agent")
                with self.assertRaisesRegex(RuntimeError, "node-x has no agent"):
                    run(mocks, tmp)
                failure = json.loads((Path(tmp) / "abc123/failure.json").read_text())
                self.assertIn("node-x has no agent", failure["error"])
                self.assertIsNone(failure["partial_result"]["nodes"])
                self.assertEqual(mocks["events"], [])
                mocks["lifecycle.delete_podsnapshot"].assert_not_called()
                mocks["api"].delete_namespaced_config_map.assert_not_called()

    def test_node_warning_is_kept(self):
        warning = "No second GPU node passed the checks."
        choice = NodeChoice("node-a", "node-a", "tool", (warning,))
        with tempfile.TemporaryDirectory() as tmp, cluster(choice) as mocks:
            result = run(mocks, tmp)
            self.assertEqual(result.warnings, [warning])
            mocks["nodes.choose_nodes"].assert_called_once_with(
                snapshot_namespace="snapshot",
                release="snapshot",
                gpus=1,
                tolerations=None,
                source_node=None,
                measured_node=None,
            )

    def test_json_shape_matches_contract(self):
        with tempfile.TemporaryDirectory() as tmp, cluster() as mocks:
            data = run(mocks, tmp).to_json_dict()
            on_disk = json.loads((Path(tmp) / "abc123/result.json").read_text())
        self.assertEqual(data, on_disk)
        self.assertEqual(
            list(data),
            [
                "schema_version", "kind", "run_id", "timestamp_utc", "git_sha",
                "environment", "engine", "model", "nodes", "checkpoint",
                "checkpoint_without_weights", "options", "recommendation",
                "next_replica_recommendation", "warnings",
            ],
        )
        self.assertEqual((data["schema_version"], data["kind"]), (1, "compare"))
        self.assertEqual(list(data["engine"]), ["name", "version", "image"])
        self.assertEqual(
            list(data["model"]),
            [
                "label", "hf_id_or_path", "reported_weights_bytes",
                "checkpoint_artifact_bytes", "tp", "ep", "engine_args",
            ],
        )
        self.assertEqual(data["nodes"], {"source": "node-a", "measured": "node-b", "chosen_by": "tool"})
        self.assertEqual(
            data["checkpoint"], {"agent_seconds": 12.3, "wall_seconds": 1.0, "snapshot_bytes": 123456}
        )
        self.assertEqual(
            list(data["options"][0]),
            ["name", "command", "attempts", "count", "mean_seconds", "stddev_seconds"],
        )
        attempt = data["options"][0]["attempts"][0]
        self.assertEqual(
            list(attempt),
            [
                "index", "pod", "node", "total_seconds", "container_started_seconds",
                "ready_seconds", "poll_round_trip_seconds", "poll_count",
                "max_failed_poll_seconds", "answer",
                "page_cache_dropped", "agent_phases", "weight_transfer",
            ],
        )
        self.assertIsNone(attempt["agent_phases"])
        self.assertEqual(data["options"][1]["attempts"][0]["agent_phases"]["duration"], 3.0)
        self.assertEqual(list(data["recommendation"]), ["option", "reason"])
        self.assertIsNone(data["options"][0]["stddev_seconds"])


def option(name, *seconds):
    return CompareOption(
        name,
        ["cmd"],
        [CompareAttempt(index=i, pod="p", node="n", total_seconds=s) for i, s in enumerate(seconds, 1)],
    )


class SummaryTests(unittest.TestCase):
    def test_mean_and_sample_stddev(self):
        measured = option("restore", 4.0, 5.0, 6.0)
        self.assertEqual((measured.count, measured.mean_seconds, measured.stddev_seconds), (3, 5.0, 1.0))
        single = option("restore", 4.0)
        self.assertIsNone(single.stddev_seconds)
        self.assertIsNone(option("restore").mean_seconds)

    def test_recommend_names_the_lower_mean_with_numbers(self):
        result = compare.recommend(
            [option("cold-start", 104.4), option("restore", 5.0, 5.2, 5.4)],
            CompareCheckpoint(agent_seconds=12.3, wall_seconds=14.0),
        )
        self.assertEqual(result.option, "restore")
        self.assertEqual(
            result.reason,
            "Restore took 5.2 s (mean of 3). Cold start took 104.4 s (1 run). "
            "Restore is 99.2 s faster for each replica. The checkpoint took 12.3 s once.",
        )
        faster_cold = compare.recommend([option("cold-start", 3.0), option("restore", 4.5)], None)
        self.assertEqual(faster_cold.option, "cold-start")
        self.assertIn("Cold start is 1.5 s faster", faster_cold.reason)
        self.assertNotIn("checkpoint", faster_cold.reason)

    def test_recommend_notes_a_difference_within_the_spread(self):
        close = compare.recommend(
            [option("cold-start", 10.0, 12.0), option("restore", 9.0, 11.0)], None
        )
        self.assertEqual(close.option, "restore")
        self.assertTrue(
            close.reason.endswith("The difference is within the spread of the runs.")
        )
        clear = compare.recommend(
            [option("cold-start", 100.0, 102.0), option("restore", 9.0, 11.0)], None
        )
        self.assertNotIn("spread", clear.reason)
        single = compare.recommend(
            [option("cold-start", 10.0), option("restore", 9.0, 11.0)], None
        )
        self.assertNotIn("spread", single.reason)

    def test_recommend_needs_two_measured_options(self):
        self.assertIsNone(compare.recommend([option("restore", 4.0)], None))
        self.assertIsNone(compare.recommend([option("cold-start", 3.0), option("restore")], None))

    def test_config_rejects_bad_counts_and_options(self):
        for overrides in (
            dict(cold_start_count=0),
            dict(restore_count=-1),
            dict(restore_count=True),
            dict(options=()),
            dict(options=("warm",)),
            dict(options=("restore", "restore")),
        ):
            with self.assertRaises(ValueError, msg=str(overrides)):
                config(**overrides)

    def test_write_compare_result_names_the_file_and_never_overwrites(self):
        with tempfile.TemporaryDirectory() as tmp, cluster() as mocks:
            result = run(mocks, tmp)
            path = results.write_compare_result(result, Path(tmp))
            self.assertEqual(path.name, "qwen3-0-6b-compare-abc123.json")
            self.assertEqual(json.loads(path.read_text())["kind"], "compare")
            with self.assertRaises(FileExistsError):
                results.write_compare_result(result, Path(tmp))


class EndpointTests(unittest.TestCase):
    def forward(self, reply):
        ours, theirs = socket.socketpair()

        def serve():
            request = b""
            while b"\r\n\r\n" not in request:
                request += theirs.recv(4096)
            # Read the body too. A close before that breaks the client's send.
            headers, _, body = request.partition(b"\r\n\r\n")
            length = int(re.search(rb"Content-Length: (\d+)", headers).group(1))
            while len(body) < length:
                body += theirs.recv(4096)
            served.append(request)
            theirs.sendall(reply)
            theirs.close()

        served = []
        threading.Thread(target=serve, daemon=True).start()
        forward = Mock(socket=Mock(return_value=ours), error=Mock(return_value=None))
        return forward, served

    def test_post_json_returns_status_and_body(self):
        body = json.dumps(GOOD).encode()
        forward, served = self.forward(
            b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: "
            + str(len(body)).encode() + b"\r\n\r\n" + body
        )
        with (
            patch("snapshot_benchmarks.endpoint.portforward", return_value=forward) as pf,
            patch("snapshot_benchmarks.endpoint.client.CoreV1Api"),
        ):
            status, parsed = PortForwardEndpoint("ns", "pod", 8000).post_json(
                "/v1/completions", {"prompt": "x"}, 5
            )
        self.assertEqual((status, parsed), (200, GOOD))
        self.assertEqual(pf.call_args.args[1:], ("pod", "ns"))
        self.assertEqual(pf.call_args.kwargs, {"ports": "8000"})
        self.assertTrue(served[0].startswith(b"POST /v1/completions HTTP/1.1"))
        forward.close.assert_called_once()

    def test_non_json_body_is_none(self):
        forward, _ = self.forward(b"HTTP/1.1 503 Busy\r\nContent-Length: 4\r\n\r\nbusy")
        with (
            patch("snapshot_benchmarks.endpoint.portforward", return_value=forward),
            patch("snapshot_benchmarks.endpoint.client.CoreV1Api"),
        ):
            self.assertEqual(
                PortForwardEndpoint("ns", "pod", 8000).post_json("/x", {}, 5), (503, None)
            )

    def test_connection_failures_raise_endpoint_unavailable(self):
        with (
            patch("snapshot_benchmarks.endpoint.portforward", side_effect=RuntimeError("no")),
            patch("snapshot_benchmarks.endpoint.client.CoreV1Api"),
        ):
            with self.assertRaises(EndpointUnavailable):
                PortForwardEndpoint("ns", "pod", 8000).post_json("/x", {}, 5)
        forward, _ = self.forward(b"")
        forward.error.return_value = "connection refused"
        with (
            patch("snapshot_benchmarks.endpoint.portforward", return_value=forward),
            patch("snapshot_benchmarks.endpoint.client.CoreV1Api"),
        ):
            with self.assertRaisesRegex(EndpointUnavailable, "connection refused"):
                PortForwardEndpoint("ns", "pod", 8000).post_json("/x", {}, 5)
        forward.close.assert_called_once()


BASE_ARGS = [
    "compare", "--context", "test", "--namespace", "workloads",
    "--model", "/hf-cache/Qwen3-0.6B", "--image", "vllm:test", "--model-pvc", "models",
]


class CliTests(unittest.TestCase):
    def test_defaults(self):
        args = cli.build_parser().parse_args(BASE_ARGS)
        self.assertEqual(args.options, ("cold-start", "restore"))
        self.assertEqual((args.cold_start_count, args.restore_count), (1, 1))
        self.assertEqual(args.engine, "vllm")
        self.assertIsNone(args.node)
        self.assertIsNone(args.restore_node)
        args = cli.build_parser().parse_args(
            BASE_ARGS + ["--options", "restore", "--restore-count", "3", "--node", "a", "--restore-node", "b"]
        )
        self.assertEqual((args.options, args.restore_count, args.node, args.restore_node), (("restore",), 3, "a", "b"))

    def test_validation_errors_exit_with_usage(self):
        for extra in (
            ["--cold-start-count", "0"],
            ["--restore-count", "x"],
            ["--options", "warm"],
            ["--options", "restore,restore"],
            ["--engine", "sglang"],
        ):
            with (
                self.subTest(extra=extra),
                contextlib.redirect_stderr(io.StringIO()),
                self.assertRaises(SystemExit) as raised,
            ):
                cli.build_parser().parse_args(BASE_ARGS + extra)
            self.assertEqual(raised.exception.code, 2)
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            cli.build_parser().parse_args(["compare", "--context", "test", "--model-pvc", "m"])

    def test_cleanup_failure_keeps_the_result_and_exits_1(self):
        stdout, stderr = io.StringIO(), io.StringIO()
        with (
            tempfile.TemporaryDirectory() as tmp,
            cluster() as mocks,
            contextlib.redirect_stdout(stdout),
            contextlib.redirect_stderr(stderr),
        ):
            mocks["lifecycle.delete_podsnapshot"].side_effect = RuntimeError("api down")
            real = compare.run_compare

            def with_fakes(*args, **kwargs):
                clock = mocks["clock"]
                return real(
                    *args,
                    **kwargs,
                    endpoint_factory=mocks["endpoint"],
                    clock=clock,
                    sleep=clock.sleep,
                )

            with patch("snapshot_benchmarks.compare.run_compare", side_effect=with_fakes):
                code = cli.main(BASE_ARGS + ["--output-dir", tmp])
            self.assertEqual(code, 1)
            (invocation,) = Path(tmp).iterdir()
            (loaded,) = results.load_results(invocation)
            self.assertEqual(loaded["kind"], "compare")
            self.assertEqual(loaded["recommendation"]["option"], "cold-start")
        self.assertIn("Recommendation: cold-start", stdout.getvalue())
        self.assertIn("api down", stderr.getvalue())

    def test_dry_run_makes_no_kubernetes_call(self):
        with (
            tempfile.TemporaryDirectory() as tmp,
            patch("snapshot_benchmarks.compare.load_config") as load,
            patch("snapshot_benchmarks.compare.nodes.choose_nodes") as choose,
            patch("snapshot_benchmarks.compare.k8s.create_pod") as create,
            patch("snapshot_benchmarks.compare.client.CoreV1Api") as api,
            contextlib.redirect_stdout(io.StringIO()),
        ):
            code = cli.main(BASE_ARGS + ["--dry-run", "--output-dir", tmp, "--node", "node-a"])
            self.assertEqual(code, 0)
            for mock in (load, choose, create, api):
                mock.assert_not_called()
            written = {p.name for p in Path(tmp).rglob("*.json")}
            self.assertEqual(
                written,
                {
                    "prepare-configmap.json", "prepare-pod.json", "cold-start.json",
                    "source.json", "podsnapshot.json", "restore.json",
                },
            )
            source = json.loads(next(Path(tmp).rglob("source.json")).read_text())
            self.assertEqual(source["spec"]["nodeSelector"]["kubernetes.io/hostname"], "node-a")
            restore = json.loads(next(Path(tmp).rglob("restore.json")).read_text())
            self.assertEqual(
                restore["spec"]["nodeSelector"]["kubernetes.io/hostname"], compare.CHOSEN_NODE
            )
            snapshot = json.loads(next(Path(tmp).rglob("podsnapshot.json")).read_text())
            self.assertEqual(snapshot["spec"]["containers"], SERVER.snapshot_containers())

    def test_compare_writes_result_and_prints_recommendation(self):
        original = compare.run_compare
        stdout = io.StringIO()
        with (
            tempfile.TemporaryDirectory() as tmp,
            cluster() as mocks,
            patch("snapshot_benchmarks.cli.compare.run_compare") as runner,
            contextlib.redirect_stdout(stdout),
        ):
            runner.side_effect = lambda *a, **kw: original(
                *a, **kw, run_id="abc123", endpoint_factory=mocks["endpoint"],
                clock=mocks["clock"], sleep=mocks["clock"].sleep, progress=lambda _: None,
            )
            code = cli.main(BASE_ARGS + ["--output-dir", tmp])
        self.assertEqual(code, 0)
        cfg = runner.call_args.args[0]
        self.assertEqual((cfg.cold_start_count, cfg.restore_count, cfg.options), (1, 1, compare.DEFAULT_OPTIONS))
        output = stdout.getvalue()
        self.assertIn("compare-abc123.json", output)
        self.assertIn("Recommendation: cold-start.", output)


if __name__ == "__main__":
    unittest.main()
