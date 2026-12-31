# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

import contextlib
import dataclasses
import io
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from kubernetes.client import ApiException

from snapshot_benchmarks import cli, compare, modelexpress, report
from snapshot_benchmarks.nodes import NodeChoice
from snapshot_benchmarks.schema import CompareAttempt, CompareCheckpoint, CompareOption
from snapshot_benchmarks.servers import NO_WEIGHTS_SERVERS, SERVERS
from test_compare import BASE_ARGS, GOOD, MODEL, cluster, config, run

SOURCE_ID = "f7ab8934f427036c"
FROM_FILES = "restore-weights-from-files"
COLD_FROM_REPLICA = "cold-start-weights-from-replica"
FROM_REPLICA = "restore-weights-from-replica"
PUBLISHED = (
    f"[publish.py:155] [Worker 0] Published P2P metadata to MX server "
    f"(mx_source_id={SOURCE_ID}, worker_grpc=10.0.0.1:6555)\n"
    "[publisher.py:432] [Worker 0] Status -> READY\n"
)
COPIED = (
    "[rdma_strategy.py:885] [Worker 0] [TIMING] RDMA transfer complete: "
    "339 tensors, 1.20 GB, 0.068s, 141.2 Gbps\n"
)


@contextlib.contextmanager
def modelexpress_cluster(copies=True, **kwargs):
    """`cluster`, plus ModelExpress logs and an in-memory record store."""
    records = set()
    deleted = []

    def pod_logs(namespace, name, **options):
        if "prepare" in name:
            return "pod log"
        records.add("record-" + name)
        from_replica = "cold-replica" in name or "restore-replica" in name
        return PUBLISHED + (COPIED if from_replica and copies else "")

    def endpoint(namespace, name, port):
        def post_json(path, body, timeout):
            mocks["clock"].sleep(2.0)
            return 200, {"/generate": {"text": "Paris"}, "/v1/completions": GOOD}[path]

        return Mock(post_json=post_json)

    def delete_records(namespace, source, keep=frozenset()):
        assert (namespace, source) == ("modelexpress", SOURCE_ID)
        deleted.append(sorted(records - set(keep)))
        records.intersection_update(keep)
        return True

    with (
        cluster(**kwargs) as mocks,
        patch("snapshot_benchmarks.compare.modelexpress.delete_records", side_effect=delete_records),
        patch(
            "snapshot_benchmarks.compare.modelexpress.list_records",
            side_effect=lambda namespace, source: set(records),
        ),
        # `cluster` builds bare manifests. ManifestTests checks the real ones.
        patch(
            "snapshot_benchmarks.compare.compare_workload.add_modelexpress",
            side_effect=lambda pod, *args, **kwargs: pod,
        ),
        patch("snapshot_benchmarks.compare.compare_workload.use_guide_app"),
    ):
        mocks["k8s.pod_logs"].side_effect = pod_logs
        mocks["endpoint"] = endpoint
        mocks["records"], mocks["deleted_records"] = records, deleted
        yield mocks


def main_container(manifest):
    return next(c for c in manifest["spec"]["containers"] if c["name"] == "main")


class LogTests(unittest.TestCase):
    def test_transfer_adds_sizes_and_takes_the_slowest_worker(self):
        log = "\n".join(
            f"(Worker_TP{i}) [rdma_strategy.py:885] [Worker {i}] [TIMING] RDMA transfer "
            f"complete: 785 tensors, 20.06 GB, {seconds}s, 200.0 Gbps"
            for i, seconds in enumerate(("0.775", "0.911"))
        )
        transfer = modelexpress.parse_transfer(log)
        self.assertEqual(
            dataclasses.astuple(transfer), (2, 40_120_000_000, 0.911)
        )
        self.assertIsNone(modelexpress.parse_transfer("No RDMA source available, skipping"))

    def test_source_id_and_serving_workers(self):
        self.assertEqual(modelexpress.source_id(PUBLISHED), SOURCE_ID)
        self.assertIsNone(modelexpress.source_id("pod log"))
        self.assertEqual(modelexpress.serving_workers(PUBLISHED * 2), 1)
        self.assertEqual(modelexpress.serving_workers("pod log"), 0)

    def test_server_namespace(self):
        self.assertEqual(modelexpress.server_namespace("mx.tools:8001", "work"), "tools")
        self.assertEqual(
            modelexpress.server_namespace("mx.tools.svc.cluster.local:8001", "work"), "tools"
        )
        self.assertEqual(modelexpress.server_namespace("mx:8001", "work"), "work")


class RecordTests(unittest.TestCase):
    def test_deletes_only_this_runs_records_and_keeps_the_running_replica(self):
        items = [{"metadata": {"name": n}} for n in ("dead", "gone", "running")]
        with patch("snapshot_benchmarks.modelexpress.client.CustomObjectsApi") as api:
            api = api.return_value
            api.list_namespaced_custom_object.return_value = {"items": items}
            api.delete_namespaced_custom_object.side_effect = [None, ApiException(status=404)]
            self.assertTrue(modelexpress.delete_records("mx", SOURCE_ID, {"running"}))
        self.assertEqual(
            api.list_namespaced_custom_object.call_args.kwargs["label_selector"],
            "modelexpress.nvidia.com/mx-source-id=" + SOURCE_ID,
        )
        self.assertEqual(
            [c.args[-1] for c in api.delete_namespaced_custom_object.call_args_list],
            ["dead", "gone"],
        )

    def test_records_that_are_not_kubernetes_objects(self):
        with patch("snapshot_benchmarks.modelexpress.client.CustomObjectsApi") as api:
            api = api.return_value
            api.list_namespaced_custom_object.side_effect = ApiException(status=404)
            self.assertFalse(modelexpress.delete_records("mx", SOURCE_ID))
            api.list_namespaced_custom_object.side_effect = ApiException(status=403)
            with self.assertRaises(ApiException):
                modelexpress.delete_records("mx", SOURCE_ID)


class ServerTests(unittest.TestCase):
    def test_guide_app_gets_the_engine_arguments_of_the_stock_server(self):
        server = NO_WEIGHTS_SERVERS["vllm"]
        model = dataclasses.replace(MODEL, tp=8, ep=8, engine_args={"max_model_len": 4096})
        python, app, arguments = server.source_command(model)
        self.assertEqual((python, app), ("python3", "/snapshot-app/app.py"))
        self.assertEqual(
            json.loads(arguments),
            {
                "model": MODEL.hf_id_or_path,
                "max_model_len": 4096,
                "gpu_memory_utilization": None,
                "tensor_parallel_size": 8,
                "enable_expert_parallel": True,
                "load_format": "modelexpress",
            },
        )
        self.assertEqual(server.completion_request(model)[0], "/generate")
        self.assertEqual(server.answer_text({"text": "Paris"}), "Paris")
        self.assertIsNone(server.snapshot_containers())

    def test_load_format_conflicts_are_rejected(self):
        model = dataclasses.replace(MODEL, engine_args={"load_format": "dummy"})
        with self.assertRaisesRegex(ValueError, "load_format"):
            NO_WEIGHTS_SERVERS["vllm"].source_command(model)
        with self.assertRaisesRegex(ValueError, "load_format"):
            SERVERS["vllm"].replica_load_command(model)


class ManifestTests(unittest.TestCase):
    def manifests(self, model=MODEL, **overrides):
        cfg = config(options=compare.OPTIONS, rdma_resource="rdma/shared_ib", **overrides)
        common = dict(
            namespace="workloads", image="img", model_pvc="models", run_id="abc123"
        )
        return compare._Manifests(cfg, SERVERS["vllm"], model, "abc123", common)

    def env(self, pod):
        return {e["name"]: e["value"] for e in main_container(pod)["env"]}

    def test_source_has_no_rdma_device_and_the_restore_has_one(self):
        manifests = self.manifests()
        source = manifests.source(FROM_FILES, "source", "node-a")
        restore = manifests.restore(FROM_FILES, "restore", "node-b", "snap")
        self.assertNotIn("rdma/shared_ib", main_container(source)["resources"]["limits"])
        self.assertEqual(main_container(restore)["resources"]["limits"]["rdma/shared_ib"], "1")
        self.assertEqual(restore["metadata"]["annotations"]["nvidia.com/restore-from"], "snap")
        for pod, ready_file in (
            (source, "/tmp/snapshot-status/ready-for-snapshot"),
            (restore, "/tmp/vllm-restore-ready"),
        ):
            main = main_container(pod)
            self.assertEqual(main["readinessProbe"]["exec"]["command"], ["cat", ready_file])
            self.assertIn("/snapshot-app", [m["mountPath"] for m in main["volumeMounts"]])
            self.assertEqual(pod["spec"]["volumes"][-1]["configMap"]["name"], "bench-app-abc123")
            self.assertEqual(self.env(pod)["MX_MODEL_REVISION"], "bench-abc123")

    def test_cold_start_from_a_replica(self):
        pod = self.manifests().cold_start(COLD_FROM_REPLICA, "cold", "node-b")
        self.assertEqual(main_container(pod)["command"][-2:], ["--load-format", "modelexpress"])
        self.assertEqual(self.env(pod)["MX_SERVER_ADDRESS"], "modelexpress.modelexpress:8001")
        self.assertEqual(self.env(pod)["UCX_TLS"], "^rc_gda")

    def test_model_environment_wins_except_the_revision(self):
        model = dataclasses.replace(
            MODEL, env={"UCX_TLS": "tcp,cuda_copy", "MX_MODEL_REVISION": "production"}
        )
        pod = self.manifests(model).cold_start(COLD_FROM_REPLICA, "cold", "node-b")
        self.assertEqual(self.env(pod)["UCX_TLS"], "tcp,cuda_copy")
        # Except the revision, which keeps the run away from other replicas.
        self.assertEqual(self.env(pod)["MX_MODEL_REVISION"], "bench-abc123")

    def test_stock_options_have_nothing_of_modelexpress(self):
        manifests = self.manifests()
        for pod in (
            manifests.cold_start("cold-start", "cold", "node-b"),
            manifests.source("restore", "source", "node-a"),
            manifests.restore("restore", "restore", "node-b", "snap"),
        ):
            self.assertNotIn("MX_SERVER_ADDRESS", self.env(pod))
            self.assertNotIn("rdma/shared_ib", main_container(pod)["resources"]["limits"])


class RunTests(unittest.TestCase):
    def test_nodes_without_the_rdma_resource_stop_the_run(self):
        for options, checked in (
            ((FROM_FILES,), ["node-b"]),
            ((COLD_FROM_REPLICA,), ["node-b", "node-a"]),
        ):
            with (
                self.subTest(options=options),
                tempfile.TemporaryDirectory() as tmp,
                modelexpress_cluster() as mocks,
            ):
                mocks["nodes.check_resource"].side_effect = RuntimeError("no rdma/shared_ib")
                with self.assertRaisesRegex(RuntimeError, "no rdma/shared_ib"):
                    run(mocks, tmp, config(options=options, rdma_resource="rdma/shared_ib"))
                mocks["nodes.check_resource"].assert_called_once_with("rdma/shared_ib", checked)
                self.assertEqual(mocks["events"], [])

    def test_stock_options_do_not_check_for_rdma(self):
        with tempfile.TemporaryDirectory() as tmp, modelexpress_cluster() as mocks:
            run(mocks, tmp, config())
            mocks["nodes.check_resource"].assert_not_called()

    def test_all_options_in_order(self):
        with tempfile.TemporaryDirectory() as tmp, modelexpress_cluster() as mocks:
            result = run(mocks, tmp, config(options=compare.OPTIONS))
            created = [e[1:] for e in mocks["events"] if e[0] == "create" and "prepare" not in e[1]]
            self.assertEqual(
                created,
                [
                    ("bench-cold-abc123-1", "node-b"),
                    ("bench-source-abc123", "node-a"),
                    ("bench-restore-abc123-1", "node-b"),
                    ("bench-source-no-weights-abc123", "node-a"),
                    ("bench-restore-files-abc123-1", "node-b"),
                    ("bench-replica-abc123", "node-a"),
                    ("bench-cold-replica-abc123-1", "node-b"),
                    ("bench-restore-replica-abc123-1", "node-b"),
                ],
            )
            snapshots = [e for e in mocks["events"] if e[0] == "snapshot"]
            self.assertEqual(
                [(e[1], e[-1] is None) for e in snapshots],
                [("bench-snapshot-abc123", False), ("bench-snapshot-no-weights-abc123", True)],
            )
            self.assertEqual([o.name for o in result.options], list(compare.OPTIONS))
            transfers = {o.name: o.attempts[0].weight_transfer for o in result.options}
            self.assertEqual(transfers[FROM_REPLICA].bytes, 1_200_000_000)
            self.assertEqual(transfers[COLD_FROM_REPLICA].seconds, 0.068)
            for name in ("cold-start", "restore", FROM_FILES):
                self.assertIsNone(transfers[name])
            self.assertIsNotNone(result.checkpoint)
            self.assertIsNotNone(result.checkpoint_without_weights)
            self.assertIsNotNone(result.next_replica_recommendation)
            # Both snapshots and both ConfigMaps are gone, and every Pod.
            self.assertEqual(mocks["lifecycle.delete_podsnapshot"].call_count, 2)
            self.assertEqual(mocks["api"].delete_namespaced_config_map.call_count, 2)
            deleted = [e[1] for e in mocks["events"] if e[0] == "delete"]
            self.assertEqual(sorted(deleted), sorted(e[1] for e in mocks["events"] if e[0] == "create"))
            self.assertEqual(mocks["records"], set())
            self.assertEqual(result.warnings, [])

    def test_both_snapshots_go_to_the_named_store(self):
        with tempfile.TemporaryDirectory() as tmp, modelexpress_cluster() as mocks:
            run(mocks, tmp, config(options=compare.OPTIONS, snapshot_store="bucket"))
            self.assertEqual(mocks["stores_used"], ["bucket", "bucket"])
        with tempfile.TemporaryDirectory() as tmp, modelexpress_cluster() as mocks:
            run(mocks, tmp, config(options=(FROM_FILES,), snapshot_store="bucket"))
            mocks["snapshot_storage.check_store"].assert_called_once_with("bucket")
        with tempfile.TemporaryDirectory() as tmp, modelexpress_cluster() as mocks:
            run(mocks, tmp, config(options=(COLD_FROM_REPLICA,), snapshot_store="bucket"))
            mocks["snapshot_storage.check_store"].assert_not_called()

    def test_source_gpu_is_recorded_without_a_stock_restore(self):
        with tempfile.TemporaryDirectory() as tmp, modelexpress_cluster() as mocks:
            result = run(mocks, tmp, config(options=(FROM_FILES,)))
            self.assertEqual(result.environment.capture.gpu_product, "GPU")

    def test_a_record_error_is_a_warning_and_keeps_the_result(self):
        with tempfile.TemporaryDirectory() as tmp, modelexpress_cluster() as mocks:
            forbidden = ApiException(status=403, reason="Forbidden")
            with (
                patch(
                    "snapshot_benchmarks.compare.modelexpress.delete_records",
                    side_effect=[forbidden, forbidden, True],
                ),
                patch(
                    "snapshot_benchmarks.compare.modelexpress.list_records",
                    side_effect=forbidden,
                ),
            ):
                result = run(mocks, tmp, config(options=(FROM_REPLICA,)))
            self.assertEqual(len(result.options[0].attempts), 1)
            self.assertEqual(len(result.warnings), 1)
            self.assertIn("Forbidden", result.warnings[0])

    def test_a_running_replica_without_a_record_is_a_warning(self):
        with tempfile.TemporaryDirectory() as tmp, modelexpress_cluster() as mocks:
            with patch(
                "snapshot_benchmarks.compare.modelexpress.list_records", return_value=set()
            ):
                result = run(mocks, tmp, config(options=(COLD_FROM_REPLICA,)))
            self.assertIn("no record of the running replica", result.warnings[0])

    def test_a_replica_that_never_gets_ready_leaves_no_record(self):
        with tempfile.TemporaryDirectory() as tmp, modelexpress_cluster() as mocks:
            mocks["records"].add("record-early")
            mocks["_wait_for_pod_condition"].side_effect = TimeoutError("not Ready")
            with self.assertRaisesRegex(TimeoutError, "not Ready"):
                run(mocks, tmp, config(options=(COLD_FROM_REPLICA,)))
            self.assertEqual(mocks["records"], set())

    def test_engine_arguments_are_refused_before_the_first_pod(self):
        model = dataclasses.replace(MODEL, engine_args={"load_format": "dummy"})
        with tempfile.TemporaryDirectory() as tmp, modelexpress_cluster() as mocks:
            with (
                patch("test_compare.MODEL", model),
                self.assertRaisesRegex(ValueError, "load_format"),
            ):
                run(mocks, tmp, config(options=compare.OPTIONS))
            self.assertEqual(mocks["events"], [])

    def test_records_of_deleted_replicas_go_and_the_running_one_stays(self):
        with tempfile.TemporaryDirectory() as tmp, modelexpress_cluster() as mocks:
            run(mocks, tmp, config(options=(FROM_REPLICA,), restore_count=2))
            self.assertEqual(
                mocks["deleted_records"],
                [
                    ["record-bench-source-no-weights-abc123"],
                    ["record-bench-restore-replica-abc123-1"],
                    ["record-bench-restore-replica-abc123-2"],
                    ["record-bench-replica-abc123"],
                ],
            )

    def test_result_is_refused_when_the_weights_came_from_elsewhere(self):
        with tempfile.TemporaryDirectory() as tmp, modelexpress_cluster(copies=False) as mocks:
            with self.assertRaisesRegex(RuntimeError, "0 of 1 workers copied"):
                run(mocks, tmp, config(options=(COLD_FROM_REPLICA,)))
            self.assertEqual(mocks["records"], set())
        with self.assertRaisesRegex(RuntimeError, "not from files"):
            compare._check_weight_source(FROM_FILES, modelexpress.parse_transfer(COPIED), MODEL)

    def test_copying_weights_needs_two_nodes(self):
        with (
            tempfile.TemporaryDirectory() as tmp,
            modelexpress_cluster(choice=NodeChoice("node-a", "node-a", "tool")) as mocks,
        ):
            with self.assertRaisesRegex(RuntimeError, "two GPU nodes"):
                run(mocks, tmp, config(options=(FROM_REPLICA,)))
            self.assertEqual(mocks["events"], [])

    def test_one_failed_snapshot_delete_does_not_skip_the_other(self):
        with tempfile.TemporaryDirectory() as tmp, modelexpress_cluster() as mocks:
            mocks["lifecycle.delete_podsnapshot"].side_effect = [RuntimeError("api down"), None]
            with self.assertRaisesRegex(compare.CleanupError, "api down"):
                run(mocks, tmp, config(options=("restore", FROM_FILES)))
            self.assertEqual(mocks["lifecycle.delete_podsnapshot"].call_count, 2)


class RecommendationTests(unittest.TestCase):
    def result(self, seconds):
        def option(name, value):
            attempt = CompareAttempt(index=1, pod="p", node="n", total_seconds=value)
            return CompareOption(name, [], [attempt])

        with tempfile.TemporaryDirectory() as tmp, modelexpress_cluster() as mocks:
            result = run(mocks, tmp, config())
        result.options = [option(name, value) for name, value in seconds.items()]
        result.checkpoint = CompareCheckpoint(agent_seconds=24.0)
        result.checkpoint_without_weights = CompareCheckpoint(agent_seconds=25.0)
        result.next_replica_recommendation = None
        compare.recommend_all(result)
        return result

    def test_first_and_later_replicas_get_their_own_answer(self):
        result = self.result(
            {"cold-start": 210, "restore": 18.3, FROM_FILES: 21.5, COLD_FROM_REPLICA: 80, FROM_REPLICA: 11.3}
        )
        self.assertEqual(result.recommendation.option, "restore")
        self.assertIn("The checkpoint took 24.0 s once.", result.recommendation.reason)
        self.assertEqual(result.next_replica_recommendation.option, FROM_REPLICA)
        self.assertIn("Restore took 18.3 s", result.next_replica_recommendation.reason)
        self.assertIn("The checkpoint took 25.0 s once.", result.next_replica_recommendation.reason)

    def test_no_checkpoint_time_when_both_are_cold_starts(self):
        result = self.result({"cold-start": 210, COLD_FROM_REPLICA: 80, FROM_REPLICA: 300})
        self.assertNotIn("checkpoint", result.next_replica_recommendation.reason)

    def test_no_second_answer_without_a_replica_option(self):
        result = self.result({"cold-start": 210, "restore": 18.3, FROM_FILES: 21.5})
        self.assertIsNone(result.next_replica_recommendation)

    def test_report_shows_both_answers_the_copy_and_both_checkpoints(self):
        with tempfile.TemporaryDirectory() as tmp, modelexpress_cluster() as mocks:
            result = run(mocks, tmp, config(options=compare.OPTIONS))
        text = report.render([result.to_json_dict()])
        self.assertIn("- Checkpoint without weights: ", text)
        self.assertIn(f"| {FROM_REPLICA} | 1.20 GB | 0.07 | 141.18 |", text)
        self.assertIn("With a running replica: ", text)


class CliTests(unittest.TestCase):
    def test_flags_reach_the_config(self):
        args = cli.build_parser().parse_args(BASE_ARGS)
        self.assertEqual(args.modelexpress_server, "modelexpress.modelexpress:8001")
        self.assertIsNone(args.rdma_resource)

    def test_modelexpress_options_need_an_rdma_resource(self):
        for option in sorted(compare.NO_WEIGHTS_OPTIONS | compare.FROM_REPLICA_OPTIONS):
            stderr = io.StringIO()
            with (
                self.subTest(option=option),
                tempfile.TemporaryDirectory() as tmp,
                contextlib.redirect_stderr(stderr),
                patch("snapshot_benchmarks.compare.run_compare") as run_compare,
            ):
                code = cli.main(BASE_ARGS + ["--output-dir", tmp, "--options", option])
                self.assertEqual(code, 2)
                self.assertIn("--rdma-resource", stderr.getvalue())
                run_compare.assert_not_called()
                self.assertEqual(list(Path(tmp).iterdir()), [])

    def test_dry_run_writes_every_manifest(self):
        with tempfile.TemporaryDirectory() as tmp, contextlib.redirect_stdout(io.StringIO()):
            code = cli.main(
                BASE_ARGS
                + ["--dry-run", "--output-dir", tmp, "--options", ",".join(compare.OPTIONS)]
                + ["--rdma-resource", "rdma/shared_ib", "--modelexpress-server", "mx.tools:9"]
            )
            self.assertEqual(code, 0)
            files = {p.name: json.loads(p.read_text()) for p in Path(tmp).rglob("*.json")}
        self.assertEqual(
            set(files),
            {
                "prepare-configmap.json", "prepare-pod.json", "cold-start.json",
                "source.json", "podsnapshot.json", "restore.json", "app-configmap.json",
                "source-no-weights.json", "podsnapshot-no-weights.json",
                "restore-no-weights.json", "replica.json", f"{COLD_FROM_REPLICA}.json",
            },
        )
        self.assertNotIn("containers", files["podsnapshot-no-weights.json"]["spec"])
        replica = main_container(files["replica.json"])
        self.assertIn({"name": "MX_SERVER_ADDRESS", "value": "mx.tools:9"}, replica["env"])
        self.assertEqual(replica["resources"]["limits"]["rdma/shared_ib"], "1")
