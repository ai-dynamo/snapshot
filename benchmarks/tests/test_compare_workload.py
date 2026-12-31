# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

import json
import unittest

from snapshot_benchmarks import compare_workload as cw
from snapshot_benchmarks.engines import ModelSpec
from snapshot_benchmarks.servers import CHECK_PROMPT, SERVERS
from snapshot_benchmarks.workload import CACHE_HELPER_IMAGE

VLLM = SERVERS["vllm"]


def model(**kwargs):
    kwargs.setdefault("label", "Qwen3-0.6B")
    kwargs.setdefault("hf_id_or_path", "/hf-cache/Qwen3-0.6B")
    return ModelSpec(**kwargs)


def common(**extra):
    return dict(
        name="bench-pod",
        namespace="workloads",
        node="node-b",
        image="vllm/vllm-openai:v0.35.0",
        model_pvc="models",
        run_id="abc123",
        **extra,
    )


def main_container(pod):
    return next(c for c in pod["spec"]["containers"] if c["name"] == "main")


def env(container):
    return {e["name"]: e["value"] for e in container.get("env", [])}


def volume(pod, name):
    return next((v for v in pod["spec"]["volumes"] if v["name"] == name), None)


class ServerTest(unittest.TestCase):
    def test_cold_start_command_for_one_gpu(self):
        self.assertEqual(
            VLLM.cold_start_command(model()),
            [
                "vllm",
                "serve",
                "/hf-cache/Qwen3-0.6B",
                "--port",
                "8000",
                "--tensor-parallel-size",
                "1",
            ],
        )

    def test_engine_args_become_flags(self):
        spec = model(
            tp=4,
            ep=4,
            engine_args=dict(
                max_model_len=2048,
                enforce_eager=True,
                trust_remote_code=False,
                speculative_config={"method": "mtp", "num_speculative_tokens": 5},
                cuda_graph_sizes=[1, 2],
            ),
        )
        self.assertEqual(
            VLLM.cold_start_command(spec)[5:],
            [
                "--tensor-parallel-size",
                "4",
                "--enable-expert-parallel",
                "--max-model-len",
                "2048",
                "--enforce-eager",
                "--speculative-config",
                '{"method": "mtp", "num_speculative_tokens": 5}',
                "--cuda-graph-sizes",
                "[1, 2]",
            ],
        )

    def test_expert_parallelism_must_be_one_or_tp(self):
        with self.assertRaisesRegex(ValueError, "expert parallelism"):
            VLLM.cold_start_command(model(tp=4, ep=2))

    def test_source_command_adds_checkpoint_flags(self):
        spec = model(tp=2)
        self.assertEqual(
            VLLM.source_command(spec),
            VLLM.cold_start_command(spec)
            + ["--enable-sleep-mode", "--checkpoint-prepare-on-startup"],
        )

    def test_completion_request_and_answer(self):
        path, body = VLLM.completion_request(model())
        self.assertEqual(path, "/v1/completions")
        self.assertEqual(
            body,
            {
                "model": "/hf-cache/Qwen3-0.6B",
                "prompt": CHECK_PROMPT,
                "max_tokens": 16,
                "temperature": 0,
            },
        )
        self.assertEqual(VLLM.answer_text({"choices": [{"text": " Paris."}]}), " Paris.")

    def test_snapshot_containers_name_the_hook_routes(self):
        self.assertEqual(
            VLLM.snapshot_containers(),
            [
                {
                    "name": "main",
                    "checkpointReadinessProbe": {
                        "httpGet": {"path": "/checkpoint/status", "port": "api"}
                    },
                    "lifecycle": {
                        "postRestore": {
                            "httpPost": {"path": "/checkpoint/restore", "port": "api"},
                            "timeoutSeconds": 60,
                        }
                    },
                }
            ],
        )


class ServerPodTest(unittest.TestCase):
    def build_all(self, spec, tolerations=None):
        kwargs = common(tolerations=tolerations)
        return dict(
            cold=cw.build_cold_start_pod(VLLM, spec, **kwargs),
            source=cw.build_source_pod(VLLM, spec, agent_image="agent:1", **kwargs),
            restore=cw.build_restore_pod(
                VLLM, spec, snapshot_name="bench-snapshot-abc123", **kwargs
            ),
        )

    def test_fields_every_server_pod_shares(self):
        toleration = dict(
            key="nvidia.com/gpu", operator="Equal", value="true", effect="NoSchedule"
        )
        for tp in (1, 2):
            spec = model(tp=tp, env={"VLLM_LOGGING_LEVEL": "DEBUG"})
            for role, pod in self.build_all(spec, [toleration]).items():
                with self.subTest(role=role, tp=tp):
                    self.assertEqual(pod["kind"], "Pod")
                    self.assertEqual(pod["metadata"]["name"], "bench-pod")
                    self.assertEqual(pod["metadata"]["namespace"], "workloads")
                    self.assertEqual(
                        pod["metadata"]["labels"], {"snapshot-benchmark": "abc123"}
                    )
                    spec_ = pod["spec"]
                    self.assertEqual(spec_["restartPolicy"], "Never")
                    self.assertEqual(spec_["runtimeClassName"], "nvidia")
                    self.assertEqual(
                        spec_["nodeSelector"]["kubernetes.io/hostname"], "node-b"
                    )
                    self.assertEqual(spec_["tolerations"], [toleration])
                    main = main_container(pod)
                    self.assertEqual(main["image"], "vllm/vllm-openai:v0.35.0")
                    self.assertEqual(
                        main["ports"], [dict(name="api", containerPort=8000)]
                    )
                    self.assertEqual(main["resources"]["limits"]["nvidia.com/gpu"], str(tp))
                    values = env(main)
                    self.assertEqual(values["HF_HOME"], "/hf-cache")
                    self.assertEqual(values["HF_HUB_OFFLINE"], "1")
                    self.assertEqual(values["HF_HUB_DISABLE_XET"], "1")
                    self.assertEqual(values["VLLM_LOGGING_LEVEL"], "DEBUG")
                    self.assertIn(
                        dict(name="model-cache", mountPath="/hf-cache", readOnly=True),
                        main["volumeMounts"],
                    )
                    self.assertEqual(
                        volume(pod, "model-cache")["persistentVolumeClaim"],
                        dict(claimName="models", readOnly=True),
                    )
                    self.assertEqual(
                        volume(pod, "shm")["emptyDir"],
                        dict(medium="Memory", sizeLimit="16Gi" if tp > 1 else "1Gi"),
                    )
                    self.assertNotIn("${", json.dumps(pod))
                    annotations = pod["metadata"].get("annotations", {})
                    if tp > 1 and role != "cold":
                        self.assertEqual(
                            annotations["nvidia.com/snapshot-multi-gpu"], "enabled"
                        )
                    else:
                        self.assertNotIn("nvidia.com/snapshot-multi-gpu", annotations)

    def test_runtime_class_name_override(self):
        for value, expected in (("custom", "custom"), ("", None)):
            kwargs = common(runtime_class_name=value)
            for pod in (
                cw.build_cold_start_pod(VLLM, model(), **kwargs),
                cw.build_source_pod(VLLM, model(), **kwargs),
                cw.build_restore_pod(VLLM, model(), snapshot_name="snap", **kwargs),
            ):
                with self.subTest(value=value):
                    self.assertEqual(pod["spec"].get("runtimeClassName"), expected)

    def test_image_pull_policy_override(self):
        pod = cw.build_cold_start_pod(
            VLLM, model(), **common(image_pull_policy="Always")
        )
        self.assertEqual(main_container(pod)["imagePullPolicy"], "Always")
        pod = cw.build_cold_start_pod(VLLM, model(), **common())
        self.assertEqual(main_container(pod)["imagePullPolicy"], "IfNotPresent")

    def test_cold_start_has_nothing_of_snapshot(self):
        spec = model(tp=2)
        pod = cw.build_cold_start_pod(VLLM, spec, **common())
        main = main_container(pod)
        self.assertEqual(main["command"], VLLM.cold_start_command(spec))
        self.assertEqual(
            main["readinessProbe"],
            dict(httpGet=dict(path="/health", port="api"), periodSeconds=1),
        )
        self.assertNotIn("securityContext", pod["spec"])
        self.assertIsNone(volume(pod, "snapshot-control"))
        self.assertNotIn("SNAPSHOT_CONTROL_DIR", env(main))
        self.assertNotIn("initContainers", pod["spec"])
        self.assertNotIn("readinessGates", pod["spec"])
        self.assertNotIn("annotations", pod["metadata"])

    def test_source_pod_for_one_gpu(self):
        spec = model()
        pod = cw.build_source_pod(VLLM, spec, **common())
        main = main_container(pod)
        self.assertEqual(main["command"], VLLM.source_command(spec))
        self.assertEqual(
            main["readinessProbe"],
            dict(httpGet=dict(path="/checkpoint/status", port="api"), periodSeconds=1),
        )
        self.assertEqual(
            pod["spec"]["securityContext"]["seccompProfile"],
            dict(type="Localhost", localhostProfile="profiles/block-iouring.json"),
        )
        self.assertEqual(volume(pod, "snapshot-control"), dict(name="snapshot-control", emptyDir={}))
        self.assertIn(
            dict(name="snapshot-control", mountPath="/snapshot-control", subPath="main"),
            main["volumeMounts"],
        )
        self.assertNotIn("initContainers", pod["spec"])
        self.assertNotIn("annotations", pod["metadata"])

    def test_source_pod_for_several_gpus_uses_the_guide_launcher(self):
        spec = model(tp=2)
        pod = cw.build_source_pod(VLLM, spec, agent_image="agent:1", **common())
        main = main_container(pod)
        self.assertEqual(
            main["command"],
            [
                "/tmp/snapshot-cuda/cuinterpose-launch",
                "--library",
                "/tmp/snapshot-cuda/libcuinterpose.so",
                "--",
            ]
            + VLLM.source_command(spec),
        )
        [installer] = pod["spec"]["initContainers"]
        self.assertEqual(installer["name"], "snapshot-cuda-install")
        self.assertEqual(installer["image"], "agent:1")
        self.assertIn("/usr/local/bin/cuinterpose-launch", installer["args"])
        self.assertEqual(volume(pod, "snapshot-cuda"), dict(name="snapshot-cuda", emptyDir={}))
        self.assertIn(
            dict(name="snapshot-cuda", mountPath="/tmp/snapshot-cuda", readOnly=True),
            main["volumeMounts"],
        )

    def test_source_pod_keeps_the_guide_placeholder_without_an_agent_image(self):
        pod = cw.build_source_pod(VLLM, model(tp=2), **common())
        [installer] = pod["spec"]["initContainers"]
        self.assertEqual(installer["image"], "${SNAPSHOT_AGENT_IMAGE}")

    def test_restore_pod(self):
        for tp in (1, 2):
            with self.subTest(tp=tp):
                spec = model(tp=tp)
                pod = cw.build_restore_pod(
                    VLLM, spec, snapshot_name="bench-snapshot-abc123", **common()
                )
                main = main_container(pod)
                self.assertEqual(
                    pod["metadata"]["annotations"]["nvidia.com/restore-from"],
                    "bench-snapshot-abc123",
                )
                self.assertEqual(main["command"], VLLM.source_command(spec))
                self.assertEqual(
                    pod["spec"]["readinessGates"],
                    [dict(conditionType="nvidia.com/Restored")],
                )
                self.assertEqual(
                    main["readinessProbe"],
                    dict(httpGet=dict(path="/health", port="api"), periodSeconds=1),
                )
                self.assertEqual(
                    pod["spec"]["securityContext"]["seccompProfile"]["localhostProfile"],
                    "profiles/block-iouring.json",
                )
                self.assertEqual(
                    volume(pod, "snapshot-control")["emptyDir"], dict(medium="Memory")
                )
                self.assertEqual(env(main)["SNAPSHOT_CONTROL_DIR"], "/snapshot-control")
                self.assertNotIn("initContainers", pod["spec"])
                self.assertIsNone(volume(pod, "snapshot-cuda"))


class PreparePodTest(unittest.TestCase):
    def build(self, drop_page_cache, **extra):
        return cw.build_prepare_pod(
            model(engine_args={"revision": "abc"}),
            configmap_name="bench-prepare-abc123",
            drop_page_cache=drop_page_cache,
            **common(**extra),
        )

    def test_weights_init_container(self):
        for drop in (True, False):
            with self.subTest(drop=drop):
                pod = self.build(drop, image_pull_policy="Always")
                spec = pod["spec"]
                self.assertEqual(spec["restartPolicy"], "Never")
                self.assertEqual(spec["nodeSelector"], {"kubernetes.io/hostname": "node-b"})
                self.assertEqual(pod["metadata"]["labels"], {"snapshot-benchmark": "abc123"})
                [weights] = spec["initContainers"]
                self.assertEqual(weights["name"], "model-weights")
                self.assertEqual(weights["image"], "vllm/vllm-openai:v0.35.0")
                self.assertEqual(weights["imagePullPolicy"], "Always")
                self.assertEqual(
                    weights["command"] + weights["args"],
                    [
                        "python3",
                        "/snapshot-app/page_cache.py",
                        "/hf-cache/Qwen3-0.6B",
                        "abc",
                        "--no-drop-page-cache",
                    ],
                )
                self.assertFalse(weights["securityContext"]["privileged"])
                self.assertEqual(
                    {m["name"]: m["mountPath"] for m in weights["volumeMounts"]},
                    {
                        "model-cache": "/hf-cache",
                        "app": "/snapshot-app",
                        "startup-spans": "/startup-spans",
                    },
                )
                self.assertEqual(
                    volume(pod, "app")["configMap"], dict(name="bench-prepare-abc123")
                )
                self.assertEqual(volume(pod, "startup-spans")["emptyDir"], {})
                self.assertEqual(
                    volume(pod, "model-cache")["persistentVolumeClaim"],
                    dict(claimName="models", readOnly=True),
                )

    def test_drop_page_cache_main_container(self):
        [main] = self.build(True)["spec"]["containers"]
        self.assertEqual(main["name"], cw.prepare_report_container(True))
        self.assertEqual(main["name"], "drop-page-cache")
        self.assertEqual(main["image"], CACHE_HELPER_IMAGE)
        self.assertEqual(main["securityContext"], dict(privileged=True, runAsUser=0))
        self.assertEqual(main["command"][:2], ["python3", "-c"])
        self.assertIn("prepare(", main["command"][2])
        self.assertIn("/startup-spans/cache-control.json", main["command"][2])
        self.assertEqual(env(main), {"PYTHONPATH": "/snapshot-app"})

    def test_no_drop_main_container_does_nothing(self):
        [main] = self.build(False)["spec"]["containers"]
        self.assertEqual(cw.prepare_report_container(False), "model-weights")
        self.assertEqual(main["image"], "vllm/vllm-openai:v0.35.0")
        self.assertEqual(main["command"], ["true"])
        self.assertNotIn("securityContext", main)

    def test_revision_defaults_to_main(self):
        pod = cw.build_prepare_pod(
            model(), configmap_name="c", **common()
        )
        self.assertEqual(pod["spec"]["initContainers"][0]["args"][1], "main")

    def test_configmap_carries_page_cache_helper(self):
        configmap = cw.prepare_configmap("workloads", "bench-prepare-abc123")
        self.assertEqual(configmap["kind"], "ConfigMap")
        self.assertEqual(
            configmap["metadata"], dict(name="bench-prepare-abc123", namespace="workloads")
        )
        self.assertEqual(list(configmap["data"]), ["page_cache.py"])
        self.assertIn("BENCHMARK_PAGE_CACHE", configmap["data"]["page_cache.py"])

    def test_parse_report_takes_the_last_line(self):
        log = "\n".join(
            [
                "starting",
                'BENCHMARK_PAGE_CACHE {"success": true, "eviction_skipped": true}',
                'BENCHMARK_PAGE_CACHE {"success": true, "weights_bytes": 42}',
                "done",
            ]
        )
        self.assertEqual(
            cw.parse_prepare_report(log), {"success": True, "weights_bytes": 42}
        )

    def test_parse_report_without_a_report(self):
        with self.assertRaisesRegex(ValueError, "BENCHMARK_PAGE_CACHE"):
            cw.parse_prepare_report("Traceback: something failed\n")


if __name__ == "__main__":
    unittest.main()
