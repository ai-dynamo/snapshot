# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Checkpoint/restore e2e for the inference framework guides.

One test per framework (vLLM, SGLang, TensorRT-LLM, Triton), all with the same
shape, driven by the guide's own manifests, and its program if it has one (see
framework_workloads):

1. The source pod loads the model, generates once, pauses the engine, and
   writes ready-for-snapshot. The generation is synchronous and precedes the
   sentinel, so Ready means the engine served before capture and the process
   is checkpointable. A guide that runs a stock server instead is
   checkpointable once the server's own readiness probe passes.
2. A PodSnapshot captures it, with the hooks of the guide's PodSnapshot if it
   has one. The dump terminates the source process.
3. A restore pod built from the guide's restore manifest is pinned to the
   source node. The restore proxy replaces its entrypoint; the agent
   restores the checkpointed process into it, which resumes the engine,
   generates again, and serves /generate. A stock server serves its own API,
   once the PodSnapshot's postRestore hook resumes it if the guide has one.
4. The test asserts the restore condition, the restore-ready file (for a
   stock server, the Pod's readiness), live answers, and that the container
   never loaded a model itself — a restore that silently degraded to a cold
   start must not pass.

Triton runs its stock server with no guide program, so Pod readiness stands in
for the sentinel files and a KServe v2 inference whose output matches the
source's stands in for /generate.

Select frameworks with SNAPSHOT_E2E_FRAMEWORK=vllm[,sglang,...]; CI runs one
per matrix job. With SNAPSHOT_E2E_STORAGE=s3, Snapshot is installed against an
S3-compatible store (snapshot_e2e.s3) instead of the checkpoint volume: the
checkpoint is checked in the PodSnapshotContent status, and nothing may be
written to the volume. The benchmark result is the same, with the store
recorded, so a PVC run and an S3 run of one framework can be compared. Point SNAPSHOT_E2E_FRAMEWORK_IMAGE at a local build to test an
unpublished guide change.
"""

from __future__ import annotations

import math
import os
import re
import secrets

import pytest

from snapshot_e2e import benchmark as benchmark_result
from snapshot_e2e import framework_workloads as fw
from snapshot_e2e import frameworks
from snapshot_e2e import gpu_staging
from snapshot_e2e import inference
from snapshot_e2e import k8s
from snapshot_e2e import lifecycle as snap


CHECKPOINT_DURATION = "checkpoint.duration"
RESTORE_TO_TRAFFIC_DURATION = "restore.to_traffic.duration"
RESTORE_POD_TO_TRAFFIC_DURATION = "restore.pod_create_to_traffic.duration"
RESTORE_AGENT_TO_TRAFFIC_DURATION = "restore.agent_complete_to_traffic.duration"
RESTORE_AGENT_TO_TRAFFIC_DISPLAY_NAME = "Agent restore complete to traffic ready"
GPU_PRODUCT_NODE_LABEL = "nvidia.com/gpu.product"


def over_s3() -> bool:
    return os.environ.get("SNAPSHOT_E2E_STORAGE") == "s3"


def _phase_display_name(phase: str) -> str:
    acronyms = {"criu": "CRIU", "cuda": "CUDA", "gpu": "GPU"}
    return " ".join(acronyms.get(word, word) for word in phase.split("_"))


def agent_duration(operation: str, phase: str | None = None) -> tuple[str, str]:
    """Measurement name and display name for an agent total or phase."""
    title = operation.capitalize()
    if phase is None:
        return f"{operation}.agent.duration", f"{title} (agent)"
    return f"{operation}.{phase}.duration", f"{title} {_phase_display_name(phase)}"


def image_pull_duration(role: str, *, including_wait: bool) -> tuple[str, str]:
    title = role.capitalize()
    if including_wait:
        return (
            f"{role}.image_pull_including_wait.duration",
            f"{title} image pull including wait",
        )
    return f"{role}.image_pull.duration", f"{title} image pull"


EXPECTED_COLLECTED_DURATIONS = dict(
    [
        agent_duration("checkpoint"),
        agent_duration("checkpoint", "criu_dump"),
        agent_duration("restore"),
        agent_duration("restore", "criu_restore"),
        (RESTORE_AGENT_TO_TRAFFIC_DURATION, RESTORE_AGENT_TO_TRAFFIC_DISPLAY_NAME),
        image_pull_duration("source", including_wait=False),
        image_pull_duration("source", including_wait=True),
        image_pull_duration("restore", including_wait=False),
        image_pull_duration("restore", including_wait=True),
    ]
)


@pytest.fixture(params=sorted(frameworks.FRAMEWORKS))
def framework(request: pytest.FixtureRequest) -> frameworks.FrameworkSpec:
    name = request.param
    if name not in frameworks.selected_frameworks():
        pytest.skip(f"{name} not selected by SNAPSHOT_E2E_FRAMEWORK")
    return frameworks.framework_spec(name)


@pytest.mark.framework
@pytest.mark.gpu
def test_framework_checkpoint_restore_serves_inference(
    config: k8s.E2EConfig,
    run: snap.TestRun,
    framework: frameworks.FrameworkSpec,
    benchmark: benchmark_result.BenchmarkSession,
) -> None:
    reduced_capacity = k8s.bool_env("SNAPSHOT_E2E_REDUCED_STAGING")
    assert not reduced_capacity or (over_s3() and framework.case_name == "vllm"), (
        "reduced staging requires the isolated vLLM S3 case"
    )
    case = f"{framework.case_name}-s3" if over_s3() else framework.case_name
    result = benchmark.start(
        suite="framework-checkpoint-restore",
        case=case,
        environment={
            "namespace": config.namespace,
            "model": framework.model,
            "storageClass": "s3"
            if over_s3()
            else os.environ.get("SNAPSHOT_E2E_STORAGE_CLASS", "cluster-default"),
            "modelCacheMode": "unknown",
            "datadogGpuMonitoringMode": os.environ.get(
                "SNAPSHOT_E2E_DATADOG_GPU_MONITORING", "unknown"
            ),
            "sourceGpus": [],
            "restoreGpus": [],
        },
    )
    result.define_duration(CHECKPOINT_DURATION, "Checkpoint (API to Ready)")
    result.define_duration(
        RESTORE_TO_TRAFFIC_DURATION,
        "Restore requested to traffic ready",
    )
    result.define_duration(
        RESTORE_POD_TO_TRAFFIC_DURATION,
        "Restore pod create to traffic",
    )
    for name, display_name in EXPECTED_COLLECTED_DURATIONS.items():
        result.define_duration(name, display_name)
    framework_image: str | None = None
    source_node: str | None = None
    try:
        _record_storage_environment(result, config)
        framework_image = frameworks.framework_image(framework)
        result.update_environment(frameworkImage=framework_image)
        model_cache = _prepare_workload(result, config, framework)
        source_manifest = fw.source_pod(
            config=config,
            run=run,
            spec=framework,
            image=framework_image,
            model_cache=model_cache,
        )
        multi_gpu = source_manifest["metadata"]["annotations"].get(fw.MULTI_GPU_ANNOTATION)
        k8s.create_pod(source_manifest)
        source = snap.wait_for_pod_ready(
            config.namespace,
            run.source_pod,
            timeout=framework.source_ready_timeout_seconds,
        )
        source_logs = k8s.pod_logs(
            config.namespace, run.source_pod, tail_lines=None, container=frameworks.CONTAINER
        )
        assert framework.cold_start_log in source_logs, (
            f"the source never logged the cold-start line {framework.cold_start_log!r}"
        )
        source_node = source.spec.node_name
        guide_process = fw.guide_process(source)
        source_libraries = (
            fw.cuinterpose_library_hashes(config, source, guide_process)
            if multi_gpu == "enabled"
            else None
        )
        parallelism, inference_check = _prepare_inference_check(config, run, framework)
        result.update_environment(comparisonDimensions={
            "multiGpu": multi_gpu or "disabled",
            "tensorParallelSize": parallelism,
        })
        result.redact(source_node, "source-node")
        result.mark_event("source.ready")
        _record_framework_image_digest(result, source)
        source_gpu_ids = _record_gpu_environment(
            result,
            config.namespace,
            run.source_pod,
            role="source",
            node=source_node,
        )
        # Recorded on success too, so a flaky restore failure can be correlated
        # with whether Datadog GPU monitoring was active on the node.
        print(
            f"[{framework.name}] host monitoring agents on {source_node}:\n"
            f"{snap.host_monitoring_agents(config, source_node)}"
        )

        result.start_duration(CHECKPOINT_DURATION, event="checkpoint.requested")
        snap.create_podsnapshot(
            config.namespace,
            run.snapshot_name,
            run.source_pod,
            source.metadata.uid,
            containers=fw.podsnapshot_containers(framework),
        )
        pod_snapshot, content = snap.wait_for_snapshot_ready(
            config.namespace,
            run.snapshot_name,
            timeout=framework.checkpoint_timeout_seconds,
        )
        result.finish_duration(CHECKPOINT_DURATION, event="checkpoint.ready")
        assert pod_snapshot["status"]["boundSnapshotContentName"] == content["metadata"]["name"]
        assert content["spec"]["source"]["nodeName"] == source_node
        if over_s3():
            assert re.fullmatch(r"store-v1-[0-9a-f]{64}", content["spec"]["storage"]["storeID"])
            artifacts = content["status"]["storage"]["artifacts"]
            assert [artifact["containerName"] for artifact in artifacts] == [frameworks.CONTAINER]
            assert not snap.artifact_root_exists(
                config, source_node, content["metadata"]["uid"]
            ), "the checkpoint must not also be written to the checkpoint volume"

        k8s.delete_pod(config.namespace, run.source_pod)
        snap.wait_for_pod_deleted(
            config.namespace, run.source_pod, timeout=frameworks.POD_DELETE_TIMEOUT_SECONDS
        )

        broker = gpu_staging.observe(config, source_node) if reduced_capacity else None

        result.start_duration(
            RESTORE_POD_TO_TRAFFIC_DURATION,
            event="restore.pod_create.requested",
        )
        restore_manifest = fw.restore_pod(
            config=config,
            run=run,
            spec=framework,
            source_node=source_node,
            image=framework_image,
            model_cache=model_cache,
        )
        restore_pod = k8s.create_pod(restore_manifest)
        result.mark_event("restore.pod_created")
        restore_requested = snap.wait_for_pod_event(
            config.namespace,
            run.restore_pod,
            "RestoreRequested",
            pod_uid=str(restore_pod.metadata.uid),
            timeout=framework.restore_timeout_seconds,
        )
        _start_duration_from_pod_event(
            result,
            RESTORE_TO_TRAFFIC_DURATION,
            "restore.requested",
            restore_requested,
        )
        restored_pod, restored_text = snap.wait_for_restore_traffic_ready(
            config.namespace,
            run.restore_pod,
            ready_file=framework.restore_ready_file,
            error_file=framework.restore_error_file,
            timeout=framework.restore_timeout_seconds,
            on_restore_succeeded=lambda: result.mark_event("restore.succeeded"),
            on_traffic_ready=lambda: result.finish_durations(
                [RESTORE_TO_TRAFFIC_DURATION, RESTORE_POD_TO_TRAFFIC_DURATION],
                event="traffic.ready",
            ),
        )
        assert restored_pod.spec.node_name == source_node
        restore_node = restored_pod.spec.node_name
        result.redact(restore_node, "restore-node")
        if source_libraries is not None:
            restored_libraries = fw.cuinterpose_library_hashes(config, restored_pod, guide_process)
            assert restored_libraries == source_libraries, (
                "restored guide libraries differ from the captured bundle"
            )

        _check_serving(config, run, framework, inference_check, restored_text)
        result.mark_event("inference.verified")
        result.finish_test()
        # Restore-side metadata collection runs after finish_test so these
        # exec/log calls do not inflate test.total.duration. The source-side
        # storage, digest, and GPU collection above is inside the window: the
        # source pod is deleted before restore, so it cannot be deferred.
        if broker is not None:
            result.record_measurement(
                "restore.gpu_streamed_bytes", "GPU payload streamed", "bytes", broker.streamed_bytes(config)
            )
        restore_gpu_ids = _record_gpu_environment(
            result,
            config.namespace,
            run.restore_pod,
            role="restore",
            node=restore_node,
        )
        # Placement is recorded as same/different only; GPU UUIDs and node
        # names are stable infrastructure identifiers and stay out of results.
        result.update_environment(
            gpuAffinity=benchmark_result.affinity(source_gpu_ids, restore_gpu_ids),
            nodeAffinity=benchmark_result.affinity(
                [source_node] if source_node else None,
                [restore_node] if restore_node else None,
            ),
        )
        _record_image_pulls(
            result,
            namespace=config.namespace,
            source_pod_uid=str(source.metadata.uid),
            restore_pod_uid=str(restored_pod.metadata.uid),
        )
        _record_agent_timings(
            result,
            config=config,
            source_node=source_node,
            restore_node=restore_node,
            snapshot_name=run.snapshot_name,
            content_name=content["metadata"]["name"],
            content_uid=content["metadata"]["uid"],
        )
        # Keep the second restore out of benchmark timings.
        if reduced_capacity:
            _check_reduced_staging(
                config, run, framework, source_node, content, restore_manifest, inference_check
            )
    except Exception:
        # End the functional-test timer before diagnostics, which can take
        # minutes and are not part of the benchmark definition.
        result.finish_test()
        try:
            snap.debug_dump_framework(
                config, run, source_node=source_node, image=framework_image
            )
        except Exception as debug_exc:  # noqa: BLE001 - must not mask the original failure
            print(f"framework debug dump failed: {type(debug_exc).__name__}: {debug_exc}")
        raise


def _check_serving(
    config: k8s.E2EConfig,
    run: snap.TestRun,
    framework: frameworks.FrameworkSpec,
    inference_check: dict[str, str] | dict[str, list[float]],
    restored_text: str,
) -> None:
    _verify_restored_inference(config, run, framework, inference_check, restored_text)

    # The container's own command must not have run: the restore proxy
    # replaces it. Had it started the workload, its log would show the
    # cold-start line and the "restore" would be an ordinary cold start
    # wearing a Restored condition.
    restore_logs = k8s.pod_logs(
        config.namespace, run.restore_pod, tail_lines=2000, container=frameworks.CONTAINER
    )
    assert framework.cold_start_log not in restore_logs, (
        "the restore container started the workload itself instead of being restored"
    )


def _check_reduced_staging(
    config: k8s.E2EConfig,
    run: snap.TestRun,
    framework: frameworks.FrameworkSpec,
    node: str,
    content: dict,
    restore_manifest: dict,
    inference_check: dict[str, str] | dict[str, list[float]],
) -> None:
    def remove_destination() -> None:
        k8s.delete_pod(config.namespace, run.restore_pod)
        snap.wait_for_pod_deleted(
            config.namespace, run.restore_pod, timeout=frameworks.POD_DELETE_TIMEOUT_SECONDS
        )

    handle = content["status"]["storage"]["artifacts"][0]["artifactHandle"]
    sizes = gpu_staging.publication_capacity(config, handle)
    remove_destination()
    with gpu_staging.reduced_staging(config, node, sizes.limit) as broker:
        _, current = snap.wait_for_snapshot_ready(config.namespace, run.snapshot_name)
        assert current["metadata"]["uid"] == content["metadata"]["uid"]
        assert current["status"]["storage"]["artifacts"] == content["status"]["storage"]["artifacts"]
        try:
            created = k8s.create_pod(restore_manifest)
            pod, text = snap.wait_for_restore_traffic_ready(
                config.namespace, run.restore_pod,
                ready_file=framework.restore_ready_file,
                error_file=framework.restore_error_file,
                timeout=framework.restore_timeout_seconds,
            )
            assert pod.metadata.uid == created.metadata.uid and pod.spec.node_name == node
            _check_serving(config, run, framework, inference_check, text)
            measured = broker.streamed_bytes(config)
            assert measured == sizes.full - sizes.local, (measured, sizes)
            print(f"Reduced staging restored inference with {measured} streamed GPU bytes")
        finally:
            remove_destination()


def _prepare_workload(
    result: benchmark_result.BenchmarkRecorder,
    config: k8s.E2EConfig,
    framework: frameworks.FrameworkSpec,
) -> frameworks.SharedModelCache | None:
    """Puts the model where the framework's Pods read it, and creates the
    guide program's ConfigMap when the framework has one, and the Secrets the
    guide has the user create.

    Returns the shared cache for the Pods to mount, or None when they use the
    guide's own model cache claim.
    """
    # Shared NFS cache when configured (offline, no download); otherwise the
    # guide's own cache plumbing, which downloads from Hugging Face.
    model_cache = frameworks.SharedModelCache.from_env()
    result.update_environment(
        modelCacheMode="shared-nfs" if model_cache is not None else "framework-default"
    )
    if model_cache is not None:
        pv, pvc = fw.shared_model_cache_volume(config=config, cache=model_cache)
        snap.ensure_pv(pv)
        snap.ensure_pvc(pvc)
    else:
        guide_pvc = fw.model_cache_pvc(config=config, spec=framework)
        if guide_pvc is not None:
            snap.ensure_pvc(guide_pvc)

    if framework.has_guide_program:
        k8s.apply_configmap(config.namespace, fw.app_configmap(config=config, spec=framework))
    for name, key in framework.secrets.items():
        k8s.ensure_secret(config.namespace, name, {key: secrets.token_hex(32)})
    return model_cache


def _prepare_inference_check(
    config: k8s.E2EConfig,
    run: snap.TestRun,
    framework: frameworks.FrameworkSpec,
) -> tuple[int, dict[str, str] | dict[str, list[float]]]:
    """Reads from the Ready source Pod what _verify_restored_inference needs.

    Returns the tensor parallel size and the chat prompts the model's cached
    tokenizer formats; for a KServe server, the outputs of one KServe v2
    inference, which the restored server must give again.
    """
    if framework.inference_api is frameworks.InferenceAPI.KSERVE:
        return framework.tensor_parallel_size, inference.kserve_infer(
            config.namespace, run.source_pod, framework.model
        )
    return framework.tensor_parallel_size, inference.chat_prompts(
        config.namespace, run.source_pod, framework.model, framework.revision
    )


def _verify_restored_inference(
    config: k8s.E2EConfig,
    run: snap.TestRun,
    framework: frameworks.FrameworkSpec,
    inference_check: dict[str, str] | dict[str, list[float]],
    restored_text: str,
) -> None:
    """Checks that the restored Pod serves, against what _prepare_inference_check read."""
    if framework.inference_api is frameworks.InferenceAPI.KSERVE:
        outputs = inference.kserve_infer(config.namespace, run.restore_pod, framework.model)
        assert outputs.keys() == inference_check.keys() and all(
            len(outputs[name]) == len(values)
            and all(math.isclose(a, b, rel_tol=1e-3, abs_tol=1e-3) for a, b in zip(values, outputs[name]))
            for name, values in inference_check.items()
        ), f"{framework.model} answered differently after the restore"
        print(f"[{framework.name}] {framework.model} after restore: the source's output")
        return
    if framework.has_guide_program:
        restored_text = restored_text.strip()
        assert restored_text, f"{framework.restore_ready_file} is empty"
        print(f"[{framework.name}] first post-restore generation: {restored_text!r}")
    answers = inference.verify_chat_answers(
        config.namespace,
        run.restore_pod,
        inference_check,
        api=framework.inference_api,
        model=framework.model,
    )
    print(f"[{framework.name}] {framework.inference_api} answers after restore: {answers!r}")


def _record_gpu_environment(
    result: benchmark_result.BenchmarkRecorder,
    namespace: str,
    pod: str,
    *,
    role: str,
    node: str | None,
) -> list[str] | None:
    """Records the GPU visible to the workload without failing the e2e test.

    `nvidia-smi` inside the workload is the preferred source. The node's
    `nvidia.com/gpu.product` label is recorded alongside it and stands in as
    the GPU model when the exec fails, so the result stays comparable. Returns
    the GPU UUIDs for affinity comparison; they are not written to the result.
    """
    if role not in {"source", "restore"}:
        raise ValueError(f"unknown GPU role {role!r}")
    gpu_product = _node_gpu_product(result, role=role, node=node)
    try:
        output = k8s.exec_command(
            namespace,
            pod,
            f"{benchmark_result.NVIDIA_SMI_QUERY} 2>/dev/null",
            container=frameworks.CONTAINER,
        )
        gpus = benchmark_result.parse_nvidia_smi_csv(output)
        result.update_environment(**{f"{role}Gpus": benchmark_result.public_gpus(gpus)})
        return [gpu["uuid"] for gpu in gpus]
    except Exception as exc:  # noqa: BLE001 - metadata is not a functional assertion
        message = f"{type(exc).__name__}: {exc}"
        fallback = (
            [
                {
                    "model": gpu_product,
                    "driverVersion": "unknown",
                    "source": GPU_PRODUCT_NODE_LABEL,
                }
            ]
            if gpu_product
            else []
        )
        result.update_environment(
            **{f"{role}Gpus": fallback, f"{role}GpuCollectionError": message}
        )
        print(f"benchmark {role} GPU metadata unavailable: {message}")
        return None


def _node_gpu_product(
    result: benchmark_result.BenchmarkRecorder,
    *,
    role: str,
    node: str | None,
) -> str | None:
    # Error text is persisted in the published result, so none of it may carry
    # the node name -- including the API server's own message.
    try:
        if not node:
            raise ValueError("pod has no node")
        try:
            labels = k8s.read_node(node).metadata.labels or {}
        except Exception as exc:  # noqa: BLE001 - metadata is not a functional assertion
            raise ValueError(f"{type(exc).__name__} reading node labels") from exc
        product = labels.get(GPU_PRODUCT_NODE_LABEL)
        if not product:
            raise ValueError(f"node has no {GPU_PRODUCT_NODE_LABEL} label")
        result.update_environment(**{f"{role}NodeGpuProduct": product})
        return product
    except Exception as exc:  # noqa: BLE001 - metadata is not a functional assertion
        _record_environment_error(result, "gpuProductCollectionErrors", role, exc)
        return None


def _record_framework_image_digest(
    result: benchmark_result.BenchmarkRecorder,
    pod: object,
) -> None:
    """Records the resolved image digest so baselines survive re-pushed tags."""
    try:
        statuses = getattr(getattr(pod, "status", None), "container_statuses", None) or []
        status = next(item for item in statuses if item.name == frameworks.CONTAINER)
        if not status.image_id:
            raise ValueError(f"container {frameworks.CONTAINER} reports no imageID")
        result.update_environment(frameworkImageDigest=status.image_id)
    except Exception as exc:  # noqa: BLE001 - metadata is not a functional assertion
        _record_environment_error(result, "frameworkImageCollectionErrors", "digest", exc)


def _record_storage_environment(
    result: benchmark_result.BenchmarkRecorder,
    config: k8s.E2EConfig,
) -> None:
    """Records the bound checkpoint PVC and its provisioner best-effort."""
    if over_s3():
        result.update_environment(
            storageClass="s3",
            storage={"storageClass": "s3", "type": "s3", "provisioner": "s3-compatible"},
        )
        return
    try:
        pvc = k8s.read_pvc(config.namespace, config.pvc_name)
        storage_class_name = pvc.spec.storage_class_name
        if not storage_class_name:
            raise ValueError(f"PVC {config.namespace}/{config.pvc_name} has no storage class")
        storage_class = k8s.read_storage_class(storage_class_name)
        parameters = benchmark_result.public_storage_parameters(
            storage_class.parameters
        )
        storage_type = next(
            (
                parameters[key]
                for key in ("skuName", "type", "storageType")
                if parameters.get(key)
            ),
            storage_class.provisioner,
        )
        requests = pvc.spec.resources.requests or {}
        capacity = pvc.status.capacity or {}
        result.update_environment(
            storageClass=storage_class_name,
            storage={
                "storageClass": storage_class_name,
                "type": storage_type,
                "provisioner": storage_class.provisioner,
                "parameters": parameters,
                "requestedSize": str(requests.get("storage", "unknown")),
                "capacity": str(capacity.get("storage", "unknown")),
                "accessModes": list(pvc.spec.access_modes or []),
                "volumeMode": pvc.spec.volume_mode,
            },
        )
    except Exception as exc:  # noqa: BLE001 - metadata is not a functional assertion
        message = f"{type(exc).__name__}: {exc}"
        result.update_environment(storageCollectionError=message)
        print(f"benchmark storage metadata unavailable: {message}")


def _start_duration_from_pod_event(
    result: benchmark_result.BenchmarkRecorder,
    measurement: str,
    event_name: str,
    event: object,
) -> None:
    """Uses event emission time, falling back to observation time if absent."""
    try:
        timestamp = snap.pod_event_timestamp(event)
    except ValueError as exc:
        _record_environment_error(result, "timingBoundaryCollectionErrors", event_name, exc)
        result.start_duration(measurement, event=event_name)
    else:
        result.start_duration_at(measurement, timestamp, event=event_name)


def _record_image_pull(
    result: benchmark_result.BenchmarkRecorder,
    *,
    role: str,
    events: list[object],
    pod_uid: str,
) -> None:
    """Records kubelet-reported image pull time, including cache hits."""
    try:
        pull = benchmark_result.parse_image_pull_events(events, pod_uid=pod_uid)
        pulls = dict(result.environment.get("imagePulls", {}))
        pulls[role] = {
            "cacheHit": pull.cache_hit,
            "imageSizeBytes": pull.image_size_bytes,
            "includingWaitSeconds": pull.including_wait_seconds,
        }
        result.update_environment(imagePulls=pulls)
        result.record_measurement(
            *image_pull_duration(role, including_wait=False),
            "seconds",
            pull.duration_seconds,
        )
        result.record_measurement(
            *image_pull_duration(role, including_wait=True),
            "seconds",
            pull.including_wait_seconds,
        )
    except Exception as exc:  # noqa: BLE001 - instrumentation must not fail e2e
        _record_environment_error(result, "imagePullCollectionErrors", role, exc)


def _record_image_pulls(
    result: benchmark_result.BenchmarkRecorder,
    *,
    namespace: str,
    source_pod_uid: str,
    restore_pod_uid: str,
) -> None:
    try:
        events = k8s.list_events(namespace)
    except Exception as exc:  # noqa: BLE001 - instrumentation must not fail e2e
        for role in ("source", "restore"):
            _record_environment_error(result, "imagePullCollectionErrors", role, exc)
        return
    _record_image_pull(result, role="source", events=events, pod_uid=source_pod_uid)
    _record_image_pull(result, role="restore", events=events, pod_uid=restore_pod_uid)


def _record_agent_timings(
    result: benchmark_result.BenchmarkRecorder,
    *,
    config: k8s.E2EConfig,
    source_node: str,
    restore_node: str,
    snapshot_name: str,
    content_name: str,
    content_uid: str,
) -> None:
    """Adds agent-native phase timings without changing functional outcomes."""
    logs_by_node: dict[str, str] = {}

    def agent_logs(node: str) -> str:
        if node not in logs_by_node:
            agent = snap.checkpoint_agent_pod(config, node)
            result.redact(agent, "agent-pod")
            logs_by_node[node] = k8s.pod_logs(
                config.namespace,
                agent,
                tail_lines=2000,
                container="agent",
            )
        return logs_by_node[node]

    try:
        checkpoint = benchmark_result.parse_agent_timing_summary(
            agent_logs(source_node),
            message="Checkpoint timing summary",
            field="checkpoint",
            matches={"content": content_name},
        )
        _record_agent_summary(result, "checkpoint", checkpoint)
    except Exception as exc:  # noqa: BLE001 - instrumentation must not fail e2e
        _record_environment_error(result, "agentTimingCollectionErrors", "checkpoint", exc)

    restore: benchmark_result.AgentTimingSummary | None = None
    try:
        restore = benchmark_result.parse_agent_timing_summary(
            agent_logs(restore_node),
            message="Restore timing summary",
            field="restore",
            matches={"snapshot": snapshot_name, "content_uid": content_uid},
        )
        _record_agent_summary(result, "restore", restore)
    except Exception as exc:  # noqa: BLE001 - instrumentation must not fail e2e
        _record_environment_error(result, "agentTimingCollectionErrors", "restore", exc)

    if restore is None:
        return
    try:
        gap = (result.event_time("traffic.ready") - restore.completed_at).total_seconds()
        if gap < -1.0:
            raise ValueError(
                "traffic-ready timestamp precedes the agent restore summary by "
                f"{-gap:.3f}s"
            )
        result.record_measurement(
            RESTORE_AGENT_TO_TRAFFIC_DURATION,
            RESTORE_AGENT_TO_TRAFFIC_DISPLAY_NAME,
            "seconds",
            max(0.0, gap),
        )
    except Exception as exc:  # noqa: BLE001 - instrumentation must not fail e2e
        _record_environment_error(
            result,
            "agentTimingCollectionErrors",
            "restore.agent_complete_to_traffic",
            exc,
        )


def _record_agent_summary(
    result: benchmark_result.BenchmarkRecorder,
    operation: str,
    summary: benchmark_result.AgentTimingSummary,
) -> None:
    result.record_measurement(
        *agent_duration(operation),
        "seconds",
        summary.duration_seconds,
    )
    for phase, duration in summary.phases_seconds.items():
        result.record_measurement(
            *agent_duration(operation, phase),
            "seconds",
            duration,
        )


def _record_environment_error(
    result: benchmark_result.BenchmarkRecorder,
    category: str,
    key: str,
    error: Exception,
) -> None:
    errors = dict(result.environment.get(category, {}))
    message = result.scrub(f"{type(error).__name__}: {error}")
    errors[key] = message
    result.update_environment(**{category: errors})
    print(f"benchmark {key} metadata unavailable: {message}")
