# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Drives one benchmark run: deploy a snapshot-ready source pod, time cold
start, checkpoint it, restore it, time the restore -- and record everything
in a `RunResult`.

Built entirely on `snapshot_e2e.k8s` / `snapshot_e2e.lifecycle` (the e2e
package's own Kubernetes plumbing) rather than reimplementing pod/condition
polling; see benchmarks/pyproject.toml for the path dependency and
docs/development/benchmarks-guide.md for why `e2e/` isn't extended in place
instead (it's deliberately CI/synthetic; this needs real multi-GB engine
images and is a human-driven, ad-hoc tool).
"""

from __future__ import annotations

import dataclasses
import datetime
import sys
import re
from pathlib import Path
import uuid
from typing import Callable

from kubernetes import client
from kubernetes.client import ApiException

from snapshot_e2e import k8s
from snapshot_e2e import lifecycle

from snapshot_benchmarks import logs, metadata, measurement, results, first_response
from snapshot_benchmarks.workload import (
    DEFAULT_TIMEOUT,
    FIRST_RESPONSE_ENV_KEYS,
    app_configmap,
    instrument_pod,
)
from snapshot_e2e.infra.preflight import load_config
from snapshot_benchmarks.engines import Engine, ModelSpec
from snapshot_benchmarks.schema import (
    SCHEMA_VERSION,
    AgentLogPhases,
    BenchmarkEngine,
    CheckpointTiming,
    ColdStartTiming,
    GpuIdentity,
    ModelInfo,
    RestoreTiming,
    RunResult,
)
from snapshot_benchmarks.timing import gigabytes_per_second


@dataclasses.dataclass(frozen=True)
class BenchmarkConfig:
    """Cluster-targeting config for a run. Deliberately separate from
    `snapshot_e2e.k8s.E2EConfig`: a benchmark's workload namespace (where the
    source/restore pods and PodSnapshot live) and the Snapshot release's own
    namespace (where the operator/agent run) are not always the same
    namespace -- e2e's own convention installs both into one namespace, but a
    hand-installed cluster (e.g. this repo's own manual setup) commonly keeps
    them apart (`snapshot` vs. `default`)."""

    workload_namespace: str
    snapshot_namespace: str
    release: str
    pvc_name: str
    kubeconfig: str | None
    context: str
    node: str
    model_pvc: str
    work_pvc: str
    drop_page_cache: bool = True
    detailed_timing: bool = False
    restore_count: int = 3
    first_response: bool = False

    def __post_init__(self):
        if type(self.restore_count) is not int or self.restore_count < 1:
            raise ValueError("restore_count must be a positive integer")

    def configure(self):
        # Supplying a path prevents the helper falling back to in-cluster access
        # when the explicitly requested context cannot be loaded.
        load_config(self.kubeconfig or str(Path.home() / ".kube/config"), self.context)

    def workload_e2e_config(self) -> k8s.E2EConfig:
        return k8s.E2EConfig(
            namespace=self.workload_namespace,
            release=self.release,
            pvc_name=self.pvc_name,
            kubeconfig=self.kubeconfig,
        )

    def snapshot_e2e_config(self) -> k8s.E2EConfig:
        return k8s.E2EConfig(
            namespace=self.snapshot_namespace,
            release=self.release,
            pvc_name=self.pvc_name,
            kubeconfig=self.kubeconfig,
        )


def _wait_for_pod_condition(
    namespace: str,
    name: str,
    condition_type: str,
    *,
    timeout: int,
) -> client.V1Pod:
    """Waits for a named pod condition (e.g. "Ready") to become True and
    returns the pod, using `lifecycle.wait_for`'s generic poller and
    `lifecycle.pod_condition` -- both already exist for exactly this purpose,
    just not pre-composed for an arbitrary condition type the way
    `wait_for_restored_condition` is pre-composed for `nvidia.com/Restored`."""

    def check() -> client.V1Pod | None:
        pod = k8s.read_pod(namespace, name)
        cond = lifecycle.pod_condition(pod, condition_type)
        if cond and cond.status == "True":
            return pod
        if pod.status.phase in lifecycle.TERMINAL_POD_PHASES:
            raise AssertionError(
                f"pod {namespace}/{name} reached phase {pod.status.phase} "
                f"before condition {condition_type}=True"
            )
        return None

    def detail() -> str:
        try:
            pod = k8s.read_pod(namespace, name)
        except ApiException as exc:
            return f"api_error={k8s.api_error_detail(exc)}"
        return k8s.pod_readiness_detail(pod)

    return lifecycle.wait_for(
        f"pod {namespace}/{name} condition {condition_type}=True",
        check,
        timeout,
        detail=detail,
    )


def _container_started_at(pod, container_name: str) -> datetime.datetime | None:
    for status in pod.status.container_statuses or []:
        if status.name == container_name and status.state and status.state.running:
            return status.state.running.started_at
    return None


def _validate_snapshot_agent_present(cfg: BenchmarkConfig) -> str:
    """Find the selected node's agent image before deploying the workload."""
    snapshot_cfg = cfg.snapshot_e2e_config()
    agents = k8s.list_snapshot_pods(
        snapshot_cfg.namespace, snapshot_cfg.release, "snapshot-agent"
    )
    if not agents:
        raise RuntimeError(
            f"no snapshot-agent pod found in namespace {snapshot_cfg.namespace!r} for "
            f"release {snapshot_cfg.release!r} -- check --snapshot-namespace and --release"
        )
    for pod in agents:
        if pod.spec.node_name == cfg.node:
            return next(c.image for c in pod.spec.containers if c.name == "agent")
    raise RuntimeError("No snapshot-agent on selected node: " + cfg.node)


def run_benchmark(
    cfg: BenchmarkConfig,
    engine: Engine,
    model: ModelSpec,
    *,
    image: str,
    image_pull_policy: str | None = None,
    tolerations: list[dict[str, str]] | None = None,
    mode: str = "both",
    keep: bool = False,
    timeout: int = DEFAULT_TIMEOUT,
    run_id: str | None = None,
    progress: Callable[[str], None] = print,
    evidence_dir: Path | None = None,
) -> RunResult:
    """Runs one model against one engine and returns the raw `RunResult`.

    `mode`:
      - "cold_start": deploy the source pod, time cold start, then clean up
        (or leave it running with `keep=True`).
      - "both" (default): measure initialization, checkpoint, delete the source,
        and restore `cfg.restore_count` times. Each restore must preserve the process token
        and pass inference checks. Headline timing stops at wake completion.

    `image_pull_policy` overrides the guide's own default (`Always`, which
    assumes `image` is pushed to a registry the cluster can reach) -- pass
    `"IfNotPresent"` when `image` was built and imported directly into the
    node's container runtime with no registry involved.

    `timeout` bounds each individual wait (source pod Ready, checkpoint
    Ready, restore condition, restore pod Ready) -- not the whole run.
    """
    if mode not in ("cold_start", "both"):
        raise ValueError(f"unsupported mode: {mode!r}")

    run_id = run_id or uuid.uuid4().hex[:12]
    if not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,24}", run_id):
        raise ValueError("run_id must be DNS-safe and at most 25 characters")
    cfg.configure()
    if evidence_dir is None:
        evidence_dir = results.invocation_dir(
            results.DEFAULT_RESULTS_ROOT, git_sha=_git_sha()
        )
    folder = evidence_dir / run_id
    folder.mkdir(parents=True, exist_ok=False)
    measurement.save(folder / "settings.json", dataclasses.asdict(cfg))
    agent_image = None
    if mode == "both" or model.tp > 1:
        agent_image = _validate_snapshot_agent_present(cfg)

    source_name = f"bench-source-{run_id}"

    result = RunResult(
        schema_version=SCHEMA_VERSION,
        run_id=run_id,
        timestamp_utc=datetime.datetime.now(datetime.timezone.utc).isoformat(),
        mode=mode,
        environment=metadata.BenchmarkEnvironment(),
        engine=BenchmarkEngine(name=engine.name, image=image),
        outcome="running",
        model=ModelInfo(
            label=model.label,
            hf_id_or_path=model.hf_id_or_path,
            tp=model.tp,
            ep=model.ep,
            engine_args=dict(model.engine_args),
        ),
    )

    # Save detailed failure evidence below the run directory. First-response
    # runs also expose partial samples to the report.
    # Cleanup errors remain distinct so a sweep stops instead of reusing busy GPUs.
    result.git_sha = _git_sha()

    source_created = False
    source_deleted = False
    restore_name: str | None = None
    restore_created = False
    snapshot_name: str | None = None
    content_name: str | None = None
    content_uid: str | None = None
    capture_node: str | None = None
    app_created = False

    if cfg.first_response:
        result.first_response_controls = dict(
            model=model.hf_id_or_path, engine_args=engine.constructor_args(model),
            node=cfg.node, code_revision=result.git_sha,
            detailed_timing=cfg.detailed_timing,
            gpu_count=model.tp, prompt=first_response.PROMPT,
            model_cache=dict(pvc=cfg.model_pvc, offline=True, page_cache_evicted=cfg.drop_page_cache),
            compile_cache="isolated per source; restored snapshot retains compiled state",
            client="HTTP through exec in main container; non-streaming",
            warmup="one Germany prompt before sampling on both paths",
            prefix_cache_disabled=(
                engine.name == "trtllm"
                or (engine.name == "vllm" and model.engine_args.get("enable_prefix_caching") is False)
                or (engine.name == "sglang" and model.engine_args.get("disable_radix_cache") is True)
            ),
        )

    try:
        progress(f"[{run_id}] deploying source pod {source_name}")
        source_manifest = engine.build_source_pod(
            name=source_name,
            namespace=cfg.workload_namespace,
            image=image,
            model=model,
            image_pull_policy=image_pull_policy,
            tolerations=tolerations,
        )
        source_manifest = instrument_pod(
            source_manifest, cfg, engine, model, run_id, timeout=timeout
        )
        if cfg.first_response:
            main = next(c for c in source_manifest["spec"]["containers"] if c["name"] == engine.container_name)
            environment = {
                entry["name"]: entry.get("value") for entry in main.get("env", [])
                if entry["name"] in FIRST_RESPONSE_ENV_KEYS
            }
            result.first_response_controls["framework_environment"] = environment
            # Presence of this map distinguishes validated overrides from older
            # records that silently omitted model.env, including an empty map.
            result.first_response_controls["runtime_overrides"] = {
                key: environment[key] for key in model.env or {}
            }
        for container in source_manifest["spec"].get("initContainers", []):
            if container["name"] == "snapshot-cuda-install":
                container["image"] = agent_image
        app = app_configmap(engine, cfg.workload_namespace, "bench-app-" + run_id)
        measurement.save(folder / "app.json", app)
        measurement.save(folder / "source-manifest.json", source_manifest)
        # A unique name is create-only: never replace another run's ConfigMap.
        client.CoreV1Api().create_namespaced_config_map(
            namespace=cfg.workload_namespace, body=app
        )
        app_created = True
        k8s.create_pod(source_manifest)
        source_created = True

        if cfg.first_response:
            first_response.observe(
                cfg,
                source_name,
                "cold",
                result.first_responses,
                folder,
                container_name=engine.container_name,
                timeout=timeout,
            )

        progress(f"[{run_id}] waiting for source pod Ready (cold start)")
        source_pod = _wait_for_pod_condition(
            cfg.workload_namespace, source_name, "Ready", timeout=timeout
        )
        measurement.save(folder / "source-pod.json", source_pod)
        if model.tp > 1:
            main = next(
                c for c in source_pod.spec.containers if c.name == engine.container_name
            )
            if not main.command or Path(main.command[0]).name != "cuinterpose-launch":
                raise ValueError("Multi-GPU source did not use cuinterpose-launch")
        cold_measurement, source_token = measurement.source_measurement(
            cfg, source_pod, folder
        )
        if cfg.first_response:
            result.first_response_controls["model_inventory"] = cold_measurement.get("page_cache")
        result.model.reported_weights_bytes = cold_measurement["weights_bytes"]
        result.cold_start = ColdStartTiming(
            pod_created_at=source_pod.metadata.creation_timestamp,
            container_started_at=_container_started_at(
                source_pod, engine.container_name
            ),
            ready_at=_pod_condition_time(source_pod, "Ready"),
            measurement=cold_measurement,
        )

        capture_node = source_pod.spec.node_name
        result.environment = metadata.collect_environment(
            pvc_namespace=cfg.snapshot_namespace,
            pvc_name=cfg.pvc_name,
            capture_node=capture_node,
        )
        result.environment.capture = metadata.collect_gpu_identity(
            cfg.workload_namespace, source_name, engine.container_name, capture_node
        )
        result.engine.version = metadata.engine_version(
            cfg.workload_namespace,
            source_name,
            engine.container_name,
            engine.version_probe_command,
        )

        if mode == "both":
            snapshot_name = f"bench-snapshot-{run_id}"
            progress(f"[{run_id}] checkpointing {source_name} as {snapshot_name}")
            created_snapshot = lifecycle.create_podsnapshot(
                cfg.workload_namespace,
                snapshot_name,
                source_name,
                source_pod.metadata.uid,
                container=engine.container_name,
            )
            snap, content = lifecycle.wait_for_snapshot_ready(
                cfg.workload_namespace, snapshot_name, timeout=timeout
            )
            content_name = content["metadata"]["name"]
            result.checkpoint = CheckpointTiming(
                podsnapshot_created_at=_parse_iso(
                    created_snapshot["metadata"]["creationTimestamp"]
                ),
                ready_at=_custom_object_condition_time(snap, "Ready"),
            )
            content_uid = content["metadata"]["uid"]
            measurement.save(folder / "snapshot.json", snap)
            measurement.save(folder / "content.json", content)
            checkpoint_bytes, checkpoint_seconds = measurement.checkpoint_measurement(
                cfg,
                capture_node,
                content_uid,
                content_name,
                folder,
            )
            result.model.checkpoint_artifact_bytes = checkpoint_bytes
            result.checkpoint.throughput_gb_per_s = gigabytes_per_second(
                checkpoint_bytes, checkpoint_seconds
            )
            result.checkpoint.agent_seconds = checkpoint_seconds

            progress(f"[{run_id}] deleting source pod {source_name} to free the GPU")
            k8s.delete_pod(cfg.workload_namespace, source_name)
            lifecycle.wait_for_pod_deleted(cfg.workload_namespace, source_name)
            source_deleted = True

            for repeat in range(1, cfg.restore_count + 1):
                restore_name = f"bench-restore-{run_id}-{repeat}"
                restore_folder = folder / f"restore-{repeat:02d}"
                restore_folder.mkdir()
                progress(f"[{run_id}] restoring {repeat}/{cfg.restore_count} as {restore_name}")
                restore_manifest = engine.build_restore_pod(
                    name=restore_name,
                    namespace=cfg.workload_namespace,
                    image=image,
                    model=model,
                    snapshot_name=snapshot_name,
                    image_pull_policy=image_pull_policy,
                    tolerations=tolerations,
                )
                restore_manifest = instrument_pod(
                    restore_manifest, cfg, engine, model, run_id, restore=True
                )
                measurement.save(restore_folder / "manifest.json", restore_manifest)
                restore_created_pod = k8s.create_pod(restore_manifest)
                restore_created = True
                timing = RestoreTiming(
                    restore_pod_created_at=restore_created_pod.metadata.creation_timestamp,
                )
                result.restore_attempts.append(timing)
                if cfg.first_response:
                    first_response.observe(
                        cfg,
                        restore_name,
                        "restore",
                        result.first_responses,
                        restore_folder,
                        container_name=engine.container_name,
                        timeout=timeout,
                    )
                lifecycle.wait_for_pod_event(
                    cfg.workload_namespace,
                    restore_name,
                    "RestoreSucceeded",
                    pod_uid=restore_created_pod.metadata.uid,
                    timeout=timeout,
                )
                restore_ready_pod = _wait_for_pod_condition(
                    cfg.workload_namespace,
                    restore_name,
                    "Ready",
                    timeout=timeout,
                )
                timing.restore_container_started_at = _container_started_at(
                    restore_ready_pod, engine.container_name
                )
                timing.restored_condition_at = _pod_condition_time(
                    restore_ready_pod, "nvidia.com/Restored"
                )
                timing.restore_ready_at = _pod_condition_time(restore_ready_pod, "Ready")
                metrics = measurement.restored_measurement(
                    cfg,
                    restore_ready_pod,
                    snapshot_name,
                    source_token,
                    restore_folder,
                )
                timing.measurement = metrics
                # The agent duration covers every read of the snapshot; the
                # application wake after it reads none.
                metrics["throughput_gb_per_s"] = gigabytes_per_second(
                    checkpoint_bytes, metrics["agent_s"]
                )
                if repeat == 1:
                    # Keep the first raw record for compatibility; reports use all attempts.
                    result.restore = timing
                    restore_node = restore_ready_pod.spec.node_name
                    result.environment.restore_node = restore_node
                    result.environment.placement = metadata.placement(
                        capture_node, restore_node
                    )
                    result.environment.restore = metadata.collect_gpu_identity(
                        cfg.workload_namespace,
                        restore_name,
                        engine.container_name,
                        restore_node,
                    )
                    warning = _heterogeneous_restore_warning(
                        result.environment.capture, result.environment.restore
                    )
                    if warning:
                        result.warnings.append(warning)
                    result.agent_log_phases = _collect_agent_log_phases(
                        cfg,
                        restore_node,
                        restore_name=restore_name,
                        snapshot_name=snapshot_name,
                    )
                # Free GPUs before the next repetition, even when --keep retains the checkpoint.
                if repeat < cfg.restore_count or not keep:
                    k8s.delete_pod(cfg.workload_namespace, restore_name)
                    lifecycle.wait_for_pod_deleted(cfg.workload_namespace, restore_name)
                    restore_created = False

        result.outcome = "passed"
        measurement.save(folder / "result.json", result.to_json_dict())
        return result
    except BaseException as exc:
        result.outcome = "timed_out" if isinstance(exc, TimeoutError) else "failed"
        if cfg.first_response:
            # Include partial attempts in the normal report input, separately
            # from the detailed failure evidence below the run directory.
            results.write_result(result, evidence_dir)
        measurement.save(
            folder / "failure.json",
            dict(error=repr(exc), partial_result=result.to_json_dict()),
        )
        if restore_created:
            for filename, collect in (
                (
                    "pod-failure.json",
                    lambda: measurement.save(
                        restore_folder / "pod-failure.json",
                        k8s.read_pod(cfg.workload_namespace, restore_name),
                    ),
                ),
                (
                    "restore-failure.log",
                    lambda: (restore_folder / "restore-failure.log").write_text(
                        k8s.pod_logs(
                            cfg.workload_namespace,
                            restore_name,
                            tail_lines=None,
                            container=engine.container_name,
                        )
                    ),
                ),
                (
                    "agent.log",
                    lambda: measurement.agent_log(
                        cfg, capture_node, restore_folder / "agent.log"
                    ),
                ),
            ):
                try:
                    collect()
                except Exception as log_error:
                    (restore_folder / (filename + "-error.txt")).write_text(
                        repr(log_error)
                    )
        if source_created and not source_deleted:
            for container in ["model-weights"] + (
                ["drop-page-cache"] if cfg.drop_page_cache else []
            ):
                try:
                    (folder / (container + ".log")).write_text(
                        k8s.pod_logs(
                            cfg.workload_namespace,
                            source_name,
                            tail_lines=None,
                            container=container,
                        )
                    )
                except Exception as log_error:
                    (folder / (container + "-log-error.txt")).write_text(
                        repr(log_error)
                    )
            try:
                (folder / "source-failure.log").write_text(
                    k8s.pod_logs(cfg.workload_namespace, source_name, tail_lines=None)
                )
            except Exception as log_error:
                (folder / "source-log-error.txt").write_text(repr(log_error))
        raise
    finally:
        if not keep:
            cleanup_errors: list[Exception] = []

            def cleanup(action: Callable[[], None]) -> None:
                exc = _try_cleanup(action)
                if exc is not None:
                    cleanup_errors.append(exc)

            if restore_created:
                progress(f"[{run_id}] cleaning up restore pod")
                cleanup(lambda: k8s.delete_pod(cfg.workload_namespace, restore_name))
                cleanup(
                    lambda: lifecycle.wait_for_pod_deleted(
                        cfg.workload_namespace, restore_name
                    )
                )
            if snapshot_name is not None:
                cleanup(
                    lambda: lifecycle.delete_podsnapshot(
                        cfg.workload_namespace, snapshot_name
                    )
                )
            if content_name is not None:
                cleanup(lambda: lifecycle.delete_podsnapshotcontent(content_name))
                cleanup(
                    lambda: lifecycle.wait_for_custom_object_deleted(
                        None,
                        content_name,
                        plural=lifecycle.PODSNAPSHOTCONTENTS,
                    )
                )
                if capture_node and content_uid:
                    cleanup(
                        lambda: lifecycle.wait_for_artifact_root_absent(
                            cfg.snapshot_e2e_config(),
                            capture_node,
                            content_uid,
                        )
                    )
            if source_created and not source_deleted:
                progress(f"[{run_id}] cleaning up source pod")
                cleanup(lambda: k8s.delete_pod(cfg.workload_namespace, source_name))
                cleanup(
                    lambda: lifecycle.wait_for_pod_deleted(
                        cfg.workload_namespace, source_name
                    )
                )

            if app_created:
                cleanup(
                    lambda: client.CoreV1Api().delete_namespaced_config_map(
                        "bench-app-" + run_id, cfg.workload_namespace
                    )
                )
            if cleanup_errors:
                # Stop the sweep if resources remain, preserving the benchmark error.
                primary_exc = sys.exc_info()[1]
                try:
                    measurement.save(
                        folder / "cleanup-errors.json",
                        [repr(exc) for exc in cleanup_errors],
                    )
                except OSError as error:
                    cleanup_errors.append(error)
                detail = "; ".join(
                    f"{type(exc).__name__}: {exc}" for exc in cleanup_errors
                )
                message = f"[{run_id}] cleanup failed, cluster state may be contaminated: {detail}"
                if primary_exc is not None:
                    message += f" (after benchmark error: {primary_exc})"
                raise CleanupError(message) from primary_exc


class CleanupError(RuntimeError):
    """Raised when post-run cleanup (deleting the source/restore pod, the
    PodSnapshot, or the PodSnapshotContent) itself fails. Distinct from a
    benchmark's own failure so `cli.py`'s `sweep` can tell "this model failed"
    apart from "the cluster may now be in a bad state -- stop"."""


def _try_cleanup(action: Callable[[], None]) -> Exception | None:
    """Runs a best-effort cleanup step, catching (never letting propagate,
    so one failed step never skips the rest) and returning any exception
    instead of only printing it -- the caller collects these across all
    cleanup steps and decides how to react (see the `finally` block above),
    rather than the failure being silently swallowed."""
    try:
        action()
    except Exception as exc:  # noqa: BLE001 - deliberately broad, see docstring
        print(f"warning: cleanup step failed: {exc}")
        return exc
    return None


def _pod_condition_time(pod, condition_type: str) -> datetime.datetime | None:
    cond = lifecycle.pod_condition(pod, condition_type)
    return cond.last_transition_time if cond else None


def _parse_iso(value: str | None) -> datetime.datetime | None:
    """Parses a timestamp off a raw `PodSnapshot`/`PodSnapshotContent` dict
    (fetched via `CustomObjectsApi`, so timestamps are plain RFC3339 strings,
    unlike the typed `V1Pod` objects `_pod_condition_time` reads)."""
    if not value:
        return None
    return datetime.datetime.fromisoformat(value.replace("Z", "+00:00"))


def _custom_object_condition_time(
    obj: dict, condition_type: str
) -> datetime.datetime | None:
    cond = lifecycle.condition(obj, condition_type)
    return _parse_iso(cond.get("lastTransitionTime")) if cond else None


def _collect_agent_log_phases(
    cfg: BenchmarkConfig,
    restore_node: str | None,
    *,
    restore_name: str,
    snapshot_name: str,
) -> AgentLogPhases:
    """Collect optional agent details without failing a completed restore."""
    if not restore_node:
        return AgentLogPhases(
            parse_warnings=["restore pod had no node_name; cannot locate agent"]
        )
    snapshot_cfg = cfg.snapshot_e2e_config()
    try:
        agent_pod = lifecycle.checkpoint_agent_pod(snapshot_cfg, restore_node)
        log_text = k8s.pod_logs(cfg.snapshot_namespace, agent_pod, tail_lines=2000)
        restore_pod_key = f"{cfg.workload_namespace}/{restore_name}"
        return logs.parse_agent_log_phases(
            log_text,
            log_source_pod=agent_pod,
            restore_pod=restore_pod_key,
            snapshot=snapshot_name,
        )
    except AssertionError as exc:
        return AgentLogPhases(parse_warnings=[str(exc)])
    except Exception as exc:  # noqa: BLE001 - log fetch/parse fails in many untyped ways
        return AgentLogPhases(parse_warnings=[f"agent_log_phases unavailable: {exc}"])


def _heterogeneous_restore_warning(
    capture: GpuIdentity, restore: GpuIdentity
) -> str | None:
    """Flags a restore onto a node whose reported GPU product or driver
    differs from the capture node's -- a silent mismatch here would make a
    report reader attribute restore timing to the wrong hardware.
    Best-effort: only compares fields both sides actually reported.

    `gpu_driver_version` (queried live via `nvidia-smi` in-pod) is compared
    when both sides have it. When either side's exec failed and only the
    node's `cuda_driver_major_label` (GPU Operator's NFD label) is available,
    falls back to comparing that major-only value instead of skipping the
    driver check entirely."""
    mismatches = []
    if (
        capture.gpu_product
        and restore.gpu_product
        and capture.gpu_product != restore.gpu_product
    ):
        mismatches.append(
            f"gpu_product {capture.gpu_product!r} -> {restore.gpu_product!r}"
        )
    if capture.gpu_driver_version and restore.gpu_driver_version:
        if capture.gpu_driver_version != restore.gpu_driver_version:
            mismatches.append(
                f"gpu_driver_version {capture.gpu_driver_version!r} -> "
                f"{restore.gpu_driver_version!r}"
            )
    elif capture.cuda_driver_major_label and restore.cuda_driver_major_label:
        if capture.cuda_driver_major_label != restore.cuda_driver_major_label:
            mismatches.append(
                f"cuda_driver_major_label {capture.cuda_driver_major_label!r} -> "
                f"{restore.cuda_driver_major_label!r}"
            )
    if not mismatches:
        return None
    return "heterogeneous restore (capture -> restore): " + ", ".join(mismatches)


def _git_sha() -> str | None:
    import subprocess

    try:
        return (
            subprocess.run(
                ["git", "rev-parse", "--short", "HEAD"],
                capture_output=True,
                text=True,
                check=True,
                timeout=5,
            ).stdout.strip()
            or None
        )
    except Exception:  # noqa: BLE001 - best-effort provenance, never fatal
        return None
