# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Drives one `compare` run: time real cold starts of the stock server and
Snapshot restores of the same server on one measured node, and name the
faster option.

Unlike `run.py`, this path uses no `app.py` markers. One clock on the machine
that runs the tool measures every option the same way: from the first read of
the pod with `PodScheduled=True` to the first correct completion answer,
which the tool asks for through a port-forward (`endpoint.py`).
"""

from __future__ import annotations

import dataclasses
import datetime
import re
import sys
import time
import uuid
from pathlib import Path
from typing import Callable

from kubernetes import client
from kubernetes.client import ApiException

from snapshot_e2e import k8s, lifecycle
from snapshot_e2e.infra.preflight import load_config

from snapshot_benchmarks import (
    compare_workload,
    measurement,
    metadata,
    nodes,
    results,
    snapshot_storage,
)
from snapshot_benchmarks.endpoint import EndpointUnavailable, PortForwardEndpoint
from snapshot_benchmarks.engines import ModelSpec
from snapshot_benchmarks.run import (
    CleanupError,
    _collect_agent_log_phases,
    _git_sha,
    _heterogeneous_restore_warning,
    _try_cleanup,
    _wait_for_pod_condition,
)
from snapshot_benchmarks.schema import (
    COMPARE_SCHEMA_VERSION,
    BenchmarkEngine,
    CompareAttempt,
    CompareCheckpoint,
    CompareNodes,
    CompareOption,
    CompareResult,
    ModelInfo,
    Recommendation,
)
from snapshot_benchmarks.servers import CHECK_EXPECTED, StockServer

DEFAULT_TIMEOUT = 1800
OPTIONS = ("cold-start", "restore")
# The pause between two polls. It is not the resolution of the end point:
# each poll also opens a new port-forward and waits for its request. The
# first answer is seen at most one poll interval plus one forward setup after
# the server can give it, unless a request is already in flight.
POLL_INTERVAL = 0.25
# Long on purpose. A request held on a server that is about to answer is the
# fastest way to see the first answer, and a first generation can be slow.
# A short timeout would drop that request and add a new forward and poll.
REQUEST_TIMEOUT = 60.0
# Values of `nvidia.com/Restored` from api/podcontract/restore_status.go.
RESTORE_SUCCEEDED = "RestoreSucceeded"
RESTORE_FAILURE_REASONS = frozenset(
    {
        "RestoreFailed",
        "RestorePartiallySucceeded",
        "RestoreIncompatible",
        "StoreUnavailable",
    }
)
CHOSEN_NODE = "<chosen-node>"
_LABELS = {"cold-start": "Cold start", "restore": "Restore"}


@dataclasses.dataclass(frozen=True)
class CompareConfig:
    """Same attribute and method names as `run.BenchmarkConfig`, so the
    `measurement` helpers work with it unchanged."""

    workload_namespace: str
    snapshot_namespace: str
    release: str
    kubeconfig: str | None
    context: str
    model_pvc: str
    drop_page_cache: bool = True
    cold_start_count: int = 1
    restore_count: int = 1
    options: tuple[str, ...] = OPTIONS
    source_node: str | None = None
    measured_node: str | None = None
    runtime_class_name: str = "nvidia"
    # A SnapshotStore name. None selects the default store.
    snapshot_store: str | None = None

    def __post_init__(self):
        for name in ("cold_start_count", "restore_count"):
            value = getattr(self, name)
            if type(value) is not int or value < 1:
                raise ValueError(f"{name} must be a positive integer")
        options = tuple(self.options)
        if not options:
            raise ValueError("options must name at least one of " + ", ".join(OPTIONS))
        unknown = [o for o in options if o not in OPTIONS]
        if unknown:
            raise ValueError(f"unknown options {unknown}; choose from {list(OPTIONS)}")
        if len(set(options)) != len(options):
            raise ValueError("options must not repeat")
        object.__setattr__(self, "options", options)

    def configure(self):
        load_config(self.kubeconfig or str(Path.home() / ".kube/config"), self.context)

    def workload_e2e_config(self) -> k8s.E2EConfig:
        return k8s.E2EConfig(
            namespace=self.workload_namespace,
            release=self.release,
            pvc_name="",  # not used by the helpers that compare calls
            kubeconfig=self.kubeconfig,
        )

    def snapshot_e2e_config(self) -> k8s.E2EConfig:
        return k8s.E2EConfig(
            namespace=self.snapshot_namespace,
            release=self.release,
            pvc_name="",  # not used by the helpers that compare calls
            kubeconfig=self.kubeconfig,
        )


def _condition_true(pod, condition_type: str) -> bool:
    cond = lifecycle.pod_condition(pod, condition_type)
    return bool(cond and cond.status == "True")


def _container_running(pod, container_name: str) -> bool:
    for status in pod.status.container_statuses or []:
        if status.name == container_name and status.state and status.state.running:
            return True
    return False


def _restore_verdict(pod) -> bool | None:
    """True for a real restore, False for a final failure reason, None for
    anything else (no condition yet, or a pending reason such as
    `RestoreInProgress` or `ContentPending`). The tool never opts in to the
    cold-start fallback, so only `True`/`RestoreSucceeded` passes."""
    cond = lifecycle.pod_condition(pod, lifecycle.RESTORED_CONDITION)
    if cond is None:
        return None
    if cond.status == "True" and cond.reason == RESTORE_SUCCEEDED:
        return True
    if cond.reason in RESTORE_FAILURE_REASONS:
        return False
    return None


def time_start(
    namespace: str,
    pod_name: str,
    server: StockServer,
    model: ModelSpec,
    *,
    timeout: float,
    require_restore: bool,
    endpoint_factory: Callable = PortForwardEndpoint,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
) -> dict:
    """Polls one pod until it answers the check prompt correctly. Returns
    the attempt's clock values. A wrong answer, a non-200 status, or a failed
    connection keeps polling; the timeout or a terminal pod fails it."""
    deadline = clock() + timeout
    start = container_started = ready = None
    endpoint = None
    poll_count = 0
    max_failed_poll = 0.0
    path, body = server.completion_request(model)
    while True:
        pod = k8s.read_pod(namespace, pod_name)
        now = clock()
        if pod.status.phase in lifecycle.TERMINAL_POD_PHASES:
            raise RuntimeError(
                f"pod {namespace}/{pod_name} reached phase {pod.status.phase} "
                "before it answered"
            )
        if start is None and _condition_true(pod, "PodScheduled"):
            start = now
        if start is not None:
            if container_started is None and _container_running(pod, server.container_name):
                container_started = now - start
            if ready is None and _condition_true(pod, "Ready"):
                ready = now - start
        if container_started is not None:
            if endpoint is None:
                endpoint = endpoint_factory(namespace, pod_name, server.port)
            sent = clock()
            poll_count += 1
            try:
                status, response = endpoint.post_json(path, body, REQUEST_TIMEOUT)
            except EndpointUnavailable:
                status, response = None, None
            answered = clock()
            answer = None
            if status == 200 and response is not None:
                try:
                    answer = server.answer_text(response)
                except (KeyError, IndexError, TypeError):
                    answer = None
            if isinstance(answer, str) and CHECK_EXPECTED in answer.lower():
                attempt = dict(
                    total_seconds=answered - start,
                    container_started_seconds=container_started,
                    ready_seconds=ready,
                    poll_round_trip_seconds=answered - sent,
                    poll_count=poll_count,
                    max_failed_poll_seconds=max_failed_poll,
                    answer=answer,
                )
                break
            # A held request that ends without the answer can cost up to
            # REQUEST_TIMEOUT; keep the worst one so the result shows it.
            max_failed_poll = max(max_failed_poll, answered - sent)
            now = answered
        if now >= deadline:
            raise TimeoutError(
                f"pod {namespace}/{pod_name} gave no correct answer in {timeout}s"
            )
        sleep(POLL_INTERVAL)
    # The Restored condition and the first answer have no fixed order, so
    # keep reading the pod until the agent's verdict is final.
    while require_restore:
        verdict = _restore_verdict(pod)
        if verdict is True:
            break
        if verdict is False:
            cond = lifecycle.pod_condition(pod, lifecycle.RESTORED_CONDITION)
            raise RuntimeError(
                f"pod {namespace}/{pod_name} answered but was not restored: "
                f"{lifecycle.RESTORED_CONDITION}={cond.status} reason={cond.reason}"
            )
        if clock() >= deadline:
            raise TimeoutError(
                f"pod {namespace}/{pod_name} has no "
                f"{lifecycle.RESTORED_CONDITION}=True/{RESTORE_SUCCEEDED}"
            )
        sleep(POLL_INTERVAL)
        pod = k8s.read_pod(namespace, pod_name)
    return attempt


def _agent_image(cfg: CompareConfig, node: str) -> str:
    snapshot_cfg = cfg.snapshot_e2e_config()
    for pod in k8s.list_snapshot_pods(
        snapshot_cfg.namespace, snapshot_cfg.release, "snapshot-agent"
    ):
        if pod.spec.node_name == node:
            return next(c.image for c in pod.spec.containers if c.name == "agent")
    raise RuntimeError("No snapshot-agent on selected node: " + node)


def _podsnapshot_body(namespace, name, pod_name, pod_uid, server, store_name=None) -> dict:
    """The body `lifecycle.create_podsnapshot` sends; for the dry run only."""
    return {
        "apiVersion": f"{lifecycle.GROUP}/{lifecycle.VERSION}",
        "kind": "PodSnapshot",
        "metadata": {"name": name, "namespace": namespace},
        "spec": {
            "source": {
                "podRef": {
                    "name": pod_name,
                    "uid": pod_uid,
                    "containers": [server.container_name],
                }
            },
            "containers": server.snapshot_containers(),
            **({"snapshotStoreName": store_name} if store_name else {}),
        },
    }


def _format_seconds(value: float) -> str:
    return f"{value:.1f} s"


def recommend(
    options: list[CompareOption], checkpoint: CompareCheckpoint | None
) -> Recommendation | None:
    """The option with the lowest mean, or None when fewer than two options
    were measured."""
    measured = [o for o in options if o.attempts]
    if len(measured) < 2:
        return None
    ranked = sorted(measured, key=lambda o: o.mean_seconds)
    best, other = ranked[0], ranked[1]

    def took(option):
        runs = "1 run" if option.count == 1 else f"mean of {option.count}"
        return f"{_LABELS[option.name]} took {_format_seconds(option.mean_seconds)} ({runs})."

    sentences = [
        took(best),
        took(other),
        f"{_LABELS[best.name]} is "
        f"{_format_seconds(other.mean_seconds - best.mean_seconds)} faster for each replica.",
    ]
    # Only a note: the choice stays the lower mean.
    if (
        best.stddev_seconds is not None
        and other.stddev_seconds is not None
        and other.mean_seconds - best.mean_seconds
        < best.stddev_seconds + other.stddev_seconds
    ):
        sentences.append("The difference is within the spread of the runs.")
    if checkpoint is not None:
        seconds = (
            checkpoint.agent_seconds
            if checkpoint.agent_seconds is not None
            else checkpoint.wall_seconds
        )
        if seconds is not None:
            sentences.append(f"The checkpoint took {_format_seconds(seconds)} once.")
    return Recommendation(option=best.name, reason=" ".join(sentences))


def render_dry_run(
    cfg: CompareConfig,
    server: StockServer,
    model: ModelSpec,
    *,
    image: str,
    folder: Path,
    image_pull_policy: str | None = None,
    tolerations: list[dict] | None = None,
) -> None:
    """Writes every manifest the selected options would create, with no
    Kubernetes call. `folder.name` is the run id in the resource names."""
    run_id = folder.name
    source = cfg.source_node or CHOSEN_NODE
    measured = cfg.measured_node or CHOSEN_NODE
    common = dict(
        namespace=cfg.workload_namespace,
        image=image,
        model_pvc=cfg.model_pvc,
        run_id=run_id,
        image_pull_policy=image_pull_policy,
        tolerations=tolerations,
    )
    server_common = dict(common, runtime_class_name=cfg.runtime_class_name)
    configmap_name = "bench-prepare-" + run_id
    measurement.save(
        folder / "prepare-configmap.json",
        compare_workload.prepare_configmap(cfg.workload_namespace, configmap_name),
    )
    measurement.save(
        folder / "prepare-pod.json",
        compare_workload.build_prepare_pod(
            model,
            name=f"bench-prepare-{run_id}-1",
            node=measured,
            configmap_name=configmap_name,
            drop_page_cache=cfg.drop_page_cache,
            **common,
        ),
    )
    if "cold-start" in cfg.options:
        measurement.save(
            folder / "cold-start.json",
            compare_workload.build_cold_start_pod(
                server, model, name=f"bench-cold-{run_id}-1", node=measured, **server_common
            ),
        )
    if "restore" in cfg.options:
        source_name = "bench-source-" + run_id
        snapshot_name = "bench-snapshot-" + run_id
        measurement.save(
            folder / "source.json",
            compare_workload.build_source_pod(
                server, model, name=source_name, node=source, **server_common
            ),
        )
        measurement.save(
            folder / "podsnapshot.json",
            _podsnapshot_body(
                cfg.workload_namespace,
                snapshot_name,
                source_name,
                "<source-pod-uid>",
                server,
                cfg.snapshot_store,
            ),
        )
        measurement.save(
            folder / "restore.json",
            compare_workload.build_restore_pod(
                server,
                model,
                name=f"bench-restore-{run_id}-1",
                node=measured,
                snapshot_name=snapshot_name,
                **server_common,
            ),
        )


def run_compare(
    cfg: CompareConfig,
    server: StockServer,
    model: ModelSpec,
    *,
    image: str,
    image_pull_policy: str | None = None,
    tolerations: list[dict] | None = None,
    keep: bool = False,
    timeout: int = DEFAULT_TIMEOUT,
    run_id: str | None = None,
    progress: Callable[[str], None] = print,
    evidence_dir: Path | None = None,
    on_result: Callable[[CompareResult], None] | None = None,
    endpoint_factory: Callable = PortForwardEndpoint,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
) -> CompareResult:
    """Measures the selected options and returns the `CompareResult`.

    Cold starts run first, then the source pod is checkpointed and deleted,
    then the restores run. Each measured pod runs on the measured node after
    its own prepare pod, and is deleted before the next one so the GPUs and
    the page cache are free. `keep=True` skips the final cleanup: the
    snapshot, its content, the ConfigMap and a failed pod stay.

    `timeout` bounds each wait (prepare pod, source Ready, checkpoint Ready,
    one measured start), not the whole run.

    `on_result` gets the finished result before the final cleanup, so a
    cleanup failure cannot lose it.
    """
    run_id = run_id or uuid.uuid4().hex[:12]
    if not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,24}", run_id):
        raise ValueError("run_id must be DNS-safe and at most 25 characters")
    if evidence_dir is None:
        evidence_dir = results.invocation_dir(
            results.DEFAULT_RESULTS_ROOT, git_sha=_git_sha()
        )
    folder = evidence_dir / run_id
    folder.mkdir(parents=True, exist_ok=False)
    measurement.save(folder / "settings.json", dataclasses.asdict(cfg))

    # Set in the try below, so a failure to reach the cluster or to choose
    # nodes still writes failure.json.
    choice: nodes.NodeChoice | None = None
    ns = cfg.workload_namespace
    result = CompareResult(
        schema_version=COMPARE_SCHEMA_VERSION,
        run_id=run_id,
        timestamp_utc=datetime.datetime.now(datetime.timezone.utc).isoformat(),
        environment=metadata.BenchmarkEnvironment(),
        engine=BenchmarkEngine(name=server.name, image=image),
        model=ModelInfo(
            label=model.label,
            hf_id_or_path=model.hf_id_or_path,
            tp=model.tp,
            ep=model.ep,
            engine_args=dict(model.engine_args),
        ),
        nodes=None,
        git_sha=_git_sha(),
    )
    common = dict(
        namespace=ns,
        image=image,
        model_pvc=cfg.model_pvc,
        run_id=run_id,
        image_pull_policy=image_pull_policy,
        tolerations=tolerations,
    )
    server_common = dict(common, runtime_class_name=cfg.runtime_class_name)
    configmap_name = "bench-prepare-" + run_id
    configmap_created = False
    # Pods this run created and has not deleted yet, oldest first.
    live_pods: list[str] = []
    current: dict | None = None
    snapshot_name: str | None = None
    content_name: str | None = None
    prepare_count = 0

    def delete_pod(name: str) -> None:
        k8s.delete_pod(ns, name)
        lifecycle.wait_for_pod_deleted(ns, name)
        live_pods.remove(name)

    def create_pod(manifest: dict) -> None:
        k8s.create_pod(manifest)
        live_pods.append(manifest["metadata"]["name"])

    def prepare(attempt_folder: Path) -> dict:
        nonlocal configmap_created, prepare_count
        if not configmap_created:
            body = compare_workload.prepare_configmap(ns, configmap_name)
            measurement.save(folder / "prepare-configmap.json", body)
            # A unique name is create-only: never replace another run's ConfigMap.
            client.CoreV1Api().create_namespaced_config_map(namespace=ns, body=body)
            configmap_created = True
        prepare_count += 1
        name = f"bench-prepare-{run_id}-{prepare_count}"
        manifest = compare_workload.build_prepare_pod(
            model,
            name=name,
            node=choice.measured,
            configmap_name=configmap_name,
            drop_page_cache=cfg.drop_page_cache,
            **common,
        )
        measurement.save(attempt_folder / "prepare-manifest.json", manifest)
        create_pod(manifest)

        def finished():
            pod = k8s.read_pod(ns, name)
            if pod.status.phase == "Failed":
                raise RuntimeError(f"prepare pod {ns}/{name} failed")
            return pod if pod.status.phase == "Succeeded" else None

        try:
            lifecycle.wait_for(
                f"prepare pod {ns}/{name}", finished, timeout, poll_interval=1.0
            )
            log_text = k8s.pod_logs(
                ns,
                name,
                tail_lines=None,
                container=compare_workload.prepare_report_container(
                    cfg.drop_page_cache
                ),
            )
            report = compare_workload.parse_prepare_report(log_text)
        except BaseException:
            _save_prepare_evidence(ns, name, manifest, attempt_folder)
            raise
        measurement.save(attempt_folder / "prepare-report.json", report)
        delete_pod(name)
        if not report.get("success") or not report.get("weights_bytes", 0) > 0:
            raise ValueError("Missing successful model weight-file inventory")
        if cfg.drop_page_cache and (
            not report.get("node_page_cache_dropped")
            or report.get("resident_pages_after") != 0
        ):
            raise ValueError("Missing successful page-cache eviction and residency check")
        result.model.reported_weights_bytes = report["weights_bytes"]
        return report

    def measure(option: CompareOption, index: int, manifest: dict, attempt_folder: Path):
        nonlocal current
        name = manifest["metadata"]["name"]
        report = prepare(attempt_folder)
        measurement.save(attempt_folder / "manifest.json", manifest)
        current = dict(name=name, folder=attempt_folder, restore=option.name == "restore")
        create_pod(manifest)
        values = time_start(
            ns,
            name,
            server,
            model,
            timeout=timeout,
            require_restore=option.name == "restore",
            endpoint_factory=endpoint_factory,
            clock=clock,
            sleep=sleep,
        )
        pod = k8s.read_pod(ns, name)
        measurement.save(attempt_folder / "pod-final.json", pod)
        attempt = CompareAttempt(
            index=index,
            pod=name,
            node=pod.spec.node_name or choice.measured,
            page_cache_dropped=bool(report.get("node_page_cache_dropped")),
            **values,
        )
        if result.engine.version is None:
            result.engine.version = metadata.engine_version(
                ns, name, server.container_name, server.version_probe_command
            )
        if result.environment.restore is None:
            result.environment.restore = metadata.collect_gpu_identity(
                ns, name, server.container_name, attempt.node
            )
        if option.name == "restore":
            attempt.agent_phases = _collect_agent_log_phases(
                cfg, attempt.node, restore_name=name, snapshot_name=snapshot_name
            )
        delete_pod(name)
        current = None
        option.attempts.append(attempt)

    try:
        cfg.configure()
        choice = nodes.choose_nodes(
            snapshot_namespace=cfg.snapshot_namespace,
            release=cfg.release,
            gpus=model.tp,
            tolerations=tolerations,
            source_node=cfg.source_node,
            measured_node=cfg.measured_node,
        )
        result.nodes = CompareNodes(
            source=choice.source, measured=choice.measured, chosen_by=choice.chosen_by
        )
        result.warnings.extend(choice.warnings)
        result.environment = metadata.collect_environment(
            pvc_namespace=cfg.snapshot_namespace,
            pvc_name=None,
            capture_node=choice.source if "restore" in cfg.options else None,
            restore_node=choice.measured,
        )
        result.environment.weights_storage_class, _ = metadata.storage_backend(
            ns, cfg.model_pvc
        )
        if cfg.snapshot_store and "restore" in cfg.options:
            snapshot_storage.check_store(cfg.snapshot_store)
        if "cold-start" in cfg.options:
            option = CompareOption("cold-start", server.cold_start_command(model))
            result.options.append(option)
            for index in range(1, cfg.cold_start_count + 1):
                name = f"bench-cold-{run_id}-{index}"
                progress(f"[{run_id}] cold start {index}/{cfg.cold_start_count} as {name}")
                manifest = compare_workload.build_cold_start_pod(
                    server, model, name=name, node=choice.measured, **server_common
                )
                measure(option, index, manifest, folder / f"cold-start-{index:02d}")

        if "restore" in cfg.options:
            source_name = "bench-source-" + run_id
            agent_image = _agent_image(cfg, choice.source) if model.tp > 1 else None
            manifest = compare_workload.build_source_pod(
                server,
                model,
                name=source_name,
                node=choice.source,
                agent_image=agent_image,
                **server_common,
            )
            measurement.save(folder / "source-manifest.json", manifest)
            progress(f"[{run_id}] deploying source pod {source_name}")
            current = dict(name=source_name, folder=folder, restore=False)
            create_pod(manifest)
            source_pod = _wait_for_pod_condition(ns, source_name, "Ready", timeout=timeout)
            measurement.save(folder / "source-pod.json", source_pod)
            result.environment.capture = metadata.collect_gpu_identity(
                ns, source_name, server.container_name, choice.source
            )
            if result.engine.version is None:
                result.engine.version = metadata.engine_version(
                    ns, source_name, server.container_name, server.version_probe_command
                )

            snapshot_name = "bench-snapshot-" + run_id
            progress(f"[{run_id}] checkpointing {source_name} as {snapshot_name}")
            began = clock()
            lifecycle.create_podsnapshot(
                ns,
                snapshot_name,
                source_name,
                source_pod.metadata.uid,
                container=server.container_name,
                containers=server.snapshot_containers(),
                store_name=cfg.snapshot_store,
            )
            snap, content = lifecycle.wait_for_snapshot_ready(
                ns, snapshot_name, timeout=timeout
            )
            wall_seconds = clock() - began
            content_name = content["metadata"]["name"]
            content_uid = content["metadata"]["uid"]
            measurement.save(folder / "snapshot.json", snap)
            measurement.save(folder / "content.json", content)
            storage = snapshot_storage.find(
                cfg.snapshot_namespace,
                lifecycle.checkpoint_agent_pod(cfg.snapshot_e2e_config(), choice.source),
                content,
            )
            environment = result.environment
            environment.snapshot_store = storage.store
            environment.snapshot_store_type = storage.type
            if storage.claim:
                environment.storage_class, environment.storage_provisioner = (
                    metadata.storage_backend(cfg.snapshot_namespace, storage.claim)
                )
            snapshot_bytes, agent_seconds = measurement.checkpoint_measurement(
                cfg,
                choice.source,
                content_uid,
                content_name,
                folder,
                warnings=result.warnings,
                root=storage.artifact_path(content_uid),
                files=storage.directory is not None,
            )
            result.checkpoint = CompareCheckpoint(
                agent_seconds=agent_seconds,
                wall_seconds=wall_seconds,
                snapshot_bytes=snapshot_bytes,
            )
            result.model.checkpoint_artifact_bytes = snapshot_bytes

            progress(f"[{run_id}] deleting source pod {source_name} to free the GPU")
            delete_pod(source_name)
            current = None

            option = CompareOption("restore", server.source_command(model))
            result.options.append(option)
            for index in range(1, cfg.restore_count + 1):
                name = f"bench-restore-{run_id}-{index}"
                progress(f"[{run_id}] restore {index}/{cfg.restore_count} as {name}")
                manifest = compare_workload.build_restore_pod(
                    server,
                    model,
                    name=name,
                    node=choice.measured,
                    snapshot_name=snapshot_name,
                    **server_common,
                )
                measure(option, index, manifest, folder / f"restore-{index:02d}")

        if result.checkpoint is not None and result.environment.restore is not None:
            warning = _heterogeneous_restore_warning(
                result.environment.capture, result.environment.restore
            )
            if warning:
                result.warnings.append(warning)
        result.recommendation = recommend(result.options, result.checkpoint)
        measurement.save(folder / "result.json", result.to_json_dict())
        if on_result is not None:
            on_result(result)
        return result
    except BaseException as exc:
        measurement.save(
            folder / "failure.json",
            dict(error=repr(exc), partial_result=result.to_json_dict()),
        )
        if current is not None and current["name"] in live_pods:
            _save_failure_evidence(cfg, server, choice, current)
        raise
    finally:
        if not keep:
            _cleanup(
                cfg,
                run_id,
                folder,
                progress,
                live_pods=list(live_pods),
                snapshot_name=snapshot_name,
                content_name=content_name,
                configmap_name=configmap_name if configmap_created else None,
            )


def _save_prepare_evidence(ns, name, manifest, target) -> None:
    """Keeps the final pod and the log of every container of a prepare pod
    that failed, timed out, or printed no report."""
    spec = manifest["spec"]
    containers = [
        c["name"] for c in spec.get("initContainers", []) + spec.get("containers", [])
    ]
    collectors = [
        (
            "prepare-pod-failure.json",
            lambda: measurement.save(
                target / "prepare-pod-failure.json", k8s.read_pod(ns, name)
            ),
        )
    ]
    for container in containers:
        filename = f"prepare-{container}.log"
        collectors.append(
            (
                filename,
                lambda filename=filename, container=container: (
                    target / filename
                ).write_text(
                    k8s.pod_logs(ns, name, tail_lines=None, container=container)
                ),
            )
        )
    for filename, collect in collectors:
        try:
            collect()
        except Exception as log_error:  # noqa: BLE001 - evidence is best-effort
            (target / (filename + "-error.txt")).write_text(repr(log_error))


def _save_failure_evidence(cfg, server, choice, current) -> None:
    name, target = current["name"], current["folder"]
    node = choice.measured if current["restore"] else choice.source
    collectors = [
        (
            "pod-failure.json",
            lambda: measurement.save(
                target / "pod-failure.json", k8s.read_pod(cfg.workload_namespace, name)
            ),
        ),
        (
            "pod-failure.log",
            lambda: (target / "pod-failure.log").write_text(
                k8s.pod_logs(
                    cfg.workload_namespace,
                    name,
                    tail_lines=None,
                    container=server.container_name,
                )
            ),
        ),
    ]
    if current["restore"]:
        collectors.append(
            ("agent.log", lambda: measurement.agent_log(cfg, node, target / "agent.log"))
        )
    for filename, collect in collectors:
        try:
            collect()
        except Exception as log_error:  # noqa: BLE001 - evidence is best-effort
            (target / (filename + "-error.txt")).write_text(repr(log_error))


def _cleanup(
    cfg,
    run_id,
    folder,
    progress,
    *,
    live_pods,
    snapshot_name,
    content_name,
    configmap_name,
) -> None:
    """Deletes only what this run created and raises `CleanupError` when any
    delete fails. Snapshot deletes the snapshot files on its own schedule. No
    measurement depends on that, so this does not wait for it."""
    ns = cfg.workload_namespace
    errors: list[Exception] = []

    def cleanup(action: Callable[[], None]) -> None:
        exc = _try_cleanup(action)
        if exc is not None:
            errors.append(exc)

    for name in live_pods:
        progress(f"[{run_id}] cleaning up pod {name}")
        cleanup(lambda name=name: k8s.delete_pod(ns, name))
        cleanup(lambda name=name: lifecycle.wait_for_pod_deleted(ns, name))
    if snapshot_name is not None and content_name is None:
        # The checkpoint wait failed after the snapshot may have bound a
        # content. Find it, or deleting the PodSnapshot leaks the content.
        def find_content() -> None:
            nonlocal content_name
            api = client.CustomObjectsApi()
            try:
                snap = lifecycle.get_custom_object(
                    api, ns, snapshot_name, lifecycle.PODSNAPSHOTS
                )
            except ApiException as exc:
                if exc.status == 404:
                    return
                raise
            content_name = (snap.get("status") or {}).get("boundSnapshotContentName")

        cleanup(find_content)
    if snapshot_name is not None:
        cleanup(lambda: lifecycle.delete_podsnapshot(ns, snapshot_name))
    if content_name is not None:
        cleanup(lambda: lifecycle.delete_podsnapshotcontent(content_name))
        cleanup(
            lambda: lifecycle.wait_for_custom_object_deleted(
                None, content_name, plural=lifecycle.PODSNAPSHOTCONTENTS
            )
        )
    if configmap_name is not None:
        cleanup(
            lambda: client.CoreV1Api().delete_namespaced_config_map(configmap_name, ns)
        )
    if errors:
        primary_exc = sys.exc_info()[1]
        try:
            measurement.save(folder / "cleanup-errors.json", [repr(e) for e in errors])
        except OSError as error:
            errors.append(error)
        detail = "; ".join(f"{type(e).__name__}: {e}" for e in errors)
        message = f"[{run_id}] cleanup failed, cluster state may be contaminated: {detail}"
        if primary_exc is not None:
            message += f" (after benchmark error: {primary_exc})"
        raise CleanupError(message) from primary_exc
