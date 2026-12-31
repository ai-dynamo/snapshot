# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Data model for one benchmark run.

A `RunResult` is the raw, reviewable output of a single `run` invocation (one
model, one engine, cold start and/or restore). It is written verbatim to disk
as JSON by `results.py` and is the only input `report.py` reads back.

Every timing field that comes from a Kubernetes object (pod creation, a
condition's `lastTransitionTime`, a container's `started_at`) is stored as the
`datetime` the API server reported, not a wall-clock timestamp captured by the
polling loop — this makes every derived duration a difference between two
object-owned timestamps, not an artifact of how often the benchmark polled.
"""

from __future__ import annotations

import dataclasses
import datetime
import statistics
from dataclasses import dataclass, field
from typing import Any


def _iso(value: datetime.datetime | None) -> str | None:
    return value.isoformat() if value is not None else None


def _seconds(
    end: datetime.datetime | None, start: datetime.datetime | None
) -> float | None:
    """Returns (end - start) in seconds, or None if either side is missing."""
    if end is None or start is None:
        return None
    return (end - start).total_seconds()


@dataclass
class GpuIdentity:
    """The GPU/driver identity of a single pod+node, queried live (never
    hardcoded). Collected separately for the capture pod/node and the restore
    pod/node -- on a heterogeneous cluster these can genuinely differ, and
    conflating them would silently attribute restore timing to the wrong
    hardware."""

    gpu_product: str | None = None
    gpu_driver_version: str | None = None
    cuda_driver_major_label: str | None = None


@dataclass
class BenchmarkEnvironment:
    """Everything needed to judge whether two runs are comparable.

    Collected on every run regardless of hardware, so a run on, e.g., a single
    A10G is a clearly-labeled, self-describing result rather than a silent,
    invalid comparison against the B200/VAST numbers published in
    docs/overview/performance.md.

    `capture` is always populated once the source pod is Ready; `restore` is
    populated only for `mode="both"`, once the restore pod's node is known --
    see `run.py`. They are deliberately not collapsed into one set of fields:
    for a `different_node` restore (or any heterogeneous cluster), the GPU
    product/driver on the restore node can differ from the capture node, and a
    report reading a single flat `gpu_product` would silently attribute
    restore timing to the wrong hardware.
    """

    storage_class: str | None = None  # of the snapshot; None for S3
    storage_provisioner: str | None = None
    # Only `compare` sets these three.
    snapshot_store: str | None = None  # SnapshotStore name
    snapshot_store_type: str | None = None  # "pvc" | "s3"
    weights_storage_class: str | None = None
    k8s_version: str | None = None
    capture_node: str | None = None
    restore_node: str | None = None
    placement: str | None = None  # "same_node" | "different_node" | None
    capture: GpuIdentity = field(default_factory=GpuIdentity)
    restore: GpuIdentity | None = None


@dataclass
class BenchmarkEngine:
    name: str = "vllm"
    version: str | None = None  # queried live from the running pod, never hardcoded
    image: str | None = None


@dataclass
class ModelInfo:
    label: str
    hf_id_or_path: str
    reported_weights_bytes: int | None = None  # measured logical weight-file bytes
    checkpoint_artifact_bytes: int | None = None  # sum of regular-file logical bytes
    tp: int = 1
    ep: int = 1
    engine_args: dict[str, Any] = field(default_factory=dict)


@dataclass
class ColdStartTiming:
    pod_created_at: datetime.datetime | None = None
    container_started_at: datetime.datetime | None = None
    ready_at: datetime.datetime | None = None
    measurement: dict[str, Any] | None = None

    @property
    def startup_to_ready_seconds(self) -> float | None:
        """Process-start marker through engine initialization, before inference."""
        return self.measurement["cold_start_s"] if self.measurement else None

    @property
    def container_start_seconds(self) -> float | None:
        return _seconds(self.container_started_at, self.pod_created_at)

    @property
    def cold_start_total_seconds(self) -> float | None:
        return _seconds(self.ready_at, self.pod_created_at)

    @property
    def cold_start_excl_container_seconds(self) -> float | None:
        """Legacy container-start to Ready interval; includes validation and sleep."""
        return _seconds(self.ready_at, self.container_started_at)


@dataclass
class CheckpointTiming:
    """Checkpoint timing boundaries.

    `t0` is `podsnapshot_created_at` (the `PodSnapshot` CR's own creation
    timestamp), and `ready_at` is that same object's `Ready` condition
    `lastTransitionTime` -- the moment the node agent finishes capturing the
    checkpoint (CRIU dump + rootfs diff). Both come from the Kubernetes API
    server, at one-second resolution. New runs also record the agent's precise
    capture duration and use it for `checkpoint_seconds`.
    """

    podsnapshot_created_at: datetime.datetime | None = None
    ready_at: datetime.datetime | None = None
    agent_seconds: float | None = None

    @property
    def checkpoint_seconds(self) -> float | None:
        if self.agent_seconds is not None:
            return self.agent_seconds
        return _seconds(self.ready_at, self.podsnapshot_created_at)


@dataclass
class RestoreTiming:
    """Restore timing boundaries.

    `t0` for every derived duration is `restore_container_started_at`, not pod
    creation: the published doc's restore clock "begins once the container is
    already running, because CRIU injects the restored process into a
    container that has already started" (docs/overview/performance.md).

    `snapshot_restore_seconds` and `wake_and_copy_seconds` are the split the
    benchmark exists to report: the node agent's `nvidia.com/Restored` pod
    condition fires the moment Snapshot itself believes the restore is done —
    before the workload's own wake_up()/resume_generation()/warmup sequence in
    app.py runs. Everything before that condition is Snapshot's own work;
    everything after it, up to pod Ready, is the engine's own wake and
    copy-to-GPU work.

    These legacy properties use Kubernetes condition timestamps. New reports
    use `startup_to_ready_seconds`, measured from agent start to application wake.
    """

    restore_pod_created_at: datetime.datetime | None = None
    restore_container_started_at: datetime.datetime | None = None
    restored_condition_at: datetime.datetime | None = None
    restore_ready_at: datetime.datetime | None = None
    measurement: dict[str, Any] | None = None

    @property
    def startup_to_ready_seconds(self) -> float | None:
        return self.measurement["total_s"] if self.measurement else None

    @property
    def snapshot_restore_seconds(self) -> float | None:
        return _seconds(self.restored_condition_at, self.restore_container_started_at)

    @property
    def wake_and_copy_seconds(self) -> float | None:
        return _seconds(self.restore_ready_at, self.restored_condition_at)

    @property
    def restore_total_seconds(self) -> float | None:
        return _seconds(self.restore_ready_at, self.restore_container_started_at)


@dataclass
class AgentLogPhases:
    """Best-effort phase breakdown parsed from the node agent's "Restore
    timing summary" log line.

    The agent log is the source of the sub-second-precision totals in the
    published doc — `duration` here is the headline, high-precision restore
    total. The `*_approx` fields remap the agent's own phase names to the
    published doc's 4-stage vocabulary; the mapping is inexact (see module
    docstring in logs.py) and `wake_remap_approx` is intentionally left None:
    the published "wake / remap" stage is not represented in the agent log at
    all (inet-remap happens inside `criu_restore`'s wall time; the workload's
    own wake-up is outside the agent process entirely). Use
    `RestoreTiming.wake_and_copy_seconds` for that instead — it is
    reported alongside this, never folded into it.
    """

    log_line_found: bool = False
    log_source_pod: str | None = None
    parse_warnings: list[str] = field(default_factory=list)

    duration: float | None = None
    started_to_complete: float | None = None
    pagebroker_stage: float | None = None
    pagebroker_mount: float | None = None
    pagebroker_commit: float | None = None
    gpu_device_map: float | None = None
    overlay_capture: float | None = None
    criu_prepare: float | None = None
    criu_restore: float | None = None
    cuda_restore: float | None = None
    unaccounted: float | None = None

    @property
    def agent_setup_approx(self) -> float | None:
        parts = [
            self.gpu_device_map,
            self.pagebroker_stage,
            self.pagebroker_mount,
            self.pagebroker_commit,
        ]
        if any(p is None for p in parts):
            return None
        return sum(parts)

    @property
    def criu_restore_approx(self) -> float | None:
        parts = [self.criu_prepare, self.criu_restore, self.overlay_capture]
        if any(p is None for p in parts):
            return None
        return sum(parts)

    @property
    def cuda_restore_approx(self) -> float | None:
        return self.cuda_restore

    @property
    def wake_remap_approx(self) -> None:
        return None


@dataclass
class RunResult:
    schema_version: int
    run_id: str
    timestamp_utc: str
    mode: str  # "cold_start" | "both"
    environment: BenchmarkEnvironment
    engine: BenchmarkEngine
    model: ModelInfo
    git_sha: str | None = None
    cold_start: ColdStartTiming | None = None
    checkpoint: CheckpointTiming | None = None
    restore: RestoreTiming | None = None
    agent_log_phases: AgentLogPhases | None = None
    restore_attempts: list[RestoreTiming] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    outcome: str = "passed"
    first_responses: list[dict[str, Any]] = field(default_factory=list)
    first_response_controls: dict[str, Any] | None = None

    def to_json_dict(self) -> dict[str, Any]:
        """Serializes to a plain JSON-able dict, including the derived
        properties (`*_seconds`, `*_approx`) alongside the raw fields, so a
        reader of the raw file never has to recompute them."""
        return _to_json_value(self)


@dataclass
class CompareNodes:
    source: str
    measured: str
    chosen_by: str  # "tool" | "flag" | "mixed"


@dataclass
class CompareCheckpoint:
    """The one-time checkpoint cost that every restore depends on."""

    agent_seconds: float | None = None
    wall_seconds: float | None = None
    snapshot_bytes: int | None = None


@dataclass
class WeightTransfer:
    """Weights copied from a running replica, from the ModelExpress log."""

    workers: int
    bytes: int
    seconds: float


@dataclass
class CompareAttempt:
    """One measured start. Unlike `RunResult`, these times come from the
    tool's own monotonic clock: `total_seconds` runs from the first read of
    the pod with `PodScheduled=True` to the first correct answer. The other
    offsets share that start and are None when the tool did not see the event
    before the first answer."""

    index: int
    pod: str
    node: str
    total_seconds: float
    container_started_seconds: float | None = None
    ready_seconds: float | None = None
    poll_round_trip_seconds: float | None = None
    poll_count: int | None = None  # completion requests sent, including the good one
    max_failed_poll_seconds: float | None = None  # longest request without the answer
    answer: str | None = None
    page_cache_dropped: bool = False
    agent_phases: AgentLogPhases | None = None
    weight_transfer: WeightTransfer | None = None


@dataclass
class CompareOption:
    name: str  # one of compare.OPTIONS
    command: list[str]
    attempts: list[CompareAttempt] = field(default_factory=list)

    @property
    def count(self) -> int:
        return len(self.attempts)

    @property
    def mean_seconds(self) -> float | None:
        if not self.attempts:
            return None
        return statistics.fmean(a.total_seconds for a in self.attempts)

    @property
    def stddev_seconds(self) -> float | None:
        """Sample standard deviation; None for fewer than two attempts."""
        if len(self.attempts) < 2:
            return None
        return statistics.stdev(a.total_seconds for a in self.attempts)


@dataclass
class Recommendation:
    option: str
    reason: str


@dataclass
class CompareResult:
    """The raw output of one `compare` invocation. `report.py` reads it back
    as a plain dict, so `to_json_dict` fixes the key order and names."""

    schema_version: int
    run_id: str
    timestamp_utc: str
    environment: BenchmarkEnvironment
    engine: BenchmarkEngine
    model: ModelInfo
    nodes: CompareNodes | None  # None only in a failure before nodes were chosen
    git_sha: str | None = None
    checkpoint: CompareCheckpoint | None = None
    checkpoint_without_weights: CompareCheckpoint | None = None
    options: list[CompareOption] = field(default_factory=list)
    # The fastest option when no replica runs yet.
    recommendation: Recommendation | None = None
    # The fastest option when a replica already runs. Set only when an option
    # that copies weights from a replica was measured.
    next_replica_recommendation: Recommendation | None = None
    warnings: list[str] = field(default_factory=list)

    kind = "compare"

    def to_json_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "kind": self.kind,
            "run_id": self.run_id,
            "timestamp_utc": self.timestamp_utc,
            "git_sha": self.git_sha,
            "environment": _to_json_value(self.environment),
            "engine": _to_json_value(self.engine),
            "model": _to_json_value(self.model),
            "nodes": _to_json_value(self.nodes),
            "checkpoint": _to_json_value(self.checkpoint),
            "checkpoint_without_weights": _to_json_value(self.checkpoint_without_weights),
            "options": _to_json_value(self.options),
            "recommendation": _to_json_value(self.recommendation),
            "next_replica_recommendation": _to_json_value(self.next_replica_recommendation),
            "warnings": list(self.warnings),
        }


def _to_json_value(value: Any) -> Any:
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        result: dict[str, Any] = {}
        for f in dataclasses.fields(value):
            result[f.name] = _to_json_value(getattr(value, f.name))
        for name, prop in type(value).__dict__.items():
            if isinstance(prop, property):
                result[name] = _to_json_value(prop.fget(value))
        return result
    if isinstance(value, datetime.datetime):
        return _iso(value)
    if isinstance(value, list):
        return [_to_json_value(item) for item in value]
    if isinstance(value, dict):
        return {key: _to_json_value(item) for key, item in value.items()}
    return value


SCHEMA_VERSION = 2
# Compare results are a separate kind with their own version line.
COMPARE_SCHEMA_VERSION = 1
