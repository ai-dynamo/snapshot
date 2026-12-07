# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Client-observed first successful response, separate from engine startup clocks."""

from __future__ import annotations

import datetime
import math
from statistics import median

from snapshot_e2e import benchmark, k8s, lifecycle

from snapshot_benchmarks import measurement, metadata

PROMPT = "The capital city of France is"

# This client runs through exec in the workload's container on both paths.
# Its monotonic clock measures HTTP only, excluding exec setup and polling.
CLIENT = r"""
import json, time, urllib.request
from pathlib import Path
deadline = time.monotonic() + BUDGET
attempts = []
outcome = 'timed_out'
while time.monotonic() < deadline:
    start = time.monotonic()
    request = urllib.request.Request('http://127.0.0.1:8000/generate',
        data=json.dumps(dict(prompt=PROMPT)).encode(),
        headers={'Content-Type': 'application/json'})
    try:
        with urllib.request.urlopen(request, timeout=min(120, max(.001, deadline-start))) as response:
            body = json.load(response)
        end_ns = time.time_ns()
        valid = isinstance(body.get('text'), str) and 'paris' in body['text'].lower()
        attempts.append(dict(duration_seconds=time.monotonic()-start,
            outcome='passed' if valid else 'failed', completed_at_ns=end_ns))
        outcome = 'passed' if valid else 'failed'
        break
    except Exception as error:
        attempts.append(dict(duration_seconds=time.monotonic()-start,
            outcome='failed', error=type(error).__name__))
        time.sleep(min(.25, max(0, deadline-time.monotonic())))
serving = Path('/snapshot-control/serving-events.jsonl')
events = [json.loads(line) for line in serving.read_text().splitlines()] if serving.exists() else []
cache = Path('/startup-spans') / ('cache-control.json' if ROLE == 'cold' else 'restore-cache-control.json')
print('BENCHMARK_JSON '+json.dumps(dict(outcome=outcome, attempts=attempts,
    application_ready_ns=events[-1]['wall_ns'] if events else None,
    cache_control=json.loads(cache.read_text()) if cache.exists() else None)))
"""


def observe(cfg, pod_name, role, samples, folder, *, timeout):
    """Append before waiting, retaining a sample even when no container starts."""
    sample = dict(role=role, outcome="failed", attempts=[])
    samples.append(sample)
    try:
        pod = lifecycle.wait_for_container_running(
            cfg.workload_namespace,
            pod_name,
            "main",
            timeout=timeout,
        )
        sample.update(
            measurement.remote_json(
                cfg.workload_namespace,
                pod_name,
                f"BUDGET={timeout!r}\nPROMPT={PROMPT!r}\nROLE={role!r}\n" + CLIENT,
            )
        )
        pod = k8s.read_pod(cfg.workload_namespace, pod_name)
        created = pod.metadata.creation_timestamp
        scheduled = lifecycle.pod_condition(pod, "PodScheduled")
        ready = lifecycle.pod_condition(pod, "Ready")
        main = next(c for c in pod.status.container_statuses if c.name == "main")
        started = main.state.running.started_at if main.state.running else None
        identity = metadata.collect_gpu_identity(
            cfg.workload_namespace, pod_name, "main", pod.spec.node_name
        )
        main_image = next(c.image for c in pod.spec.containers if c.name == "main")
        try:
            pulls = benchmark.parse_image_pull_events(
                [
                    e
                    for e in k8s.list_events(cfg.workload_namespace)
                    if f'"{main_image}"' in (e.message or "")
                ],
                pod_uid=pod.metadata.uid,
            )
            sample["image_cache_hit"] = pulls.cache_hit
        except Exception as error:
            sample["image_cache_hit"] = None
            sample["image_cache_error"] = type(error).__name__
        sample.update(
            pod_created_at=created.isoformat(),
            scheduled_at=scheduled.last_transition_time.isoformat()
            if scheduled
            else None,
            container_started_at=started.isoformat() if started else None,
            pod_ready_at=ready.last_transition_time.isoformat()
            if ready and ready.status == "True"
            else None,
            image_id=main.image_id,
            gpu_count=(
                next(
                    c for c in pod.spec.containers if c.name == "main"
                ).resources.limits
                or {}
            ).get("nvidia.com/gpu"),
            node=pod.spec.node_name,
            gpu=identity.gpu_product,
            driver=identity.gpu_driver_version,
            kubernetes_timestamp_precision="seconds; cross-clock intervals are approximate",
            request_duration_clock="client monotonic HTTP duration; excludes exec setup",
        )
        sample["durations"] = durations(sample)
        if sample["outcome"] == "timed_out":
            raise TimeoutError(f"{role} first response timed out")
        if sample["outcome"] != "passed":
            raise AssertionError(f"{role} first response {sample['outcome']}")
        return sample
    except Exception as error:
        if isinstance(error, TimeoutError):
            sample["outcome"] = "timed_out"
        sample["error"] = repr(error)
        raise
    finally:
        measurement.save(folder / "first-response.json", sample)


def durations(sample):
    """Missing, failed and reversed observations never become zero successes."""

    def stamp(key):
        value = sample.get(key)
        return (
            datetime.datetime.fromisoformat(value.replace("Z", "+00:00"))
            if value
            else None
        )

    created, scheduled, started, ready = (
        stamp(k)
        for k in (
            "pod_created_at",
            "scheduled_at",
            "container_started_at",
            "pod_ready_at",
        )
    )
    successful = [a for a in sample.get("attempts", []) if a.get("outcome") == "passed"]
    response = (
        successful[0] if successful and sample.get("outcome") == "passed" else None
    )
    ended = (
        datetime.datetime.fromtimestamp(
            response["completed_at_ns"] / 1e9,
            datetime.timezone.utc,
        )
        if response and response.get("completed_at_ns")
        else None
    )

    application_ready = (
        datetime.datetime.fromtimestamp(
            sample["application_ready_ns"] / 1e9,
            datetime.timezone.utc,
        )
        if sample.get("application_ready_ns")
        else None
    )
    # An event older than this Pod cannot establish its application readiness.
    if application_ready and created and application_ready < created:
        application_ready = None

    def delta(end, start):
        value = (end - start).total_seconds() if end and start else None
        return value if value is not None and value >= 0 else None

    return dict(
        scheduling_seconds=delta(scheduled, created),
        scheduled_to_container_seconds=delta(started, scheduled),
        container_to_pod_ready_seconds=delta(ready, started),
        container_to_application_ready_seconds=delta(application_ready, started),
        pod_to_first_response_seconds=delta(ended, created),
        successful_request_seconds=response.get("duration_seconds")
        if response
        else None,
    )


def summarize(samples):
    values = [durations(s)["pod_to_first_response_seconds"] for s in samples]
    valid = [v for v in values if v is not None and math.isfinite(v)]
    return dict(
        samples=len(samples),
        passed=sum(s.get("outcome") == "passed" for s in samples),
        measured=len(valid),
        median_seconds=median(valid) if valid else None,
    )


def comparison_errors(result):
    """Reject speedup calculations when runtime identity or controls are unknown."""
    samples = result.get("first_responses", [])
    errors = []
    controls = result.get("first_response_controls") or {}
    for key in (
        "model",
        "engine_args",
        "gpu_count",
        "model_cache",
        "compile_cache",
        "prompt",
        "model_inventory",
        "framework_environment",
        "code_revision",
    ):
        if key not in controls or controls[key] is None:
            errors.append(f"missing {key}")
    for key in ("image_id", "gpu", "driver", "image_cache_hit", "gpu_count", "node"):
        identities = {s.get(key) for s in samples}
        if (
            not identities
            or None in identities
            or "" in identities
            or len(identities) != 1
        ):
            errors.append(f"unknown or mismatched {key}")
    inventory = controls.get("model_inventory") or {}
    if (
        not inventory.get("success")
        or not inventory.get("files")
        or not inventory.get("resolved_model_path")
    ):
        errors.append("model inventory or resolved revision is missing")
    if any(str(s.get("gpu_count")) != str(controls.get("gpu_count")) for s in samples):
        errors.append("GPU allocation differs from requested count")
    if controls.get("prefix_cache_disabled") is not True:
        errors.append("prefix cache policy is not explicitly disabled")
    if any(
        not (
            (s.get("cache_control") or {}).get("success")
            and (s.get("cache_control") or {}).get("node_page_cache_dropped")
        )
        for s in samples
    ):
        errors.append("node page-cache eviction is missing")
    if not all(
        any(s.get("role") == role and s.get("outcome") == "passed" for s in samples)
        for role in ("cold", "restore")
    ):
        errors.append("missing successful cold/restore pair")
    return errors
