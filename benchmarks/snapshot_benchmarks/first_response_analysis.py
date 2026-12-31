# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Calculate first-response timings and validate comparison controls."""

from __future__ import annotations

import datetime
import math
from statistics import median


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
        "runtime_overrides",
        "code_revision",
    ):
        if key not in controls or controls[key] is None:
            errors.append(f"missing {key}")
    if type(controls.get("detailed_timing")) is not bool:
        errors.append("missing or invalid detailed_timing instrumentation mode")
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


def summarize_group(results):
    """Summarize repeated runs, rejecting differences within or across runs."""
    samples = [
        sample for result in results for sample in result.get("first_responses", [])
    ]
    errors = {error for result in results for error in comparison_errors(result)}
    for field in ("image_id", "gpu", "driver", "image_cache_hit", "gpu_count", "node"):
        if len({sample.get(field) for sample in samples}) > 1:
            errors.add(f"mismatched {field} across runs")
    cold, restore = (
        summarize([sample for sample in samples if sample["role"] == role])
        for role in ("cold", "restore")
    )
    ratio = None
    if (
        not errors
        and cold["median_seconds"] is not None
        and restore["median_seconds"]
    ):
        ratio = cold["median_seconds"] / restore["median_seconds"]
    return dict(cold=cold, restore=restore, ratio=ratio, errors=sorted(errors))
