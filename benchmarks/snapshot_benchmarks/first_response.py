# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Client-observed first successful response, separate from engine startup clocks."""

from __future__ import annotations

from snapshot_e2e import benchmark, k8s, lifecycle

from snapshot_benchmarks import first_response_analysis, measurement, metadata

PROMPT = "The capital city of France is"

# This client runs through exec in the workload's container on both paths.
# Its monotonic clock measures HTTP only, excluding exec setup and polling.
CLIENT = r"""
import json, os, time, urllib.request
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
packet = dict(outcome=outcome, attempts=attempts, application_ready_ns=None,
    cache_control=None, collection_errors={})
# Metadata failures must not discard completed HTTP attempts. Return the
# packet even if a timing file is truncated or a cache report is unreadable.
try:
    control = Path(os.environ.get('SNAPSHOT_CONTROL_DIR', '/snapshot-control'))
    serving = control / 'serving-events.jsonl'
    events = [json.loads(line) for line in serving.read_text().splitlines()] if serving.exists() else []
    packet['application_ready_ns'] = events[-1]['wall_ns'] if events else None
except Exception as error:
    packet['collection_errors']['application_ready'] = repr(error)
try:
    cache = Path('/startup-spans') / ('cache-control.json' if ROLE == 'cold' else 'restore-cache-control.json')
    packet['cache_control'] = json.loads(cache.read_text()) if cache.exists() else None
except Exception as error:
    packet['collection_errors']['cache_control'] = repr(error)
print('BENCHMARK_JSON '+json.dumps(packet))
"""


def observe(cfg, pod_name, role, samples, folder, *, container_name, timeout):
    """Append before waiting, retaining a sample even when no container starts."""
    sample = dict(role=role, outcome="failed", attempts=[])
    samples.append(sample)
    primary_error = None
    try:
        if role == "restore":
            # A Running placeholder can still be receiving its process tree.
            # Never exec a client (or metadata probe) into its PID namespace
            # until CRIU has restored the original PIDs.
            lifecycle.wait_for_restored_condition(
                cfg.workload_namespace,
                pod_name,
                "True",
                "RestoreSucceeded",
                timeout=timeout,
            )
        lifecycle.wait_for_container_running(
            cfg.workload_namespace,
            pod_name,
            container_name,
            timeout=timeout,
        )
        sample.update(
            measurement.remote_json(
                cfg.workload_namespace,
                pod_name,
                f"BUDGET={timeout!r}\nPROMPT={PROMPT!r}\nROLE={role!r}\n" + CLIENT,
                container=container_name,
            )
        )
        sample.update(_pod_metadata(cfg, pod_name, container_name))
        if sample.get("collection_errors"):
            raise RuntimeError(
                f"Client metadata collection failed: {sample['collection_errors']}"
            )
        sample["durations"] = first_response_analysis.durations(sample)
        if sample["outcome"] == "timed_out":
            raise TimeoutError(f"{role} first response timed out")
        if sample["outcome"] != "passed":
            raise AssertionError(f"{role} first response {sample['outcome']}")
        return sample
    except BaseException as error:
        primary_error = error
        if isinstance(error, TimeoutError):
            sample["outcome"] = "timed_out"
        elif sample["outcome"] == "passed":
            # A successful HTTP attempt does not establish a complete sample
            # when subsequent metadata collection fails. Keep the attempt raw.
            sample["outcome"] = "failed"
        sample.pop("durations", None)
        sample["error"] = repr(error)
        raise
    finally:
        try:
            measurement.save(folder / "first-response.json", sample)
        except OSError as save_error:
            sample["evidence_error"] = repr(save_error)
            if primary_error is None:
                sample["outcome"] = "failed"
                sample.pop("durations", None)
                raise
            # Preserve the collection failure and retain the write failure in
            # memory so the runner can include both in its partial result.
            primary_error.add_note(
                f"Could not save first-response evidence: {save_error!r}"
            )


def _pod_metadata(cfg, pod_name, container_name):
    """Collect Pod clocks, runtime identity and image-cache observations."""
    pod = k8s.read_pod(cfg.workload_namespace, pod_name)
    created = pod.metadata.creation_timestamp
    scheduled = lifecycle.pod_condition(pod, "PodScheduled")
    ready = lifecycle.pod_condition(pod, "Ready")
    main = next(c for c in pod.status.container_statuses if c.name == container_name)
    started = main.state.running.started_at if main.state.running else None
    identity = metadata.collect_gpu_identity(
        cfg.workload_namespace, pod_name, container_name, pod.spec.node_name
    )
    container = next(c for c in pod.spec.containers if c.name == container_name)
    main_image = container.image
    try:
        pulls = benchmark.parse_image_pull_events(
            [
                e
                for e in k8s.list_events(cfg.workload_namespace)
                if f'"{main_image}"' in (e.message or "")
            ],
            pod_uid=pod.metadata.uid,
        )
        image_cache = dict(image_cache_hit=pulls.cache_hit)
    except Exception as error:
        image_cache = dict(image_cache_hit=None, image_cache_error=type(error).__name__)
    return dict(
        **image_cache,
        pod_created_at=created.isoformat(),
        scheduled_at=scheduled.last_transition_time.isoformat()
        if scheduled
        else None,
        container_started_at=started.isoformat() if started else None,
        pod_ready_at=ready.last_transition_time.isoformat()
        if ready and ready.status == "True"
        else None,
        image_id=main.image_id,
        gpu_count=(container.resources.limits or {}).get("nvidia.com/gpu"),
        node=pod.spec.node_name,
        gpu=identity.gpu_product,
        driver=identity.gpu_driver_version,
        kubernetes_timestamp_precision="seconds; cross-clock intervals are approximate",
        request_duration_clock="client monotonic HTTP duration; excludes exec setup",
    )
