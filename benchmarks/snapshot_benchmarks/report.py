# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Renders a standalone text summary from a results directory.

Deliberately does not write to docs/overview/performance.md or any other
doc: these are raw, locally-generated numbers from whatever hardware the user
ran on, and the published doc's tables stay a manually-reviewed, hand-edited
artifact. See docs/development/benchmarks-guide.md for why.
"""

from __future__ import annotations

import json
from statistics import mean, stdev

from typing import Any

from snapshot_benchmarks import first_response_analysis

SUPPORTED_SCHEMA_VERSIONS = (1, 2)


def _normalize_result(result: dict) -> dict:
    """Returns `result` unchanged, or raises for a `schema_version` this report
    renderer doesn't know how to read -- silently rendering an unsupported/
    unrecognized shape would display missing GPU metadata as "no data" rather
    than "can't read this file", masking a real schema mismatch in a directory
    of mixed-version results."""
    version = result.get("schema_version")
    # `type(...) is int` rather than `isinstance`/`==` on purpose: `bool` is an
    # `int` subclass (`isinstance(True, int)` is `True`) and `1.0 == 1`, so
    # either check would silently accept `True`/`1.0` as schema_version 1.
    if type(version) is int and version in SUPPORTED_SCHEMA_VERSIONS:
        return result
    run_id = result.get("run_id", "<unknown>")
    label = (result.get("model") or {}).get("label", "<unknown>")
    raise ValueError(
        f"unsupported schema_version {version!r} in result run_id={run_id!r} "
        f"model={label!r} -- report.py only renders schema_version "
        f"{SUPPORTED_SCHEMA_VERSIONS}"
    )


def _fmt(value: Any, digits: int = 3) -> str:
    if value is None:
        return "-"
    if isinstance(value, float):
        return f"{value:.{digits}f}"
    return str(value)


def _fmt_bytes(value: int | None) -> str:
    if value is None:
        return "-"
    gb = value / 1e9
    return f"{gb:.2f} GB"


def _fmt_driver(identity: dict) -> str:
    """Renders a GPU identity's driver field, falling back to the node's
    `cuda_driver_major_label` (major version only, e.g. "595") when the live
    `nvidia-smi` query that fills `gpu_driver_version` failed -- clearly
    marked as major-only so it's never mistaken for the full driver string
    `_heterogeneous_restore_warning` compares against."""
    version = identity.get("gpu_driver_version")
    if version:
        return version
    major = identity.get("cuda_driver_major_label")
    if major:
        return f"{major} (major only)"
    return "-"


def _table(headers, rows):
    return "\n".join(
        [
            "| " + " | ".join(headers) + " |",
            "| " + " | ".join(["---"] * len(headers)) + " |",
        ]
        + ["| " + " | ".join(map(str, row)) + " |" for row in rows]
    )


def _cold_phases(measured):
    phases = measured["phases_s"]
    raw = [
        phases["Process/worker startup"] + phases["Runtime imports"],
        phases["Model construction and weights"],
        sum(
            phases[k]
            for k in (
                "Memory profiling",
                "Attention/sampler/kernel initialization",
                "MHC kernel prewarm",
            )
        ),
        sum(
            phases[k]
            for k in (
                "Compilation and JIT module loading",
                "Autotuning",
                "CUDA graph capture",
            )
        ),
    ]
    if sum(raw) <= 0:
        raise ValueError("Cold start has no measured phases")
    return raw


def render(results: list[dict]) -> str:
    """Renders run results and `compare` results. Run results render as they
    always did; compare results follow as their own section."""
    compare = [r for r in results if r.get("kind") == "compare"]
    if compare:
        runs = [r for r in results if r.get("kind") != "compare"]
        compare = [_normalize_compare(r) for r in compare]
        if not runs:
            return "# Snapshot benchmark results\n\n" + _render_compare(compare)
        return _render_runs(runs) + "\n" + _render_compare(compare)
    return _render_runs(results)


SUPPORTED_COMPARE_SCHEMA_VERSIONS = (1,)


def _normalize_compare(result: dict) -> dict:
    """Same check as `_normalize_result`, for the `compare` result schema."""
    version = result.get("schema_version")
    if type(version) is int and version in SUPPORTED_COMPARE_SCHEMA_VERSIONS:
        return result
    run_id = result.get("run_id", "<unknown>")
    label = (result.get("model") or {}).get("label", "<unknown>")
    raise ValueError(
        f"unsupported schema_version {version!r} in compare result "
        f"run_id={run_id!r} model={label!r} -- report.py only renders compare "
        f"schema_version {SUPPORTED_COMPARE_SCHEMA_VERSIONS}"
    )


def _mean_of(attempts: list[dict], key: str) -> float | None:
    values = [a[key] for a in attempts if a.get(key) is not None]
    return mean(values) if values else None


def _render_compare(results: list[dict]) -> str:
    f = lambda value: "-" if value is None else f"{value:.2f}"
    rows = []
    for r in results:
        model, engine = r["model"], r["engine"]
        topology = f"TP{model['tp']}"
        if model["ep"] > 1:
            topology = f"{topology}/EP{model['ep']}"
        for option in r["options"]:
            attempts = option["attempts"]
            total = f(option.get("mean_seconds"))
            if option.get("stddev_seconds") is not None:
                total += " ± " + f(option["stddev_seconds"])
            elif option.get("count", len(attempts)) > 1:
                total += " ± -"
            rows.append(
                [
                    model["label"],
                    engine["name"],
                    topology,
                    option["name"],
                    option.get("count", len(attempts)),
                    total,
                    f(_mean_of(attempts, "container_started_seconds")),
                    f(_mean_of(attempts, "ready_seconds")),
                    f(_mean_of(attempts, "total_seconds")),
                ]
            )
    text = "## Cold start and restore, measured the same way (s)\n\n"
    text += _table(
        [
            "Model",
            "Engine",
            "Parallelism",
            "Option",
            "Runs",
            "Total (mean ± SD)",
            "To container start",
            "To Ready",
            "To first answer",
        ],
        rows,
    )
    text += (
        "\n\nThe clock starts when the tool first sees the pod scheduled. It "
        "stops at the first correct answer: the reply to a fixed prompt must "
        "contain the expected text. The tool polls about four times a second "
        "through a port-forward, so the stop time can be late by one poll. The "
        "clock includes container start. Restore times here are higher than "
        "restore times from `run`. Columns show the mean over the runs that "
        "saw the event; - means no run saw it.\n"
    )
    for r in results:
        text += _render_compare_details(r, f)
    return text


def _on_storage_class(name: str | None) -> str:
    return f", storage class {name}" if name else ""


def _render_compare_details(r: dict, f) -> str:
    model, engine, nodes = r["model"], r["engine"], r["nodes"]
    env = r.get("environment") or {}
    text = f"\n### {model['label']} ({engine['name']}, run {r['run_id']})\n\n"
    lines = [
        f"- Source node: {nodes['source']}",
        f"- Measured node: {nodes['measured']} (chosen by {nodes['chosen_by']})",
        f"- Weights: {_fmt_bytes(model.get('reported_weights_bytes'))}"
        + _on_storage_class(env.get("weights_storage_class")),
    ]
    if env.get("snapshot_store_type"):
        name = env.get("snapshot_store") or "the default store"
        lines.append(
            f"- Snapshot store: {name} ({env['snapshot_store_type'].upper()})"
            + _on_storage_class(env.get("storage_class"))
        )
    for key, label in (
        ("checkpoint", "Checkpoint"),
        ("checkpoint_without_weights", "Checkpoint without weights"),
    ):
        checkpoint = r.get(key)
        if checkpoint:
            lines.append(
                f"- {label}: {f(checkpoint.get('agent_seconds'))} s in the agent, "
                f"{f(checkpoint.get('wall_seconds'))} s wall, "
                f"{_fmt_bytes(checkpoint.get('snapshot_bytes'))}"
            )
    text += "\n".join(lines) + "\n"
    phases = {}
    for option in r["options"]:
        found = [a["agent_phases"] for a in option["attempts"] if a.get("agent_phases")]
        if found:
            phases[option["name"]] = found
    if phases:
        keys = (
            "agent_setup_approx",
            "criu_restore_approx",
            "cuda_restore_approx",
            "duration",
        )
        text += "\nThe restore time in the node agent (s, mean over runs):\n\n"
        text += _table(
            [
                "Option",
                "Agent setup / rootfs",
                "CRIU restore",
                "CUDA restore",
                "Agent total",
            ],
            [
                [name] + [f(_mean_of(found, k)) for k in keys]
                for name, found in phases.items()
            ],
        )
        text += "\n"
    copies = []
    for option in r["options"]:
        found = [a["weight_transfer"] for a in option["attempts"] if a.get("weight_transfer")]
        if found:
            seconds = _mean_of(found, "seconds")
            size = _mean_of(found, "bytes")
            rate = size * 8 / 1e9 / seconds if seconds else None
            copies.append([option["name"], _fmt_bytes(size), f(seconds), f(rate)])
    if copies:
        text += "\nThe weights copied from the running replica (mean over runs):\n\n"
        text += _table(["Option", "Size", "Time (s)", "Rate (Gbit/s)"], copies)
        text += "\n"
    recommendation = r.get("recommendation")
    if recommendation:
        text += f"\nRecommendation: {recommendation['option']}. {recommendation['reason']}\n"
    later = r.get("next_replica_recommendation")
    if later:
        text += f"\nWith a running replica: {later['option']}. {later['reason']}\n"
    warnings = r.get("warnings") or []
    if warnings:
        text += "\nWarnings:\n\n" + "\n".join(f"- {w}" for w in warnings) + "\n"
    return text


def _render_runs(results: list[dict]) -> str:
    if not results:
        return "no results found\n"
    results = [_normalize_result(r) for r in results]
    legacy = [r for r in results if r["schema_version"] == 1]
    current = [r for r in results if r["schema_version"] == 2]
    first_response_text = _render_first_responses(current)
    current = [r for r in current if r.get("outcome", "passed") == "passed" and r.get("cold_start")]
    if not current:
        return (_render_legacy(legacy) if legacy else "") + first_response_text
    headline, cold, restore, environment = [], [], [], []
    f = lambda value: "-" if value is None else f"{value:.2f}"
    for r in current:
        model, engine, env = r["model"], r["engine"], r["environment"]
        topology = f"TP{model['tp']}"
        if model["ep"] > 1:
            topology = "TEP8" if model["tp"] == model["ep"] == 8 else f"{topology}/EP{model['ep']}"
        prefix = [model["label"], engine["name"], topology]
        elapsed = r["cold_start"]["startup_to_ready_seconds"]
        timings = [
            a["measurement"]
            for a in r.get("restore_attempts", [])
            if a.get("measurement")
        ]
        if not timings and (r.get("restore") or {}).get("measurement"):
            timings = [r["restore"]["measurement"]]
        restored = mean(t["total_s"] for t in timings) if timings else None

        def spread(key):
            values = [t[key] for t in timings]
            return (
                f(mean(values)) + " ± " + (f(stdev(values)) if len(values) > 1 else "—")
            )

        headline.append(
            prefix
            + [
                _fmt_bytes(model.get("reported_weights_bytes")),
                _fmt_bytes(model.get("checkpoint_artifact_bytes")),
                f((r.get("checkpoint") or {}).get("checkpoint_seconds")),
                f(elapsed),
                spread("total_s") if timings else "-",
                f(elapsed / restored) + "×" if restored and elapsed is not None else "-",
            ]
        )
        measurement = r["cold_start"]["measurement"] or {}
        if measurement.get("phases_s"):
            cold.append(
                prefix
                + [f(v) for v in _cold_phases(measurement)]
                + [f(elapsed)]
            )
        if timings:
            restore.append(
                prefix
                + [
                    spread(k)
                    for k in (
                        "setup_s",
                        "criu_s",
                        "cuda_s",
                        "wake_handoff_s",
                        "total_s",
                    )
                ]
            )
        capture, destination = env.get("capture") or {}, env.get("restore") or {}
        environment.append(
            prefix
            + [
                engine.get("version") or "-",
                capture.get("gpu_product") or "-",
                _fmt_driver(capture),
                destination.get("gpu_product") or "-",
                _fmt_driver(destination),
                env.get("storage_class") or "-",
                env.get("placement") or "-",
            ]
        )
    text = "# Snapshot benchmark results\n\n## Cold start compared with Snapshot\n\n"
    text += _table(
        [
            "Model",
            "Engine",
            "Parallelism",
            "Weights",
            "Checkpoint size",
            "Checkpoint (s)",
            "Cold start (s)",
            "Restore (s, mean ± SD)",
            "Speedup",
        ],
        headline,
    )
    text += "\n\nThe report averages the recorded restore times and shows their sample standard deviation. Cold-start and checkpoint values are reported without a standard deviation. Speedup uses the mean restore time. Older single-attempt results show — for standard deviation.\n"
    if cold:
        text += "\n\n## Where the cold start time goes (s)\n\n"
        text += _table(
            [
                "Model",
                "Engine",
                "Parallelism",
                "Startup",
                "Model load",
                "Initialization",
                "Compilation, autotuning & graph capture",
                "Total",
            ],
            cold,
        )
    text += "\n\nEach run saves the raw timings.\n\n## Where the restore time goes (s)\n\n"
    text += _table(
        [
            "Model",
            "Engine",
            "Parallelism",
            "Agent setup / rootfs",
            "CRIU restore",
            "CUDA restore",
            "Wake",
            "Total",
        ],
        restore,
    )
    text += "\n\nRestore ends at wake/resume completion, before inference. CUDA restore includes multi-GPU reconstruction.\n\n## Observed environment\n\n"
    text += (
        _table(
            [
                "Model",
                "Engine",
                "Parallelism",
                "Engine version",
                "Capture GPU",
                "Capture driver",
                "Restore GPU",
                "Restore driver",
                "Storage class",
                "Placement",
            ],
            environment,
        )
        + "\n"
    )
    warnings = [
        f"- {r['model']['label']}: {warning}"
        for r in current
        for warning in r.get("warnings", [])
    ]
    if warnings:
        text += "\n## Warnings\n\n" + "\n".join(warnings) + "\n"
    if legacy:
        text += (
            "\n## Legacy measurements (different timing boundaries)\n\n"
            + _render_legacy(legacy)
        )
    return text + first_response_text


def _render_legacy(results: list[dict]) -> str:
    if not results:
        return "no results found\n"

    results = [_normalize_result(r) for r in results]

    lines: list[str] = []
    lines.append(
        "# Snapshot benchmark results (standalone report, not published doc content)"
    )
    lines.append("")
    lines.append(
        "Absolute numbers below are only comparable to "
        "docs/overview/performance.md on equivalent hardware (same GPU model, "
        "driver major, and storage backend/class) -- see each run's "
        '"environment" block. See docs/development/benchmarks-guide.md for how '
        "to interpret a mismatch."
    )
    lines.append("")

    lines.append("## Cold start vs. Snapshot restore")
    lines.append("")
    lines.append(
        "| Model | Weights (reported) | Checkpoint size (measured) | Checkpoint (s) | "
        "Cold start (s) | Restore, agent-internal (s) | Restore total, incl. vLLM wake (s) | "
        "GPU (capture) | Driver (capture) | GPU (restore) | Driver (restore) | Storage | Placement |"
    )
    lines.append("|---|---:|---:|---:|---:|---:|---:|---|---|---|---|---|---|")
    for r in results:
        model = r.get("model", {})
        env = r.get("environment", {})
        capture_gpu = env.get("capture") or {}
        restore_gpu = env.get("restore") or {}
        cold_start = r.get("cold_start") or {}
        checkpoint = r.get("checkpoint") or {}
        restore = r.get("restore") or {}
        agent_log = r.get("agent_log_phases") or {}
        # These are two different measurements, not two precisions of the same
        # one: `agent_log.duration` is the node agent's own restore duration
        # (excludes vLLM's wake-and-copy-to-GPU step entirely), while
        # `restore_total_seconds` spans container start to pod Ready (includes
        # it). Rendered as separate columns rather than one falling back to
        # the other, so a row where the agent log didn't parse never silently
        # gets compared against a different metric than the rest of the table.
        #
        # GPU/driver are shown for capture and restore separately -- not
        # collapsed into one column -- because on a heterogeneous cluster (or
        # any `different_node` placement) the restore node's hardware can
        # genuinely differ from the capture node's; see `warnings` below for
        # an explicit flag when they do.
        lines.append(
            "| {label} | {weights} | {ckpt} | {ckpt_s} | {cold} | {restore_agent} | "
            "{restore_total} | {cgpu} | {cdriver} | {rgpu} | {rdriver} | {storage} | "
            "{placement} |".format(
                label=model.get("label", "-"),
                weights=_fmt_bytes(model.get("reported_weights_bytes")),
                ckpt=_fmt_bytes(model.get("checkpoint_artifact_bytes")),
                ckpt_s=_fmt(checkpoint.get("checkpoint_seconds")),
                cold=_fmt(cold_start.get("cold_start_excl_container_seconds")),
                restore_agent=_fmt(agent_log.get("duration")),
                restore_total=_fmt(restore.get("restore_total_seconds")),
                cgpu=capture_gpu.get("gpu_product") or "-",
                cdriver=_fmt_driver(capture_gpu),
                rgpu=restore_gpu.get("gpu_product") or "-",
                rdriver=_fmt_driver(restore_gpu),
                storage=env.get("storage_class") or "-",
                placement=env.get("placement") or "-",
            )
        )
    lines.append("")

    lines.append("## Where the restore time goes")
    lines.append("")
    lines.append(
        "Columns ending in `(approx)` are a best-effort remap of the node "
        "agent's own phase names to the published doc's 4-stage vocabulary "
        "-- see AgentLogPhases in schema.py for the exact mapping. "
        '"wake/remap" is not represented in the agent log at all; use the '
        '"Snapshot restore" / "vLLM wake+copy" columns instead, which are '
        "derived from the nvidia.com/Restored pod condition and are exact, "
        "not approximated (at one-second resolution)."
    )
    lines.append("")
    lines.append(
        "| Model | agent setup (approx) | CRIU restore (approx) | CUDA restore | "
        "Total (agent log) | Snapshot restore | vLLM wake+copy |"
    )
    lines.append("|---|---:|---:|---:|---:|---:|---:|")
    for r in results:
        model = r.get("model", {})
        restore = r.get("restore") or {}
        agent_log = r.get("agent_log_phases") or {}
        lines.append(
            "| {label} | {setup} | {criu} | {cuda} | {total} | {snap} | {wake} |".format(
                label=model.get("label", "-"),
                setup=_fmt(agent_log.get("agent_setup_approx")),
                criu=_fmt(agent_log.get("criu_restore_approx")),
                cuda=_fmt(agent_log.get("cuda_restore_approx")),
                total=_fmt(agent_log.get("duration")),
                snap=_fmt(restore.get("snapshot_restore_seconds")),
                wake=_fmt(restore.get("wake_and_copy_seconds")),
            )
        )
    lines.append("")

    warnings = [
        (r.get("model", {}).get("label", "?"), w)
        for r in results
        for w in (r.get("warnings") or [])
    ]
    agent_log_warnings = [
        (r.get("model", {}).get("label", "?"), w)
        for r in results
        for w in ((r.get("agent_log_phases") or {}).get("parse_warnings") or [])
    ]
    if warnings or agent_log_warnings:
        lines.append("## Warnings")
        lines.append("")
        for label, warning in warnings + agent_log_warnings:
            lines.append(f"- **{label}**: {warning}")
        lines.append("")

    return "\n".join(lines) + "\n"


def _first_response_group_key(result):
    """Group repeated runs by model, runtime and comparison controls."""
    controls = dict(result.get("first_response_controls") or {})
    inventory = controls.get("model_inventory") or {}
    controls["model_inventory"] = {
        key: inventory.get(key)
        for key in ("resolved_model_path", "requested_revision")
    }
    # Residency counters describe each eviction, not the model's identity.
    # Sorting also makes inventory order irrelevant to repeated-run grouping.
    controls["model_inventory"]["files"] = sorted(
        (
            {key: entry.get(key) for key in ("file", "bytes")}
            for entry in inventory.get("files") or []
        ),
        key=lambda entry: json.dumps(entry, sort_keys=True),
    )
    model = result.get("model") or {}
    environment = result.get("environment") or {}
    # Measured checkpoint byte counts can vary without changing controls.
    return json.dumps(
        [
            result.get("engine"),
            {
                key: model.get(key)
                for key in ("label", "hf_id_or_path", "tp", "ep", "engine_args")
            },
            controls,
            {
                key: environment.get(key)
                for key in ("storage_class", "storage_provisioner", "k8s_version")
            },
        ],
        sort_keys=True,
    )


def _first_response_row(group):
    summary = first_response_analysis.summarize_group(group)
    cold, restore = summary["cold"], summary["restore"]
    return [
        group[0]["model"]["label"],
        len(group),
        f"{cold['measured']}/{cold['passed']}/{cold['samples']}",
        _fmt(cold["median_seconds"]),
        f"{restore['measured']}/{restore['passed']}/{restore['samples']}",
        _fmt(restore["median_seconds"]),
        _fmt(summary["ratio"]),
        "; ".join(summary["errors"]) if summary["errors"] else "matched controls",
    ]


def _render_first_responses(results):
    groups = {}
    for result in results:
        if result.get("first_responses") or result.get("first_response_controls"):
            groups.setdefault(_first_response_group_key(result), []).append(result)
    if not groups:
        return ""
    rows = [_first_response_row(group) for group in groups.values()]
    return (
        "\n## First Successful Inference Response\n\n"
        "Durations run from Pod creation to the first successful HTTP response observed "
        "by the client inside the workload container. They include scheduling, startup, "
        "application readiness, and client retry delays. These are non-streaming responses; "
        "they do not measure time to first token.\n\n"
        + _table(["Model", "Runs", "Cold measured/passed/attempted", "Cold median (s)",
                  "Restore measured/passed/attempted", "Restore median (s)", "Ratio", "Comparison"], rows)
        + "\n\nMedians exclude missing, failed, timed-out, and reversed observations. "
        "Returned HTTP attempts remain in the raw JSON, including partial runs. "
        "An exec failure before the final result marker can leave attempts unavailable. "
        "HTTP request durations use the client's monotonic clock and exclude exec setup. "
        "Intervals involving Kubernetes timestamps have second precision and cross-clock uncertainty. "
        "The compiled state retained by the snapshot is an intentional cache difference.\n"
    )
