# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Run the guide application with optional timing and state-preservation hooks."""

import os
import json
import runpy
import time
from pathlib import Path

start = time.monotonic()


def mark(stage):
    if stage == "application_ready":
        control = Path(os.environ.get("SNAPSHOT_CONTROL_DIR", "/snapshot-control"))
        with (control / "serving-events.jsonl").open("a") as stream:
            stream.write(json.dumps(dict(stage=stage, wall_ns=time.time_ns())) + "\n")
    print(
        "COLD_BENCH "
        + json.dumps(
            dict(
                stage=stage,
                elapsed_s=time.monotonic() - start,
                wall_time_ns=time.time_ns(),
            )
        ),
        flush=True,
    )


mark("process_start")
print(
    "BENCHMARK_MOUNTS "
    + json.dumps(
        [
            line
            for line in Path("/proc/mounts").read_text().splitlines()
            if " /hf-cache " in line or " /compile-cache " in line
        ]
    ),
    flush=True,
)
from cr_timing import phase, RUN_TOKEN

first_response = os.environ.get("SNAPSHOT_BENCHMARK_FIRST_RESPONSE") == "true"
first_response_timeout = (
    int(os.environ["SNAPSHOT_BENCHMARK_FIRST_RESPONSE_TIMEOUT"]) if first_response else None
)

runpy.run_path(
    "/snapshot-app/app.py",
    run_name="__main__",
    init_globals=dict(
        benchmark_mark=mark,
        benchmark_phase=phase,
        benchmark_token=RUN_TOKEN,
        benchmark_first_response=first_response,
        benchmark_first_response_timeout=first_response_timeout,
    ),
)
