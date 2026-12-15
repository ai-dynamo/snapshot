<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
-->

# io_uring Benchmark Analysis

Use the packaged per-run metrics to reproduce the comparisons in
[Serving Performance With io_uring Restrictions and Restore](REPORT.md).

## Recompute the Comparisons

Run these steps from the repository root with Python 3.12 or newer.

1. Generate the 3,736 paired comparisons for the three model sweeps.

   ```sh
   python3 benchmarks/io-uring/analysis/consolidate.py
   ```

   The script writes `all-model-paired-metrics.csv` and
   `all-model-paired-metrics.json` under `benchmarks/io-uring/analysis/`.
   Both files contain the same comparisons. The JSON also records the method
   and input hashes.

2. Generate the ten-pair Dynamo restore follow-up.

   ```sh
   python3 benchmarks/io-uring/analysis/tail_report.py
   ```

   The script writes `tail-results.json` in the same directory. It checks
   the input hashes in `analysis/tail/continuation-source.json` and computes
   paired estimates from saved per-run window metrics. The output includes
   the exploratory estimate for the final five pairs.

## Verify Reproducibility

Run this check by itself to regenerate all three files in a temporary directory.
It checks that the CSV and JSON comparisons agree. It also verifies the
headline throughput results and selected p99 estimates at the report's
precision.

```sh
python3 -m unittest discover -s benchmarks/tests -p test_io_uring_analysis.py
```

## What You Can Reproduce

The model sweeps use per-run metrics and pairing records in the three
`metrics-comparison.json` inputs. The follow-up uses metrics for repeats
1–5 in `analysis/tail/initial-runs.json` and repeats 6–10 in
`analysis/tail/continuation-runs.json`.

The package omits raw request exports. You can recompute the paired estimates
and confidence intervals, but you cannot recalculate the request windows or
percentiles from the original requests.

The `formal-plan.json` files record the planned endpoints and workload
settings. The `formal-freeze.json` files record execution versions and plan
hashes. The follow-up plan covers repeats 6–10. Its 40 cells combine with
40 cells from repeats 1–5 for the 80-cell analysis.

## Next Steps

- [Serving Performance With io_uring Restrictions and Restore](REPORT.md) - Read
  the results and limitations.
- [Performance](../../docs/overview/performance.md) - Compare cold-start and
  restore times.
