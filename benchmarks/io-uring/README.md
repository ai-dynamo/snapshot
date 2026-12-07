<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
-->

# io_uring Benchmark Analysis

Use this package to inspect and recompute the comparisons in [Serving
Performance with io_uring Restrictions and Restore](REPORT.md). It includes
derived analysis for three model sweeps and the targeted Dynamo restore
follow-up. Raw request exports are not included.

## Contents

The package contains the following reports, inputs, and validation records.

| File or directory | Purpose |
|---|---|
| [Serving Performance with io_uring Restrictions and Restore](REPORT.md) | Complete methods, results, non-throughput analysis and limitations |
| [analysis/all-model-paired-metrics.csv](analysis/all-model-paired-metrics.csv) | 3,736 paired metric comparisons across models, systems and workloads |
| [analysis/all-model-paired-metrics.json](analysis/all-model-paired-metrics.json) | Same comparisons with methods and source hashes |
| [analysis/validation.json](analysis/validation.json) | Consolidation validation, including 208 cross-checked primary estimates |
| `analysis/0.6b/`, `analysis/8b/`, `analysis/27b/` | Original per-model summaries and frozen model/runtime metadata |
| [analysis/metrics-comparison.json](analysis/metrics-comparison.json) | Recalculated 27B per-run latency and aligned CPU/request analysis |
| [analysis/tail-results.json](analysis/tail-results.json) | Combined ten-pair restore follow-up, including windows and sensitivity checks |
| `analysis/tail/initial-runs.json`, `analysis/tail/continuation-runs.json` | Saved per-run window metrics and execution metadata for the two segments |
| [analysis/final-analysis-validation.json](analysis/final-analysis-validation.json) | Follow-up raw-export hash and recomputation verification receipt |
| `analysis/tail/` | Follow-up experiment metadata and continuation provenance |
| [SHA256SUMS.json](SHA256SUMS.json) | Package file-integrity manifest |

The per-model `RESULTS.md` files retain the experiment summaries and numerical
results, with package notes that clarify archive references and completed
phases. These historical summaries support provenance; `REPORT.md` provides the
combined interpretation.

## Recompute the Comparisons

Use Python 3 to run these steps from the repository root. Both scripts rewrite
the derived outputs with estimates from the packaged inputs.

1. Recompute the consolidated comparisons.

   ```sh
   python3 benchmarks/io-uring/analysis/consolidate.py
   ```

   This command recomputes paired estimates and confidence intervals and rewrites
   the consolidated JSON and CSV files. Comparisons without five positive finite
   metric pairs are omitted; absent token-spacing metrics are not zero.

2. Recompute the follow-up paired estimates.

   ```sh
   python3 benchmarks/io-uring/analysis/tail_report.py
   ```

   The script verifies both input hashes in
   `analysis/tail/continuation-source.json` and rewrites
   `analysis/tail-results.json`. It recomputes paired ratios, confidence
   intervals, and sensitivity subsets from saved per-run window metrics.
   Raw request exports are absent, so this command cannot independently
   recalculate request-level windows or percentiles.

Regenerate `SHA256SUMS.json` after intentional changes to packaged files. Paths
and run identifiers in provenance files refer to the original experiment
archives.

## Follow-up Provenance

The [frozen continuation plan](analysis/tail/formal-plan.json) covers repeats
6–10. Its `measurement_cells: 40` counts only the continuation. The earlier five
pairs contribute 40 cells, for 80 cells in the full ten-pair protocol. The
segment index, `analysis/tail/continuation-source.json`, records this total. The
frozen plan is preserved byte for byte, so its hash still matches `plan_sha256`
in the freeze record.

The segment index identifies and hashes both packaged per-run input files.
`initial-runs.json` covers repeats 1–5 (`formal-tail-` cell names), and
`continuation-runs.json` covers repeats 6–10 (`formal-tc2-` cell names). Each
file retains its original execution directory and events. These inputs come from
the saved `runs` and `execution_segments` in `tail-results.json`. Their hashes
verify the packaged inputs, not the original raw requests.

## Next Steps

- [Serving Performance with io_uring Restrictions and Restore](REPORT.md) - Read the results and limitations.
- [Performance](../../docs/overview/performance.md) - Compare cold-start and restore times.
