# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

import csv
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest


ANALYSIS = Path(__file__).resolve().parents[1] / "io-uring" / "analysis"


class AnalysisReproductionTests(unittest.TestCase):
    def test_packaged_inputs_reproduce_reported_estimates(self):
        with tempfile.TemporaryDirectory() as temporary:
            analysis = Path(temporary) / "analysis"
            shutil.copytree(ANALYSIS, analysis)
            for script in ("consolidate.py", "tail_report.py"):
                subprocess.run(
                    [sys.executable, str(analysis / script)],
                    check=True,
                    capture_output=True,
                    text=True,
                )
            consolidated = json.loads(
                (analysis / "all-model-paired-metrics.json").read_text()
            )
            rows = consolidated["comparisons"]
            self.assertEqual(consolidated["accepted_main_sweep_cells"], 1620)
            self.assertEqual(len(rows), 3736)
            with (analysis / "all-model-paired-metrics.csv").open(newline="") as stream:
                csv_rows = list(csv.DictReader(stream))
            self.assertEqual(
                csv_rows, [{key: str(value) for key, value in row.items()} for row in rows]
            )

            throughput = [
                row for row in rows
                if row["primary_workload"] and row["metric"] == "requests_per_second"
            ]
            self.assertEqual(len(throughput), 18)
            self.assertLessEqual(max(abs(row["change_pct"]) for row in throughput), 1)
            self.assertEqual(sum(row["ci95_low_pct"] < -3 for row in throughput), 5)

            tail = json.loads((analysis / "tail-results.json").read_text())
            self.assertEqual(tail["complete_pairs"], 10)
            (primary,) = [row for row in tail["comparisons"] if row["primary"]]
            # Compare the estimate and interval at the report's precision.
            for estimate, expected in (
                (primary, (2.95, -4.14, 10.56)),
                (tail["final_five_pairs_steady_p99_exploratory"], (-2.45, -6.74, 2.04)),
            ):
                actual = tuple(
                    round(100 * (ratio - 1), 2)
                    for ratio in (estimate["ratio"], *estimate["ci95"])
                )
                self.assertEqual(actual, expected)



if __name__ == "__main__":
    unittest.main()
