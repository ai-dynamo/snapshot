# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

import copy
import unittest

from snapshot_benchmarks import report

PHASES = {
    "log_line_found": True,
    "duration": 4.0,
    "agent_setup_approx": 0.5,
    "criu_restore_approx": 2.0,
    "cuda_restore_approx": 1.25,
}


def attempt(index, total, *, started=1.0, ready=3.0, phases=None):
    return {
        "index": index,
        "pod": f"bench-{index}",
        "node": "node-b",
        "total_seconds": total,
        "container_started_seconds": started,
        "ready_seconds": ready,
        "poll_round_trip_seconds": 0.2,
        "answer": " Paris.",
        "page_cache_dropped": True,
        "agent_phases": phases,
    }


def option(name, attempts, mean_seconds, stddev=None):
    return {
        "name": name,
        "command": ["vllm", "serve"],
        "attempts": attempts,
        "count": len(attempts),
        "mean_seconds": mean_seconds,
        "stddev_seconds": stddev,
    }


def compare_result(**changes):
    result = {
        "schema_version": 1,
        "kind": "compare",
        "run_id": "abc123",
        "timestamp_utc": "2026-12-22T10:00:00+00:00",
        "git_sha": "53e06c2f6",
        "environment": {},
        "engine": {"name": "vllm", "version": "0.35.0", "image": "img"},
        "model": {
            "label": "Qwen3-0.6B",
            "hf_id_or_path": "/hf-cache/Qwen3-0.6B",
            "reported_weights_bytes": 1_200_000_000,
            "checkpoint_artifact_bytes": 2_000_000_000,
            "tp": 1,
            "ep": 1,
            "engine_args": {},
        },
        "nodes": {"source": "node-a", "measured": "node-b", "chosen_by": "tool"},
        "checkpoint": {
            "agent_seconds": 12.3,
            "wall_seconds": 14.0,
            "snapshot_bytes": 3_000_000_000,
        },
        "options": [
            option("cold-start", [attempt(1, 104.4, started=1.2, ready=103.0)], 104.4),
            option(
                "restore",
                [
                    attempt(1, 5.0, phases=PHASES),
                    attempt(2, 7.0, phases=PHASES),
                ],
                6.0,
                1.41,
            ),
        ],
        "recommendation": {"option": "restore", "reason": "Restore is faster."},
        "warnings": [],
    }
    result.update(changes)
    return result


def old_result():
    return {
        "schema_version": 1,
        "run_id": "old1",
        "model": {"label": "Old-Model", "reported_weights_bytes": 1_000_000_000},
        "environment": {},
        "cold_start": {"cold_start_excl_container_seconds": 50.0},
        "checkpoint": {"checkpoint_seconds": 10.0},
        "restore": {"restore_total_seconds": 5.0},
        "agent_log_phases": {"duration": 3.0},
        "warnings": ["old warning"],
    }


class CompareReportTest(unittest.TestCase):
    def test_compare_only_renders_table_and_details(self):
        text = report.render([compare_result()])
        self.assertTrue(text.startswith("# Snapshot benchmark results\n"))
        self.assertIn(
            "| Model | Engine | Parallelism | Option | Runs | Total (mean ± SD) | "
            "To container start | To Ready | To first answer |",
            text,
        )
        self.assertIn(
            "| Qwen3-0.6B | vllm | TP1 | cold-start | 1 | 104.40 | 1.20 | "
            "103.00 | 104.40 |",
            text,
        )
        self.assertIn("- Source node: node-a", text)
        self.assertIn("- Measured node: node-b (chosen by tool)", text)
        self.assertIn("- Weights: 1.20 GB", text)
        self.assertIn("Checkpoint: 12.30 s in the agent, 14.00 s wall, 3.00 GB", text)
        self.assertIn("Recommendation: restore. Restore is faster.", text)

    def test_storage_of_the_weights_and_the_snapshot(self):
        env = {
            "storage_class": "nfs",
            "weights_storage_class": "local",
            "snapshot_store": "team",
            "snapshot_store_type": "pvc",
        }
        text = report.render([compare_result(environment=env)])
        self.assertIn("- Weights: 1.20 GB, storage class local", text)
        self.assertIn("- Snapshot store: team (PVC), storage class nfs", text)
        env.update(storage_class=None, snapshot_store_type="s3")
        self.assertIn("- Snapshot store: team (S3)\n", report.render([compare_result(environment=env)]))

    def test_clock_note_states_start_stop_and_poll(self):
        text = report.render([compare_result()])
        self.assertIn("first sees the pod scheduled", text)
        self.assertIn("first correct answer", text)
        self.assertIn("late by one poll", text)

    def test_one_attempt_has_no_deviation_and_several_do(self):
        text = report.render([compare_result()])
        self.assertIn("| cold-start | 1 | 104.40 |", text)
        self.assertNotIn("104.40 ±", text)
        self.assertIn("| restore | 2 | 6.00 ± 1.41 |", text)

    def test_null_event_offsets_render_as_dash(self):
        options = [option("cold-start", [attempt(1, 90.0, started=None, ready=None)], 90.0)]
        text = report.render([compare_result(options=options)])
        self.assertIn("| cold-start | 1 | 90.00 | - | - | 90.00 |", text)

    def test_null_checkpoint_and_recommendation(self):
        text = report.render([compare_result(checkpoint=None, recommendation=None)])
        self.assertNotIn("- Checkpoint:", text)
        self.assertNotIn("Recommendation:", text)
        self.assertIn("- Weights: 1.20 GB", text)

    def test_restore_agent_phases_are_shown(self):
        text = report.render([compare_result()])
        self.assertIn("Agent setup / rootfs", text)
        self.assertIn("| 0.50 | 2.00 | 1.25 | 4.00 |", text)

    def test_no_agent_phases_omits_the_phase_table(self):
        options = [option("restore", [attempt(1, 5.0)], 5.0)]
        text = report.render([compare_result(options=options)])
        self.assertNotIn("Agent setup / rootfs", text)

    def test_warnings_are_shown(self):
        text = report.render([compare_result(warnings=["Same node for both."])])
        self.assertIn("Warnings:\n\n- Same node for both.", text)

    def test_mixed_input_keeps_old_part_unchanged(self):
        old = report.render([old_result()])
        text = report.render([old_result(), compare_result()])
        self.assertTrue(text.startswith(old))
        self.assertIn("## Cold start and restore, measured the same way (s)", text)
        self.assertEqual(text.count("old warning"), 1)

    def test_compare_input_does_not_change_old_results(self):
        results = [old_result(), compare_result()]
        before = copy.deepcopy(results)
        report.render(results)
        self.assertEqual(results, before)

    def test_unknown_compare_schema_version_raises(self):
        for version in (2, None, True, 1.0):
            with self.subTest(version=version):
                with self.assertRaisesRegex(ValueError, "unsupported schema_version"):
                    report.render([compare_result(schema_version=version)])


if __name__ == "__main__":
    unittest.main()
