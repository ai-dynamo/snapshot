# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import copy
import json
import os
import re
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
import yaml

from snapshot_e2e import benchmark_history as history
from snapshot_e2e.benchmark import VALID_OUTCOMES, result_path


START = datetime(2026, 8, 25, 1, 2, 3, tzinfo=timezone.utc)


def _require_pass(tmp_path: Path, case: str = "vllm") -> subprocess.CompletedProcess[str]:
    environment = dict(os.environ, GITHUB_RUN_ID="1", GITHUB_RUN_ATTEMPT="2")
    return subprocess.run(
        [
            sys.executable, "-m", "snapshot_e2e.benchmark_history", "require-pass",
            "--artifacts-dir", str(tmp_path), "--case", case,
        ],
        env=environment,
        capture_output=True,
        text=True,
        check=False,
    )


def _current_result_path(tmp_path: Path, case: str = "vllm") -> Path:
    return result_path(tmp_path, history.DEFAULT_SUITE, case, history.DEFAULT_TEST, "1", 2)


@pytest.mark.parametrize("case", ["vllm", "sglang", "tensorrt-llm"])
def test_require_pass_qualifies_each_standalone_backend(tmp_path: Path, case: str) -> None:
    result = _result(case=case, run_attempt=2)
    result["identity"]["test"] = history.DEFAULT_TEST
    result["identity"]["futureField"] = "preserved"
    _current_result_path(tmp_path, case).write_text(json.dumps(result))

    completed = _require_pass(tmp_path, case)

    assert completed.returncode == 0, completed.stderr
    assert f"Verified passing result for {case}" in completed.stdout


@pytest.mark.parametrize("outcome", sorted(VALID_OUTCOMES - {"passed"}))
def test_require_pass_rejects_every_nonpassing_outcome(tmp_path: Path, outcome: str) -> None:
    result = _result(run_attempt=2, outcome=outcome)
    result["identity"]["test"] = history.DEFAULT_TEST
    _current_result_path(tmp_path).write_text(json.dumps(result))

    completed = _require_pass(tmp_path)

    assert completed.returncode == 1
    assert f"expected passed, got {outcome}" in completed.stderr


@pytest.mark.parametrize(
    "field,value",
    [
        ("suite", "another-suite"),
        ("case", "sglang"),
        ("test", "another-test"),
        ("runId", "old-run"),
        ("runAttempt", 1),
    ],
)
def test_require_pass_rejects_mislabeled_passing_result(
    tmp_path: Path,
    field: str,
    value: object,
) -> None:
    result = _result(run_attempt=2)
    result["identity"].update(test=history.DEFAULT_TEST)
    result["identity"][field] = value
    _current_result_path(tmp_path).write_text(json.dumps(result))

    completed = _require_pass(tmp_path)

    assert completed.returncode == 1
    assert "result identity does not match" in completed.stderr


def test_require_pass_does_not_reuse_passing_result_from_previous_attempt(tmp_path: Path) -> None:
    result = _result()
    result["identity"]["test"] = history.DEFAULT_TEST
    old = result_path(tmp_path, history.DEFAULT_SUITE, "vllm", history.DEFAULT_TEST, "1", 1)
    old.write_text(json.dumps(result))

    completed = _require_pass(tmp_path)

    assert completed.returncode == 1
    assert "No such file" in completed.stderr
    assert not _current_result_path(tmp_path).exists()


@pytest.mark.parametrize("variable", ["GITHUB_RUN_ID", "GITHUB_RUN_ATTEMPT"])
def test_require_pass_requires_an_explicit_run_identity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, variable: str,
) -> None:
    monkeypatch.setenv("GITHUB_RUN_ID", "1")
    monkeypatch.setenv("GITHUB_RUN_ATTEMPT", "2")
    monkeypatch.delenv(variable)

    with pytest.raises(SystemExit) as exc:
        history.main(["require-pass", "--artifacts-dir", str(tmp_path), "--case", "vllm"])

    assert exc.value.code == 2
    assert not list(tmp_path.iterdir())


def test_require_pass_accepts_explicit_identity_over_environment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    result = _result(case="tensorrt-llm", run_id="requested-run", run_attempt=3)
    identity = result["identity"]
    path = result_path(
        tmp_path, identity["suite"], identity["case"], identity["test"],
        identity["runId"], identity["runAttempt"],
    )
    path.write_text(json.dumps(result))
    monkeypatch.setenv("GITHUB_RUN_ID", "stale-run")
    monkeypatch.setenv("GITHUB_RUN_ATTEMPT", "1")

    assert history.main([
        "require-pass", "--artifacts-dir", str(tmp_path),
        "--case", "tensorrt-llm", "--test", "test_framework",
        "--run-id", "requested-run", "--run-attempt", "3",
    ]) == 0


@pytest.mark.parametrize("contents", ["{", "[]", '{"schemaVersion": 99}'])
def test_require_pass_rejects_malformed_or_unsupported_result(tmp_path: Path, contents: str) -> None:
    _current_result_path(tmp_path).write_text(contents)

    completed = _require_pass(tmp_path)

    assert completed.returncode == 1
    assert "Standalone framework qualification failed" in completed.stderr


def test_skipped_pytest_cannot_qualify_via_a_fallback_result(
    pytester: pytest.Pytester,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    artifacts = pytester.path / "results"
    monkeypatch.setenv("GITHUB_RUN_ID", "1")
    monkeypatch.setenv("GITHUB_RUN_ATTEMPT", "2")
    monkeypatch.setenv("SNAPSHOT_E2E_BENCHMARK_DIR", str(artifacts))
    pytester.makepyfile('''
import pytest

def test_framework_checkpoint_restore_serves_inference():
    pytest.skip("backend did not run")
''')
    run = pytester.runpytest_subprocess("-p", "no:cacheprovider")
    run.assert_outcomes(skipped=1)
    assert run.ret == pytest.ExitCode.OK

    # Execute the workflow's diagnostic fallback, then its qualification gate.
    fallback = subprocess.run(
        [
            sys.executable, "-m", "snapshot_e2e.benchmark", "fallback",
            "--suite", history.DEFAULT_SUITE, "--case", "vllm",
            "--test", history.DEFAULT_TEST, "--outcome", "infrastructure_failed",
            "--message", "pytest produced no benchmark result; step outcome=success",
        ],
        capture_output=True, text=True, check=False,
    )
    assert fallback.returncode == 0, fallback.stderr
    path = _current_result_path(artifacts)
    original = path.read_bytes()

    completed = _require_pass(artifacts)

    assert completed.returncode == 1
    assert "expected passed, got infrastructure_failed" in completed.stderr
    assert path.read_bytes() == original
    assert json.loads(original)["error"]["message"].endswith("step outcome=success")


def test_framework_workflow_requires_pass_before_upload_without_hiding_failures() -> None:
    repository_root = Path(__file__).resolve().parents[2]
    workflow = yaml.safe_load(
        (repository_root / ".github/workflows/e2e-frameworks.yaml").read_text()
    )
    job = workflow["jobs"]["e2e"]
    assert {entry["case"] for entry in job["strategy"]["matrix"]["include"]} == {
        "vllm",
        "sglang",
        "tensorrt-llm",
        "triton",
        "vllm-s3",
    }
    steps = job["steps"]
    index = next(i for i, step in enumerate(steps) if step["name"].startswith("Require passing"))
    gate = steps[index]
    assert steps[index - 1]["name"] == "Ensure benchmark result exists"
    assert steps[index + 1]["name"] == "Upload benchmark result"
    assert gate["if"] == "${{ always() && steps.selected.outputs.run == 'true' }}"
    assert "continue-on-error" not in gate
    assert "benchmark_history require-pass" in gate["run"]
    assert '--artifacts-dir "${SNAPSHOT_E2E_BENCHMARK_DIR}"' in gate["run"]
    assert '--case "${{ matrix.case }}"' in gate["run"]
    assert "always()" in steps[index + 1]["if"]


def test_framework_workflow_checks_repository_before_using_gpu_cluster() -> None:
    repository_root = Path(__file__).resolve().parents[2]
    workflows = repository_root / ".github/workflows"
    framework_jobs = yaml.safe_load((workflows / "e2e-frameworks.yaml").read_text())["jobs"]
    ci_check = yaml.safe_load((workflows / "ci.yml").read_text())["jobs"]["check"]
    check = framework_jobs["check"]

    assert check["runs-on"] == ci_check["runs-on"] == "ubuntu-24.04"
    # Match the existing full validation gate, including its pinned Go setup.
    assert check["steps"][1:] == ci_check["steps"][1:]
    assert check["steps"][0]["uses"] == ci_check["steps"][0]["uses"]
    assert check["steps"][0]["with"]["persist-credentials"] is False
    assert "continue-on-error" not in check
    assert all("continue-on-error" not in step for step in check["steps"])
    assert "if" not in check
    assert framework_jobs["e2e"]["needs"] == "check"
    # Default job conditions block failed or skipped prerequisites.
    assert "if" not in framework_jobs["e2e"]


def test_validate_result_preserves_unknown_fields() -> None:
    result = _result(extra={"futureField": {"answer": 42}})
    result["startedAt"] = "2026-08-25T04:02:03+03:00"

    validated = history.validate_result(result)

    assert validated["futureField"] == {"answer": 42}
    assert validated["startedAt"] == "2026-08-25T01:02:03.000Z"
    assert validated is not result


@pytest.mark.parametrize(
    "change",
    [
        lambda result: result.update(schemaVersion=99),
        lambda result: result["identity"].update(runAttempt=0),
        lambda result: result.update(outcome="maybe"),
        lambda result: result["measurements"][0].update(value=None),
        lambda result: result["measurements"][0].update(value=float("nan")),
        lambda result: result["events"].append(copy.deepcopy(result["events"][0])),
    ],
)
def test_validate_result_rejects_unsafe_records(change) -> None:
    result = _result()
    change(result)

    with pytest.raises(history.ResultValidationError):
        history.validate_result(result)


def test_store_is_idempotent_and_rebuilds_monthly_indexes(tmp_path: Path) -> None:
    august = _result(run_id="100", started=START, value=10)
    september = _result(
        run_id="200", started=datetime(2026, 9, 2, tzinfo=timezone.utc), value=20
    )

    stored = history.store_results(tmp_path, [september, august])
    history.store_results(tmp_path, [copy.deepcopy(august)])

    raw = sorted((tmp_path / "results" / "v1").rglob("*.json"))
    assert len(raw) == 2
    assert "/test_framework/2026/08/25/100-1.json" in raw[0].as_posix()
    assert [item.result["identity"]["runId"] for item in stored] == ["100", "200"]

    august_index = _ndjson(tmp_path / "index" / "v1" / "2026-08.ndjson")
    september_index = _ndjson(tmp_path / "index" / "v1" / "2026-09.ndjson")
    assert august_index[0]["result"]["identity"]["runId"] == "100"
    assert september_index[0]["result"]["identity"]["runId"] == "200"
    assert august_index[0]["rawPath"].startswith("results/v1/")

    manifest = json.loads((tmp_path / "index" / "manifest.json").read_text())
    assert manifest["recordCount"] == 2
    assert manifest["supportedSchemaVersions"] == [1]
    assert [chunk["month"] for chunk in manifest["chunks"]] == [
        "2026-09",
        "2026-08",
    ]
    assert [chunk["suites"] for chunk in manifest["chunks"]] == [
        ["framework-checkpoint-restore"],
        ["framework-checkpoint-restore"],
    ]


def test_same_identity_is_ignored_without_creating_a_duplicate(tmp_path: Path) -> None:
    original = _result(run_id="100", value=10)
    corrected = _result(run_id="100", value=11)

    history.store_results(tmp_path, [original])
    history.store_results(tmp_path, [corrected])

    stored = history.load_history(tmp_path)
    assert len(stored) == 1
    assert stored[0].result["measurements"][0]["value"] == 10


def test_comparison_uses_previous_and_median_of_previous_seven() -> None:
    stored = [
        history.StoredResult(
            result=_result(
                run_id=str(index),
                started=START + timedelta(days=index),
                value=float(index),
            ),
            raw_path=f"result-{index}.json",
        )
        for index in range(1, 9)
    ]
    current = _result(run_id="9", started=START + timedelta(days=9), value=20)

    comparison = history.compare_result(current, stored)[0]

    assert comparison["previous"] == {
        "value": 8.0,
        "deltaPercent": 150.0,
        "startedAt": "2026-09-02T01:02:03.000Z",
        "runUrl": "https://github.com/ai-dynamo/snapshot/actions/runs/8",
    }
    assert comparison["median7"] == {
        "value": 5.0,
        "deltaPercent": 300.0,
        "sampleSize": 7,
    }


@pytest.mark.parametrize(
    "change",
    [
        lambda result: result.update(benchmarkVersion=3),
        lambda result: result["environment"]["sourceGpus"][0].update(
            model="NVIDIA H100"
        ),
        lambda result: result["environment"].update(frameworkImage="image@sha256:2"),
        lambda result: result["environment"]["storage"].update(type="Premium_LRS"),
        lambda result: result["environment"]["imagePulls"]["source"].update(
            cacheHit=False
        ),
        lambda result: result["environment"].update(
            comparisonDimensions={"replicas": 2}
        ),
    ],
)
def test_comparison_does_not_cross_environment_dimensions(change) -> None:
    prior = _result(run_id="1", started=START, value=10)
    current = _result(run_id="2", started=START + timedelta(days=1), value=20)
    change(prior)

    comparison = history.compare_result(
        current, [history.StoredResult(prior, "prior.json")]
    )[0]

    assert comparison["previous"] is None
    assert comparison["median7"] is None


def test_total_duration_of_a_failed_run_is_not_compared() -> None:
    def with_total(result: dict, total: float) -> dict:
        result["measurements"].append(
            {
                "name": history.TEST_TOTAL,
                "displayName": "Full E2E test",
                "unit": "seconds",
                "value": total,
                "status": "complete",
            }
        )
        return result

    stored = [
        history.StoredResult(
            with_total(_result(run_id=str(index), started=START + timedelta(days=index), value=10), 300),
            f"result-{index}.json",
        )
        for index in range(1, 4)
    ]
    # Aborted early: the total is real elapsed time, not a faster test.
    current = with_total(
        _result(run_id="9", started=START + timedelta(days=9), value=12, outcome="failed"),
        45,
    )

    comparisons = {item["name"]: item for item in history.compare_result(current, stored)}

    total = comparisons[history.TEST_TOTAL]
    assert total["previous"] is None
    assert total["median7"] is None
    assert total["skippedReason"] == history.TOTAL_NOT_COMPARABLE
    checkpoint = comparisons["checkpoint.duration"]
    assert checkpoint["previous"]["value"] == 10
    assert "skippedReason" not in checkpoint

    summary = history.render_summary(
        {"published": False, "benchmarks": [{"result": current, "comparisons": list(comparisons.values())}]}
    )
    assert f"| Full E2E test | 45.00 s | _{history.TOTAL_NOT_COMPARABLE}_ | — | — | — |" in summary


def test_failed_history_is_visible_but_excluded_from_baseline(tmp_path: Path) -> None:
    passed = _result(run_id="1", started=START, value=10)
    failed = _result(
        run_id="2", started=START + timedelta(days=1), value=99, outcome="failed"
    )
    stored = history.store_results(tmp_path, [passed, failed])
    current = _result(run_id="3", started=START + timedelta(days=2), value=12)

    comparison = history.compare_result(current, stored)[0]

    assert len(stored) == 2
    assert comparison["previous"]["value"] == 10
    index = _ndjson(tmp_path / "index" / "v1" / "2026-08.ndjson")
    assert [entry["result"]["outcome"] for entry in index] == ["passed", "failed"]


def test_collection_synthesizes_missing_and_invalid_artifacts(tmp_path: Path) -> None:
    artifacts = tmp_path / "artifacts"
    artifacts.mkdir()
    valid = _result(case="vllm", run_id="123", started=START)
    (artifacts / "vllm.json").write_text(json.dumps(valid), encoding="utf-8")
    (artifacts / "broken.json").write_text("not json", encoding="utf-8")

    collection = history.collect_current_results(
        artifacts,
        expected_cases=["vllm", "sglang"],
        suite="framework-checkpoint-restore",
        test="test_framework",
        run_id="123",
        run_attempt=1,
        generated_at=START,
        source=valid["source"],
    )

    assert [result["identity"]["case"] for result in collection.results] == [
        "vllm",
        "sglang",
    ]
    assert collection.results[0]["outcome"] == "passed"
    assert collection.results[1]["outcome"] == "infrastructure_failed"
    assert collection.results[1]["measurements"][0]["value"] is None
    assert len(collection.warnings) == 1


def test_collection_reuses_passing_results_from_earlier_attempts(tmp_path: Path) -> None:
    artifacts = tmp_path / "artifacts"
    artifacts.mkdir()
    passed_first = _result(case="vllm", run_id="123", run_attempt=1, started=START)
    failed_first = _result(
        case="sglang", run_id="123", run_attempt=1, started=START, outcome="failed"
    )
    passed_rerun = _result(
        case="sglang", run_id="123", run_attempt=2, started=START + timedelta(hours=1)
    )
    for name, result in (
        ("vllm-1", passed_first),
        ("sglang-1", failed_first),
        ("sglang-2", passed_rerun),
    ):
        (artifacts / f"{name}.json").write_text(json.dumps(result), encoding="utf-8")

    collection = history.collect_current_results(
        artifacts,
        expected_cases=["vllm", "sglang", "tensorrt-llm"],
        suite="framework-checkpoint-restore",
        test="test_framework",
        run_id="123",
        run_attempt=2,
        generated_at=START + timedelta(hours=1),
        source={**passed_first["source"], "snapshotTag": None},
    )

    by_case = {result["identity"]["case"]: result for result in collection.results}
    assert by_case["vllm"]["outcome"] == "passed"
    assert by_case["vllm"]["identity"]["runAttempt"] == 1
    assert by_case["sglang"]["outcome"] == "passed"
    assert by_case["sglang"]["identity"]["runAttempt"] == 2
    assert by_case["tensorrt-llm"]["outcome"] == "infrastructure_failed"
    assert by_case["tensorrt-llm"]["identity"]["runAttempt"] == 2
    assert by_case["tensorrt-llm"]["source"]["snapshotTag"] == "v0.0.0-test"
    assert collection.warnings == []


def test_collection_ignores_other_runs_later_attempts_and_conflicting_duplicates(
    tmp_path: Path,
) -> None:
    artifacts = tmp_path / "artifacts"
    artifacts.mkdir()
    current = _result(case="vllm", run_id="123", run_attempt=1, value=10)
    conflicting = _result(case="vllm", run_id="123", run_attempt=1, value=11)
    other_run = _result(case="vllm", run_id="999", run_attempt=1)
    later_attempt = _result(case="vllm", run_id="123", run_attempt=2)
    for name, result in (
        ("a-current", current),
        ("b-conflicting", conflicting),
        ("c-other-run", other_run),
        ("d-later-attempt", later_attempt),
    ):
        (artifacts / f"{name}.json").write_text(json.dumps(result), encoding="utf-8")

    collection = history.collect_current_results(
        artifacts,
        expected_cases=["vllm"],
        suite="framework-checkpoint-restore",
        test="test_framework",
        run_id="123",
        run_attempt=1,
        generated_at=START,
        source=current["source"],
    )

    assert collection.results[0]["measurements"][0]["value"] == 10
    assert len(collection.warnings) == 3
    assert any("conflicting" in warning for warning in collection.warnings)
    assert any("c-other-run" in warning for warning in collection.warnings)
    assert any("d-later-attempt" in warning for warning in collection.warnings)


def test_comparison_prefers_the_resolved_image_digest_over_the_tag() -> None:
    prior = _result(run_id="1", started=START, value=10)
    prior["environment"]["frameworkImage"] = "registry/vllm:old-tag"
    prior["environment"]["frameworkImageDigest"] = "registry/vllm@sha256:same"
    current = _result(run_id="2", started=START + timedelta(days=1), value=20)
    current["environment"]["frameworkImage"] = "registry/vllm:new-tag"
    current["environment"]["frameworkImageDigest"] = "registry/vllm@sha256:same"

    same_digest = history.compare_result(current, [history.StoredResult(prior, "p.json")])
    current["environment"]["frameworkImageDigest"] = "registry/vllm@sha256:other"
    other_digest = history.compare_result(current, [history.StoredResult(prior, "p.json")])

    assert same_digest[0]["previous"]["value"] == 10
    assert other_digest[0]["previous"] is None


def test_index_lines_carry_the_comparison_key_shared_with_other_readers(
    tmp_path: Path,
) -> None:
    fixture = json.loads(
        (Path(__file__).with_name("data") / "comparison-key.json").read_text(encoding="utf-8")
    )
    history.store_results(tmp_path, [fixture["result"]])

    line = _ndjson(tmp_path / "index" / "v1" / "2026-08.ndjson")[0]

    assert set(line) == {"rawPath", "comparisonKey", "result"}
    assert line["comparisonKey"] == fixture["comparisonKey"]
    assert history.comparison_key(fixture["result"]) == fixture["comparisonKey"]
    assert json.loads(line["comparisonKey"]) == history.comparison_dimensions(
        fixture["result"]
    )


def test_rebuild_removes_stale_monthly_indexes(tmp_path: Path) -> None:
    history.store_results(tmp_path, [_result()])
    stale = tmp_path / "index" / "v1" / "2020-01.ndjson"
    stale.write_text("{}\n", encoding="utf-8")

    manifest = history.rebuild_indexes(tmp_path)

    assert not stale.exists()
    assert [chunk["month"] for chunk in manifest["chunks"]] == ["2026-08"]


def test_atomic_write_leaves_no_temporary_file_on_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    target = tmp_path / "index" / "file.json"

    def refuse_replace(source, destination):
        raise OSError("disk full")

    monkeypatch.setattr(history.os, "replace", refuse_replace)
    with pytest.raises(OSError, match="disk full"):
        history._write_json_atomic(target, {"ok": True})

    assert not target.exists()
    assert list(target.parent.iterdir()) == []


def test_cli_aggregate_attributes_a_missing_result_to_the_source_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A workflow_run publisher's own GITHUB_SHA and event describe a different run."""
    monkeypatch.setenv("GITHUB_SHA", "publisher-sha")
    monkeypatch.setenv("GITHUB_REF", "refs/heads/main")
    monkeypatch.setenv("GITHUB_EVENT_NAME", "workflow_run")
    monkeypatch.setenv("GITHUB_RUN_ID", "publisher-run")
    monkeypatch.setenv("GITHUB_RUN_ATTEMPT", "1")
    artifacts = tmp_path / "artifacts"
    artifacts.mkdir()
    (artifacts / "vllm.json").write_text(json.dumps(_result(run_id="42")), encoding="utf-8")
    output_dir = tmp_path / "output"

    assert history.main([
        "aggregate",
        "--artifacts-dir", str(artifacts),
        "--history-dir", str(tmp_path / "history"),
        "--output-dir", str(output_dir),
        "--expected-case", "vllm",
        "--expected-case", "sglang",
        "--test", "test_framework",
        "--run-id", "42",
        "--run-attempt", "1",
        "--source-commit", "nightly-sha",
        "--source-ref", "refs/heads/main",
        "--source-event", "schedule",
    ]) == 0

    benchmarks = {
        item["result"]["identity"]["case"]: item["result"]
        for item in json.loads((output_dir / "comparison.json").read_text())["benchmarks"]
    }
    assert benchmarks["vllm"]["outcome"] == "passed"
    missing = benchmarks["sglang"]
    assert missing["outcome"] == "infrastructure_failed"
    assert missing["identity"]["runId"] == "42"
    assert missing["source"]["commit"] == "nightly-sha"
    assert missing["source"]["event"] == "schedule"


def test_cli_aggregate_appends_summary_and_rebuild_prints_manifest(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    for name in ("GITHUB_RUN_ID", "GITHUB_RUN_ATTEMPT", "SNAPSHOT_E2E_SNAPSHOT_TAG"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("GITHUB_REPOSITORY", "ai-dynamo/snapshot")
    artifacts = tmp_path / "artifacts"
    artifacts.mkdir()
    current = _result(run_id="42", started=START)
    (artifacts / "vllm.json").write_text(json.dumps(current), encoding="utf-8")
    summary_file = tmp_path / "summary.md"
    summary_file.write_text("existing\n", encoding="utf-8")
    history_dir = tmp_path / "history"

    status = history.main(
        [
            "aggregate",
            "--artifacts-dir",
            str(artifacts),
            "--history-dir",
            str(history_dir),
            "--output-dir",
            str(tmp_path / "output"),
            "--expected-case",
            "vllm",
            "--test",
            "test_framework",
            "--run-id",
            "42",
            "--run-attempt",
            "1",
            "--summary-file",
            str(summary_file),
            "--publish",
        ]
    )

    assert status == 0
    summary = summary_file.read_text(encoding="utf-8")
    assert summary.startswith("existing\n## E2E framework benchmark comparison")
    assert summary.endswith("\n")
    assert len(history.load_history(history_dir)) == 1

    (history_dir / "index" / "manifest.json").unlink()
    capsys.readouterr()
    assert history.main(["rebuild", "--history-dir", str(history_dir)]) == 0
    printed = json.loads(capsys.readouterr().out)
    assert printed["recordCount"] == 1
    assert (history_dir / "index" / "manifest.json").is_file()


def test_cli_requires_a_run_identity(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.delenv("GITHUB_RUN_ID", raising=False)
    monkeypatch.delenv("GITHUB_RUN_ATTEMPT", raising=False)

    with pytest.raises(SystemExit):
        history.main(
            [
                "aggregate",
                "--artifacts-dir",
                str(tmp_path),
                "--history-dir",
                str(tmp_path / "history"),
                "--output-dir",
                str(tmp_path / "output"),
                "--expected-case",
                "vllm",
            ]
        )


def test_aggregate_writes_comparison_artifact_and_readable_summary(
    tmp_path: Path,
) -> None:
    history_dir = tmp_path / "history"
    prior = _result(run_id="1", started=START, value=10)
    history.store_results(history_dir, [prior])
    artifacts = tmp_path / "artifacts"
    artifacts.mkdir()
    current = _result(run_id="2", started=START + timedelta(days=1), value=12)
    (artifacts / "current.json").write_text(json.dumps(current), encoding="utf-8")

    output = history.aggregate(
        artifacts_dir=artifacts,
        history_dir=history_dir,
        output_dir=tmp_path / "output",
        expected_cases=["vllm"],
        suite="framework-checkpoint-restore",
        test="test_framework",
        run_id="2",
        run_attempt=1,
        generated_at=START + timedelta(days=1),
        source=current["source"],
        publish=False,
    )

    assert output["published"] is False
    assert (tmp_path / "output" / "comparison.json").is_file()
    assert len(list((tmp_path / "output" / "current").glob("*.json"))) == 1
    summary = (tmp_path / "output" / "summary.md").read_text()
    assert "vllm — passed" in summary
    assert "Standard_LRS, class azurefile-csi, requested 64Gi, capacity 64Gi" in summary
    assert "source cached, restore cached" in summary
    assert "12.00 s" in summary
    assert "+20.0%" in summary
    assert "comparison-only" in summary
    assert len(history.load_history(history_dir)) == 1


def test_rebuild_restores_derived_files_from_raw_results(tmp_path: Path) -> None:
    history.store_results(tmp_path, [_result()])
    (tmp_path / "index" / "v1" / "2026-08.ndjson").unlink()
    (tmp_path / "index" / "manifest.json").unlink()

    manifest = history.rebuild_indexes(tmp_path)

    assert manifest["recordCount"] == 1
    assert (tmp_path / "index" / "v1" / "2026-08.ndjson").is_file()
    assert (tmp_path / "index" / "manifest.json").is_file()


def test_cli_rebuild_refuses_a_missing_or_empty_raw_tree(tmp_path: Path) -> None:
    with pytest.raises(SystemExit, match="nothing to rebuild"):
        history.main(["rebuild", "--history-dir", str(tmp_path / "missing")])

    empty = tmp_path / "empty"
    (empty / "results" / "v1").mkdir(parents=True)
    with pytest.raises(SystemExit, match="nothing to rebuild"):
        history.main(["rebuild", "--history-dir", str(empty)])

    assert not (tmp_path / "missing" / "index").exists()
    assert not (empty / "index").exists()


def test_summary_escapes_untrusted_text_and_rejects_unsafe_links() -> None:
    result = _result(case="bad|<script>")
    result["source"]["runUrl"] = "javascript:alert(1)"
    output = {
        "published": False,
        "collectionWarnings": [],
        "benchmarks": [{"result": result, "comparisons": []}],
    }

    summary = history.render_summary(output)

    assert "bad\\|&lt;script&gt;" in summary
    assert "javascript:" not in summary
    assert "Workflow: unavailable" in summary


def test_only_scheduled_main_history_job_has_write_permission() -> None:
    workflows = Path(__file__).resolve().parents[2] / ".github/workflows"
    frameworks = yaml.safe_load((workflows / "e2e-frameworks.yaml").read_text())
    history_workflow = yaml.safe_load((workflows / "e2e-frameworks-history.yaml").read_text())

    # e2e-pr.yaml calls the framework workflow on pull request code with read
    # access only, so no job there may ask for more.
    assert frameworks["permissions"] == {"contents": "read", "packages": "read"}
    for job in frameworks["jobs"].values():
        assert "write" not in (job.get("permissions") or {}).values()

    read_only = frameworks["jobs"]["benchmark-history-read-only"]
    publisher = history_workflow["jobs"]["publish"]
    # workflow_run runs from the default branch, never the pull request's code.
    assert history_workflow[True]["workflow_run"]["workflows"] == [frameworks["name"]]
    assert history_workflow["permissions"] == {}
    assert read_only["permissions"]["contents"] == "read"
    assert publisher["permissions"]["contents"] == "write"
    assert "github.event.workflow_run.event == 'schedule'" in publisher["if"]
    assert "github.event.workflow_run.head_branch == 'main'" in publisher["if"]
    assert "github.event.workflow_run.conclusion != 'cancelled'" in publisher["if"]
    assert publisher["concurrency"]["cancel-in-progress"] is False
    assert "!cancelled()" in read_only["if"]
    for job in (read_only, publisher):
        assert "always()" not in job["if"]

    def step(job: dict, uses: str) -> dict:
        return next(item for item in job["steps"] if uses in item.get("uses", ""))

    # A swallowed download failure would be published as fabricated
    # infrastructure_failed results; the job must fail instead.
    for job in (read_only, publisher):
        assert "continue-on-error" not in step(job, "download-artifact")
    download = step(publisher, "download-artifact")["with"]
    assert download["run-id"] == "${{ github.event.workflow_run.id }}"
    assert "${{ github.event.workflow_run.id }}" in download["pattern"]
    # Results are matched by run ID, which defaults to this run's own.
    assert publisher["env"]["SOURCE_RUN_ID"] == "${{ github.event.workflow_run.id }}"
    aggregate = next(item["run"] for item in publisher["steps"]
                     if "benchmark_history aggregate" in item.get("run", ""))
    for flag in ("--run-id \"${SOURCE_RUN_ID}\"", "--run-attempt \"${SOURCE_RUN_ATTEMPT}\"",
                 "--source-commit", "--source-ref", "--source-event"):
        assert flag in aggregate

    # Only the publisher pushes, so only it may keep the token in the history
    # checkout; the read-only job runs pull-request code after this step.
    fetch_action = "fetch-benchmark-history"
    assert step(publisher, fetch_action)["with"]["persist-credentials"] == "true"
    assert "persist-credentials" not in step(read_only, fetch_action)["with"]


def test_pages_workflow_waits_for_the_scheduled_run_history_commit() -> None:
    workflows = Path(__file__).resolve().parents[2] / ".github/workflows"
    pages = yaml.safe_load((workflows / "e2e-benchmark-pages.yaml").read_text())
    publisher = yaml.safe_load(
        (workflows / "e2e-frameworks-history.yaml").read_text()
    )["jobs"]["publish"]
    steps = pages["jobs"]["build"]["steps"]
    index = next(i for i, item in enumerate(steps) if "history commit" in item["name"])
    wait = steps[index]

    # Both workflows start from the same workflow_run event, so the build must
    # not read the history branch before the publisher's commit is on it.
    assert "fetch-benchmark-history" in steps[index + 1]["uses"]
    # The wait runs exactly when the publisher does. Otherwise it waits for a
    # commit that never comes, or skips one that does.
    for clause in (
        "github.event.workflow_run.event == 'schedule'",
        "github.event.workflow_run.head_branch == 'main'",
        "github.event.workflow_run.conclusion != 'cancelled'",
    ):
        assert clause in publisher["if"]
        assert clause in wait["if"]
    for name in ("SOURCE_RUN_ID", "SOURCE_RUN_ATTEMPT"):
        assert wait["env"][name] == publisher["env"][name]

    commit = next(
        item["run"] for item in publisher["steps"] if "commit --signoff" in item.get("run", "")
    )
    committed = re.search(r'--message "([^"]+)"', commit)
    awaited = re.search(r'subject="([^"]+)"', wait["run"])
    assert committed is not None and awaited is not None
    assert awaited.group(1) == committed.group(1)


@pytest.mark.parametrize(
    ("appears_on_check", "api_fails_first", "checks", "warned"),
    [
        pytest.param("1", "", 1, False, id="already there"),
        pytest.param("3", "", 3, False, id="lands during the wait"),
        pytest.param("2", "true", 2, False, id="one failed request"),
        pytest.param("", "", 30, True, id="never lands"),
    ],
)
def test_pages_history_wait_ends_on_the_run_commit_or_gives_up(
    tmp_path: Path, appears_on_check: str, api_fails_first: str, checks: int, warned: bool,
) -> None:
    workflows = Path(__file__).resolve().parents[2] / ".github/workflows"
    pages = yaml.safe_load((workflows / "e2e-benchmark-pages.yaml").read_text())
    wait = next(
        item for item in pages["jobs"]["build"]["steps"] if "history commit" in item["name"]
    )
    tools = tmp_path / "bin"
    tools.mkdir()
    calls = tmp_path / "calls"
    # The branch already holds another run, and a later attempt of this run
    # whose number starts with the same digit.
    (tools / "gh").write_text(
        """#!/usr/bin/env bash
count=$(( $(cat "${CALLS}" 2>/dev/null || echo 0) + 1 ))
echo "${count}" > "${CALLS}"
if [[ -n "${API_FAILS_FIRST}" && "${count}" -eq 1 ]]; then
  echo "HTTP 502" >&2
  exit 1
fi
commit() { printf '%s\n' "data(e2e): record benchmark run $1" "" "Signed-off-by: bot <bot@example.com>"; }
commit 41-1
commit 42-10
if [[ -n "${APPEARS_ON_CHECK}" && "${count}" -ge "${APPEARS_ON_CHECK}" ]]; then
  commit 42-1
fi
"""
    )
    (tools / "sleep").write_text("#!/usr/bin/env bash\nexit 0\n")
    for tool in tools.iterdir():
        tool.chmod(0o755)

    completed = subprocess.run(
        ["bash", "-c", wait["run"]],
        env=dict(
            os.environ,
            PATH=f"{tools}{os.pathsep}{os.environ['PATH']}",
            GITHUB_REPOSITORY="example/snapshot",
            SOURCE_RUN_ID="42",
            SOURCE_RUN_ATTEMPT="1",
            CALLS=str(calls),
            APPEARS_ON_CHECK=appears_on_check,
            API_FAILS_FIRST=api_fails_first,
        ),
        capture_output=True,
        text=True,
        check=False,
    )

    # Giving up still deploys: the site is rebuilt from what the branch holds.
    assert completed.returncode == 0, completed.stderr
    assert int(calls.read_text()) == checks
    assert ("::warning::" in completed.stdout) is warned


def _result(
    *,
    case: str = "vllm",
    run_id: str = "1",
    run_attempt: int = 1,
    started: datetime = START,
    value: float = 10,
    outcome: str = "passed",
    extra: dict | None = None,
) -> dict:
    finished = started + timedelta(seconds=value)
    result = {
        "schemaVersion": 1,
        "benchmarkVersion": 1,
        "identity": {
            "suite": "framework-checkpoint-restore",
            "case": case,
            "test": "test_framework",
            "runId": run_id,
            "runAttempt": run_attempt,
        },
        "outcome": outcome,
        "startedAt": _timestamp(started),
        "finishedAt": _timestamp(finished),
        "source": {
            "commit": "0123456789abcdef",
            "ref": "refs/heads/main",
            "event": "schedule",
            "runUrl": f"https://github.com/ai-dynamo/snapshot/actions/runs/{run_id}",
            "snapshotTag": "v0.0.0-test",
        },
        "environment": {
            "model": "Qwen/Qwen3-0.6B",
            "frameworkImage": "image@sha256:1",
            "storageClass": "azurefile-csi",
            "modelCacheMode": "shared-nfs",
            "datadogGpuMonitoringMode": "disable",
            "sourceGpus": [
                {
                    "model": "NVIDIA A100-SXM4-80GB",
                    "uuid": "GPU-source",
                    "driverVersion": "595.58.03",
                }
            ],
            "restoreGpus": [
                {
                    "model": "NVIDIA A100-SXM4-80GB",
                    "uuid": "GPU-restore",
                    "driverVersion": "595.58.03",
                }
            ],
            "storage": {
                "storageClass": "azurefile-csi",
                "type": "Standard_LRS",
                "provisioner": "file.csi.azure.com",
                "requestedSize": "64Gi",
                "capacity": "64Gi",
                "accessModes": ["ReadWriteMany"],
                "volumeMode": "Filesystem",
            },
            "imagePulls": {
                "source": {"cacheHit": True},
                "restore": {"cacheHit": True},
            },
        },
        "measurements": [
            {
                "name": "checkpoint.duration",
                "displayName": "Checkpoint",
                "unit": "seconds",
                "value": value,
                "status": "complete",
            }
        ],
        "events": [
            {
                "name": "test.started",
                "offsetSeconds": 0,
                "timestamp": _timestamp(started),
            }
        ],
        "error": None,
    }
    result.update(extra or {})
    return result


def _timestamp(value: datetime) -> str:
    return value.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _ndjson(path: Path) -> list[dict]:
    return [json.loads(line) for line in path.read_text().splitlines()]
