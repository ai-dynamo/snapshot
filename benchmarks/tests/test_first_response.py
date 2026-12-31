# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""First-response samples retain failure and precision information."""

import contextlib
import copy
import datetime
from dataclasses import replace
import io
import json
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from snapshot_benchmarks import cli, report, run, schema
from snapshot_benchmarks import first_response as first
from snapshot_benchmarks import first_response_analysis as analysis
from snapshot_benchmarks.engines import ModelSpec
from test_benchmarks import cluster, config


@pytest.fixture
def client_clock(monkeypatch):
    """Advance only on retry sleeps; scheduler delays cannot consume a budget."""
    clock = SimpleNamespace(now=0.0)
    monkeypatch.setattr("time.monotonic", lambda: clock.now)

    def sleep(seconds):
        clock.now += seconds

    monkeypatch.setattr("time.sleep", sleep)
    return clock


def sample(role="cold", seconds=10, outcome="passed"):
    return dict(
        role=role,
        outcome=outcome,
        pod_created_at="2026-12-07T12:00:00+00:00",
        scheduled_at="2026-12-07T12:00:02+00:00",
        container_started_at="2026-12-07T12:00:04+00:00",
        pod_ready_at="2026-12-07T12:00:09+00:00",
        application_ready_ns=1796644808 * 10**9,
        image_id="runtime://sha256:fake",
        gpu="test-gpu",
        driver="test-driver",
        image_cache_hit=True,
        gpu_count="1",
        node="fake-node",
        cache_control=dict(success=True, node_page_cache_dropped=True),
        attempts=[
            dict(
                outcome=outcome,
                completed_at_ns=(1796644800 + seconds) * 10**9,
                duration_seconds=0.125,
            )
        ],
    )


def result(samples):
    return schema.RunResult(
        schema_version=2,
        run_id="sample",
        timestamp_utc="2026-12-07T12:00:00Z",
        mode="both",
        outcome="failed",
        environment=schema.BenchmarkEnvironment(),
        engine=schema.BenchmarkEngine(),
        model=schema.ModelInfo("test", "test/model"),
        first_responses=samples,
        first_response_controls=dict(
            model="test/model",
            engine_args={},
            gpu_count=1,
            model_cache={},
            compile_cache={},
            model_inventory=dict(
                success=True,
                files=[dict(file="fake.safetensors", bytes=1)],
                resolved_model_path="/hf-cache/fake/snapshots/fake-revision",
            ),
            prompt=first.PROMPT,
            prefix_cache_disabled=True,
            detailed_timing=False,
            framework_environment={"BENCHMARK_DETAILED_TIMING": "0"},
            runtime_overrides={},
            code_revision="fake-commit",
        ),
    ).to_json_dict()


def test_durations_separate_boundaries_and_request_clock():
    assert analysis.durations(sample()) == dict(
        scheduling_seconds=2,
        scheduled_to_container_seconds=2,
        container_to_pod_ready_seconds=5,
        container_to_application_ready_seconds=4,
        pod_to_first_response_seconds=10,
        successful_request_seconds=0.125,
    )


@pytest.mark.parametrize("outcome", ["failed", "timed_out", "running"])
def test_failed_samples_never_supply_a_first_response(outcome):
    item = sample(outcome=outcome)
    # Even a stale success attempt must not override a failed sample outcome.
    item["attempts"][0]["outcome"] = "passed"
    assert analysis.durations(item)["pod_to_first_response_seconds"] is None
    assert analysis.summarize([item])["median_seconds"] is None


def test_missing_and_reversed_observations_are_missing():
    assert analysis.durations({})["pod_to_first_response_seconds"] is None
    item = sample(seconds=-1)
    item["scheduled_at"] = "2026-12-07T11:59:00+00:00"
    item["application_ready_ns"] = 1  # Source event retained in a restored rootfs.
    measured = analysis.durations(item)
    assert measured["scheduling_seconds"] is None
    assert measured["container_to_application_ready_seconds"] is None
    assert measured["pod_to_first_response_seconds"] is None


def test_medians_and_counts_preserve_failed_samples_in_report():
    samples = [
        sample(seconds=10),
        sample(seconds=20),
        sample(outcome="timed_out"),
        sample("restore", 2),
        sample("restore", 4),
    ]
    record = json.loads(json.dumps(result(samples)))
    assert len(record["first_responses"]) == 5
    text = report.render([record])
    assert "2/2/3 | 15.000 | 2/2/2 | 3.000 | 5.000 | matched controls" in text
    assert "non-streaming" in text
    assert "second precision" in text


@pytest.mark.parametrize(
    "field,value", [("image_id", "other"), ("gpu", None), ("driver", "other")]
)
def test_rejects_unknown_and_mismatched_runtime(field, value):
    record = result([sample(), sample("restore", 2)])
    record["first_responses"][1][field] = value
    assert any(field in error for error in analysis.comparison_errors(record))
    assert "| 5.000 |" not in report.render([record])


def test_repeated_runs_group_and_reject_changed_cache_controls():
    record = result([sample(), sample("restore", 2)])
    second = copy.deepcopy(record)
    second["first_responses"][0] = sample(seconds=20)
    text = report.render([record, second])
    assert "test | 2 | 2/2/2 | 15.000" in text
    second["first_response_controls"]["model_cache"] = {"page_cache_evicted": False}
    text = report.render([record, second])
    assert "test | 2 |" not in text
    second["first_response_controls"]["prefix_cache_disabled"] = False
    assert "prefix cache policy" in report.render([second])


def test_timeout_before_container_starts_is_serialized(tmp_path):
    samples = []
    with patch.object(
        first.lifecycle,
        "wait_for_container_running",
        side_effect=TimeoutError("pending"),
    ):
        with pytest.raises(TimeoutError):
            first.observe(
                SimpleNamespace(workload_namespace="ns"),
                "pod",
                "cold",
                samples,
                tmp_path,
                container_name="main", timeout=1,
            )
    packet = json.loads((tmp_path / "first-response.json").read_text())
    assert packet["outcome"] == "timed_out"
    assert packet["attempts"] == []
    assert analysis.summarize(samples) == dict(
        samples=1, passed=0, measured=0, median_seconds=None
    )


@pytest.mark.parametrize(
    "body,expected", [({"text": "Paris"}, "passed"), ({"text": "wrong"}, "failed")]
)
def test_client_validates_response_and_records_request_duration(client_clock, body, expected):
    output = io.StringIO()
    with patch(
        "urllib.request.urlopen", return_value=io.BytesIO(json.dumps(body).encode())
    ), contextlib.redirect_stdout(output):
        exec(first.CLIENT, {"BUDGET": 1, "PROMPT": first.PROMPT, "ROLE": "cold"})
    packet = json.loads(output.getvalue().removeprefix("BENCHMARK_JSON "))
    assert packet["outcome"] == expected
    assert len(packet["attempts"]) == 1
    assert packet["attempts"][0]["duration_seconds"] >= 0


def test_client_timeout_preserves_attempts(client_clock):
    output = io.StringIO()
    with patch(
        "urllib.request.urlopen", side_effect=TimeoutError("request")
    ), contextlib.redirect_stdout(output):
        exec(first.CLIENT, {"BUDGET": 1, "PROMPT": first.PROMPT, "ROLE": "cold"})
    packet = json.loads(output.getvalue().removeprefix("BENCHMARK_JSON "))
    assert packet["outcome"] == "timed_out"
    assert len(packet["attempts"]) == 4
    assert all(attempt["error"] == "TimeoutError" for attempt in packet["attempts"])
    assert client_clock.now == 1


@pytest.mark.parametrize(
    "outcome,error_type", [("timed_out", TimeoutError), ("failed", AssertionError)]
)
def test_remote_failure_preserves_outcome_and_attempts(tmp_path, outcome, error_type):
    stamp = datetime.datetime.fromisoformat("2026-12-07T12:00:00+00:00")
    container = SimpleNamespace(
        name="inference", image="test", resources=SimpleNamespace(limits={})
    )
    status = SimpleNamespace(
        name="inference", image_id="test", state=SimpleNamespace(running=None)
    )
    pod = SimpleNamespace(
        metadata=SimpleNamespace(creation_timestamp=stamp, uid="test"),
        spec=SimpleNamespace(containers=[container], node_name="test"),
        status=SimpleNamespace(container_statuses=[status]),
    )
    packet = dict(outcome=outcome, attempts=[dict(outcome="failed", error="URLError")])
    samples = []
    with (
        patch.object(first.lifecycle, "wait_for_container_running", return_value=pod) as running,
        patch.object(first.measurement, "remote_json", return_value=packet) as remote,
        patch.object(first.k8s, "read_pod", return_value=pod),
        patch.object(first.lifecycle, "pod_condition", return_value=None),
        patch.object(first.k8s, "list_events", return_value=[]),
        patch.object(
            first.metadata,
            "collect_gpu_identity",
            return_value=SimpleNamespace(gpu_product="test", gpu_driver_version="test"),
        ),
        pytest.raises(error_type),
    ):
        first.observe(
            SimpleNamespace(workload_namespace="ns"),
            "pod",
            "cold",
            samples,
            tmp_path,
            container_name="inference", timeout=1,
        )
    running.assert_called_once_with("ns", "pod", "inference", timeout=1)
    assert remote.call_args.kwargs["container"] == "inference"
    saved = json.loads((tmp_path / "first-response.json").read_text())
    assert saved["outcome"] == outcome
    assert saved["attempts"] == packet["attempts"]
    assert analysis.summarize(samples)["measured"] == 0


def test_runner_observes_cold_response_before_checkpoint_readiness(tmp_path):
    with cluster() as mocks:

        def observe(cfg, pod, role, samples, folder, *, container_name, timeout):
            if role == "cold":
                # The source cannot become checkpoint-ready until its cold
                # listener has served this request and closed.
                assert mocks["_wait_for_pod_condition"].call_count == 0
            samples.append(sample(role))

        with patch.object(first, "observe", side_effect=observe):
            record = run.run_benchmark(
                replace(config(), first_response=True, restore_count=2),
                cli.ENGINES["vllm"],
                ModelSpec("Test", "/hf-cache/test"),
                image="test",
                evidence_dir=tmp_path,
                run_id="responses",
                timeout=37,
                progress=lambda _: None,
            )
        assert [s["role"] for s in record.first_responses] == [
            "cold",
            "restore",
            "restore",
        ]
        assert record.outcome == "passed"
        manifests = [call.args[0] for call in mocks["k8s.create_pod"].call_args_list]
        container = manifests[0]["spec"]["containers"][0]
        env = {entry["name"]: entry["value"] for entry in container["env"] if "value" in entry}
        assert env["SNAPSHOT_BENCHMARK_FIRST_RESPONSE_TIMEOUT"] == "37"
        for manifest in manifests[1:]:
            helper = next(
                c
                for c in manifest["spec"]["initContainers"]
                if c["name"] == "drop-page-cache"
            )
            assert helper["securityContext"]["privileged"]
            assert "restore-cache-control.json" in helper["command"][2]


def test_runner_retains_timed_out_source_in_report_input(tmp_path):
    def observe(cfg, pod, role, samples, folder, *, container_name, timeout):
        samples.append(dict(role=role, outcome="timed_out", attempts=[]))
        raise TimeoutError("source did not serve")

    with cluster(), patch.object(first, "observe", side_effect=observe):
        with pytest.raises(TimeoutError):
            run.run_benchmark(
                replace(config(), first_response=True),
                cli.ENGINES["vllm"],
                ModelSpec("Test", "/hf-cache/test"),
                image="test",
                evidence_dir=tmp_path,
                run_id="timeout",
                progress=lambda _: None,
            )
    files = list(tmp_path.glob("*.json"))
    assert len(files) == 1
    record = json.loads(files[0].read_text())
    assert record["outcome"] == "timed_out"
    samples = record["first_responses"]
    assert samples[0]["outcome"] == "timed_out"
    assert samples[0]["attempts"] == []
    assert analysis.summarize(samples) == {
        "samples": 1,
        "passed": 0,
        "measured": 0,
        "median_seconds": None,
    }


def test_cli_repeats_sequentially_and_retains_failed_runs(tmp_path):
    args = cli.build_parser().parse_args(
        [
            "run",
            "--context",
            "test",
            "--node",
            "fake-node",
            "--image",
            "fake-image",
            "--model",
            "test/model",
            "--model-pvc",
            "model-cache",
            "--work-pvc",
            "work",
            "--first-response",
            "--repetitions",
            "3",
            "--output-dir",
            str(tmp_path),
        ]
    )
    with patch.object(
        cli, "_run_one", side_effect=[TimeoutError("failed sample"), None, None]
    ) as once:
        assert cli.cmd_run(args) == 1
        assert once.call_count == 3
    args.keep = True
    with pytest.raises(ValueError, match="cannot retain"):
        cli.cmd_run(args)


def test_comparison_rejects_missing_cache_observations():
    record = result([sample(), sample("restore", 2)])
    record["first_responses"][1]["cache_control"] = None
    assert "node page-cache eviction is missing" in analysis.comparison_errors(record)
    record["first_responses"][1]["image_cache_hit"] = False
    assert any("image_cache_hit" in error for error in analysis.comparison_errors(record))


def test_metadata_failure_invalidates_successful_http_sample(tmp_path):
    samples = []
    error = RuntimeError("Pod metadata unavailable")
    packet = sample()
    packet["durations"] = analysis.durations(packet)
    with (
        patch.object(first.lifecycle, "wait_for_container_running"),
        patch.object(first.measurement, "remote_json", return_value=packet),
        patch.object(first.k8s, "read_pod", side_effect=error),
        pytest.raises(RuntimeError) as caught,
    ):
        first.observe(
            SimpleNamespace(workload_namespace="ns"), "pod", "cold", samples,
            tmp_path, container_name="main", timeout=1,
        )
    assert caught.value is error
    saved = json.loads((tmp_path / "first-response.json").read_text())
    assert saved["outcome"] == "failed"
    assert saved["attempts"][0]["outcome"] == "passed"
    assert "durations" not in saved
    assert analysis.summarize(samples)["measured"] == 0


@pytest.mark.parametrize("error", [TimeoutError("pending"), RuntimeError("collection")])
def test_evidence_write_failure_preserves_collection_error(tmp_path, error):
    samples = []
    with (
        patch.object(first.lifecycle, "wait_for_container_running", side_effect=error),
        patch.object(first.measurement, "save", side_effect=OSError("disk full")),
        pytest.raises(type(error)) as caught,
    ):
        first.observe(
            SimpleNamespace(workload_namespace="ns"), "pod", "cold", samples,
            tmp_path, container_name="main", timeout=1,
        )
    assert caught.value is error
    assert "disk full" in samples[0]["evidence_error"]
    assert any("disk full" in note for note in error.__notes__)
    expected = "timed_out" if isinstance(error, TimeoutError) else "failed"
    assert samples[0]["outcome"] == expected


def test_evidence_write_failure_invalidates_otherwise_successful_sample(tmp_path):
    samples = []
    with (
        patch.object(first.lifecycle, "wait_for_container_running"),
        patch.object(first.measurement, "remote_json", return_value=sample()),
        patch.object(first, "_pod_metadata", return_value={}),
        patch.object(first.measurement, "save", side_effect=OSError("disk full")),
        pytest.raises(OSError, match="disk full"),
    ):
        first.observe(
            SimpleNamespace(workload_namespace="ns"), "pod", "cold", samples,
            tmp_path, container_name="main", timeout=1,
        )
    assert samples[0]["outcome"] == "failed"
    assert samples[0]["attempts"][0]["outcome"] == "passed"
    assert analysis.summarize(samples)["measured"] == 0


def test_repeated_runs_reject_runtime_difference_between_matched_pairs():
    first_run = result([sample(), sample("restore", 2)])
    second_run = copy.deepcopy(first_run)
    for item in second_run["first_responses"]:
        item["image_id"] = "runtime://sha256:other"
    assert analysis.comparison_errors(second_run) == []
    summary = analysis.summarize_group([first_run, second_run])
    assert summary["ratio"] is None
    assert "mismatched image_id across runs" in summary["errors"]


@pytest.mark.parametrize("role", ["cold", "restore"])
def test_observer_gates_restore_exec_without_delaying_cold_client(tmp_path, role):
    calls = []
    with (
        patch.object(
            first.lifecycle, "wait_for_restored_condition",
            side_effect=lambda *args, **kwargs: calls.append("restored"),
        ) as restored,
        patch.object(first.lifecycle, "wait_for_container_running"),
        patch.object(
            first.measurement, "remote_json",
            side_effect=lambda *args, **kwargs: calls.append("exec") or sample(role),
        ),
        patch.object(first, "_pod_metadata", return_value={}),
    ):
        first.observe(config(), "pod", role, [], tmp_path, container_name="main", timeout=7)
    assert calls == (["restored", "exec"] if role == "restore" else ["exec"])
    if role == "restore":
        restored.assert_called_once_with(
            "workloads", "pod", "True", "RestoreSucceeded", timeout=7,
        )


def test_restore_failure_retains_sample_without_exec(tmp_path):
    samples = []
    with (
        patch.object(
            first.lifecycle, "wait_for_restored_condition",
            side_effect=TimeoutError("restore did not complete"),
        ),
        patch.object(first.lifecycle, "wait_for_container_running") as running,
        patch.object(first.measurement, "remote_json") as remote,
        patch.object(first, "_pod_metadata") as metadata,
        pytest.raises(TimeoutError),
    ):
        first.observe(config(), "pod", "restore", samples, tmp_path, container_name="main", timeout=1)
    running.assert_not_called()
    remote.assert_not_called()
    metadata.assert_not_called()
    assert samples[0]["outcome"] == "timed_out"
    assert json.loads((tmp_path / "first-response.json").read_text()) == samples[0]


@pytest.mark.parametrize("field", ["application_ready", "cache_control"])
def test_client_metadata_error_retains_http_attempts(client_clock, field):
    output = io.StringIO()

    def read_file(path):
        if path.name == "serving-events.jsonl":
            assert str(path.parent) == "/test-control-dir"
            return "invalid JSON" if field == "application_ready" else '{"wall_ns":1}'
        return "invalid JSON" if field == "cache_control" else '{"success":true}'

    with (
        patch("urllib.request.urlopen", return_value=io.BytesIO(b'{"text":"Paris"}')),
        patch.dict("os.environ", SNAPSHOT_CONTROL_DIR="/test-control-dir"),
        patch("pathlib.Path.exists", return_value=True),
        patch("pathlib.Path.read_text", autospec=True, side_effect=read_file),
        contextlib.redirect_stdout(output),
    ):
        exec(first.CLIENT, {"BUDGET": 1, "PROMPT": first.PROMPT, "ROLE": "cold"})
    packet = json.loads(output.getvalue().removeprefix("BENCHMARK_JSON "))
    assert packet["attempts"][0]["outcome"] == "passed"
    assert set(packet["collection_errors"]) == {field}


def test_client_collection_error_invalidates_sample_but_keeps_attempts(tmp_path):
    samples = []
    packet = sample()
    packet["collection_errors"] = {"cache_control": "truncated JSON"}
    with (
        patch.object(first.lifecycle, "wait_for_container_running"),
        patch.object(first.measurement, "remote_json", return_value=packet),
        patch.object(first, "_pod_metadata", return_value={}),
        pytest.raises(RuntimeError, match="Client metadata collection failed"),
    ):
        first.observe(config(), "pod", "cold", samples, tmp_path, container_name="main", timeout=1)
    saved = json.loads((tmp_path / "first-response.json").read_text())
    assert saved["attempts"][0]["outcome"] == "passed"
    assert saved["outcome"] == "failed"
    assert analysis.summarize(samples)["measured"] == 0


@pytest.mark.parametrize("enabled", [False, True])
def test_instrumentation_mode_is_recorded_from_config_and_manifest(tmp_path, enabled):
    with cluster(), patch.object(first, "observe"):
        record = run.run_benchmark(
            replace(config(), first_response=True, detailed_timing=enabled),
            cli.ENGINES["vllm"], ModelSpec("Test", "/hf-cache/test"),
            image="test", evidence_dir=tmp_path, run_id="instrumentation",
            progress=lambda _: None,
        )
    controls = record.first_response_controls
    assert controls["detailed_timing"] is enabled
    assert controls["framework_environment"]["BENCHMARK_DETAILED_TIMING"] == (
        "1" if enabled else "0"
    )


def test_reports_separate_instrumentation_modes_and_unknown_mode():
    basic = result([sample(), sample("restore", 2)])
    detailed = copy.deepcopy(basic)
    detailed["first_response_controls"]["detailed_timing"] = True
    detailed["first_response_controls"]["framework_environment"]["BENCHMARK_DETAILED_TIMING"] = "1"
    assert "test | 2 |" in report.render([basic, copy.deepcopy(basic)])
    assert "test | 2 |" not in report.render([basic, detailed])
    unknown = copy.deepcopy(basic)
    del unknown["first_response_controls"]["detailed_timing"]
    assert "test | 2 |" not in report.render([basic, unknown])
    assert "missing or invalid detailed_timing" in report.render([unknown])
    assert analysis.summarize_group([unknown])["ratio"] is None


def test_grouping_uses_stable_file_identity_and_preserves_raw_residency():
    record = result([sample(), sample("restore", 2)])
    files = [
        dict(file="part-1.safetensors", bytes=10, total_pages=3,
             resident_pages_after_node_drop=2, resident_pages_after=0),
        dict(file="part-2.safetensors", bytes=20, total_pages=5,
             resident_pages_after_node_drop=0, resident_pages_after=0),
    ]
    record["first_response_controls"]["model_inventory"]["files"] = files
    second = copy.deepcopy(record)
    repeated_files = second["first_response_controls"]["model_inventory"]["files"]
    repeated_files[0]["resident_pages_after_node_drop"] = 0
    repeated_files.reverse()
    second["first_responses"][0] = sample(seconds=20)
    original = copy.deepcopy([record, second])
    text = report.render([record, second])
    assert "test | 2 | 2/2/2 | 15.000" in text
    assert [record, second] == original
    assert files[0]["resident_pages_after_node_drop"] == 2


@pytest.mark.parametrize("field,value", [("file", "different.safetensors"), ("bytes", 2)])
def test_different_model_files_still_separate_groups(field, value):
    record = result([sample(), sample("restore", 2)])
    second = copy.deepcopy(record)
    second["first_response_controls"]["model_inventory"]["files"][0][field] = value
    assert "test | 2 |" not in report.render([record, second])


def test_effective_runtime_overrides_control_grouping(tmp_path):
    records = []

    def observe(cfg, pod, role, samples, folder, *, container_name, timeout):
        samples.append(sample(role))

    for index, threads in enumerate(("1", "1", "8")):
        with cluster() as mocks, patch.object(first, "observe", side_effect=observe):
            measured, token = mocks["measurement.source_measurement"].return_value
            measured["page_cache"] = result([])["first_response_controls"]["model_inventory"]
            record = run.run_benchmark(
                replace(config(), first_response=True), cli.ENGINES["vllm"],
                ModelSpec(
                    "Test", "/hf-cache/test", engine_args={"enable_prefix_caching": False},
                    env={"OMP_NUM_THREADS": threads, "BENCHMARK_DETAILED_TIMING": "1"},
                ),
                image="test", evidence_dir=tmp_path, run_id=f"runtime-{index}",
                progress=lambda _: None,
            )
        environment = record.first_response_controls["framework_environment"]
        assert environment["OMP_NUM_THREADS"] == threads
        # The harness overwrites this requested value: record what actually runs.
        assert environment["BENCHMARK_DETAILED_TIMING"] == "0"
        assert record.first_response_controls["runtime_overrides"] == {
            "OMP_NUM_THREADS": threads, "BENCHMARK_DETAILED_TIMING": "0",
        }
        records.append(record.to_json_dict())
    assert "Test | 2 |" in report.render(records[:2])
    text = report.render(records)
    assert "Test | 3 |" not in text
    assert "Test | 2 |" in text
    assert "Test | 1 |" in text
    assert text.count("matched controls") == 2


@pytest.mark.parametrize("engine", sorted(cli.ENGINES))
def test_first_response_rejects_untracked_overrides_before_creating_workloads(tmp_path, engine):
    secret = "obviously-fake-test-value"
    with cluster() as mocks:
        with pytest.raises(ValueError, match="Unsupported model environment overrides") as caught:
            run.run_benchmark(
                replace(config(), first_response=True), cli.ENGINES[engine],
                ModelSpec("Test", "/hf-cache/test", env={"CUSTOM_API_TOKEN": secret}),
                image="test", evidence_dir=tmp_path, run_id="untracked-env",
                progress=lambda _: None,
            )
        mocks["k8s.create_pod"].assert_not_called()
        mocks["api"].create_namespaced_config_map.assert_not_called()
    assert secret not in str(caught.value)
    assert all(secret not in path.read_text() for path in tmp_path.rglob("*.json"))


def test_regular_benchmark_still_accepts_other_environment_overrides():
    engine = cli.ENGINES["vllm"]
    model = ModelSpec("Test", "/hf-cache/test", env={"CUSTOM_RUNTIME_SETTING": "test"})
    manifest = engine.build_source_pod(
        name="source", namespace="workloads", image="test", model=model,
    )
    manifest = run.instrument_pod(manifest, config(), engine, model, "runtime")
    main = next(c for c in manifest["spec"]["containers"] if c["name"] == "main")
    assert {entry["name"]: entry.get("value") for entry in main["env"]}[
        "CUSTOM_RUNTIME_SETTING"
    ] == "test"


def test_records_without_override_coverage_cannot_supply_a_ratio():
    record = result([sample(), sample("restore", 2)])
    del record["first_response_controls"]["runtime_overrides"]
    assert "missing runtime_overrides" in analysis.comparison_errors(record)
    assert analysis.summarize_group([record])["ratio"] is None
    assert "1/1/1 | 10.000" in report.render([record])
