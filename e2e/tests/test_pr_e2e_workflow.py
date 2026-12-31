# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import ast
import json
import os
from pathlib import Path
import shlex
import subprocess
import sys

import pytest
import yaml


ROOT = Path(__file__).resolve().parents[2]
WORKFLOW = ROOT / ".github" / "workflows" / "e2e-pr.yaml"
GPU_SUITES = ("gpu", "frameworks")


@pytest.fixture(scope="module")
def jobs() -> dict:
    return yaml.safe_load(WORKFLOW.read_text())["jobs"]


def step(job: dict, name: str) -> dict:
    matches = [s for s in job["steps"] if s.get("name") == name]
    assert len(matches) == 1, f"expected one step named {name!r}"
    return matches[0]


def _run_change_filter(changed_files: list[str], tmp_path: Path) -> str:
    output_file = tmp_path / "github_output.txt"
    result = subprocess.run(
        [sys.executable, str(ROOT / "hack" / "e2e-change-filter.py")],
        env={
            **os.environ,
            "CHANGED_FILES_JSON": json.dumps(changed_files),
            "GITHUB_OUTPUT": str(output_file),
        },
        capture_output=True,
        text=True,
        check=True,
    )
    assert result.returncode == 0
    lines = dict(line.split("=", 1) for line in output_file.read_text().splitlines() if "=" in line)
    return lines["e2e"]


def test_ci_helper_changes_trigger_e2e(jobs, tmp_path):
    filter_step = step(jobs["changes"], "Filter paths")
    assert filter_step["with"]["list-files"] == "json"
    classify_step = step(jobs["changes"], "Classify changed files")
    assert jobs["changes"]["outputs"]["e2e"] == f"${{{{ steps.{classify_step['id']}.outputs.e2e }}}}"
    assert "hack/e2e-change-filter.py" in classify_step["run"]
    for helper in ("hack/ci-build-image.sh", "hack/ci-prepare-cpu-e2e.sh"):
        assert _run_change_filter([helper], tmp_path) == "true"


@pytest.mark.parametrize(
    "paths",
    [
        ["README.md"],
        ["CODE_OF_CONDUCT.md", "AGENTS.md"],
        ["docs/using-snapshot/supported-frameworks/vllm.md", "docs/images/diagram.png"],
        ["LICENSE", ".github/CODEOWNERS", ".coderabbit.yaml", ".github/ISSUE_TEMPLATE/bug.yml"],
        ["CONTRIBUTING.md", ".agents/skills/snep/SKILL.md", "hack/.notableofcontents"],
        ["docs/operate/upgrade.md", "changelog.d/unreleased/Fixed-20261222-150000.yaml"],
        [".changie.yaml", "changelog.d/README.md"],
    ],
)
def test_non_code_only_changes_skip_e2e(paths, tmp_path):
    assert _run_change_filter(paths, tmp_path) == "false"


@pytest.mark.parametrize(
    "paths",
    [
        ["docs/using-snapshot/vllm/app.py"],
        ["docs/using-snapshot/vllm/capture/model.yaml"],
        ["README.md", "docs/using-snapshot/vllm/app.py"],
        ["agent/cmd/agent/main.go"],
        ["charts/snapshot/values.yaml"],
        ["charts/snapshot/README.md"],
        ["e2e/fixtures/note.md"],
        [".github/workflows/ci.yml"],
        [".github/ISSUE_TEMPLATE/helper.py"],
        ["changelog.d/unreleased/helper.py"],
        ["Makefile"],
        ["go.mod"],
        ["some/unknown.ext"],
        ["agent/payload.md "],
        [],
    ],
)
def test_code_manifest_fixture_or_unknown_changes_trigger_e2e(paths, tmp_path):
    assert _run_change_filter(paths, tmp_path) == "true"


def test_gpu_suites_wait_for_the_verified_candidate_and_make_check(jobs):
    for suite in GPU_SUITES:
        assert {"candidate", "check"} <= set(jobs[suite]["needs"])
    assert step(jobs["check"], "Run make check")["run"] == "make check"


def test_gpu_suites_check_the_running_images_against_the_candidate(jobs):
    verify = step(jobs["candidate"], "Tag this attempt's images and check their digests")
    assert jobs["candidate"]["outputs"]["digests"] == f"${{{{ steps.{verify['id']}.outputs.digests }}}}"
    assert 'echo "digests=${record}" >> "${GITHUB_OUTPUT}"' in verify["run"]
    for suite in GPU_SUITES:
        assert jobs[suite]["with"]["image_digests"] == "${{ needs.candidate.outputs.digests }}"
        called = yaml.safe_load((ROOT / jobs[suite]["uses"]).read_text())
        assert "image_digests" in called[True]["workflow_call"]["inputs"]
        env = called["jobs"]["e2e"]["env"]
        assert env["SNAPSHOT_E2E_IMAGE_DIGESTS"] == "${{ inputs.image_digests || '' }}"


def test_cpu_suite_installs_the_candidate_and_the_operator_with_test_hooks(jobs):
    cpu = jobs["cpu"]
    assert set(cpu["needs"]) == {"candidate", "operator_test_hooks"}
    publish = step(jobs["operator_test_hooks"], "Publish image")
    assert publish["with"]["overwrite"] is True
    # As long as hack/prune-ghcr.py keeps the candidate images.
    assert publish["with"]["retention-days"] == 7
    assert cpu["with"] == {
        "snapshot_tag": "${{ needs.candidate.outputs.tag }}",
        "image_digests": "${{ needs.candidate.outputs.digests }}",
        "operator_artifact": publish["with"]["name"],
    }
    build = step(jobs["operator_test_hooks"], "Build image")["with"]
    assert "--build-arg GO_BUILD_TAGS=snapshot_e2e" in build["build_args"]
    assert build["push"] == "false"

    called = yaml.safe_load((ROOT / cpu["uses"]).read_text())
    assert set(cpu["with"]) <= set(called[True]["workflow_call"]["inputs"])
    # The name the CPU job installs the operator under.
    assert called["env"]["IMAGE_REGISTRY"] == build["registry"]
    assert called["env"]["IMAGE_TAG"] == build["tags"]
    job = called["jobs"]["cpu-e2e"]
    # Every step that builds or pushes an image is for a manual run only.
    for name in (
        "Create the image registry",
        "Set up Docker Buildx",
        "Log in to GHCR",
        "Build images and create k3d cluster",
        "Verify the bundled tar on an older placeholder",
    ):
        assert step(job, name)["if"] == "${{ !inputs.snapshot_tag }}"
    install = step(job, "Install Snapshot")["run"]
    assert "jq -c 'del(.operator)'" in install


def test_the_restore_bundle_check_does_not_delay_the_candidate(jobs):
    bundle = jobs["agent_bundle"]
    assert bundle["needs"] == "changes"
    check = step(bundle, "Verify the bundled tar on an older placeholder")
    assert "hack/verify-bundle-glibc.sh" in check["run"]
    assert "Verify the bundled tar on an older placeholder" not in [
        s.get("name") for s in jobs["images"]["steps"]
    ]
    # A bundle that fails the check stops the run before the GPU runners.
    for suite in GPU_SUITES:
        assert "agent_bundle" in jobs[suite]["needs"]


def test_cpu_store_job_installs_the_verified_candidate(jobs):
    job = jobs["cpu_stores"]
    assert job["needs"] == "candidate"
    assert job["with"] == {
        "snapshot_tag": "${{ needs.candidate.outputs.tag }}",
        "image_digests": "${{ needs.candidate.outputs.digests }}",
    }
    env = yaml.safe_load((ROOT / job["uses"]).read_text())["jobs"]["stores"]["env"]
    assert env["SNAPSHOT_E2E_SNAPSHOT_TAG"] == "${{ inputs.snapshot_tag }}"
    assert env["SNAPSHOT_E2E_IMAGE_DIGESTS"] == "${{ inputs.image_digests || '' }}"
    for suite in GPU_SUITES:
        assert "cpu_stores" in jobs[suite]["needs"]


def test_candidate_checks_every_built_image(jobs):
    images = jobs["images"]["strategy"]["matrix"]["image"]
    script = step(jobs["candidate"], "Tag this attempt's images and check their digests")["run"]
    assert f"for image in {' '.join(images)}; do" in script
    record = step(jobs["images"], "Record digest")
    assert record["env"]["DIGEST"] == "${{ steps.build.outputs.digest }}"


def test_a_rerun_replaces_the_recorded_digests(jobs):
    # Artifacts outlive an attempt, and an upload under an existing name fails.
    publish = step(jobs["images"], "Publish digest")
    assert publish["with"]["overwrite"] is True


def test_pod_group_job_uses_the_same_cpu_install_and_requires_group_tests(jobs):
    single = jobs["cpu"]
    group = jobs["cpu_pod_groups"]
    assert group["needs"] == single["needs"]
    assert group["uses"] == single["uses"]
    assert group["with"] == {**single["with"], "pod_groups": True}
    called = yaml.safe_load((ROOT / group["uses"]).read_text())
    job = called["jobs"]["cpu-e2e"]
    suite = step(job, "Run two-node CPU checkpoint/restore and coordinator authentication tests")
    assert suite["if"] == "${{ inputs.pod_groups }}"
    assert set(suite["env"]["SNAPSHOT_E2E_REQUIRED_TESTS"].split(",")) == {
        "test_pod_group_restores_on_swapped_nodes",
        "test_pod_group_coordinator_tokens",
        "test_pod_group_tcp",
        "test_only_selected_nodes_hold_a_node_cache_copy",
        "test_fills_on_two_nodes_stay_within_the_store_limit",
        "test_a_failed_fill_releases_the_slot_before_retry",
        "test_a_copy_in_use_is_removed_only_after_its_restore_ends",
        "test_a_copy_reselected_while_removing_is_removed_and_filled_again",
    }
    assert suite["env"]["SNAPSHOT_E2E_PAUSE_CRIU"] == "true"
    assert "-m pod_group" in suite["run"]
    assert " -n " not in suite["run"]
    assert step(job, "Run CPU checkpoint/restore tests")["if"] == "${{ !inputs.pod_groups }}"


def test_pr_e2e_requires_every_other_job(jobs):
    # A job left out here could fail without failing the required check.
    aggregator = jobs["pr-e2e"]
    others = set(jobs) - {"pr-e2e"}
    assert set(aggregator["needs"]) == others
    assert aggregator["if"] == "${{ always() }}"
    script = step(aggregator, "Require every needed suite to pass")["run"]
    for job in others - {"changes"}:
        selector = f".{job}" if job.isidentifier() else f'.["{job}"]'
        assert selector in script, f"PR E2E does not check {job}"


@pytest.mark.parametrize("failed_phase", ["", "not serial", "serial"])
def test_native_parallel_and_serial_phases_preserve_failures(tmp_path, failed_phase):
    workflow = yaml.safe_load((ROOT / ".github/workflows/e2e.yaml").read_text())
    native = workflow["jobs"]["e2e"]
    script = step(native, "Run snapshot and SnapshotJob lifecycle tests")["run"]
    # Run the actual workflow script with pytest replaced by a recorder. A
    # failing parallel phase must still run serial cases and fail the step.
    uv = tmp_path / "uv"
    uv.write_text(
        f"#!{sys.executable}\n"
        "import json, os, sys\n"
        "with open(os.environ['CALL_LOG'], 'a') as f:\n"
        "    f.write(json.dumps(sys.argv[1:]) + '\\n')\n"
        "phase = sys.argv[sys.argv.index('-m') + 1]\n"
        "sys.exit(7 if phase == os.environ['FAILED_PHASE'] else 0)\n"
    )
    uv.chmod(0o755)
    call_log = tmp_path / "calls.jsonl"
    result = subprocess.run(
        ["bash", "-c", script],
        env={
            **os.environ,
            "PATH": f"{tmp_path}:{os.environ['PATH']}",
            "RUNNER_TEMP": str(tmp_path),
            "CALL_LOG": str(call_log),
            "FAILED_PHASE": failed_phase,
        },
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == (7 if failed_phase else 0), result.stderr
    parallel, serial = [json.loads(line) for line in call_log.read_text().splitlines()]
    assert parallel[parallel.index("-m") + 1] == "not serial"
    assert parallel[parallel.index("-n") + 1] == "2"
    assert serial[serial.index("-m") + 1] == "serial"
    assert "-n" not in serial
    for args in (parallel, serial):
        assert {arg.partition("::")[0] for arg in args if ".py" in arg} == {
            "e2e/tests/test_snapshot_lifecycle.py",
            "e2e/tests/test_snapshotjob.py",
            "e2e/tests/test_snapshot_stores.py",
        }


def test_policy_jobs_use_disposable_releases_and_separate_backends():
    cpu = yaml.safe_load((ROOT / ".github/workflows/e2e-cpu.yaml").read_text())
    assert cpu["env"]["SNAPSHOT_E2E_DISPOSABLE_RELEASE"] == "true"
    job = cpu["jobs"]["cpu-e2e"]
    install = step(job, "Install Snapshot")["run"]
    assert 'if [ "${SNAPSHOT_E2E_POD_GROUPS}" = "true" ]; then' in install
    assert "storage.nodeCache.enabled=false" in install
    serial = step(job, "Run CPU checkpoint/restore tests")["run"]
    assignment = next(line for line in serial.splitlines() if line.strip().startswith('serial_required_tests="'))
    required = assignment.split('"')[1].split(",")
    pvc_cases = {
        "test_the_last_policy_removes_a_pvc_node_cache_copy",
        "test_a_pvc_node_cache_copy_survives_disable_and_refills_after_object_reset",
        "test_a_pvc_copy_over_the_size_limit_fails_and_the_other_copy_stays",
        "test_a_deleted_pvc_copy_is_missing_and_restores_read_the_store",
        "test_a_pvc_copy_withdrawn_during_its_fill_is_gone_after_an_agent_restart",
        "test_a_manual_pvc_copy_is_cleared_before_the_first_fill",
    }
    two_node_cases = {
        "test_only_selected_nodes_hold_a_node_cache_copy",
        "test_fills_on_two_nodes_stay_within_the_store_limit",
        "test_a_failed_fill_releases_the_slot_before_retry",
        "test_a_copy_in_use_is_removed_only_after_its_restore_ends",
        "test_a_copy_reselected_while_removing_is_removed_and_filled_again",
    }
    pr_cases = {
        "test_the_last_policy_removes_an_s3_node_cache_copy",
        "test_imported_s3_snapshots_use_the_local_content_directory",
        "test_an_s3_fill_and_a_store_restore_on_one_node_both_succeed",
    }
    capacity = "test_an_s3_copy_over_the_size_limit_fails_and_the_other_copy_stays"
    full_s3_cases = pr_cases | {
        "test_an_s3_node_cache_copy_survives_disable_and_refills_after_object_reset",
        "test_a_deleted_s3_copy_is_missing_and_restores_read_the_store",
        "test_an_s3_copy_withdrawn_during_its_fill_is_gone_after_an_agent_restart",
        "test_a_manual_s3_copy_is_cleared_before_the_first_fill",
        capacity,
    }
    definitions = ast.parse((ROOT / "e2e/tests/test_node_cache_policy.py").read_text())
    def cases_using(*fixtures):
        return {node.name for node in definitions.body if isinstance(node, ast.FunctionDef)
                and node.name.startswith("test_")
                and any(arg.arg in fixtures for arg in node.args.args)}
    assert cases_using("pvc_cache") == pvc_cases
    assert cases_using("two_node_cache") == two_node_cases
    assert cases_using("s3_cache", "imported_cache") == full_s3_cases
    all_cases = pvc_cases | two_node_cases | full_s3_cases
    assert set(required) & all_cases == pvc_cases
    assert '-m "cpu and serial"' in serial
    group = step(job, "Run two-node CPU checkpoint/restore and coordinator authentication tests")["env"]["SNAPSHOT_E2E_REQUIRED_TESTS"]
    assert set(group.split(",")) & all_cases == two_node_cases
    workflow = yaml.safe_load((ROOT / ".github/workflows/e2e.yaml").read_text())
    s3 = workflow["jobs"]["e2e-s3-stores"]
    assert s3["env"]["SNAPSHOT_E2E_STORAGE"] == "s3"
    assert s3["env"]["SNAPSHOT_E2E_DISPOSABLE_RELEASE"] == "true"
    assert s3["env"]["SNAPSHOT_E2E_MULTI_STORE"] == "true"
    for name, condition, timeout, expected in (
        ("Run snapshot store tests over S3",
         "github.event_name != 'schedule' && github.event_name != 'workflow_dispatch'", 40, pr_cases),
        ("Qualify all snapshot store tests over S3",
         "github.event_name == 'schedule' || github.event_name == 'workflow_dispatch'", 60, full_s3_cases),
    ):
        selected_step = step(s3, name)
        assert selected_step["if"] == "${{ " + condition + " }}"
        assert selected_step["timeout-minutes"] == timeout
        script = selected_step["run"]
        tokens = shlex.split(script.replace("\\\n", " "), comments=True)
        node_ids = [token for token in tokens if token.startswith("e2e/tests/test_node_cache_policy.py::")]
        assert {node_id.split("::")[1] for node_id in node_ids} == expected
        required = next(token.split("=", 1)[1] for token in tokens
                        if token.startswith("SNAPSHOT_E2E_REQUIRED_TESTS="))
        assert set(required.split(",")) == expected | {
            "test_two_s3_stores_and_a_pvc_store_each_checkpoint_and_restore",
            "test_an_imported_s3_snapshot_restores_in_a_namespace_that_the_import_allows",
        }
        if capacity in expected:
            assert node_ids[-1].endswith("::" + capacity)
        assert "s3-stores-e2e-junit.xml" in script


def test_static_job_runs_node_cache_helpers_without_a_cluster():
    workflow = yaml.safe_load((ROOT / ".github/workflows/ci.yml").read_text())
    scripts = [step.get("run", "") for step in workflow["jobs"]["e2e-static"]["steps"]]
    script = next(command for command in scripts if "pytest" in command)
    tokens = shlex.split(script.replace("\\\n", " "), comments=True)
    assert "e2e/tests/test_node_cache_helpers.py" in tokens
    assert not any(token.startswith("e2e/tests/test_node_cache_policy.py") for token in tokens)
