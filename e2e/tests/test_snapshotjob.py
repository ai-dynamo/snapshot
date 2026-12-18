# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""SnapshotJob lifecycle e2e under capture-driven completion.

Unlike test_snapshot_lifecycle.py (which drives PodSnapshot directly against a
plain pod the test creates and annotates itself), these tests exercise the
SnapshotJob CRD end to end. The contract under test is a two-stage completion
gate: the controller creates the source batch/v1 Job; once the pod is ready,
the agent dumps it and the dump terminates the target container (there is no
leave-running mode) — that death is the expected success sequence. A Ready
capture sets Captured=True and WaitingForPodCompletion; the SnapshotJob then
waits for the source Job to finish so helper containers can complete their
work, requires every non-target container to exit 0, and only then flips
Completed=True/JobCompleted and deletes the Job. Failure paths preserve the
Job and stamp all four conditions.

Terminal reasons that race (the Job controller vs. the capture pipeline
observing the same dead workload) are asserted as reason *sets* via
assert_snapshotjob_failure_vector — pinning one raced reason would codify a
race as a contract.
"""

from __future__ import annotations

import os
import shlex
import time
from typing import Any

import pytest
from kubernetes import client
from kubernetes.client import ApiException

from snapshot_e2e import k8s
from snapshot_e2e import lifecycle as snap
from snapshot_e2e import workloads


def require_snapshotjob_test_hook(config: k8s.E2EConfig, description: str) -> None:
    if k8s.snapshot_operator_test_hook_enabled(config.namespace, config.release):
        return
    message = f"operator release does not enable {description}"
    if os.environ.get("SNAPSHOT_E2E_REQUIRE_TEST_HOOKS") == "true":
        pytest.fail(f"required CPU E2E setup is unavailable: {message}")
    pytest.skip(message)


@pytest.fixture
def run(request: pytest.FixtureRequest, config: k8s.E2EConfig) -> snap.TestRun:
    # Overrides the conftest.py `run` fixture for this module: SnapshotJob
    # cleanup is shaped differently (delete the SnapshotJob, not a bare
    # PodSnapshot by run.snapshot_name — see cleanup_snapshotjob's docstring).
    value = snap.TestRun.new(request.node.name.replace("_", "-")[:24])
    yield value
    snap.cleanup_snapshotjob(config, value)


def assert_snapshotjob_completed(sj: dict[str, Any]) -> None:
    """Asserts the full success vector of the two-stage completion gate."""
    completed = snap.condition(sj, "Completed")
    assert completed and completed.get("reason") == "JobCompleted"
    captured = snap.condition(sj, "Captured")
    assert captured and captured.get("status") == "True"
    assert captured.get("reason") == "CaptureCompleted"
    # The source Job fails by design (the dump kills the target container); a
    # completed SnapshotJob must not advertise that as JobFailed.
    running = snap.condition(sj, "Running")
    assert running and running.get("status") == "False"
    assert running.get("reason") == "JobCompleted"
    # All four conditions are present from the first reconcile and are only
    # updated, never removed: success must carry an explicit Failed=False.
    failed = snap.condition(sj, "Failed")
    assert failed is not None, "Failed must be present (known False), not absent"
    assert failed.get("status") == "False"
    assert failed.get("reason") == "NoFailure"
    assert sj["status"]["completedAt"]
    # status.startedAt is deliberately not asserted: it is recorded only if a
    # reconcile observes job.status.ready > 0, and under kill-based capture
    # that readiness window can be shorter than the watch latency.


@pytest.mark.snapshot_success
@pytest.mark.gpu
def test_snapshotjob_captures_and_restore_recovers_state(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    try:
        snapshotjob_name = run.snapshotjob_name
        snap.create_snapshotjob(
            config.namespace,
            snapshotjob_name,
            workloads.snapshotjob_pod_template(config=config, run=run, gpu=True),
        )

        # Record the source pod's name for artifact assertions, but never poll
        # its readiness or exec into it: the dump starts on readiness and kills
        # the process, so both are races the test cannot win. The workload
        # guarantees observation seq=0 exists before it signals ready.
        source_pod = snap.wait_for_job_source_pod(config.namespace, snapshotjob_name)
        source_pod_name = source_pod.metadata.name

        sj = snap.wait_for_condition(
            config.namespace,
            snapshotjob_name,
            plural=snap.SNAPSHOTJOBS,
            condition_type="Completed",
            timeout=600,
        )
        assert_snapshotjob_completed(sj)

        pod_snapshot_name = sj["status"]["podSnapshotName"]
        assert pod_snapshot_name == snapshotjob_name

        pod_snapshot, content = snap.wait_for_snapshot_ready(
            config.namespace,
            pod_snapshot_name,
            timeout=60,
        )
        assert pod_snapshot["status"]["boundSnapshotContentName"] == content["metadata"]["name"]
        assert content["spec"]["source"]["podRef"]["name"] == source_pod_name
        assert content["spec"]["source"]["podRef"]["containers"] == [workloads.CONTAINER]
        source_node = content["spec"]["source"]["nodeName"]

        # Success is the only path that deletes the source Job; the killed pod
        # goes with it. This is the intrinsic "capture success wins over the
        # source Job's failure" check — by the time Completed=True is
        # observable, the failed Job must already be on its way out.
        snap.wait_for_pod_deleted(config.namespace, source_pod_name, timeout=120)
        assert k8s.read_job(config.namespace, snapshotjob_name) is None

        k8s.create_pod(
            workloads.restore_pod(
                config=config,
                run=run,
                gpu=True,
                source_node=source_node,
                snapshot_name=pod_snapshot_name,
            )
        )
        snap.wait_for_restored_condition(
            config.namespace, run.restore_pod, "True", "RestoreSucceeded"
        )
        snap.wait_for_pod_ready(config.namespace, run.restore_pod, timeout=300)

        # Inspect the shared artifact through the snapshot agent on the source
        # node. The source pod is already gone, but the agent and PVC remain.
        # Artifacts are keyed by the PodSnapshotContent UID, not the
        # SnapshotJob name.
        content_uid = content["metadata"]["uid"]
        manifest = snap.checkpoint_artifact_manifest(
            config,
            source_node,
            content_uid,
        )
        assert "criuDump:" in manifest
        assert f"podName: {source_pod_name}" in manifest

        artifact_listing = snap.checkpoint_artifact_listing(
            config,
            source_node,
            content_uid,
        )
        assert "./inventory.img" in artifact_listing
        assert "./manifest.yaml" in artifact_listing

        # checkpoint_observations=1: the workload writes observation seq=0
        # before signalling ready, so at least one observation is guaranteed
        # in the captured state without any pre-capture polling.
        output = snap.assert_restored_state(
            config.namespace,
            run.restore_pod,
            source_token=run.source_token,
            restore_token=run.restore_token,
            checkpoint_observations=1,
            gpu=True,
        )
        assert f"source_token={run.source_token}" in output
        assert f"restore_token={run.restore_token}" in output

    except Exception:
        snap.debug_dump_snapshotjob(config, run)
        raise


@pytest.mark.cpu
@pytest.mark.snapshot_success
def test_snapshotjob_cpu_captures_and_restore_recovers_state(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    # The same round trip as the GPU test, minus the device state: nothing in
    # the two-stage completion gate, the artifact, or the restore path depends
    # on a GPU being present.
    try:
        snapshotjob_name = run.snapshotjob_name
        snap.create_snapshotjob(
            config.namespace,
            snapshotjob_name,
            workloads.snapshotjob_pod_template(config=config, run=run, gpu=False),
        )

        sj = snap.wait_for_condition(
            config.namespace,
            snapshotjob_name,
            plural=snap.SNAPSHOTJOBS,
            condition_type="Completed",
            timeout=600,
        )
        assert_snapshotjob_completed(sj)

        pod_snapshot_name = sj["status"]["podSnapshotName"]
        assert pod_snapshot_name == snapshotjob_name

        _, content = snap.wait_for_snapshot_ready(
            config.namespace,
            pod_snapshot_name,
            timeout=60,
        )
        # The source pod is named by the content rather than observed live: a
        # CPU capture finishes in a few seconds and the controller deletes the
        # source Job along with it, so the pod can be gone before a poll sees
        # it. The GPU test can watch for the pod because its workload takes
        # long enough to be caught; here the recorded name is the only one that
        # is guaranteed to still be readable.
        #
        # That makes the manifest check below a comparison between two things
        # the system wrote, so the independent anchor is the assertion above:
        # the PodSnapshot carries the name this test chose for the SnapshotJob.
        source = content["spec"]["source"]
        source_node = source["nodeName"]
        source_pod_name = source["podRef"]["name"]
        assert source["podRef"]["containers"] == [workloads.CONTAINER]
        manifest = snap.checkpoint_artifact_manifest(
            config, source_node, content["metadata"]["uid"]
        )
        assert "criuDump:" in manifest
        assert f"podName: {source_pod_name}" in manifest

        artifact_listing = snap.checkpoint_artifact_listing(
            config, source_node, content["metadata"]["uid"]
        )
        assert "./inventory.img" in artifact_listing
        assert "./manifest.yaml" in artifact_listing

        snap.wait_for_pod_deleted(config.namespace, source_pod_name, timeout=120)
        assert k8s.read_job(config.namespace, snapshotjob_name) is None

        k8s.create_pod(
            workloads.restore_pod(
                config=config,
                run=run,
                gpu=False,
                source_node=source_node,
                snapshot_name=pod_snapshot_name,
            )
        )
        snap.wait_for_restored_condition(
            config.namespace, run.restore_pod, "True", "RestoreSucceeded"
        )
        snap.wait_for_pod_ready(config.namespace, run.restore_pod, timeout=300)

        # checkpoint_observations=1: the workload writes observation seq=0
        # before signalling ready, so at least one observation is guaranteed
        # in the captured state without any pre-capture polling.
        output = snap.assert_restored_state(
            config.namespace,
            run.restore_pod,
            source_token=run.source_token,
            restore_token=run.restore_token,
            checkpoint_observations=1,
            gpu=False,
        )
        assert f"source_token={run.source_token}" in output
        assert f"restore_token={run.restore_token}" in output
    except Exception:
        snap.debug_dump_snapshotjob(config, run)
        raise


# Carried by the template alongside the container settings below. Any accepted
# value does: what is under test is that the copy happens, not the number.
RETRY_LIMIT = 2


@pytest.mark.cpu
@pytest.mark.snapshot_success
def test_snapshotjob_saves_container_settings_in_the_checkpoint(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    # Container settings travel SnapshotJob -> PodSnapshot -> PodSnapshotContent.
    # Values the user set are kept, the rest are filled in with defaults, and
    # the content keeps the full settings for every restore. The retry limit
    # rides the same two copies, so it is checked here rather than in a
    # SnapshotJob run of its own.
    # The probe reads ready-for-snapshot, which the source already writes, so
    # the capture behaves the same whether or not the agent acts on the probe.
    # Nothing here restores, so the post-restore action never runs.
    settings = {
        "name": workloads.CONTAINER,
        "checkpointReadinessProbe": {
            "file": {"path": workloads.SOURCE_READY},
            "periodSeconds": 2,
        },
        "lifecycle": {
            "postRestore": {
                "file": {"path": f"{workloads.STATE_DIR}/released"},
                "timeoutSeconds": 3,
            }
        },
    }
    expected = [
        {
            "name": workloads.CONTAINER,
            "checkpointReadinessProbe": {
                "file": {"path": workloads.SOURCE_READY},
                "initialDelaySeconds": 0,
                "periodSeconds": 2,
                "timeoutSeconds": 1,
                "successThreshold": 1,
            },
            "lifecycle": {
                "postRestore": {
                    "file": {"path": f"{workloads.STATE_DIR}/released"},
                    "periodSeconds": 1,
                    "timeoutSeconds": 3,
                }
            },
        }
    ]
    try:
        snapshotjob_name = run.snapshotjob_name
        snap.create_snapshotjob(
            config.namespace,
            snapshotjob_name,
            workloads.snapshotjob_pod_template(config=config, run=run, gpu=False),
            containers=[settings],
            retry_limit=RETRY_LIMIT,
        )

        sj = snap.wait_for_condition(
            config.namespace,
            snapshotjob_name,
            plural=snap.SNAPSHOTJOBS,
            condition_type="Completed",
            timeout=600,
        )
        assert_snapshotjob_completed(sj)

        pod_snapshot, content = snap.wait_for_snapshot_ready(
            config.namespace,
            sj["status"]["podSnapshotName"],
            timeout=60,
        )
        assert pod_snapshot["spec"]["containers"] == expected
        assert content["spec"]["containers"] == expected
        assert pod_snapshot["spec"].get("checkpointRetryLimit") == RETRY_LIMIT
        assert content["spec"].get("checkpointRetryLimit") == RETRY_LIMIT
    except Exception:
        snap.debug_dump_snapshotjob(config, run)
        raise


@pytest.mark.cpu
@pytest.mark.snapshot_success
def test_snapshotjob_waits_for_helper_then_completes(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    # The design's GMS-saver pattern: a helper works past the capture and must
    # be allowed to finish (exit 0) before the SnapshotJob completes and the
    # Job is deleted. 20s keeps the helper alive well past the dump.
    try:
        snapshotjob_name = run.snapshotjob_name
        snap.create_snapshotjob(
            config.namespace,
            snapshotjob_name,
            workloads.snapshotjob_helper_pod_template(
                config=config,
                run=run,
                helper_command="sleep 20; echo '[helper] done'; exit 0",
            ),
        )

        sj = snap.wait_for_condition(
            config.namespace,
            snapshotjob_name,
            plural=snap.SNAPSHOTJOBS,
            condition_type="Completed",
            timeout=600,
        )
        assert_snapshotjob_completed(sj)
        assert k8s.read_job(config.namespace, snapshotjob_name) is None
    except Exception:
        snap.debug_dump_snapshotjob(config, run)
        raise


@pytest.mark.cpu
@pytest.mark.snapshot_failure
@pytest.mark.serial
def test_snapshotjob_fails_when_helper_fails_after_capture(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    # A helper that exits non-zero after the capture is an incomplete
    # deliverable: the SnapshotJob must fail with JobFailed while Captured
    # stays True and the artifact remains usable.
    require_snapshotjob_test_hook(config, "E2E reconciliation acknowledgments")
    try:
        snapshotjob_name = run.snapshotjob_name
        snap.create_snapshotjob(
            config.namespace,
            snapshotjob_name,
            workloads.snapshotjob_helper_pod_template(
                config=config,
                run=run,
                helper_command=(
                    f"while [ ! -f {workloads.HELPER_SYNC_DIR}/helper-release ]; "
                    "do sleep 0.1; done; echo '[helper] failing'; exit 3"
                ),
            ),
        )

        captured_sj = snap.wait_for_condition(
            config.namespace,
            snapshotjob_name,
            plural=snap.SNAPSHOTJOBS,
            condition_type="Captured",
            timeout=600,
        )
        assert snap.condition(captured_sj, "Captured").get("status") == "True"
        completed = snap.condition(captured_sj, "Completed")
        assert completed is not None and completed.get("status") != "True"
        assert completed.get("reason") == "WaitingForPodCompletion"

        source_pod = snap.wait_for_job_source_pod(config.namespace, snapshotjob_name)
        snap.wait_for_container_running(
            config.namespace,
            source_pod.metadata.name,
            container="helper",
        )
        k8s.exec_command(
            config.namespace,
            source_pod.metadata.name,
            f"touch {workloads.HELPER_SYNC_DIR}/helper-release",
            container="helper",
        )

        sj = snap.wait_for_condition(
            config.namespace,
            snapshotjob_name,
            plural=snap.SNAPSHOTJOBS,
            condition_type="Failed",
            timeout=600,
        )
        failed = snap.condition(sj, "Failed")
        assert failed and failed.get("reason") == "JobFailed"
        assert "helper" in failed.get("message", "")
        captured = snap.condition(sj, "Captured")
        assert captured and captured.get("status") == "True", (
            "capture success must remain independently visible when a helper fails"
        )
        completed = snap.condition(sj, "Completed")
        assert completed is not None and completed.get("status") != "True"
        assert sj["status"]["completedAt"]
        assert k8s.read_job(config.namespace, snapshotjob_name) is not None

        # The artifact survives the failure: the capture itself succeeded.
        snap.wait_for_snapshot_ready(config.namespace, sj["status"]["podSnapshotName"], timeout=60)
        k8s.restart_snapshot_operator(
            config.namespace,
            config.release,
            after_rollout=lambda: snap.acknowledge_snapshotjob_reconcile(
                config.namespace, snapshotjob_name
            ),
        )
        after_restart = snap.get_custom_object(
            client.CustomObjectsApi(), config.namespace, snapshotjob_name, snap.SNAPSHOTJOBS
        )
        after_restart_failed = snap.condition(after_restart, "Failed")
        assert after_restart_failed and after_restart_failed.get("status") == "True"
        assert after_restart_failed.get("reason") == "JobFailed"
        assert snap.condition(after_restart, "Completed").get("status") != "True"
    except Exception:
        snap.debug_dump_snapshotjob(config, run)
        raise


@pytest.mark.cpu
@pytest.mark.snapshot_failure
@pytest.mark.serial
def test_snapshotjob_fails_when_capture_fails_after_helper_succeeds(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    require_snapshotjob_test_hook(config, "the capture-failure test hook")
    try:
        snapshotjob_name = run.snapshotjob_name
        template = workloads.snapshotjob_helper_pod_template(
            config=config,
            run=run,
            helper_command=f"touch {workloads.HELPER_SYNC_DIR}/helper-finished; exit 0",
            wait_for_capture_release=True,
        )
        template["metadata"]["annotations"] = {
            "snapshot-e2e.nvidia.com/fail-capture": "true",
        }
        snap.create_snapshotjob(config.namespace, snapshotjob_name, template)

        source_pod = snap.wait_for_job_source_pod(config.namespace, snapshotjob_name)
        helper_exit_code = snap.wait_for_container_exit(
            config.namespace,
            source_pod.metadata.name,
            container="helper",
        )
        assert helper_exit_code == 0
        snap.wait_for_container_running(
            config.namespace,
            source_pod.metadata.name,
            container=workloads.CONTAINER,
        )
        assert snap.file_present(
            config.namespace,
            source_pod.metadata.name,
            f"{workloads.HELPER_SYNC_DIR}/helper-finished",
            container=workloads.CONTAINER,
        )
        k8s.exec_command(
            config.namespace,
            source_pod.metadata.name,
            f"touch {workloads.HELPER_SYNC_DIR}/capture-release",
            container=workloads.CONTAINER,
        )

        sj = snap.wait_for_condition(
            config.namespace, snapshotjob_name, plural=snap.SNAPSHOTJOBS, condition_type="Failed", timeout=180
        )
        failed = snap.condition(sj, "Failed")
        assert failed and failed.get("reason") == "CaptureFailed"
        captured = snap.condition(sj, "Captured")
        assert captured and captured.get("status") == "False"
        assert snap.condition(sj, "Completed").get("status") != "True"
        assert k8s.read_job(config.namespace, snapshotjob_name) is not None
        pod_snapshot = snap.get_custom_object(
            client.CustomObjectsApi(),
            config.namespace,
            sj["status"]["podSnapshotName"],
            snap.PODSNAPSHOTS,
        )
        pod_snapshot_failed = snap.condition(pod_snapshot, "Failed")
        assert pod_snapshot_failed and pod_snapshot_failed.get("reason") == "TestCaptureFailure"
        contents = client.CustomObjectsApi().list_cluster_custom_object(
            snap.GROUP, snap.VERSION, snap.PODSNAPSHOTCONTENTS
        )["items"]
        assert not any(
            item.get("spec", {}).get("snapshotRef", {}).get("namespace") == config.namespace
            and item.get("spec", {}).get("snapshotRef", {}).get("name") == snapshotjob_name
            for item in contents
        )
        # The helper marker is in a test-owned emptyDir, so deleting its source
        # pod is the observable cleanup boundary for this failed attempt.
        assert k8s.delete_job(config.namespace, snapshotjob_name)
        snap.wait_for_pod_deleted(config.namespace, source_pod.metadata.name)
        k8s.restart_snapshot_operator(
            config.namespace,
            config.release,
            after_rollout=lambda: snap.acknowledge_snapshotjob_reconcile(
                config.namespace, snapshotjob_name
            ),
        )
        after_restart = snap.get_custom_object(
            client.CustomObjectsApi(), config.namespace, snapshotjob_name, snap.SNAPSHOTJOBS
        )
        after_restart_failed = snap.condition(after_restart, "Failed")
        assert after_restart_failed and after_restart_failed.get("status") == "True"
        assert after_restart_failed.get("reason") == "CaptureFailed"
        assert snap.condition(after_restart, "Completed").get("status") != "True"
        assert snap.condition(after_restart, "Captured").get("status") == "False"
    except Exception:
        snap.debug_dump_snapshotjob(config, run)
        raise


@pytest.mark.cpu
@pytest.mark.snapshot_failure
@pytest.mark.serial
def test_snapshotjob_restart_preserves_capture_waiting_for_helper(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    require_snapshotjob_test_hook(config, "E2E reconciliation acknowledgments")
    try:
        snapshotjob_name = run.snapshotjob_name
        snap.create_snapshotjob(
            config.namespace,
            snapshotjob_name,
            workloads.snapshotjob_helper_pod_template(
                config=config,
                run=run,
                helper_command=(
                    f"touch {workloads.HELPER_SYNC_DIR}/helper-finished; "
                    f"while [ ! -f {workloads.HELPER_SYNC_DIR}/helper-release ]; do sleep 0.1; done; exit 0"
                ),
                wait_for_helper_before_capture=True,
            ),
        )
        snap.wait_for_condition(
            config.namespace, snapshotjob_name, plural=snap.SNAPSHOTJOBS, condition_type="Captured", timeout=300
        )
        before_restart = snap.get_custom_object(
            client.CustomObjectsApi(), config.namespace, snapshotjob_name, snap.SNAPSHOTJOBS
        )
        assert snap.condition(before_restart, "Completed").get("status") != "True"
        assert snap.condition(before_restart, "Captured").get("status") == "True"
        k8s.restart_snapshot_operator(
            config.namespace,
            config.release,
            after_rollout=lambda: snap.acknowledge_snapshotjob_reconcile(
                config.namespace, snapshotjob_name
            ),
        )
        after_restart = snap.get_custom_object(
            client.CustomObjectsApi(), config.namespace, snapshotjob_name, snap.SNAPSHOTJOBS
        )
        completed = snap.condition(after_restart, "Completed")
        assert completed and completed.get("status") != "True"
        assert completed.get("reason") == "WaitingForPodCompletion"
        source_pod = snap.wait_for_job_source_pod(config.namespace, snapshotjob_name)
        snap.wait_for_container_running(
            config.namespace,
            source_pod.metadata.name,
            container="helper",
        )
        k8s.exec_command(
            config.namespace,
            source_pod.metadata.name,
            f"touch {workloads.HELPER_SYNC_DIR}/helper-release",
            container="helper",
        )
        sj = snap.wait_for_condition(
            config.namespace, snapshotjob_name, plural=snap.SNAPSHOTJOBS, condition_type="Completed", timeout=300
        )
        assert_snapshotjob_completed(sj)
    except Exception:
        snap.debug_dump_snapshotjob(config, run)
        raise


@pytest.mark.cpu
@pytest.mark.snapshot_failure
@pytest.mark.serial
def test_snapshotjob_restart_preserves_pending_capture(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    require_snapshotjob_test_hook(config, "E2E reconciliation acknowledgments")
    try:
        snapshotjob_name = run.snapshotjob_name
        snap.create_snapshotjob(
            config.namespace,
            snapshotjob_name,
            workloads.snapshotjob_helper_pod_template(
                config=config,
                run=run,
                helper_command="sleep infinity",
                wait_for_capture_release=True,
            ),
        )
        snap.wait_for_status_field(
            config.namespace, snapshotjob_name, plural=snap.SNAPSHOTJOBS, field="podSnapshotName"
        )
        pending = snap.get_custom_object(
            client.CustomObjectsApi(), config.namespace, snapshotjob_name, snap.SNAPSHOTJOBS
        )
        assert snap.condition(pending, "Captured").get("status") == "False"
        k8s.restart_snapshot_operator(
            config.namespace,
            config.release,
            after_rollout=lambda: snap.acknowledge_snapshotjob_reconcile(
                config.namespace, snapshotjob_name
            ),
        )
        before_release = snap.get_custom_object(
            client.CustomObjectsApi(), config.namespace, snapshotjob_name, snap.SNAPSHOTJOBS
        )
        assert snap.condition(before_release, "Captured").get("status") == "False"
        source_pod = snap.wait_for_job_source_pod(config.namespace, snapshotjob_name)
        snap.wait_for_container_running(
            config.namespace,
            source_pod.metadata.name,
            container=workloads.CONTAINER,
        )
        k8s.exec_command(
            config.namespace,
            source_pod.metadata.name,
            f"touch {workloads.HELPER_SYNC_DIR}/capture-release",
            container=workloads.CONTAINER,
        )
        sj = snap.wait_for_condition(
            config.namespace, snapshotjob_name, plural=snap.SNAPSHOTJOBS, condition_type="Captured", timeout=300
        )
        assert snap.condition(sj, "Captured").get("status") == "True"
        assert snap.condition(sj, "Completed").get("status") != "True"
    except Exception:
        snap.debug_dump_snapshotjob(config, run)
        raise


@pytest.mark.cpu
@pytest.mark.snapshot_failure
def test_snapshotjob_deadline_exceeded_when_helper_overruns(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    # The deadline bounds the whole source lifecycle, helpers included: a
    # helper that never exits keeps the SnapshotJob in WaitingForPodCompletion
    # until activeDeadlineSeconds fires, even though the capture succeeded.
    try:
        snapshotjob_name = run.snapshotjob_name
        snap.create_snapshotjob(
            config.namespace,
            snapshotjob_name,
            workloads.snapshotjob_helper_pod_template(
                config=config,
                run=run,
                helper_command="sleep infinity",
            ),
            active_deadline_seconds=60,
        )

        sj = snap.wait_for_condition(
            config.namespace,
            snapshotjob_name,
            plural=snap.SNAPSHOTJOBS,
            condition_type="Failed",
            timeout=300,
        )
        failed = snap.condition(sj, "Failed")
        assert failed and failed.get("reason") == "DeadlineExceeded"
        captured = snap.condition(sj, "Captured")
        assert captured and captured.get("status") == "True", (
            "the capture finished long before the deadline; only the helper overran"
        )
        assert k8s.read_job(config.namespace, snapshotjob_name) is not None
    except Exception:
        snap.debug_dump_snapshotjob(config, run)
        raise


@pytest.mark.cpu
@pytest.mark.snapshot_failure
@pytest.mark.serial
def test_snapshotjob_deadline_removed_pod_reclaims_non_target_artifacts(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    # Hold the non-target container in preStop until maintenance is paused.
    # After the source node agent records the exact stopped container, remove
    # the Pod record and verify that a later sweep reclaims only this attempt.
    source_finalizer = "snapshot-e2e.nvidia.com/hold-source-pod"
    source_finalizer_added = False
    try:
        name = run.snapshotjob_name
        store_mount = "/snapshot-store"
        template = workloads.snapshotjob_helper_pod_template(
            config=config,
            run=run,
            helper_command=f"""set -euo pipefail
root={store_mount}/${{SNAPSHOT_NON_TARGET_ARTIFACT_SUBDIR:?}}
mkdir -p "$root"
printf writer-proof > "$root/writer-e2e-marker"
sleep infinity
""",
        )
        template["spec"]["terminationGracePeriodSeconds"] = 300
        template["spec"]["volumes"].append(
            {
                "name": "snapshot-store",
                "persistentVolumeClaim": {"claimName": config.pvc_name},
            }
        )
        helper = template["spec"]["containers"][-1]
        helper["volumeMounts"].append(
            {"name": "snapshot-store", "mountPath": store_mount}
        )
        helper["lifecycle"] = {
            "preStop": {
                "exec": {
                    "command": [
                        "/bin/bash",
                        "-lc",
                        f"""set -euo pipefail
root={store_mount}/${{SNAPSHOT_NON_TARGET_ARTIFACT_SUBDIR:?}}
touch "$root/writer-prestop-entered"
while [ ! -f "$root/writer-release" ]; do sleep 0.1; done
""",
                    ]
                }
            }
        }
        created = snap.create_snapshotjob(
            config.namespace,
            name,
            template,
            active_deadline_seconds=60,
            non_target_artifacts={"containers": ["helper"], "onFailure": "Cleanup"},
        )
        uid = created["metadata"]["uid"]
        source = snap.wait_for_job_source_pod(config.namespace, name)
        source_name = source.metadata.name
        # Keep the terminal API record until the node agent publishes evidence.
        # Add the finalizer before the Job deadline can start Pod deletion.
        k8s.set_pod_finalizer(
            config.namespace, source_name, source_finalizer, True
        )
        source_finalizer_added = True

        def source_node() -> str | None:
            return k8s.read_pod(config.namespace, source_name).spec.node_name

        node = snap.wait_for("source Pod node assignment", source_node, 120)
        agent = snap.checkpoint_agent_pod(config, node)
        root = f"{snap.AGENT_CHECKPOINT_DIR}/non-target-artifacts/{uid}"
        marker = f"{root}/writer-e2e-marker"
        prestop_entered_marker = f"{root}/writer-prestop-entered"
        writer_release_marker = f"{root}/writer-release"
        canary_root = f"{snap.AGENT_CHECKPOINT_DIR}/non-target-artifacts/{uid}-canary"

        def release_writer() -> None:
            k8s.exec_argv(
                config.namespace,
                agent,
                ["touch", writer_release_marker],
                container=snap.AGENT_CONTAINER,
            )

        def delete_source_pod() -> None:
            try:
                client.CoreV1Api().delete_namespaced_pod(
                    source_name, config.namespace
                )
            except ApiException as exc:
                if exc.status != 404:
                    raise

        def marker_exists() -> bool | None:
            output = k8s.exec_command(
                config.namespace,
                agent,
                f"test -f {shlex.quote(marker)} && printf present",
                container=snap.AGENT_CONTAINER,
            )
            return True if output == "present" else None

        snap.wait_for("non-target container artifact", marker_exists, 120)
        k8s.exec_command(
            config.namespace,
            agent,
            f"mkdir -p {shlex.quote(canary_root)} && "
            f"printf canary > {shlex.quote(canary_root)}/proof",
            container=snap.AGENT_CONTAINER,
        )
        failed_job = snap.wait_for_condition(
            config.namespace, name, plural=snap.SNAPSHOTJOBS,
            condition_type="Failed", timeout=300,
        )
        assert snap.condition(failed_job, "Failed")["reason"] == "DeadlineExceeded"
        assert snap.condition(failed_job, "Captured")["status"] == "True"

        def prestop_entered() -> bool | None:
            output = k8s.exec_command(
                config.namespace,
                agent,
                f"test -f {shlex.quote(prestop_entered_marker)} && printf entered",
                container=snap.AGENT_CONTAINER,
            )
            return True if output == "entered" else None

        snap.wait_for("non-target writer preStop entry", prestop_entered, 120)

        def writer_still_running() -> bool | None:
            pod = k8s.read_pod(config.namespace, source_name)
            for status in pod.status.container_statuses or []:
                if status.name == "helper" and status.state.running:
                    return True
            return None

        snap.wait_for(
            "non-target writer still running in preStop", writer_still_running, 30
        )

        def retention_sweep() -> bool | None:
            for operator in k8s.list_snapshot_pods(
                config.namespace, config.release, "operator"
            ):
                logs = k8s.pod_logs(
                    config.namespace,
                    operator.metadata.name,
                    tail_lines=2000,
                    container="manager",
                )
                if any(
                    uid in line and "writer termination is proven" in line
                    for line in logs.splitlines()
                ):
                    return True
            return None

        snap.wait_for("maintenance sweep during source Pod termination", retention_sweep, 120)
        assert marker_exists(), "maintenance must retain bytes while the writer may be running"

        def node_agent_proved_writer_termination() -> bool | None:
            content = snap.bound_content(
                config, failed_job["status"]["podSnapshotName"]
            )
            proof = (content or {}).get("status", {}).get(
                "nonTargetArtifactsStopped"
            )
            if not proof:
                return None
            containers = proof.get("containers", [])
            if {item.get("name") for item in containers} != {"helper"}:
                return None
            if not all(item.get("containerID") for item in containers):
                return None
            return True

        # Stop maintenance before the writer exits. Otherwise the ordinary
        # Pod-present path may reclaim the attempt during the five-second
        # sweep between observing termination and deleting the Pod record.
        operator_replicas = k8s.snapshot_operator_replicas(
            config.namespace, config.release
        )
        writer_released = False

        try:
            k8s.scale_snapshot_operator(config.namespace, config.release, 0)
            release_writer()
            writer_released = True

            snap.wait_for(
                "node-agent writer termination evidence",
                node_agent_proved_writer_termination,
                120,
            )
            k8s.set_pod_finalizer(
                config.namespace, source_name, source_finalizer, False
            )
            source_finalizer_added = False
            delete_source_pod()
            snap.wait_for_pod_deleted(config.namespace, source_name)
            assert marker_exists(), (
                "the non-target artifact must still exist after the Pod record is removed"
            )
        finally:
            try:
                if not writer_released:
                    release_writer()
            finally:
                k8s.scale_snapshot_operator(
                    config.namespace, config.release, operator_replicas
                )

        content_uid = snap.bound_content_uid(config, failed_job["status"]["podSnapshotName"])
        assert content_uid, "captured SnapshotJob must retain its PodSnapshotContent"

        def attempt_reclaimed() -> bool | None:
            output = k8s.exec_command(
                config.namespace,
                agent,
                f"test ! -e {shlex.quote(root)} && printf reclaimed",
                container=snap.AGENT_CONTAINER,
            )
            return True if output == "reclaimed" else None

        try:
            snap.wait_for("non-target attempt reclamation", attempt_reclaimed, 120)
            canary = k8s.exec_command(
                config.namespace,
                agent,
                f"test -f {shlex.quote(canary_root)}/proof && printf retained",
                container=snap.AGENT_CONTAINER,
            )
            assert canary == "retained", "cleanup must not remove another attempt's root"
            assert snap.artifact_root_exists(config, node, content_uid), (
                "non-target cleanup must not remove captured artifacts"
            )
        finally:
            # The operator normally removes root. Clean exact test-owned paths
            # after a failed assertion so the shared PVC stays reusable.
            k8s.exec_command(
                config.namespace,
                agent,
                f"rm -rf -- {shlex.quote(root)} {shlex.quote(canary_root)}",
                container=snap.AGENT_CONTAINER,
            )
    except BaseException:
        source_deleted = False
        if "release_writer" in locals():
            try:
                release_writer()
            except Exception:
                pass
        if source_finalizer_added:
            try:
                k8s.set_pod_finalizer(
                    config.namespace, source_name, source_finalizer, False
                )
                source_finalizer_added = False
            except Exception:
                pass
        if "delete_source_pod" in locals():
            try:
                # Keep writer-release in place while termination runs. Removing
                # root first could strand a later preStop hook until grace expiry.
                delete_source_pod()
                snap.wait_for_pod_deleted(config.namespace, source_name, timeout=30)
                source_deleted = True
            except Exception:
                pass
        if "agent" in locals() and "canary_root" in locals():
            paths = [canary_root]
            if source_deleted and "root" in locals():
                paths.append(root)
            try:
                k8s.exec_argv(
                    config.namespace,
                    agent,
                    ["rm", "-rf", "--", *paths],
                    container=snap.AGENT_CONTAINER,
                )
            except Exception:
                pass
        snap.debug_dump_snapshotjob(config, run)
        raise


@pytest.mark.cpu
@pytest.mark.snapshot_failure
def test_snapshotjob_deadline_exceeded_when_never_ready(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    try:
        snapshotjob_name = run.snapshotjob_name
        snap.create_snapshotjob(
            config.namespace,
            snapshotjob_name,
            workloads.snapshotjob_hang_pod_template(config=config, run=run),
            active_deadline_seconds=30,
        )

        sj = snap.wait_for_condition(
            config.namespace,
            snapshotjob_name,
            plural=snap.SNAPSHOTJOBS,
            condition_type="Failed",
            timeout=180,
        )
        # The deadline kills the never-ready pod; the raced capture failure
        # that follows is collateral, and the explicit deadline must win.
        snap.assert_snapshotjob_failure_vector(sj, allowed_reasons={"DeadlineExceeded"})

        # Failed=True preserves the source Job for debugging. The batch Job
        # controller may delete its pod when activeDeadlineSeconds expires, so
        # pod retention is not part of the SnapshotJob contract.
        assert k8s.read_job(config.namespace, snapshotjob_name) is not None
    except Exception:
        snap.debug_dump_snapshotjob(config, run)
        raise


@pytest.mark.cpu
@pytest.mark.snapshot_failure
def test_snapshotjob_deadline_exceeded_when_pod_unschedulable(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    try:
        snapshotjob_name = run.snapshotjob_name
        # Unlike the never-ready test (whose pod schedules and runs), this pod
        # never leaves Pending: the PodSnapshot reconciler backs off on the
        # unscheduled source, no PodSnapshotContent work order exists, and no
        # agent ever touches the run. The Job's activeDeadlineSeconds is the
        # only resolver, and the explicit deadline must win over the
        # collateral capture failure it causes (the deadline deletes the
        # Pending pod, failing the still-pending capture).
        snap.create_snapshotjob(
            config.namespace,
            snapshotjob_name,
            workloads.snapshotjob_unschedulable_pod_template(config=config, run=run),
            active_deadline_seconds=30,
        )

        sj = snap.wait_for_condition(
            config.namespace,
            snapshotjob_name,
            plural=snap.SNAPSHOTJOBS,
            condition_type="Failed",
            timeout=180,
        )
        snap.assert_snapshotjob_failure_vector(sj, allowed_reasons={"DeadlineExceeded"})
        running = snap.condition(sj, "Running")
        assert running and running.get("status") == "False", "the pod never ran"
        assert k8s.read_job(config.namespace, snapshotjob_name) is not None
    except Exception:
        snap.debug_dump_snapshotjob(config, run)
        raise


@pytest.mark.cpu
@pytest.mark.snapshot_failure
def test_snapshotjob_fails_on_job_name_conflict(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    snapshotjob_name = run.snapshotjob_name
    foreign_job = {
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {
            "name": snapshotjob_name,
            "namespace": config.namespace,
            "labels": {**run.labels},
        },
        "spec": {
            "backoffLimit": 0,
            "template": {
                "metadata": {"labels": {**run.labels}},
                "spec": {
                    "restartPolicy": "Never",
                    "containers": [
                        {
                            "name": "sleeper",
                            "image": run.image,
                            "command": ["/bin/bash", "-lc", "sleep 300"],
                        }
                    ],
                    **workloads.workload_scheduling(),
                },
            },
        },
    }
    try:
        k8s.create_job(foreign_job)
        snap.create_snapshotjob(
            config.namespace,
            snapshotjob_name,
            workloads.snapshotjob_hang_pod_template(config=config, run=run),
        )

        sj = snap.wait_for_condition(
            config.namespace,
            snapshotjob_name,
            plural=snap.SNAPSHOTJOBS,
            condition_type="Failed",
            timeout=180,
        )
        snap.assert_snapshotjob_failure_vector(sj, allowed_reasons={"JobNameConflict"})

        # The foreign Job must be left untouched: never adopted, never deleted.
        job = k8s.read_job(config.namespace, snapshotjob_name)
        assert job is not None
        assert not (job.metadata.owner_references or [])
    except Exception:
        snap.debug_dump_snapshotjob(config, run)
        raise
    finally:
        k8s.delete_job(config.namespace, snapshotjob_name)


@pytest.mark.cpu
@pytest.mark.snapshot_failure
def test_snapshotjob_fails_on_podsnapshot_name_conflict(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    snapshotjob_name = run.snapshotjob_name
    try:
        # A pre-existing PodSnapshot at the SnapshotJob's deterministic name,
        # owned by nobody. Its own fate (it fails on a missing source pod) is
        # irrelevant — holding the name is what makes it a terminal conflict.
        snap.create_podsnapshot(
            config.namespace,
            snapshotjob_name,
            pod_name="no-such-pod",
            pod_uid="00000000-0000-0000-0000-000000000000",
        )
        snap.create_snapshotjob(
            config.namespace,
            snapshotjob_name,
            workloads.snapshotjob_hang_pod_template(config=config, run=run),
        )

        sj = snap.wait_for_condition(
            config.namespace,
            snapshotjob_name,
            plural=snap.SNAPSHOTJOBS,
            condition_type="Failed",
            timeout=180,
        )
        snap.assert_snapshotjob_failure_vector(sj, allowed_reasons={"PodSnapshotNameConflict"})
        assert k8s.read_job(config.namespace, snapshotjob_name) is not None
    except Exception:
        snap.debug_dump_snapshotjob(config, run)
        raise


@pytest.mark.cpu
@pytest.mark.snapshot_failure
def test_snapshotjob_fails_when_job_deleted(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    try:
        snapshotjob_name = run.snapshotjob_name
        # The hang workload never becomes ready, so the capture stays pending
        # forever — deleting the Job mid-capture is deterministic, not a race
        # against a dump that could complete first.
        snap.create_snapshotjob(
            config.namespace,
            snapshotjob_name,
            workloads.snapshotjob_hang_pod_template(config=config, run=run),
        )

        snap.wait_for_status_field(
            config.namespace,
            snapshotjob_name,
            plural=snap.SNAPSHOTJOBS,
            field="podSnapshotName",
        )
        assert k8s.delete_job(config.namespace, snapshotjob_name)

        sj = snap.wait_for_condition(
            config.namespace,
            snapshotjob_name,
            plural=snap.SNAPSHOTJOBS,
            condition_type="Failed",
            timeout=180,
        )
        # One-shot: a deleted Job with an unresolved capture can never
        # complete. (A deleted Job with a *Ready* capture completes instead —
        # unit-covered; not deterministically reachable in e2e.)
        snap.assert_snapshotjob_failure_vector(sj, allowed_reasons={"JobDeleted"})
    except Exception:
        snap.debug_dump_snapshotjob(config, run)
        raise


@pytest.mark.cpu
@pytest.mark.snapshot_failure
def test_snapshotjob_fails_when_workload_exits_nonzero_before_capture(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    try:
        snapshotjob_name = run.snapshotjob_name
        snap.create_snapshotjob(
            config.namespace,
            snapshotjob_name,
            workloads.snapshotjob_exit_pod_template(config=config, run=run, exit_code=1),
        )

        sj = snap.wait_for_condition(
            config.namespace,
            snapshotjob_name,
            plural=snap.SNAPSHOTJOBS,
            condition_type="Failed",
            timeout=300,
        )
        # The Job controller (JobFailed) races the capture pipeline observing
        # the same dead workload (SourcePodGone → CaptureFailed); the class is
        # deterministic, the reporting component is not.
        snap.assert_snapshotjob_failure_vector(
            sj, allowed_reasons={"JobFailed", "CaptureFailed"}
        )
        assert k8s.read_job(config.namespace, snapshotjob_name) is not None
    except Exception:
        snap.debug_dump_snapshotjob(config, run)
        raise


@pytest.mark.cpu
@pytest.mark.snapshot_failure
def test_snapshotjob_fails_when_workload_exits_zero_before_capture(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    try:
        snapshotjob_name = run.snapshotjob_name
        snap.create_snapshotjob(
            config.namespace,
            snapshotjob_name,
            workloads.snapshotjob_exit_pod_template(config=config, run=run, exit_code=0),
        )

        sj = snap.wait_for_condition(
            config.namespace,
            snapshotjob_name,
            plural=snap.SNAPSHOTJOBS,
            condition_type="Failed",
            timeout=300,
        )
        # A zero exit before capture cannot be a success: nothing was
        # captured. The operator's SourceCompletedWithoutCapture races the
        # agent's SourcePodGone (→ CaptureFailed) on the same succeeded pod.
        snap.assert_snapshotjob_failure_vector(
            sj, allowed_reasons={"SourceCompletedWithoutCapture", "CaptureFailed"}
        )
        assert k8s.read_job(config.namespace, snapshotjob_name) is not None
    except Exception:
        snap.debug_dump_snapshotjob(config, run)
        raise


@pytest.mark.cpu
@pytest.mark.snapshot_failure
def test_snapshotjob_spec_admission(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    snapshotjob_name = run.snapshotjob_name

    # targetContainers must name containers present in podTemplate (CEL).
    with pytest.raises(ApiException) as excinfo:
        snap.create_snapshotjob(
            config.namespace,
            snapshotjob_name,
            workloads.snapshotjob_hang_pod_template(config=config, run=run),
            target_containers=["not-in-pod-template"],
        )
    assert excinfo.value.status in (400, 422)

    # spec is immutable (self == oldSelf).
    snap.create_snapshotjob(
        config.namespace,
        snapshotjob_name,
        workloads.snapshotjob_hang_pod_template(config=config, run=run),
    )
    with pytest.raises(ApiException) as excinfo:
        client.CustomObjectsApi().patch_namespaced_custom_object(
            snap.GROUP,
            snap.VERSION,
            config.namespace,
            snap.SNAPSHOTJOBS,
            snapshotjob_name,
            {"spec": {"activeDeadlineSeconds": 60}},
        )
    assert excinfo.value.status in (400, 422)
