# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import contextlib
import datetime
import json
import os
import re
import time
import uuid
from collections.abc import Iterator
from typing import Any

import pytest
from kubernetes import client

from snapshot_e2e import k8s
from snapshot_e2e import lifecycle as snap


@pytest.mark.snapshot_success
@pytest.mark.gpu
def test_successful_snapshot_captures_cpu_gpu_and_fs(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    try:
        source, source_node = create_ready_source(config, run, gpu=True)
        assert snapshot_annotations(source) == {}
        snap.wait_for_state_observations(
            config.namespace,
            run.source_pod,
            run.source_token,
            gpu=True,
            minimum=2,
        )
        snap.create_podsnapshot(
            config.namespace,
            run.snapshot_name,
            run.source_pod,
            source.metadata.uid,
        )

        pod_snapshot, content = snap.wait_for_snapshot_ready(
            config.namespace,
            run.snapshot_name,
        )
        assert_podsnapshot_ready(pod_snapshot, content, source, source_node)
        content_uid = content["metadata"]["uid"]
        manifest = snap.checkpoint_artifact_manifest(
            config,
            source_node,
            content_uid,
        )
        assert f"contentUID: {content_uid}" in manifest
        assert "containerName: main" in manifest
        assert "criuDump:" in manifest
        assert "cudaRestore:" in manifest
        assert f"podName: {run.source_pod}" in manifest

        artifact_listing = snap.checkpoint_artifact_listing(
            config,
            source_node,
            content_uid,
        )
        assert "./inventory.img" in artifact_listing
        assert "./manifest.yaml" in artifact_listing
        assert "./rootfs-diff.tar" in artifact_listing
        assert "./tmp/e2e-state/file-token" in artifact_listing
        assert "./tmp/e2e-state/observations.log" in artifact_listing

        file_token = snap.checkpoint_rootfs_file(
            config,
            source_node,
            content_uid,
            "./tmp/e2e-state/file-token",
        )
        assert file_token.strip() == run.source_token
    except Exception:
        snap.debug_dump(config, run)
        raise


@pytest.mark.cpu
@pytest.mark.snapshot_success
def test_successful_snapshot_captures_cpu_and_fs(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    try:
        source, source_node = create_ready_source(config, run, gpu=False)
        assert snapshot_annotations(source) == {}
        snap.wait_for_state_observations(
            config.namespace,
            run.source_pod,
            run.source_token,
            gpu=False,
            minimum=2,
        )
        snap.create_podsnapshot(
            config.namespace,
            run.snapshot_name,
            run.source_pod,
            source.metadata.uid,
        )

        pod_snapshot, content = snap.wait_for_snapshot_ready(
            config.namespace,
            run.snapshot_name,
        )
        assert_podsnapshot_ready(pod_snapshot, content, source, source_node)
        content_uid = content["metadata"]["uid"]
        manifest = snap.checkpoint_artifact_manifest(
            config,
            source_node,
            content_uid,
        )
        assert f"contentUID: {content_uid}" in manifest
        assert "containerName: main" in manifest
        assert "criuDump:" in manifest
        assert f"podName: {run.source_pod}" in manifest
        # The agent records cudaRestore only when the dump found CUDA processes,
        # so a capture that advertised one here would be claiming device state
        # it never took.
        assert "cudaRestore:" not in manifest

        artifact_listing = snap.checkpoint_artifact_listing(
            config,
            source_node,
            content_uid,
        )
        assert "./inventory.img" in artifact_listing
        assert "./manifest.yaml" in artifact_listing
        assert "./rootfs-diff.tar" in artifact_listing
        assert "./tmp/e2e-state/file-token" in artifact_listing
        assert "./tmp/e2e-state/observations.log" in artifact_listing

        file_token = snap.checkpoint_rootfs_file(
            config,
            source_node,
            content_uid,
            "./tmp/e2e-state/file-token",
        )
        assert file_token.strip() == run.source_token
    except Exception:
        snap.debug_dump(config, run)
        raise


# The value does not matter, only that one is set: a limit neither side records
# compares equal to itself and proves nothing.
RECORDED_MEMORY_LIMIT = "4Gi"


@pytest.mark.snapshot_success
@pytest.mark.gpu
def test_snapshot_records_the_environment_a_restore_is_checked_against(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    """The recorded environment has to be the machine's, not merely present.

    Everything the compatibility gates decide on is read at capture and can
    never be recovered afterwards, so this compares each recorded value against
    the node object and against nvidia-smi inside the pod that was captured.

    The values the content publishes are compared against the same ground truth
    rather than against the manifest, so a projection that quietly renamed or
    dropped one is caught here too.
    """
    try:
        source, source_node = create_ready_source(
            config, run, gpu=True, memory_limit=RECORDED_MEMORY_LIMIT
        )
        snap.wait_for_state_observations(
            config.namespace,
            run.source_pod,
            run.source_token,
            gpu=True,
            minimum=2,
        )
        # Read before the capture, while the source container is still running.
        visible_gpus = snap.visible_gpus(config.namespace, run.source_pod)
        assert visible_gpus, "the GPU workload could not see a GPU"
        source_status = next(
            status
            for status in source.status.container_statuses
            if status.name == snap.CONTAINER
        )
        source_image_id = snap.runtime_image_id(
            config, source_node, source_status.container_id
        )

        snap.create_podsnapshot(
            config.namespace,
            run.snapshot_name,
            run.source_pod,
            source.metadata.uid,
        )
        _, content = snap.wait_for_snapshot_ready(config.namespace, run.snapshot_name)
        manifest = snap.checkpoint_manifest(
            config, source_node, content["metadata"]["uid"]
        )

        assert_recorded_environment(
            config, run, source_node, source_image_id, manifest, content
        )

        # The device half, which only a GPU cluster can prove. The call above
        # is the contract this shares with the CPU test.
        cuda = manifest["cudaRestore"]
        assert sorted(
            (gpu["uuid"], gpu["productName"]) for gpu in cuda["sourceGpus"]
        ) == sorted((gpu["uuid"], gpu["name"]) for gpu in visible_gpus)
        assert cuda["sourceDriverVersion"] == visible_gpus[0]["driver"]

        nvidia = content["status"]["source"]["devices"]["nvidia"]
        assert nvidia["driverVersion"] == visible_gpus[0]["driver"]
        assert sorted(
            instance["productName"] for instance in nvidia["instances"]
        ) == sorted(gpu["name"] for gpu in visible_gpus)
    except Exception:
        snap.debug_dump(config, run)
        raise


@pytest.mark.cpu
@pytest.mark.snapshot_success
def test_snapshot_records_the_cpu_environment_a_restore_is_checked_against(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    """The device-free half of the same contract, against the same ground truth.

    The GPU test covers the device facts; these are the ones a cluster without
    a GPU can still prove, and they are the facts most of the compatibility
    gates actually decide on: the kernel, architecture and CPU flags the node
    reports, and
    the image, image ID and memory limit the pod was admitted with. All of them
    are read at capture and can never be recovered afterwards.
    """
    try:
        source, source_node = create_ready_source(
            config, run, gpu=False, memory_limit=RECORDED_MEMORY_LIMIT
        )
        snap.wait_for_state_observations(
            config.namespace,
            run.source_pod,
            run.source_token,
            gpu=False,
            minimum=2,
        )
        # Read before the capture, while the source container is still running.
        source_status = next(
            status
            for status in source.status.container_statuses
            if status.name == snap.CONTAINER
        )
        source_image_id = snap.runtime_image_id(
            config, source_node, source_status.container_id
        )

        snap.create_podsnapshot(
            config.namespace,
            run.snapshot_name,
            run.source_pod,
            source.metadata.uid,
        )
        _, content = snap.wait_for_snapshot_ready(config.namespace, run.snapshot_name)
        manifest = snap.checkpoint_manifest(
            config, source_node, content["metadata"]["uid"]
        )

        assert_recorded_environment(
            config, run, source_node, source_image_id, manifest, content
        )
    except Exception:
        snap.debug_dump(config, run)
        raise


@pytest.mark.snapshot_success
@pytest.mark.gpu
def test_successful_restore_recovers_cpu_gpu_and_fs_from_snapshot(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    try:
        _, source_node, checkpoint_observations = create_valid_checkpoint(config, run, gpu=True)

        k8s.delete_pod(config.namespace, run.source_pod)
        snap.wait_for_pod_deleted(config.namespace, run.source_pod)

        k8s.create_pod(
            snap.restore_pod(
                config=config,
                run=run,
                gpu=True,
                source_node=source_node,
            )
        )
        restored_pod = snap.wait_for_restored_condition(
            config.namespace, run.restore_pod, "True", "RestoreSucceeded"
        )
        assert snapshot_annotations(restored_pod) == {
            "nvidia.com/restore-from": run.snapshot_name,
            "nvidia.com/restore-container-ids": restored_container_ids(restored_pod),
        }
        snap.wait_for_pod_ready(config.namespace, run.restore_pod, timeout=300)

        output = snap.assert_restored_state(
            config.namespace,
            run.restore_pod,
            source_token=run.source_token,
            restore_token=run.restore_token,
            checkpoint_observations=checkpoint_observations,
            gpu=True,
        )
        assert f"source_token={run.source_token}" in output
        assert f"restore_token={run.restore_token}" in output
        assert_restore_events(
            config.namespace,
            run.restore_pod,
            {"RestoreRequested", "RestoreSucceeded"},
        )
    except Exception:
        snap.debug_dump(config, run)
        raise


# How long a test checks that the agent is still waiting for a checkpoint
# readiness probe. Without the probe it dumps a CPU source within seconds of
# the PodSnapshot, because the source is Ready from its start.
CHECKPOINT_HOLD_SECONDS = 15

CHECKPOINT_READINESS_PROBES = {
    "file": {"file": {"path": snap.CHECKPOINT_READY}},
    # By name, so the agent resolves it against the source container.
    "http": {"httpGet": {"path": snap.HOOKS_STATUS_PATH, "port": snap.HOOKS_PORT_NAME}},
}


@pytest.mark.cpu
@pytest.mark.snapshot_success
@pytest.mark.parametrize("handler", sorted(CHECKPOINT_READINESS_PROBES))
def test_checkpoint_waits_for_the_checkpoint_readiness_probe(
    config: k8s.E2EConfig,
    run: snap.TestRun,
    handler: str,
) -> None:
    # The probe, not the container's Ready condition, decides when to
    # checkpoint: the source is Ready from its start, but nothing creates the
    # probe's file until the test does.
    try:
        source, source_node = create_ready_source(
            config, run, gpu=False, hooks_server=handler == "http"
        )
        checkpoint_observations = snap.wait_for_state_observations(
            config.namespace, run.source_pod, run.source_token, gpu=False, minimum=2
        )
        snap.create_podsnapshot(
            config.namespace,
            run.snapshot_name,
            run.source_pod,
            source.metadata.uid,
            containers=[
                {
                    "name": snap.CONTAINER,
                    "checkpointReadinessProbe": CHECKPOINT_READINESS_PROBES[handler],
                }
            ],
        )

        deadline = time.monotonic() + CHECKPOINT_HOLD_SECONDS
        while time.monotonic() < deadline:
            pod_snapshot = snap.get_custom_object(
                client.CustomObjectsApi(), config.namespace, run.snapshot_name, snap.PODSNAPSHOTS
            )
            assert snap.condition(pod_snapshot, "Ready") is None or (
                snap.condition(pod_snapshot, "Ready").get("status") != "True"
            ), "checkpointed before the checkpoint readiness probe passed"
            assert snap.condition(pod_snapshot, "Failed") is None or (
                snap.condition(pod_snapshot, "Failed").get("status") != "True"
            ), f"the PodSnapshot failed while waiting: {pod_snapshot.get('status')}"
            assert k8s.read_pod(config.namespace, run.source_pod).status.phase == "Running"
            time.sleep(2)

        k8s.exec_command(config.namespace, run.source_pod, f"touch {snap.CHECKPOINT_READY}")
        pod_snapshot, content = snap.wait_for_snapshot_ready(
            config.namespace, run.snapshot_name, timeout=120
        )
        assert_podsnapshot_ready(pod_snapshot, content, source, source_node)
        # restore_event_reasons reads every Event about a Pod, not only restore ones.
        assert_restore_events(config.namespace, run.source_pod, {"WaitingForCheckpointReadiness"})

        k8s.delete_pod(config.namespace, run.source_pod)
        snap.wait_for_pod_deleted(config.namespace, run.source_pod)
        k8s.create_pod(
            snap.restore_pod(config=config, run=run, gpu=False, source_node=source_node)
        )
        snap.wait_for_restored_condition(
            config.namespace, run.restore_pod, "True", "RestoreSucceeded"
        )
        snap.wait_for_pod_ready(config.namespace, run.restore_pod, timeout=300)
        snap.assert_restored_state(
            config.namespace,
            run.restore_pod,
            source_token=run.source_token,
            restore_token=run.restore_token,
            checkpoint_observations=checkpoint_observations,
            gpu=False,
        )
        if handler == "http":
            # The server came back with the restored process and answers at
            # the restore Pod's own IP, as a post-restore action needs.
            pod_ip = k8s.read_pod(config.namespace, run.restore_pod).status.pod_ip
            url = f"http://{pod_ip}:{snap.HOOKS_PORT}{snap.HOOKS_STATUS_PATH}"
            output = k8s.exec_command(
                config.namespace,
                run.restore_pod,
                f"curl -sS -o /dev/null -w 'status=%{{http_code}}' --max-time 5 {url}",
            )
            assert "status=200" in output, output
    except Exception:
        snap.debug_dump(config, run)
        raise


@pytest.mark.cpu
@pytest.mark.snapshot_failure
def test_checkpoint_readiness_probe_that_can_never_run_fails(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    # A probe that can never run fails the work order at once instead of
    # holding the checkpoint forever: here an HTTP probe on a port name the
    # source container doesn't have.
    try:
        source, _ = create_ready_source(config, run, gpu=False)
        snap.create_podsnapshot(
            config.namespace,
            run.snapshot_name,
            run.source_pod,
            source.metadata.uid,
            containers=[
                {
                    "name": snap.CONTAINER,
                    "checkpointReadinessProbe": {
                        "httpGet": {"path": "/ready", "port": "no-such-port"}
                    },
                }
            ],
        )
        pod_snapshot, content = snap.wait_for_snapshot_failed(
            config.namespace, run.snapshot_name, timeout=120
        )
        assert content is not None
        failed = snap.condition(content, "Failed")
        assert failed and failed.get("reason") == "InvalidCheckpointReadinessProbe", failed
        assert "no-such-port" in failed.get("message", ""), failed
        assert k8s.read_pod(config.namespace, run.source_pod).status.phase == "Running", (
            "a refused probe must not touch the source"
        )
    except Exception:
        snap.debug_dump(config, run)
        raise


POST_RESTORE_ACTIONS = {
    "file": {"file": {"path": snap.RELEASE_MARKER}},
    "http": {"httpPost": {"path": snap.HOOKS_RESUME_PATH, "port": snap.HOOKS_PORT}},
}


def checkpoint_with_post_restore(
    config: k8s.E2EConfig, run: snap.TestRun, handler: str
) -> tuple[str, int]:
    """Checkpoint a CPU source whose container has a post-restore action, and
    delete the source. Returns the source node and the observations taken."""
    source, source_node = create_ready_source(
        config, run, gpu=False, hooks_server=handler == "http", release_dir=True
    )
    checkpoint_observations = snap.wait_for_state_observations(
        config.namespace, run.source_pod, run.source_token, gpu=False, minimum=2
    )
    snap.create_podsnapshot(
        config.namespace,
        run.snapshot_name,
        run.source_pod,
        source.metadata.uid,
        containers=[
            {
                "name": snap.CONTAINER,
                "lifecycle": {"postRestore": POST_RESTORE_ACTIONS[handler]},
            }
        ],
    )
    pod_snapshot, content = snap.wait_for_snapshot_ready(config.namespace, run.snapshot_name)
    assert_podsnapshot_ready(pod_snapshot, content, source, source_node)
    k8s.delete_pod(config.namespace, run.source_pod)
    snap.wait_for_pod_deleted(config.namespace, run.source_pod)
    return source_node, checkpoint_observations


@pytest.mark.cpu
@pytest.mark.snapshot_success
@pytest.mark.parametrize("handler", sorted(POST_RESTORE_ACTIONS))
def test_post_restore_notifies_the_restored_application(
    config: k8s.E2EConfig,
    run: snap.TestRun,
    handler: str,
) -> None:
    # The restore succeeds only after the application was notified: the file
    # action creates the marker, and the HTTP action reaches the restored
    # server at the new Pod IP, which creates it.
    try:
        source_node, checkpoint_observations = checkpoint_with_post_restore(config, run, handler)

        k8s.create_pod(
            snap.add_release_dir(
                snap.restore_pod(config=config, run=run, gpu=False, source_node=source_node)
            )
        )
        snap.wait_for_restored_condition(
            config.namespace, run.restore_pod, "True", "RestoreSucceeded"
        )
        assert snap.file_present(config.namespace, run.restore_pod, snap.RELEASE_MARKER)
        snap.wait_for_pod_ready(config.namespace, run.restore_pod, timeout=300)
        snap.assert_restored_state(
            config.namespace,
            run.restore_pod,
            source_token=run.source_token,
            restore_token=run.restore_token,
            checkpoint_observations=checkpoint_observations,
            gpu=False,
        )
    except Exception:
        snap.debug_dump(config, run)
        raise


@pytest.mark.cpu
@pytest.mark.snapshot_success
def test_post_restore_runs_for_each_restored_copy(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    # Each copy gets its own notification, in its own filesystem. (Copies in
    # one Pod can't share an HTTP port, so this uses the file action.)
    try:
        source_node, _ = checkpoint_with_post_restore(config, run, "file")

        restore_pod, _ = snap.multi_restore_pod(config=config, run=run, source_node=source_node)
        k8s.create_pod(snap.add_release_dir(restore_pod))
        snap.wait_for_restored_condition(
            config.namespace, run.restore_pod, "True", "RestoreSucceeded"
        )
        for destination in ("engine-0", "engine-1"):
            assert snap.file_present(
                config.namespace, run.restore_pod, snap.RELEASE_MARKER, container=destination
            ), destination
    except Exception:
        snap.debug_dump(config, run)
        raise


@pytest.mark.cpu
@pytest.mark.snapshot_success
def test_one_cpu_snapshot_restores_into_two_containers(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    try:
        source, source_node = create_ready_source(config, run, gpu=False)
        checkpoint_observations = snap.wait_for_state_observations(
            config.namespace,
            run.source_pod,
            run.source_token,
            gpu=False,
            minimum=2,
        )
        snap.create_podsnapshot(
            config.namespace,
            run.snapshot_name,
            run.source_pod,
            source.metadata.uid,
        )
        snap.wait_for_snapshot_ready(config.namespace, run.snapshot_name)

        k8s.delete_pod(config.namespace, run.source_pod)
        snap.wait_for_pod_deleted(config.namespace, run.source_pod)

        restore_pod, restore_tokens = snap.multi_restore_pod(
            config=config,
            run=run,
            source_node=source_node,
        )
        k8s.create_pod(restore_pod)
        restored_pod = snap.wait_for_restored_condition(
            config.namespace, run.restore_pod, "True", "RestoreSucceeded"
        )
        assert snapshot_annotations(restored_pod) == {
            "nvidia.com/restore-from": run.snapshot_name,
            "nvidia.com/restore-container-map": "main=engine-0,main=engine-1",
            "nvidia.com/restore-container-ids": restored_container_ids(restored_pod),
        }
        snap.wait_for_pod_ready(config.namespace, run.restore_pod, timeout=300)

        for destination in ("engine-0", "engine-1"):
            output = snap.assert_restored_state(
                config.namespace,
                run.restore_pod,
                source_token=run.source_token,
                restore_token=restore_tokens[destination],
                checkpoint_observations=checkpoint_observations,
                gpu=False,
                container=destination,
            )
            assert f"source_token={run.source_token}" in output
            assert f"restore_token={restore_tokens[destination]}" in output
            snap.assert_restored_workload_mounts(
                config.namespace, run.restore_pod, container=destination
            )
            # Each destination gets its own container's environment, with this
            # restore Pod's values.
            environment = k8s.exec_command(
                config.namespace,
                run.restore_pod,
                f"tr '\\000' '\\n' < {snap.CONTROL_DIR}/refresh-environment",
                container=destination,
            ).splitlines()
            assert (
                f"{snap.RESTORE_TOKEN_ENV}={restore_tokens[destination]}" in environment
            ), environment
            # The file is in memory: this Pod's control volume is a tmpfs.
            control_mount = k8s.exec_command(
                config.namespace,
                run.restore_pod,
                f"grep ' {snap.CONTROL_DIR} tmpfs ' /proc/mounts",
                container=destination,
            )
            assert control_mount.strip(), "the control volume is not a tmpfs"

        assert_restore_events(
            config.namespace,
            run.restore_pod,
            {"RestoreRequested", "RestoreSucceeded"},
        )
        requested_messages = [
            event.message or ""
            for event in k8s.list_events(config.namespace)
            if event.involved_object
            and event.involved_object.name == run.restore_pod
            and event.reason == "RestoreRequested"
        ]
        for destination in ("engine-0", "engine-1"):
            assert any(destination in message for message in requested_messages)
    except Exception:
        snap.debug_dump(config, run)
        raise


@pytest.mark.cpu
@pytest.mark.snapshot_success
def test_restored_workload_logs_and_exit_reach_kubernetes(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    # The restore proxy is the container's PID 1. It forwards nothing itself:
    # the restored workload writes to the container's log, and the container
    # ends with the workload's exit code.
    if not snap.restore_proxy():
        pytest.skip("the container follows the restored workload only with the restore proxy")
    try:
        _, source_node, _ = create_valid_checkpoint(config, run, gpu=False)

        k8s.delete_pod(config.namespace, run.source_pod)
        snap.wait_for_pod_deleted(config.namespace, run.source_pod)

        k8s.create_pod(
            snap.restore_pod(config=config, run=run, gpu=False, source_node=source_node)
        )
        snap.wait_for_restored_condition(
            config.namespace, run.restore_pod, "True", "RestoreSucceeded"
        )
        snap.wait_for_pod_ready(config.namespace, run.restore_pod, timeout=300)

        # The source's lines went to the source Pod's log, so any line here
        # was written after the restore.
        snap.wait_for(
            f"restored output in the log of {run.restore_pod}",
            lambda: True
            if "[source] observation seq=" in k8s.pod_logs(config.namespace, run.restore_pod)
            else None,
            timeout=60,
            poll_interval=2,
        )

        k8s.exec_command(
            config.namespace, run.restore_pod, f"echo 7 > {snap.EXIT_REQUEST}"
        )
        assert snap.wait_for_container_exit(config.namespace, run.restore_pod) == 7
        # kubelet sets the Pod's phase after it finishes tearing the Pod down,
        # a little after the container's own status shows the exit.
        def failed() -> object | None:
            pod = k8s.read_pod(config.namespace, run.restore_pod)
            return pod if pod.status.phase == "Failed" else None

        pod = snap.wait_for(f"pod {run.restore_pod} to fail", failed, timeout=60, poll_interval=2)
        assert pod.status.container_statuses[0].restart_count == 0
    except Exception:
        snap.debug_dump(config, run)
        raise


@pytest.mark.cpu
@pytest.mark.snapshot_success
def test_pod_deletion_stops_the_restored_workload_gracefully(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    # Deleting the Pod sends SIGTERM to the container's PID 1, the restore
    # proxy, which forwards it to the restored workload. A workload that
    # handles it exits with its own code within the grace period; SIGKILL at
    # the end of the grace period would end the container with 137 instead.
    if not snap.restore_proxy():
        pytest.skip("only the restore proxy forwards signals to the restored workload")
    grace_seconds = 30
    try:
        _, source_node, _ = create_valid_checkpoint(config, run, gpu=False, handle_sigterm=True)

        k8s.delete_pod(config.namespace, run.source_pod)
        snap.wait_for_pod_deleted(config.namespace, run.source_pod)

        restore = snap.restore_pod(config=config, run=run, gpu=False, source_node=source_node)
        restore["spec"]["terminationGracePeriodSeconds"] = grace_seconds
        k8s.create_pod(restore)
        snap.wait_for_restored_condition(
            config.namespace, run.restore_pod, "True", "RestoreSucceeded"
        )
        snap.wait_for_pod_ready(config.namespace, run.restore_pod, timeout=300)

        started = time.monotonic()
        exit_code = snap.delete_pod_and_wait_for_exit(
            config.namespace, run.restore_pod, timeout=grace_seconds + 30
        )
        print(f"restored workload exited with {exit_code} after {time.monotonic() - started:.1f}s")
        assert exit_code == snap.SIGTERM_EXIT
    except Exception:
        snap.debug_dump(config, run)
        raise


@pytest.mark.snapshot_success
@pytest.mark.gpu
def test_restored_container_that_starts_again_is_restored_again(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    restore_again_after_the_restored_process_dies(config, run, gpu=True)


@pytest.mark.cpu
@pytest.mark.snapshot_success
def test_restored_cpu_container_that_starts_again_is_restored_again(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    restore_again_after_the_restored_process_dies(config, run, gpu=False)


@pytest.mark.cpu
@pytest.mark.serial  # restarts the node's agent
@pytest.mark.snapshot_success
def test_restored_cpu_container_that_starts_again_after_an_agent_restart_is_restored_again(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    restore_again_after_the_restored_process_dies(config, run, gpu=False, restart_agent=True)


@pytest.mark.cpu
@pytest.mark.snapshot_success
@pytest.mark.parametrize(
    "post_restore_file", [False, True], ids=["no_post_restore", "post_restore_file_on_an_empty_dir"]
)
def test_cpu_container_whose_restore_failed_is_restored_when_it_starts_again(
    config: k8s.E2EConfig,
    run: snap.TestRun,
    post_restore_file: bool,
) -> None:
    """A restore fails, and a container that kubelet starts next is restored.

    The checkpoint is damaged for the first restore, and repaired once that
    restore fails. A restore that runs before the repair fails the same way, so
    the test waits for the restore of the container that runs at the end. With
    post_restore_file, the snapshot's postRestore file is on an emptyDir, which
    a failed restore leaves without the file, so the next container is
    restored too.
    """
    try:
        if post_restore_file:
            source_node, checkpoint_observations = checkpoint_with_post_restore(config, run, "file")
        else:
            _, source_node, checkpoint_observations = create_valid_checkpoint(
                config, run, gpu=False
            )
        _, content = snap.wait_for_snapshot_ready(config.namespace, run.snapshot_name)
        content_uid = content["metadata"]["uid"]
        snap.corrupt_checkpoint_image(config, source_node, content_uid)
        if not post_restore_file:
            k8s.delete_pod(config.namespace, run.source_pod)
            snap.wait_for_pod_deleted(config.namespace, run.source_pod)

        restore = snap.restore_pod(config=config, run=run, gpu=False, source_node=source_node)
        if post_restore_file:
            snap.add_release_dir(restore)
        restore["spec"]["restartPolicy"] = "Always"
        k8s.create_pod(restore)
        snap.wait_for_pod_event(config.namespace, run.restore_pod, "RestoreFailed")
        snap.repair_checkpoint_image(config, source_node, content_uid)

        def restored_in_the_running_container() -> bool | None:
            pod = k8s.read_pod(config.namespace, run.restore_pod)
            running = running_container_id(pod)
            recorded = snapshot_annotations(pod).get("nvidia.com/restore-container-ids")
            restored = snap.pod_condition(pod, snap.RESTORED_CONDITION)
            if running is None or recorded != f"{snap.CONTAINER}={running}" or restored is None:
                return None
            return True if restored.status == "True" else None

        snap.wait_for(
            f"the restore of the running container of {run.restore_pod}",
            restored_in_the_running_container,
            timeout=900,
            poll_interval=2,
        )
        snap.wait_for_pod_ready(config.namespace, run.restore_pod, timeout=300)
        assert_restore_events(config.namespace, run.restore_pod, {"RestoreFailed", "RestoreRepeated"})
        if post_restore_file:
            assert snap.file_present(config.namespace, run.restore_pod, snap.RELEASE_MARKER)
        snap.assert_restored_state(
            config.namespace,
            run.restore_pod,
            source_token=run.source_token,
            restore_token=run.restore_token,
            checkpoint_observations=checkpoint_observations,
            gpu=False,
            proxy=snap.restore_proxy_on(config, source_node),
        )
    except Exception:
        snap.debug_dump(config, run)
        raise


@pytest.mark.cpu
@pytest.mark.snapshot_success
def test_restored_workload_keeps_its_own_mount_at_the_securityfs_path(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    # The agent mounts securityfs for CRIU at this path while it restores. A
    # workload with its own mount there must get that mount back, not
    # securityfs.
    path = "/sys/kernel/security"
    try:
        k8s.create_pod(
            with_empty_dir(snap.source_pod(config=config, run=run, gpu=False), path)
        )
        source = snap.wait_for_pod_ready(config.namespace, run.source_pod)
        snap.wait_for_file(config.namespace, run.source_pod, snap.SOURCE_READY)
        snap.create_podsnapshot(
            config.namespace, run.snapshot_name, run.source_pod, source.metadata.uid
        )
        snap.wait_for_snapshot_ready(config.namespace, run.snapshot_name)

        k8s.delete_pod(config.namespace, run.source_pod)
        snap.wait_for_pod_deleted(config.namespace, run.source_pod)

        k8s.create_pod(
            with_empty_dir(
                snap.restore_pod(
                    config=config, run=run, gpu=False, source_node=source.spec.node_name
                ),
                path,
            )
        )
        snap.wait_for_restored_condition(
            config.namespace, run.restore_pod, "True", "RestoreSucceeded"
        )
        snap.wait_for_pod_ready(config.namespace, run.restore_pod, timeout=300)
        snap.assert_restored_workload_mounts(
            config.namespace, run.restore_pod, empty_dir=path
        )
    except Exception:
        snap.debug_dump(config, run)
        raise


@pytest.mark.snapshot_failure
@pytest.mark.gpu
def test_failed_restore_gpu_checkpoint_into_non_gpu_target(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    try:
        _, source_node, _ = create_valid_checkpoint(config, run, gpu=True)
        k8s.delete_pod(config.namespace, run.source_pod)
        snap.wait_for_pod_deleted(config.namespace, run.source_pod)

        k8s.create_pod(
            snap.restore_pod(
                config=config,
                run=run,
                gpu=False,
                source_node=source_node,
            )
        )
        snap.wait_for_restored_condition(
            config.namespace, run.restore_pod, "False", "RestoreFailed"
        )

        pod_snapshot, content = snap.wait_for_snapshot_ready(
            config.namespace,
            run.snapshot_name,
            timeout=60,
        )
        assert snap.condition(pod_snapshot, "Ready")["status"] == "True"
        assert snap.condition(content, "Ready")["status"] == "True"
        # RestoreAlreadyFailed is deliberately not asserted: the agent marks a
        # failed restore as handled in-process, so that event only fires when a
        # fresh agent process re-encounters the already-failed pod (e.g. after
        # an agent restart) — unreachable in this single-agent flow. The sticky
        # failure itself is covered by the Restored=False/RestoreFailed
        # condition asserted above.
        assert_restore_events(
            config.namespace,
            run.restore_pod,
            {"RestoreFailed"},
        )
    except Exception:
        snap.debug_dump(config, run)
        raise


@pytest.mark.cpu
@pytest.mark.snapshot_failure
def test_restore_from_a_damaged_checkpoint_fails_and_keeps_the_snapshot(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    """A hard failure, which is not the same thing as a refusal.

    This is deliberately not a port of the GPU test above. That one fails
    because GPU discovery cannot read a device that is not there, and every
    path that produces RestoreFailed in the restore executor sits behind a
    CUDA manifest a CPU capture never writes — so no arrangement of pods or
    annotations reaches it without a GPU.

    Damaging the artifact reaches the same verdict by the only route a CPU
    cluster has: the restore is attempted and loses, rather than being turned
    away before any work happens. The property worth holding either way is
    that the failure sticks to the pod and does not spread to the snapshot,
    which is still a correct record of a capture that did succeed.
    """
    probe = k8s.bool_env("SNAPSHOT_E2E_RESTORE_FAILURE_PROBE")
    if probe and not config.cpu_only:
        raise ValueError("restore-failure qualification requires CPU-only mode")
    try:
        _, source_node, _ = create_valid_checkpoint(config, run, gpu=False)
        _, content = snap.wait_for_snapshot_ready(config.namespace, run.snapshot_name)
        snap.corrupt_checkpoint_image(config, source_node, content["metadata"]["uid"])

        k8s.delete_pod(config.namespace, run.source_pod)
        snap.wait_for_pod_deleted(config.namespace, run.source_pod)

        k8s.create_pod(
            snap.restore_pod(
                config=config,
                run=run,
                gpu=False,
                source_node=source_node,
            )
        )
        # Normal CI proves the damaged checkpoint reports a hard failure. The
        # opt-in negative control instead demands success from that same real
        # failure, so pytest and the workflow must turn red. Limit the probe's
        # wait; it must not consume the normal ten-minute restore timeout.
        snap.wait_for_restored_condition(
            config.namespace,
            run.restore_pod,
            "True" if probe else "False",
            "RestoreSucceeded" if probe else "RestoreFailed",
            timeout=60 if probe else 600,
        )
        if probe:
            # If corruption did not cause a restore failure, leave this probe
            # green so the qualification reviewer can reject that evidence.
            # Do not force red independently of the real restore result.
            return

        pod_snapshot, content = snap.wait_for_snapshot_ready(
            config.namespace,
            run.snapshot_name,
            timeout=60,
        )
        assert snap.condition(pod_snapshot, "Ready")["status"] == "True"
        assert snap.condition(content, "Ready")["status"] == "True"
        assert_restore_events(
            config.namespace,
            run.restore_pod,
            {"RestoreFailed"},
        )
        # A refusal is reported without the agent having touched CRIU, so the
        # two verdicts would be indistinguishable here if the gate had also
        # had something to complain about. It did not: the artifact is the
        # only thing wrong, and the gate does not read artifacts.
        assert "RestoreIncompatible" not in restore_event_reasons(
            config.namespace, run.restore_pod
        )
        # With no retries the restore fails as it always has, with no retry
        # status and no attempt events.
        restored_pod = k8s.read_pod(config.namespace, run.restore_pod)
        assert snap.RESTORE_RETRY_STATUS_ANNOTATION not in (
            restored_pod.metadata.annotations or {}
        )
        assert "RestoreAttemptFailed" not in restore_event_reasons(
            config.namespace, run.restore_pod
        )
    except Exception:
        snap.debug_dump(config, run)
        raise


# The agent reads the manifest before it changes the container, so an
# attempt that cannot read it fails with the container untouched.
MANIFEST = "manifest.yaml"
# The first retry starts 30 seconds after the failure, so the test repairs the
# manifest before it. The limit leaves room for a slow repair.
REPAIRED_RETRY_LIMIT = 3


def manifest_read_step(content: dict) -> str:
    # PageBroker reads the manifest of a store-bound artifact while it resolves it.
    if content["spec"].get("storage"):
        return "resolving checkpoint artifact"
    return "reading checkpoint manifest"


@pytest.mark.snapshot_success
@pytest.mark.gpu
def test_restore_retries_in_place_once_the_checkpoint_is_repaired(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    restore_retries_once_the_checkpoint_is_repaired(config, run, gpu=True)


@pytest.mark.cpu
@pytest.mark.snapshot_success
def test_cpu_restore_retries_in_place_once_the_checkpoint_is_repaired(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    restore_retries_once_the_checkpoint_is_repaired(config, run, gpu=False)


def restore_retries_once_the_checkpoint_is_repaired(
    config: k8s.E2EConfig,
    run: snap.TestRun,
    *,
    gpu: bool,
) -> None:
    """A failure that left the container untouched, retried in it.

    Each attempt that reads the damaged manifest fails before nsrestore runs,
    and the first after the repair restores the source in the same container.
    """
    try:
        _, source_node, checkpoint_observations = create_valid_checkpoint(config, run, gpu=gpu)
        _, content = snap.wait_for_snapshot_ready(config.namespace, run.snapshot_name)
        content_uid = content["metadata"]["uid"]
        snap.corrupt_checkpoint_image(config, source_node, content_uid, MANIFEST)

        k8s.delete_pod(config.namespace, run.source_pod)
        snap.wait_for_pod_deleted(config.namespace, run.source_pod)

        k8s.create_pod(
            retrying_restore_pod(
                config,
                run,
                gpu=gpu,
                source_node=source_node,
                retry_limit=REPAIRED_RETRY_LIMIT,
            )
        )
        snap.wait_for_pod_event(config.namespace, run.restore_pod, "RestoreAttemptFailed")
        snap.repair_checkpoint_image(config, source_node, content_uid, MANIFEST)

        snap.wait_for_restored_condition(
            config.namespace, run.restore_pod, "True", "RestoreSucceeded"
        )
        snap.wait_for_pod_ready(config.namespace, run.restore_pod, timeout=300)
        snap.assert_restored_state(
            config.namespace,
            run.restore_pod,
            source_token=run.source_token,
            restore_token=run.restore_token,
            checkpoint_observations=checkpoint_observations,
            gpu=gpu,
        )

        failed = restore_event_messages(config.namespace, run.restore_pod, "RestoreAttemptFailed")
        assert 1 <= len(failed) <= REPAIRED_RETRY_LIMIT, failed
        step = manifest_read_step(content)
        for attempt, message in enumerate(failed, start=1):
            assert re.fullmatch(
                f"Attempt {attempt} of {REPAIRED_RETRY_LIMIT + 1} for destination {snap.CONTAINER} "
                rf"failed: while {re.escape(step)}: .+; retrying in place in \S+",
                message,
                re.DOTALL,
            ), failed
        restarts = k8s.read_pod(config.namespace, run.restore_pod).status.container_statuses[0]
        assert restarts.restart_count == 0
        assert_retry_status(
            config.namespace,
            run.restore_pod,
            attempt=len(failed) + 1,
            retry_limit=REPAIRED_RETRY_LIMIT,
            step=step,
        )
        reasons = restore_event_reasons(config.namespace, run.restore_pod)
        assert {"RestoreRequested", "RestoreSucceeded"} <= reasons
        assert not reasons & {"RestoreRetriesExhausted", "RestoreFailed"}
    except Exception:
        snap.debug_dump(config, run)
        raise


@pytest.mark.cpu
@pytest.mark.snapshot_failure
def test_restore_from_an_unreadable_manifest_ends_once_its_retries_run_out(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    try:
        _, source_node, _ = create_valid_checkpoint(config, run, gpu=False)
        _, content = snap.wait_for_snapshot_ready(config.namespace, run.snapshot_name)
        snap.corrupt_checkpoint_image(config, source_node, content["metadata"]["uid"], MANIFEST)

        k8s.delete_pod(config.namespace, run.source_pod)
        snap.wait_for_pod_deleted(config.namespace, run.source_pod)

        k8s.create_pod(
            retrying_restore_pod(config, run, gpu=False, source_node=source_node, retry_limit=1)
        )
        restored_pod = snap.wait_for_restored_condition(
            config.namespace, run.restore_pod, "False", "RestoreFailed"
        )
        assert "restore used all 2 attempts" in snap.pod_condition(
            restored_pod, snap.RESTORED_CONDITION
        ).message

        assert_restore_events(
            config.namespace,
            run.restore_pod,
            {"RestoreAttemptFailed", "RestoreRetriesExhausted", "RestoreFailed"},
        )
        failed = restore_event_messages(config.namespace, run.restore_pod, "RestoreAttemptFailed")
        assert len(failed) == 2, failed
        assert failed[0].startswith(f"Attempt 1 of 2 for destination {snap.CONTAINER} failed: ")
        assert failed[0].endswith("; retrying in place in 30s")
        assert failed[1].startswith(f"Attempt 2 of 2 for destination {snap.CONTAINER} failed: ")
        assert failed[1].endswith("; no retries left")
        assert_retry_status(
            config.namespace,
            run.restore_pod,
            attempt=2,
            retry_limit=1,
            step=manifest_read_step(content),
        )

        # Running out of retries is still a failure of the pod, not of the
        # capture.
        pod_snapshot, content = snap.wait_for_snapshot_ready(
            config.namespace, run.snapshot_name, timeout=60
        )
        assert snap.condition(pod_snapshot, "Ready")["status"] == "True"
        assert snap.condition(content, "Ready")["status"] == "True"
    except Exception:
        snap.debug_dump(config, run)
        raise


@pytest.mark.cpu
@pytest.mark.snapshot_failure
def test_restore_from_a_damaged_checkpoint_ends_on_the_attempt_that_changed_the_container(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    """CRIU reads the damaged inventory after the rootfs diff, so the attempt
    changed the container, and a retry limit does not retry it."""
    try:
        _, source_node, _ = create_valid_checkpoint(config, run, gpu=False)
        _, content = snap.wait_for_snapshot_ready(config.namespace, run.snapshot_name)
        snap.corrupt_checkpoint_image(config, source_node, content["metadata"]["uid"])

        k8s.delete_pod(config.namespace, run.source_pod)
        snap.wait_for_pod_deleted(config.namespace, run.source_pod)

        k8s.create_pod(
            retrying_restore_pod(config, run, gpu=False, source_node=source_node, retry_limit=2)
        )
        snap.wait_for_restored_condition(
            config.namespace, run.restore_pod, "False", "RestoreFailed"
        )

        assert_restore_events(
            config.namespace,
            run.restore_pod,
            {"RestoreAttemptFailed", "RestoreFailed"},
        )
        failed = restore_event_messages(config.namespace, run.restore_pod, "RestoreAttemptFailed")
        assert len(failed) == 1, failed
        assert failed[0].startswith(f"Attempt 1 of 3 for destination {snap.CONTAINER} failed: ")
        assert failed[0].endswith("; not retried: another attempt needs a new container")
        assert "RestoreRetriesExhausted" not in restore_event_reasons(
            config.namespace, run.restore_pod
        )
        assert_retry_status(config.namespace, run.restore_pod, attempt=1, retry_limit=2)
    except Exception:
        snap.debug_dump(config, run)
        raise


def retrying_restore_pod(
    config: k8s.E2EConfig,
    run: snap.TestRun,
    *,
    gpu: bool,
    source_node: str,
    retry_limit: int,
) -> dict[str, Any]:
    pod = snap.restore_pod(config=config, run=run, gpu=gpu, source_node=source_node)
    pod["metadata"]["annotations"][snap.RESTORE_RETRY_LIMIT_ANNOTATION] = str(retry_limit)
    return pod


def assert_retry_status(
    namespace: str,
    pod_name: str,
    *,
    attempt: int,
    retry_limit: int,
    step: str = "restoring with CRIU",
) -> None:
    """The damaged file is the restore's only failure, and nothing reports the
    snapshot unusable, since only PageBroker can.

    The agent writes the annotation in the background, so it can land after
    the Restored condition that ends the restore.
    """

    def written() -> client.V1Pod | None:
        pod = k8s.read_pod(namespace, pod_name)
        raw = (pod.metadata.annotations or {}).get(snap.RESTORE_RETRY_STATUS_ANNOTATION)
        entry = json.loads(raw).get(snap.CONTAINER, {}) if raw else {}
        if entry.get("attempt") == attempt and "lastFailure" in entry:
            return pod
        return None

    pod = snap.wait_for(
        f"{snap.RESTORE_RETRY_STATUS_ANNOTATION} on {pod_name} to show attempt {attempt}",
        written,
        timeout=60,
        poll_interval=2,
    )
    status = snap.restore_retry_status(pod)
    assert set(status) == {snap.CONTAINER}, status
    entry = status[snap.CONTAINER]
    assert entry["attempt"] == attempt, status
    assert entry["retryLimit"] == retry_limit, status
    assert entry["podUID"] == pod.metadata.uid, status
    assert entry["lastFailure"]["step"] == step, status
    assert entry["lastFailure"]["cause"], status
    assert "snapshotUnusable" not in entry["lastFailure"], status


# A checkpoint captured with more memory than the target offers is the cheapest
# real mismatch to build: nothing about the node has to change for it.
CAPTURE_MEMORY_LIMIT = "4Gi"
SMALLER_MEMORY_LIMIT = "1Gi"

# The restore informer resyncs every 30s, which is what would re-drive a refused
# pod. Waiting past two of them is how a retry loop would show itself.
RESTORE_RESYNC_SECONDS = 30


@pytest.mark.snapshot_failure
@pytest.mark.gpu
def test_refused_restore_says_why_and_does_no_criu_work(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    try:
        _, source_node, _ = create_valid_checkpoint(
            config, run, gpu=True, memory_limit=CAPTURE_MEMORY_LIMIT
        )
        k8s.delete_pod(config.namespace, run.source_pod)
        snap.wait_for_pod_deleted(config.namespace, run.source_pod)

        k8s.create_pod(
            snap.restore_pod(
                config=config,
                run=run,
                gpu=True,
                source_node=source_node,
                memory_limit=SMALLER_MEMORY_LIMIT,
            )
        )
        pod = snap.wait_for_restored_condition(
            config.namespace, run.restore_pod, "False", "RestoreIncompatible"
        )

        refusal = snap.pod_condition(pod, snap.RESTORED_CONDITION)
        assert "memory-limit" in refusal.message
        assert CAPTURE_MEMORY_LIMIT in refusal.message
        assert SMALLER_MEMORY_LIMIT in refusal.message

        assert_restore_events(config.namespace, run.restore_pod, {"RestoreIncompatible"})
        time.sleep(2 * RESTORE_RESYNC_SECONDS + 5)
        assert restore_event_count(config.namespace, run.restore_pod, "RestoreIncompatible") == 1
        assert "RestoreFailed" not in restore_event_reasons(config.namespace, run.restore_pod)

        # The placeholder is still the placeholder: a refusal costs no CRIU work,
        # so the workload never sees restore-complete.
        assert_placeholder_saw_no_restore(config, run)
    except Exception:
        snap.debug_dump(config, run)
        raise


@pytest.mark.cpu
@pytest.mark.snapshot_failure
def test_refused_cpu_restore_says_why_and_does_no_criu_work(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    # The mismatch is the memory limit, so none of this needs a GPU: the gate
    # compares what the capture recorded against what the target offers, and
    # that comparison is the same code on either kind of cluster.
    try:
        _, source_node, _ = create_valid_checkpoint(
            config, run, gpu=False, memory_limit=CAPTURE_MEMORY_LIMIT
        )
        k8s.delete_pod(config.namespace, run.source_pod)
        snap.wait_for_pod_deleted(config.namespace, run.source_pod)

        k8s.create_pod(
            snap.restore_pod(
                config=config,
                run=run,
                gpu=False,
                source_node=source_node,
                memory_limit=SMALLER_MEMORY_LIMIT,
            )
        )
        pod = snap.wait_for_restored_condition(
            config.namespace, run.restore_pod, "False", "RestoreIncompatible"
        )

        refusal = snap.pod_condition(pod, snap.RESTORED_CONDITION)
        assert "memory-limit" in refusal.message
        assert CAPTURE_MEMORY_LIMIT in refusal.message
        assert SMALLER_MEMORY_LIMIT in refusal.message

        assert_restore_events(config.namespace, run.restore_pod, {"RestoreIncompatible"})
        time.sleep(2 * RESTORE_RESYNC_SECONDS + 5)
        assert restore_event_count(config.namespace, run.restore_pod, "RestoreIncompatible") == 1
        assert "RestoreFailed" not in restore_event_reasons(config.namespace, run.restore_pod)

        # The placeholder is still the placeholder: a refusal costs no CRIU work,
        # so the workload never sees restore-complete.
        assert_placeholder_saw_no_restore(config, run)
    except Exception:
        snap.debug_dump(config, run)
        raise


# Every node of a CI cluster has the same CPU, so the instruction set the target
# lacks is added to what the checkpoint recorded rather than found on a second
# machine. No CPU offers all of these, so the node is always missing one.
FOREIGN_INSTRUCTION_SETS = ("amx_tile", "sse4a", "avx512_vp2intersect")


@pytest.mark.cpu
@pytest.mark.snapshot_failure
def test_restore_onto_a_cpu_missing_an_instruction_set_is_refused(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    try:
        _, source_node, _ = create_valid_checkpoint(config, run, gpu=False)
        _, content = snap.wait_for_snapshot_ready(config.namespace, run.snapshot_name)
        offered = set.intersection(*snap.node_cpu_flags(config, source_node))
        missing = next((isa for isa in FOREIGN_INSTRUCTION_SETS if isa not in offered), None)
        assert missing, f"{source_node} offers every one of {FOREIGN_INSTRUCTION_SETS}"
        snap.record_cpu_feature(config, source_node, content["metadata"]["uid"], missing)
        k8s.delete_pod(config.namespace, run.source_pod)
        snap.wait_for_pod_deleted(config.namespace, run.source_pod)

        k8s.create_pod(
            snap.restore_pod(config=config, run=run, gpu=False, source_node=source_node)
        )
        pod = snap.wait_for_restored_condition(
            config.namespace, run.restore_pod, "False", "RestoreIncompatible"
        )

        refusal = snap.pod_condition(pod, snap.RESTORED_CONDITION)
        assert f"cpu-features: source {missing}, target missing" in refusal.message
        assert_restore_events(config.namespace, run.restore_pod, {"RestoreIncompatible"})
        assert "RestoreFailed" not in restore_event_reasons(config.namespace, run.restore_pod)
        assert_placeholder_saw_no_restore(config, run)
    except Exception:
        snap.debug_dump(config, run)
        raise


# Small enough to be refused, large enough to restore into once the checks are
# off: with the annotation on, the restore this test starts actually runs.
SKIPPABLE_MEMORY_LIMIT = "3Gi"


@pytest.mark.snapshot_success
@pytest.mark.gpu
def test_skip_annotation_lets_a_refused_restore_through(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    try:
        _, source_node, _ = create_valid_checkpoint(
            config, run, gpu=True, memory_limit=CAPTURE_MEMORY_LIMIT
        )
        k8s.delete_pod(config.namespace, run.source_pod)
        snap.wait_for_pod_deleted(config.namespace, run.source_pod)

        body = snap.restore_pod(
            config=config,
            run=run,
            gpu=True,
            source_node=source_node,
            memory_limit=SKIPPABLE_MEMORY_LIMIT,
        )
        body["metadata"]["annotations"]["nvidia.com/snapshot-skip-compat-check"] = "true"
        k8s.create_pod(body)

        pod = snap.wait_for_restore_past_the_gate(config.namespace, run.restore_pod)
        assert snap.pod_condition(pod, snap.RESTORED_CONDITION).reason != "RestoreIncompatible"
        assert "RestoreIncompatible" not in restore_event_reasons(
            config.namespace, run.restore_pod
        )
    except Exception:
        snap.debug_dump(config, run)
        raise


@pytest.mark.cpu
@pytest.mark.snapshot_success
def test_skip_annotation_lets_a_refused_cpu_restore_through(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    try:
        _, source_node, _ = create_valid_checkpoint(
            config, run, gpu=False, memory_limit=CAPTURE_MEMORY_LIMIT
        )
        k8s.delete_pod(config.namespace, run.source_pod)
        snap.wait_for_pod_deleted(config.namespace, run.source_pod)

        body = snap.restore_pod(
            config=config,
            run=run,
            gpu=False,
            source_node=source_node,
            memory_limit=SKIPPABLE_MEMORY_LIMIT,
        )
        body["metadata"]["annotations"]["nvidia.com/snapshot-skip-compat-check"] = "true"
        k8s.create_pod(body)

        pod = snap.wait_for_restore_past_the_gate(config.namespace, run.restore_pod)
        assert snap.pod_condition(pod, snap.RESTORED_CONDITION).reason != "RestoreIncompatible"
        assert "RestoreIncompatible" not in restore_event_reasons(
            config.namespace, run.restore_pod
        )
    except Exception:
        snap.debug_dump(config, run)
        raise


WORKLOAD_MOUNTS = tuple(f"/cache/volume-{index}" for index in range(10))
MISSING_MOUNT = WORKLOAD_MOUNTS[-1]


def with_workload_mounts(pod: dict[str, Any], paths: tuple[str, ...]) -> dict[str, Any]:
    for index, path in enumerate(paths):
        with_empty_dir(pod, path, name=f"workload-mount-{index}")
    return pod


@pytest.mark.cpu
@pytest.mark.snapshot_failure
def test_restore_into_a_pod_missing_a_mount_is_refused_by_path(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    try:
        k8s.create_pod(
            with_workload_mounts(
                snap.source_pod(config=config, run=run, gpu=False), WORKLOAD_MOUNTS
            )
        )
        source = snap.wait_for_pod_ready(config.namespace, run.source_pod)
        snap.wait_for_file(config.namespace, run.source_pod, snap.SOURCE_READY)
        snap.create_podsnapshot(
            config.namespace, run.snapshot_name, run.source_pod, source.metadata.uid
        )
        snap.wait_for_snapshot_ready(config.namespace, run.snapshot_name)

        k8s.delete_pod(config.namespace, run.source_pod)
        snap.wait_for_pod_deleted(config.namespace, run.source_pod)

        k8s.create_pod(
            with_workload_mounts(
                snap.restore_pod(
                    config=config, run=run, gpu=False, source_node=source.spec.node_name
                ),
                WORKLOAD_MOUNTS[:-1],
            )
        )
        pod = snap.wait_for_restored_condition(
            config.namespace, run.restore_pod, "False", "RestoreIncompatible"
        )

        refusal = snap.pod_condition(pod, snap.RESTORED_CONDITION)
        assert "mount" in refusal.message
        assert MISSING_MOUNT in refusal.message
        for present in WORKLOAD_MOUNTS[:-1]:
            assert present not in refusal.message

        assert_restore_events(config.namespace, run.restore_pod, {"RestoreIncompatible"})
        assert "RestoreFailed" not in restore_event_reasons(config.namespace, run.restore_pod)
        assert_placeholder_saw_no_restore(config, run)
    except Exception:
        snap.debug_dump(config, run)
        raise


@pytest.mark.cpu
@pytest.mark.snapshot_success
def test_restore_into_a_pod_with_every_mount_succeeds(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    try:
        k8s.create_pod(
            with_workload_mounts(
                snap.source_pod(config=config, run=run, gpu=False), WORKLOAD_MOUNTS
            )
        )
        source = snap.wait_for_pod_ready(config.namespace, run.source_pod)
        snap.wait_for_file(config.namespace, run.source_pod, snap.SOURCE_READY)
        snap.create_podsnapshot(
            config.namespace, run.snapshot_name, run.source_pod, source.metadata.uid
        )
        snap.wait_for_snapshot_ready(config.namespace, run.snapshot_name)

        k8s.delete_pod(config.namespace, run.source_pod)
        snap.wait_for_pod_deleted(config.namespace, run.source_pod)

        k8s.create_pod(
            with_workload_mounts(
                snap.restore_pod(
                    config=config, run=run, gpu=False, source_node=source.spec.node_name
                ),
                WORKLOAD_MOUNTS,
            )
        )
        snap.wait_for_restored_condition(
            config.namespace, run.restore_pod, "True", "RestoreSucceeded"
        )
        snap.wait_for_pod_ready(config.namespace, run.restore_pod, timeout=300)
        assert "RestoreIncompatible" not in restore_event_reasons(
            config.namespace, run.restore_pod
        )
    except Exception:
        snap.debug_dump(config, run)
        raise


@pytest.mark.cpu
@pytest.mark.snapshot_failure
def test_failed_restore_into_a_pod_missing_a_mount_names_the_mount(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    try:
        k8s.create_pod(
            with_workload_mounts(
                snap.source_pod(config=config, run=run, gpu=False), WORKLOAD_MOUNTS
            )
        )
        source = snap.wait_for_pod_ready(config.namespace, run.source_pod)
        snap.wait_for_file(config.namespace, run.source_pod, snap.SOURCE_READY)
        snap.create_podsnapshot(
            config.namespace, run.snapshot_name, run.source_pod, source.metadata.uid
        )
        snap.wait_for_snapshot_ready(config.namespace, run.snapshot_name)

        k8s.delete_pod(config.namespace, run.source_pod)
        snap.wait_for_pod_deleted(config.namespace, run.source_pod)

        body = with_workload_mounts(
            snap.restore_pod(
                config=config, run=run, gpu=False, source_node=source.spec.node_name
            ),
            WORKLOAD_MOUNTS[:-1],
        )
        body["metadata"]["annotations"]["nvidia.com/snapshot-skip-compat-check"] = "true"
        k8s.create_pod(body)

        pod = snap.wait_for_restored_condition(
            config.namespace, run.restore_pod, "False", "RestoreFailed"
        )

        failure = snap.pod_condition(pod, snap.RESTORED_CONDITION)
        assert MISSING_MOUNT in failure.message
        assert "binfmt_misc" not in failure.message

        assert_restore_events(config.namespace, run.restore_pod, {"RestoreFailed"})
        assert "RestoreIncompatible" not in restore_event_reasons(
            config.namespace, run.restore_pod
        )
    except Exception:
        snap.debug_dump(config, run)
        raise


@pytest.mark.cpu
@pytest.mark.snapshot_success
def test_direct_content_deletion_removes_complete_artifact_root(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    try:
        source, source_node = create_ready_source(config, run, gpu=False)
        snap.create_podsnapshot(
            config.namespace, run.snapshot_name, run.source_pod, source.metadata.uid
        )
        pod_snapshot, content = snap.wait_for_snapshot_ready(
            config.namespace, run.snapshot_name
        )
        content_name = content["metadata"]["name"]
        content_uid = content["metadata"]["uid"]
        assert "nvidia.com/podsnapshotcontent-artifact-cleanup" in content[
            "metadata"
        ].get("finalizers", [])
        parent_status = pod_snapshot.get("status", {})
        assert snap.artifact_root_exists(config, source_node, content_uid)
        snap.create_artifact_staging_file(config, source_node, content_uid)

        snap.delete_podsnapshotcontent(content_name)
        snap.wait_for_custom_object_deleted(
            None, content_name, snap.PODSNAPSHOTCONTENTS
        )
        snap.wait_for_artifact_root_absent(config, source_node, content_uid)

        surviving_parent = snap.get_custom_object(
            client.CustomObjectsApi(),
            config.namespace,
            run.snapshot_name,
            snap.PODSNAPSHOTS,
        )
        assert surviving_parent.get("status", {}) == parent_status
    except Exception:
        snap.debug_dump(config, run)
        raise


@pytest.mark.cpu
@pytest.mark.snapshot_success
def test_snapshot_deletion_cascades_content_and_artifact_cleanup(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    try:
        source, source_node = create_ready_source(config, run, gpu=False)
        snap.create_podsnapshot(
            config.namespace, run.snapshot_name, run.source_pod, source.metadata.uid
        )
        _, content = snap.wait_for_snapshot_ready(config.namespace, run.snapshot_name)
        content_name = content["metadata"]["name"]
        content_uid = content["metadata"]["uid"]

        snap.delete_podsnapshot(config.namespace, run.snapshot_name)
        snap.wait_for_custom_object_deleted(
            config.namespace, run.snapshot_name, snap.PODSNAPSHOTS
        )
        snap.wait_for_custom_object_deleted(
            None, content_name, snap.PODSNAPSHOTCONTENTS
        )
        snap.wait_for_artifact_root_absent(config, source_node, content_uid)
    except Exception:
        snap.debug_dump(config, run)
        raise


@pytest.mark.cpu
@pytest.mark.serial  # waits on the operator's node-wide sweep
@pytest.mark.snapshot_success
def test_orphan_sweep_reclaims_uid_root(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    try:
        _, source_node = create_ready_source(config, run, gpu=False)
        # The sweep deletes only a directory that is named by a content UID.
        orphan_uid = str(uuid.uuid4())
        snap.create_artifact_staging_file(
            config, source_node, orphan_uid, origin_cluster_id=snap.cluster_id()
        )
        # No exists check: the sweep can remove the directory before it runs.
        # The create raises if it fails, so the directory did exist.
        snap.wait_for_artifact_root_absent(
            config, source_node, orphan_uid, timeout=60
        )
    except Exception:
        snap.debug_dump(config, run)
        raise


RESTORE_SOURCE_SELECTED = "RestoreSourceSelected"
# A UID no PodSnapshotContent has, for a copy that names another checkpoint.
OTHER_CONTENT_UID = "00000000-0000-4000-8000-000000000000"


def require_node_cache(config: k8s.E2EConfig) -> None:
    # The CPU workflow installs with the node cache on and lists these tests as
    # required, so a skip here fails that job instead of passing quietly.
    if snap.node_cache_host_path(config) is None:
        pytest.skip("storage.nodeCache.enabled is off in this install")


def restore_from_snapshot(
    config: k8s.E2EConfig,
    run: snap.TestRun,
    source_node: str,
    checkpoint_observations: int,
) -> str:
    """Restore the run's snapshot, check the state, and return the source event."""
    k8s.delete_pod(config.namespace, run.source_pod)
    snap.wait_for_pod_deleted(config.namespace, run.source_pod)
    k8s.create_pod(
        snap.restore_pod(config=config, run=run, gpu=False, source_node=source_node)
    )
    snap.wait_for_restored_condition(
        config.namespace, run.restore_pod, "True", "RestoreSucceeded"
    )
    snap.wait_for_pod_ready(config.namespace, run.restore_pod, timeout=300)
    snap.assert_restored_state(
        config.namespace,
        run.restore_pod,
        source_token=run.source_token,
        restore_token=run.restore_token,
        checkpoint_observations=checkpoint_observations,
        gpu=False,
    )
    event = snap.wait_for_pod_event(
        config.namespace, run.restore_pod, RESTORE_SOURCE_SELECTED, timeout=60
    )
    return event.message or ""


def remove_node_cache_copy_after_restore(
    config: k8s.E2EConfig,
    run: snap.TestRun,
    node: str,
    content_uid: str,
) -> None:
    # The order the guide gives an administrator: no restore may still read a
    # copy when it is removed.
    if k8s.delete_pod(config.namespace, run.restore_pod):
        snap.wait_for_pod_deleted(config.namespace, run.restore_pod)
    snap.remove_node_cache_copy(config, run, node, content_uid)


def restore_with_node_cache_copy(
    config: k8s.E2EConfig,
    run: snap.TestRun,
    *,
    manifest_content_uid: str | None = None,
    damage_store: bool = False,
) -> str:
    """Checkpoint, place a copy in the node cache, restore, return the source event.

    ``damage_store`` makes the store's checkpoint unreadable first.
    """
    placed: tuple[str, str] | None = None
    try:
        _, source_node, checkpoint_observations = create_valid_checkpoint(
            config, run, gpu=False
        )
        _, content = snap.wait_for_snapshot_ready(config.namespace, run.snapshot_name)
        content_uid = content["metadata"]["uid"]
        placed = (source_node, content_uid)
        snap.place_node_cache_copy(
            config, run, source_node, content_uid, manifest_content_uid=manifest_content_uid
        )
        if damage_store:
            snap.corrupt_checkpoint_image(config, source_node, content_uid)
        return restore_from_snapshot(config, run, source_node, checkpoint_observations)
    except Exception:
        snap.debug_dump(config, run)
        raise
    finally:
        if placed:
            remove_node_cache_copy_after_restore(config, run, *placed)


@pytest.mark.cpu
@pytest.mark.snapshot_success
def test_restore_reads_a_node_cache_copy_instead_of_the_snapshot_store(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    """The event names the source; the damaged store proves it."""
    require_node_cache(config)
    message = restore_with_node_cache_copy(config, run, damage_store=True)
    assert message == "Restoring from the node cache"


@pytest.mark.cpu
@pytest.mark.snapshot_success
def test_restore_without_a_node_cache_copy_reads_the_snapshot_store(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    require_node_cache(config)
    try:
        _, source_node, checkpoint_observations = create_valid_checkpoint(
            config, run, gpu=False
        )
        message = restore_from_snapshot(config, run, source_node, checkpoint_observations)
        assert message == "Restoring from the snapshot store: this node holds no copy"
    except Exception:
        snap.debug_dump(config, run)
        raise


@pytest.mark.cpu
@pytest.mark.snapshot_success
def test_restore_ignores_a_node_cache_copy_of_another_checkpoint(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    """A copy at the right path whose manifest names another checkpoint."""
    require_node_cache(config)
    message = restore_with_node_cache_copy(
        config, run, manifest_content_uid=OTHER_CONTENT_UID
    )
    assert message == (
        "Restoring from the snapshot store: "
        "the copy on this node belongs to another checkpoint"
    )


def create_valid_checkpoint(
    config: k8s.E2EConfig,
    run: snap.TestRun,
    *,
    gpu: bool,
    memory_limit: str | None = None,
    handle_sigterm: bool = False,
) -> tuple[object, str, int]:
    source, source_node = create_ready_source(
        config, run, gpu=gpu, memory_limit=memory_limit, handle_sigterm=handle_sigterm
    )
    checkpoint_observations = snap.wait_for_state_observations(
        config.namespace,
        run.source_pod,
        run.source_token,
        gpu=gpu,
        minimum=2,
    )
    snap.create_podsnapshot(
        config.namespace, run.snapshot_name, run.source_pod, source.metadata.uid
    )
    pod_snapshot, content = snap.wait_for_snapshot_ready(config.namespace, run.snapshot_name)
    assert_podsnapshot_ready(pod_snapshot, content, source, source_node)
    return source, source_node, checkpoint_observations


def create_ready_source(
    config: k8s.E2EConfig,
    run: snap.TestRun,
    *,
    gpu: bool,
    annotations: dict[str, str] | None = None,
    memory_limit: str | None = None,
    handle_sigterm: bool = False,
    hooks_server: bool = False,
    release_dir: bool = False,
    extra_memory_mb: int | None = None,
) -> tuple[object, str]:
    pod = snap.source_pod(
        config=config,
        run=run,
        gpu=gpu,
        annotations=annotations,
        memory_limit=memory_limit,
        handle_sigterm=handle_sigterm,
        hooks_server=hooks_server,
        extra_memory_mb=extra_memory_mb,
    )
    k8s.create_pod(snap.add_release_dir(pod) if release_dir else pod)
    pod = snap.wait_for_pod_ready(config.namespace, run.source_pod)
    snap.wait_for_file(config.namespace, run.source_pod, snap.SOURCE_READY)
    return pod, pod.spec.node_name


def with_empty_dir(pod: dict[str, Any], path: str, name: str = "own-mount") -> dict[str, Any]:
    # An emptyDir at path in the Pod's first container.
    pod["spec"]["volumes"].append({"name": name, "emptyDir": {}})
    pod["spec"]["containers"][0]["volumeMounts"].append({"name": name, "mountPath": path})
    return pod


def restore_again_after_the_restored_process_dies(
    config: k8s.E2EConfig,
    run: snap.TestRun,
    *,
    gpu: bool,
    restart_agent: bool = False,
) -> None:
    """Kill the restored process, and check the container kubelet starts next.

    The restore Pod restarts its container, as the Pods of a Deployment do, so
    the agent restores the new container from the same PodSnapshot. Without the
    restore proxy, the container's own command outlives the restored process,
    so a liveness probe ends the container, as on such nodes in production.
    With restart_agent, the node's agent restarts between the two restores, and
    reads the restored container from the Pod. Shared by the CPU and GPU tests
    rather than copied into each.
    """
    try:
        _, source_node, checkpoint_observations = create_valid_checkpoint(config, run, gpu=gpu)
        k8s.delete_pod(config.namespace, run.source_pod)
        snap.wait_for_pod_deleted(config.namespace, run.source_pod)

        restore = snap.restore_pod(config=config, run=run, gpu=gpu, source_node=source_node)
        restore["spec"]["restartPolicy"] = "Always"
        proxy = snap.restore_proxy_on(config, source_node)
        if not proxy:
            # The container's own command does not reap the killed process, so kill -0 still finds it.
            alive = (
                f'pid="$(sed -n "s/^pid=//p" {snap.RESTORE_DONE})"; '
                'grep -q "^State:[[:space:]]*[^Z[:space:]]" "/proc/$pid/status"'
            )
            restore["spec"]["containers"][0]["livenessProbe"] = {
                "exec": {"command": ["sh", "-c", alive]},
                "periodSeconds": 1,
                "failureThreshold": 1,
            }
        k8s.create_pod(restore)
        snap.wait_for_restored_condition(
            config.namespace, run.restore_pod, "True", "RestoreSucceeded"
        )
        snap.wait_for_pod_ready(config.namespace, run.restore_pod, timeout=300)
        first = running_container_id(k8s.read_pod(config.namespace, run.restore_pod))
        assert first is not None
        if restart_agent:
            snap.restart_agent(config, source_node)

        # In the background, so the exec ends before the container does.
        k8s.exec_command(
            config.namespace,
            run.restore_pod,
            f"""set -euo pipefail
            restored_pid="$(sed -n 's/^pid=//p' {snap.RESTORE_DONE})"
            test -n "$restored_pid"
            (sleep 1; kill -KILL "$restored_pid") >/dev/null 2>&1 &
            """,
        )

        def started_again() -> str | None:
            container_id = running_container_id(k8s.read_pod(config.namespace, run.restore_pod))
            return container_id if container_id not in (None, first) else None

        second = snap.wait_for(
            f"container {snap.CONTAINER} of {run.restore_pod} to start again",
            started_again,
            timeout=300,
            poll_interval=2,
        )

        # The agent records the restored container just before it ends the
        # restore, so the condition read after it is the new restore's.
        def recorded_again() -> bool | None:
            annotations = snapshot_annotations(k8s.read_pod(config.namespace, run.restore_pod))
            recorded = annotations.get("nvidia.com/restore-container-ids")
            return True if recorded == f"{snap.CONTAINER}={second}" else None

        snap.wait_for(
            f"the restore of {run.restore_pod} to record container {second}",
            recorded_again,
            timeout=600,
            poll_interval=2,
        )
        snap.wait_for_restored_condition(
            config.namespace, run.restore_pod, "True", "RestoreSucceeded"
        )
        snap.wait_for_pod_ready(config.namespace, run.restore_pod, timeout=300)
        assert_restore_events(config.namespace, run.restore_pod, {"RestoreRepeated"})
        snap.assert_restored_state(
            config.namespace,
            run.restore_pod,
            source_token=run.source_token,
            restore_token=run.restore_token,
            checkpoint_observations=checkpoint_observations,
            gpu=gpu,
            proxy=proxy,
        )
        pod = k8s.read_pod(config.namespace, run.restore_pod)
        assert pod.status.container_statuses[0].restart_count == 1
    except Exception:
        snap.debug_dump(config, run)
        raise


def running_container_id(pod: object) -> str | None:
    """The ID of the running workload container, without its runtime scheme."""
    for status in pod.status.container_statuses or []:
        if status.name == snap.CONTAINER and status.container_id and status.state.running:
            return status.container_id.split("://", 1)[-1]
    return None


def assert_placeholder_saw_no_restore(config: k8s.E2EConfig, run: snap.TestRun) -> None:
    """The refused restore Pod's container has no restore-complete.

    A refusal needs no container, so it can land before the container starts.
    """
    snap.wait_for_container_running(config.namespace, run.restore_pod)
    assert not snap.file_present(config.namespace, run.restore_pod, snap.RESTORE_DONE)


def snapshot_annotations(pod: object) -> dict[str, str]:
    annotations = pod.metadata.annotations or {}
    return {
        key: value
        for key, value in annotations.items()
        if key.startswith(("nvidia.com/restore-", "nvidia.com/snapshot-"))
    }


def restored_container_ids(pod: object) -> str:
    """The nvidia.com/restore-container-ids the agent records for the Pod.

    The agent records each destination's running container, without its
    runtime scheme, before it ends the restore.
    """
    return ",".join(
        sorted(
            f"{status.name}={status.container_id.split('://', 1)[-1]}"
            for status in pod.status.container_statuses or []
            if status.container_id and status.state.running
        )
    )


def assert_recorded_environment(
    config: k8s.E2EConfig,
    run: snap.TestRun,
    source_node: str,
    source_image_id: str,
    manifest: dict,
    content: dict,
) -> None:
    """The device-free environment facts, in both the manifest and the content.

    Shared by the CPU and GPU environment tests rather than copied into each:
    these are assertions about a projection, so a change to it has to be able
    to fail in one place. The GPU test adds its device assertions on top.

    Every expectation is read from the node and the pod rather than from the
    manifest, so a projection that renamed or dropped a field is caught instead
    of being compared against itself.
    """
    node_info = k8s.read_node(source_node).status.node_info
    host = manifest["host"]
    assert host["kernelVersion"] == node_info.kernel_version
    assert host["cpuArch"] == node_info.architecture
    # Which flags count as instruction sets is the agent's list, so the node
    # cannot supply the whole expectation. It can say that every recorded flag
    # is one all its processors report, and that a sample of instruction sets
    # is recorded exactly when the node offers it.
    processors = snap.node_cpu_flags(config, source_node)
    offered = set.intersection(*processors)
    features = host["cpuFeatures"]
    assert features == sorted(set(features))
    assert set(features) <= offered
    for isa in ("sse2", "ssse3", "sse4_2", "avx", "avx2", "avx512f", "fp", "asimd", "sve2"):
        assert (isa in features) == (isa in offered), isa

    pod = k8s.read_pod(config.namespace, run.source_pod)
    container = next(c for c in pod.spec.containers if c.name == snap.CONTAINER)
    limits = (container.resources.limits or {}) if container.resources else {}
    recorded_pod = manifest["k8s"]
    assert recorded_pod["image"] == container.image
    if source_image_id:
        assert recorded_pod["imageId"] == source_image_id
    else:
        # Missing CRI image_id is a supported unknown, not a failed capture.
        # Verify omission rather than skipping this environment test.
        assert "imageId" not in recorded_pod
    assert recorded_pod["memoryLimit"] == limits["memory"]
    # This pod sets no CPU limit, and an absent value is recorded as absent
    # rather than invented, which is what makes it refuse nothing later.
    assert "cpu" not in limits
    assert "cpuLimit" not in recorded_pod

    published = content["status"]["source"]
    assert published["node"] == {
        "name": source_node,
        "architecture": node_info.architecture,
        "kernelVersion": node_info.kernel_version,
        "cpuFeatures": features,
    }
    # Exact equality, because the CPU limit this pod never set must stay
    # absent here as well as in the manifest.
    expected_pod = {
        "image": container.image,
        "memory": limits["memory"],
    }
    if source_image_id:
        expected_pod["imageDigest"] = source_image_id.split("://")[-1].rsplit("@", 1)[-1]
    assert published["pod"] == expected_pod


def assert_podsnapshot_ready(
    pod_snapshot: dict,
    content: dict,
    source: object,
    source_node: str,
) -> None:
    ready = snap.condition(pod_snapshot, "Ready")
    assert ready and ready.get("status") == "True"
    failed = snap.condition(pod_snapshot, "Failed")
    assert failed is None or failed.get("status") != "True"
    assert pod_snapshot["status"]["boundSnapshotContentName"] == content["metadata"]["name"]

    content_ready = snap.condition(content, "Ready")
    assert content_ready and content_ready.get("status") == "True"
    assert content_ready.get("reason") == "Captured"
    content_failed = snap.condition(content, "Failed")
    assert content_failed is None or content_failed.get("status") != "True"
    assert content["spec"]["source"]["podRef"]["name"] == source.metadata.name
    assert content["spec"]["source"]["podRef"]["uid"] == source.metadata.uid
    assert content["spec"]["source"]["podRef"]["containers"] == [snap.CONTAINER]
    assert content["spec"]["source"]["nodeName"] == source_node
    assert content["metadata"].get("labels", {}).get("nvidia.com/snapshot-node") == source_node


def assert_restore_events(
    namespace: str,
    pod_name: str,
    expected_reasons: set[str],
    *,
    timeout: int = 45,
) -> None:
    def observed() -> set[str] | None:
        reasons = restore_event_reasons(namespace, pod_name)
        return reasons if expected_reasons.issubset(reasons) else None

    def detail() -> str:
        return f"saw={sorted(restore_event_reasons(namespace, pod_name))}"

    reasons = snap.wait_for(
        f"restore events {sorted(expected_reasons)} for {namespace}/{pod_name}",
        observed,
        timeout,
        detail=detail,
    )
    missing = expected_reasons - reasons
    assert not missing, f"missing restore events {missing}; saw {sorted(reasons)}"


def restore_event_reasons(namespace: str, pod_name: str) -> set[str]:
    events = k8s.list_events(namespace)
    return {
        event.reason
        for event in events
        if event.involved_object and event.involved_object.name == pod_name
    }


def restore_event_messages(namespace: str, pod_name: str, reason: str) -> list[str]:
    events = [
        event
        for event in k8s.list_events(namespace)
        if event.involved_object
        and event.involved_object.name == pod_name
        and event.reason == reason
    ]
    events.sort(key=lambda event: event.metadata.creation_timestamp)
    return [event.message for event in events]


def restore_event_count(namespace: str, pod_name: str, reason: str) -> int:
    """How many times the pod was told this, not how many objects say it.

    Repeated events are aggregated into one object with a count, so counting
    objects would report one no matter how often the agent repeated itself.
    """
    return sum(
        event.count or 1
        for event in k8s.list_events(namespace)
        if event.involved_object
        and event.involved_object.name == pod_name
        and event.reason == reason
    )


# A Pod that sets this annotation to "cold-start" asks the agent to run the
# container's own command, in place, in a destination whose restore failed or
# was refused. The condition keeps its reason and says what happened.
RESTORE_FAILURE_POLICY_ANNOTATION = "nvidia.com/restore-failure-policy"
FALLBACK_SENTENCE = "Falling back to the container command"
RESTORE_FAILED_FILE = f"{snap.SENTINEL_DIR}/restore-failed"
# What RESTORE_COMMAND runs once the restore proxy has replaced itself with it.
COLD_STARTED_COMMAND = "sleep infinity"
# While the proxy is PID 1, its command line ends with the container command
# ("... snapshot-restore-proxy -- /bin/bash -lc exec sleep infinity"), so the
# command alone cannot tell a waiting proxy from a command that runs.
RESTORE_PROXY_BINARY = "snapshot-restore-proxy"


def asking_for_cold_start(pod: dict[str, Any]) -> dict[str, Any]:
    pod["metadata"]["annotations"][RESTORE_FAILURE_POLICY_ANNOTATION] = "cold-start"
    return pod


def restored_message(pod: object) -> str:
    return snap.pod_condition(pod, snap.RESTORED_CONDITION).message or ""


def pid_1_command(config: k8s.E2EConfig, pod: str, container: str | None = None) -> str:
    output = k8s.exec_command(
        config.namespace,
        pod,
        "printf 'pid1=[%s]\\n' \"$(tr '\\0' ' ' < /proc/1/cmdline)\"",
        container=container,
    )
    match = re.search(r"pid1=\[(.*)\]", output, re.DOTALL)
    assert match, f"no PID 1 command line in the exec output: {output!r}"
    return match.group(1).strip()


def cold_started_pid_1(cmdline: str) -> bool:
    return COLD_STARTED_COMMAND in cmdline and RESTORE_PROXY_BINARY not in cmdline


def wait_for_cold_start(
    config: k8s.E2EConfig, pod: str, container: str = snap.CONTAINER
) -> None:
    """The restore proxy has become the container's command, and nothing restarted."""
    snap.wait_for(
        f"{COLD_STARTED_COMMAND!r} to be PID 1 of {container} in {pod}",
        lambda: True
        if cold_started_pid_1(pid_1_command(config, pod, container))
        else None,
        timeout=90,
        poll_interval=2,
    )
    statuses = {
        status.name: status
        for status in k8s.read_pod(config.namespace, pod).status.container_statuses or []
    }
    assert statuses[container].restart_count == 0, "a cold start must not restart the container"
    assert statuses[container].state.running is not None


def damaged_checkpoint(
    config: k8s.E2EConfig, run: snap.TestRun, image: str = "manifest.yaml"
) -> str:
    """A checkpoint whose restore fails, and the node it is on.

    The default damages the manifest. The restore reads it first, before it
    changes the container, so the failure leaves the container as it found it,
    which is the failure a cold start is for. The preflight check skips an
    unreadable manifest and leaves the report to the restore.

    "inventory.img" damages a CRIU image instead. CRIU reads it after the
    restore has started to change the container, so that failure cannot be
    cold started.
    """
    _, source_node, _ = create_valid_checkpoint(config, run, gpu=False)
    _, content = snap.wait_for_snapshot_ready(config.namespace, run.snapshot_name)
    snap.corrupt_checkpoint_image(config, source_node, content["metadata"]["uid"], image)
    k8s.delete_pod(config.namespace, run.source_pod)
    snap.wait_for_pod_deleted(config.namespace, run.source_pod)
    return source_node


def wait_for_pod_phase(config: k8s.E2EConfig, pod: str, phase: str) -> None:
    snap.wait_for(
        f"{pod} to be {phase}",
        lambda: True if k8s.read_pod(config.namespace, pod).status.phase == phase else None,
        timeout=60,
        poll_interval=2,
    )


# The agent records the destinations it promised a cold start in this Pod
# annotation, as JSON: destination -> {state, containerID, refused, podUID}. A
# restarted agent reads it back, so it never reads the text of the condition.
COLD_START_STATUS_ANNOTATION = "nvidia.com/restore-cold-start-status"
SKIP_COMPAT_CHECK_ANNOTATION = "nvidia.com/snapshot-skip-compat-check"


def cold_start_status(config: k8s.E2EConfig, pod: str) -> dict[str, Any]:
    raw = (k8s.read_pod(config.namespace, pod).metadata.annotations or {}).get(
        COLD_START_STATUS_ANNOTATION
    )
    return json.loads(raw) if raw else {}


def container_id_in(config: k8s.E2EConfig, pod: str, container: str) -> str:
    for status in k8s.read_pod(config.namespace, pod).status.container_statuses or []:
        if status.name == container:
            return status.container_id.split("://", 1)[-1]
    raise AssertionError(f"{pod} has no status for container {container}")


def assert_cold_start_recorded(
    config: k8s.E2EConfig,
    pod: str,
    destinations: list[str],
    *,
    refused: bool,
    states: tuple[str, ...] = ("held", "started"),
) -> None:
    """The agent wrote down each cold start before it asked for it.

    The entry names the container that was held, so a restarted agent leaves a
    container that kubelet started again alone. refused is true for a
    destination whose restore preflight refused: its restore proxy keeps running
    and the agent never ends it.
    """
    status = cold_start_status(config, pod)
    assert sorted(status) == sorted(destinations), status
    pod_uid = k8s.read_pod(config.namespace, pod).metadata.uid
    for destination in destinations:
        entry = status[destination]
        assert entry["state"] in states, entry
        assert entry["containerID"] == container_id_in(config, pod, destination), entry
        assert entry.get("refused", False) is refused, entry
        assert entry["podUID"] == pod_uid, entry


def annotate_pod(config: k8s.E2EConfig, pod: str, annotations: dict[str, str]) -> None:
    client.CoreV1Api().patch_namespaced_pod(
        pod, config.namespace, {"metadata": {"annotations": annotations}}
    )


def restart_agent(config: k8s.E2EConfig, node: str, timeout: int = 180) -> None:
    """Delete the node's agent and wait for its replacement to be ready."""
    old = snap.checkpoint_agent_pod(config, node)
    k8s.delete_pod(config.namespace, old)

    def replaced() -> bool | None:
        agents = [
            agent
            for agent in k8s.list_snapshot_pods(config.namespace, config.release, "snapshot-agent")
            if agent.spec.node_name == node
            and agent.metadata.name != old
            and agent.metadata.deletion_timestamp is None
        ]
        return True if len(agents) == 1 and k8s.pod_containers_ready(agents[0]) else None

    snap.wait_for(f"a new agent on {node}", replaced, timeout=timeout, poll_interval=3)


@pytest.mark.cpu
@pytest.mark.snapshot_failure
def test_failed_restore_starts_the_container_command_when_the_pod_asked_for_a_cold_start(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    if not snap.restore_proxy():
        pytest.skip("a cold start needs the restore proxy")
    try:
        source_node = damaged_checkpoint(config, run)

        k8s.create_pod(
            asking_for_cold_start(
                snap.restore_pod(config=config, run=run, gpu=False, source_node=source_node)
            )
        )
        pod = snap.wait_for_restored_condition(
            config.namespace, run.restore_pod, "False", "RestoreFailed"
        )

        message = restored_message(pod)
        assert message.endswith(f"{FALLBACK_SENTENCE}."), message
        wait_for_cold_start(config, run.restore_pod)
        assert_cold_start_recorded(config, run.restore_pod, [snap.CONTAINER], refused=False)
        assert_restore_events(
            config.namespace, run.restore_pod, {"RestoreFailed", "ColdStartRequested"}
        )
        # The agent asked for a cold start and nothing else: it did not also end
        # the restore the way it does without the feature.
        assert not snap.file_present(config.namespace, run.restore_pod, RESTORE_FAILED_FILE)
        # The failure is still the pod's: the snapshot stays a correct record.
        pod_snapshot, _ = snap.wait_for_snapshot_ready(
            config.namespace, run.snapshot_name, timeout=60
        )
        assert snap.condition(pod_snapshot, "Ready")["status"] == "True"
    except Exception:
        snap.debug_dump(config, run)
        raise


@pytest.mark.cpu
@pytest.mark.snapshot_failure
def test_failed_restore_does_not_cold_start_when_the_pod_did_not_ask(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    if not snap.restore_proxy():
        pytest.skip("a cold start needs the restore proxy")
    try:
        source_node = damaged_checkpoint(config, run)

        k8s.create_pod(
            snap.restore_pod(config=config, run=run, gpu=False, source_node=source_node)
        )
        pod = snap.wait_for_restored_condition(
            config.namespace, run.restore_pod, "False", "RestoreFailed"
        )

        assert FALLBACK_SENTENCE not in restored_message(pod)
        assert cold_start_status(config, run.restore_pod) == {}, "nothing was promised"
        assert_restore_events(config.namespace, run.restore_pod, {"RestoreFailed"})
        # Without a cold start the restore ends the container: the Pod fails. A
        # cold started command would keep the Pod running.
        wait_for_pod_phase(config, run.restore_pod, "Failed")
        time.sleep(RESTORE_RESYNC_SECONDS)
        reasons = restore_event_reasons(config.namespace, run.restore_pod)
        assert not {"ColdStartRequested", "ColdStartNotPossible"} & reasons, sorted(reasons)
    except Exception:
        snap.debug_dump(config, run)
        raise


@pytest.mark.cpu
@pytest.mark.snapshot_failure
def test_restore_that_changed_the_container_is_not_cold_started_even_when_the_pod_asked(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    """A failure after the restore began to change the container.

    The container may hold part of the checkpoint, so its own command would
    start on top of that. The agent says why, and ends the restore as it does
    without the feature.
    """
    if not snap.restore_proxy():
        pytest.skip("a cold start needs the restore proxy")
    try:
        source_node = damaged_checkpoint(config, run, image="inventory.img")

        k8s.create_pod(
            asking_for_cold_start(
                snap.restore_pod(config=config, run=run, gpu=False, source_node=source_node)
            )
        )
        pod = snap.wait_for_restored_condition(
            config.namespace, run.restore_pod, "False", "RestoreFailed"
        )

        assert FALLBACK_SENTENCE not in restored_message(pod)
        assert cold_start_status(config, run.restore_pod) == {}, "nothing was promised"
        assert_restore_events(
            config.namespace, run.restore_pod, {"RestoreFailed", "ColdStartNotPossible"}
        )
        why = next(
            event.message
            for event in k8s.list_events(config.namespace)
            if event.involved_object
            and event.involved_object.name == run.restore_pod
            and event.reason == "ColdStartNotPossible"
        )
        assert "changed the container" in why, why
        wait_for_pod_phase(config, run.restore_pod, "Failed")
        assert "ColdStartRequested" not in restore_event_reasons(
            config.namespace, run.restore_pod
        )
    except Exception:
        snap.debug_dump(config, run)
        raise


@pytest.mark.cpu
@pytest.mark.snapshot_failure
def test_refused_restore_starts_the_container_command_when_the_pod_asked_for_a_cold_start(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    if not snap.restore_proxy():
        pytest.skip("a cold start needs the restore proxy")
    try:
        _, source_node, _ = create_valid_checkpoint(
            config, run, gpu=False, memory_limit=CAPTURE_MEMORY_LIMIT
        )
        k8s.delete_pod(config.namespace, run.source_pod)
        snap.wait_for_pod_deleted(config.namespace, run.source_pod)

        k8s.create_pod(
            asking_for_cold_start(
                snap.restore_pod(
                    config=config,
                    run=run,
                    gpu=False,
                    source_node=source_node,
                    memory_limit=SMALLER_MEMORY_LIMIT,
                )
            )
        )
        pod = snap.wait_for_restored_condition(
            config.namespace, run.restore_pod, "False", "RestoreIncompatible"
        )

        message = restored_message(pod)
        assert "memory-limit" in message, "the reason keeps saying why the restore was refused"
        assert message.endswith(f"{FALLBACK_SENTENCE}."), message
        wait_for_cold_start(config, run.restore_pod)
        assert_cold_start_recorded(config, run.restore_pod, [snap.CONTAINER], refused=True)
        assert_restore_events(
            config.namespace, run.restore_pod, {"RestoreIncompatible", "ColdStartRequested"}
        )
        assert not snap.file_present(config.namespace, run.restore_pod, RESTORE_FAILED_FILE)
        assert "RestoreFailed" not in restore_event_reasons(config.namespace, run.restore_pod)
    except Exception:
        snap.debug_dump(config, run)
        raise


def kill_pid_1_from_the_node(
    config: k8s.E2EConfig, pod: str, node: str, container: str = snap.CONTAINER
) -> None:
    """Kill PID 1 of a container from its node, as the OOM killer does.

    The kernel drops a signal that a container sends to its own PID 1 when that
    process has no handler for it, and sleep has none. The node's agent shares
    the host PID namespace, so it finds the process there and kills it.
    """
    pid_namespace = k8s.exec_command(
        config.namespace, pod, "readlink /proc/1/ns/pid", container=container
    ).strip()
    assert re.fullmatch(r"pid:\[\d+\]", pid_namespace), pid_namespace
    output = k8s.exec_command(
        config.namespace,
        snap.checkpoint_agent_pod(config, node),
        f"""killed=0
        for proc in /proc/[0-9]*; do
          [ "$(readlink "$proc/ns/pid" 2>/dev/null)" = '{pid_namespace}' ] || continue
          grep -Eq '^NSpid:.*[[:space:]]1$' "$proc/status" 2>/dev/null || continue
          kill -KILL "${{proc#/proc/}}" && killed=$((killed + 1))
        done
        echo "killed=$killed"
        """,
        container=snap.AGENT_CONTAINER,
    )
    assert "killed=1" in output, output


@pytest.mark.cpu
@pytest.mark.snapshot_failure
def test_cold_started_container_that_starts_again_is_restored_again(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    """A container that starts again after a cold start gets a new restore.

    Kubelet starts the container again with the restore proxy as PID 1, and the
    proxy waits for the agent. The agent restores the new container. The node
    refuses it again, so the new container cold starts too, and the Pod is
    ready once its command runs.
    """
    if not snap.restore_proxy():
        pytest.skip("a cold start needs the restore proxy")
    try:
        _, source_node, _ = create_valid_checkpoint(
            config, run, gpu=False, memory_limit=CAPTURE_MEMORY_LIMIT
        )
        k8s.delete_pod(config.namespace, run.source_pod)
        snap.wait_for_pod_deleted(config.namespace, run.source_pod)
        restore = asking_for_cold_start(
            snap.restore_pod(
                config=config,
                run=run,
                gpu=False,
                source_node=source_node,
                memory_limit=SMALLER_MEMORY_LIMIT,
            )
        )
        restore["spec"]["restartPolicy"] = "Always"
        container = restore["spec"]["containers"][0]
        # A cold start writes no restore-done, so the container is ready once
        # the restore proxy is no longer its PID 1.
        del container["startupProbe"]
        container["readinessProbe"] = {
            "exec": {"command": ["sh", "-c", f"! grep -q {RESTORE_PROXY_BINARY} /proc/1/cmdline"]},
            "periodSeconds": 1,
        }
        k8s.create_pod(restore)
        snap.wait_for_restored_condition(
            config.namespace, run.restore_pod, "False", "RestoreIncompatible"
        )
        wait_for_cold_start(config, run.restore_pod)
        first = running_container_id(k8s.read_pod(config.namespace, run.restore_pod))
        assert first is not None

        kill_pid_1_from_the_node(config, run.restore_pod, source_node)

        def started_again() -> str | None:
            container_id = running_container_id(k8s.read_pod(config.namespace, run.restore_pod))
            return container_id if container_id not in (None, first) else None

        second = snap.wait_for(
            f"container {snap.CONTAINER} of {run.restore_pod} to start again",
            started_again,
            timeout=300,
            poll_interval=2,
        )
        snap.wait_for(
            f"the agent to hold container {second} of {run.restore_pod} for a cold start",
            lambda: True
            if cold_start_status(config, run.restore_pod).get(snap.CONTAINER, {}).get("containerID")
            == second
            else None,
            timeout=300,
            poll_interval=2,
        )
        snap.wait_for(
            f"{COLD_STARTED_COMMAND!r} to be PID 1 of the new container in {run.restore_pod}",
            lambda: True
            if cold_started_pid_1(pid_1_command(config, run.restore_pod))
            else None,
            timeout=90,
            poll_interval=2,
        )
        snap.wait_for_pod_ready(config.namespace, run.restore_pod, timeout=120)

        pod = k8s.read_pod(config.namespace, run.restore_pod)
        assert pod.status.container_statuses[0].restart_count == 1
        assert running_container_id(pod) == second
        assert snap.pod_condition(pod, snap.RESTORED_CONDITION).reason == "RestoreIncompatible"
        assert restored_message(pod).endswith(f"{FALLBACK_SENTENCE}."), restored_message(pod)
        assert snapshot_annotations(pod).get("nvidia.com/restore-container-ids") == (
            f"{snap.CONTAINER}={second}"
        )
        assert_cold_start_recorded(config, run.restore_pod, [snap.CONTAINER], refused=True)
        assert_restore_events(
            config.namespace,
            run.restore_pod,
            {"RestoreIncompatible", "RestoreRepeated", "ColdStartRequested"},
        )
        assert restore_event_count(config.namespace, run.restore_pod, "ColdStartRequested") == 2
        assert not snap.file_present(config.namespace, run.restore_pod, RESTORE_FAILED_FILE)
    except Exception:
        snap.debug_dump(config, run)
        raise


@pytest.mark.cpu
@pytest.mark.snapshot_failure
def test_failed_restore_of_two_containers_cold_starts_both_when_the_pod_asked(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    if not snap.restore_proxy():
        pytest.skip("a cold start needs the restore proxy")
    try:
        source_node = damaged_checkpoint(config, run)

        restore_pod, _ = snap.multi_restore_pod(config=config, run=run, source_node=source_node)
        k8s.create_pod(asking_for_cold_start(restore_pod))
        pod = snap.wait_for_restored_condition(
            config.namespace, run.restore_pod, "False", "RestoreFailed"
        )

        message = restored_message(pod)
        assert message.endswith(f"{FALLBACK_SENTENCE} for engine-0, engine-1."), message
        for destination in ("engine-0", "engine-1"):
            wait_for_cold_start(config, run.restore_pod, destination)
        assert_cold_start_recorded(
            config, run.restore_pod, ["engine-0", "engine-1"], refused=False
        )
        assert_restore_events(
            config.namespace, run.restore_pod, {"RestoreFailed", "ColdStartRequested"}
        )
        assert restore_event_count(config.namespace, run.restore_pod, "ColdStartRequested") == 2
    except Exception:
        snap.debug_dump(config, run)
        raise


@pytest.mark.cpu
@pytest.mark.snapshot_failure
@pytest.mark.serial  # restarts the agent of the node, which other restores use
def test_cold_started_pod_keeps_its_command_through_a_skip_request_and_an_agent_restart(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    """Nothing that happens after a cold start takes the command away.

    A skip request on a refused Pod that cold started does not open the restore
    again, because a restore would work on the user's command and not on the
    restore proxy. The request does nothing. A restarted agent reads the cold
    start status that it recorded and finds that the command runs.
    """
    if not snap.restore_proxy():
        pytest.skip("a cold start needs the restore proxy")
    try:
        _, source_node, _ = create_valid_checkpoint(
            config, run, gpu=False, memory_limit=CAPTURE_MEMORY_LIMIT
        )
        k8s.delete_pod(config.namespace, run.source_pod)
        snap.wait_for_pod_deleted(config.namespace, run.source_pod)
        k8s.create_pod(
            asking_for_cold_start(
                snap.restore_pod(
                    config=config,
                    run=run,
                    gpu=False,
                    source_node=source_node,
                    memory_limit=SMALLER_MEMORY_LIMIT,
                )
            )
        )
        pod = snap.wait_for_restored_condition(
            config.namespace, run.restore_pod, "False", "RestoreIncompatible"
        )
        assert restored_message(pod).endswith(f"{FALLBACK_SENTENCE}."), restored_message(pod)
        wait_for_cold_start(config, run.restore_pod)
        assert_cold_start_recorded(config, run.restore_pod, [snap.CONTAINER], refused=True)

        annotate_pod(config, run.restore_pod, {SKIP_COMPAT_CHECK_ANNOTATION: "true"})
        # A resync is the longest it can take to look at the Pod again.
        time.sleep(RESTORE_RESYNC_SECONDS)
        wait_for_cold_start(config, run.restore_pod)
        pod = k8s.read_pod(config.namespace, run.restore_pod)
        assert snap.pod_condition(pod, snap.RESTORED_CONDITION).reason == "RestoreIncompatible"
        assert not snap.file_present(config.namespace, run.restore_pod, RESTORE_FAILED_FILE)

        restart_agent(config, source_node)
        snap.wait_for(
            f"the agent to find the cold start of {run.restore_pod} started",
            lambda: True
            if cold_start_status(config, run.restore_pod).get(snap.CONTAINER, {}).get("state")
            == "started"
            else None,
            timeout=120,
            poll_interval=3,
        )
        wait_for_cold_start(config, run.restore_pod)
        assert not snap.file_present(config.namespace, run.restore_pod, RESTORE_FAILED_FILE)
    except Exception:
        snap.debug_dump(config, run)
        raise


# The cases below stop the agent, or restart it, around a cold start. The record
# of the cold start, not the text of the condition, tells a new agent what the
# old one chose.
AGENT_COMPONENT = "snapshot-agent"
PAUSE_AGENT_KEY = "snapshot-e2e.nvidia.com/pause-agent"
AGENT_RESTARTED = "the agent restarted before the cold start was requested"
RESULT_LOST = "The agent restarted before it wrote the restore result."
RESTORE_COMPLETE_FILE = f"{snap.SENTINEL_DIR}/restore-complete"


def proxy_is_pid_1(config: k8s.E2EConfig, pod: str, container: str) -> bool:
    return RESTORE_PROXY_BINARY in pid_1_command(config, pod, container)


def agent_pods(config: k8s.E2EConfig) -> list[Any]:
    return k8s.list_snapshot_pods(config.namespace, config.release, AGENT_COMPONENT)


def wait_for_agent_ready(config: k8s.E2EConfig, node: str) -> None:
    def ready() -> bool | None:
        for pod in agent_pods(config):
            if (
                pod.spec.node_name == node
                and pod.metadata.deletion_timestamp is None
                and k8s.pod_containers_ready(pod)
            ):
                return True
        return None

    snap.wait_for(f"a ready agent Pod on {node}", ready, timeout=300, poll_interval=2)


@contextlib.contextmanager
def agent_paused(config: k8s.E2EConfig) -> Iterator[None]:
    """No agent Pod runs inside this block. They all come back afterwards.

    The DaemonSet gets a node selector that no node has, and loses it again in
    the finally block.
    """
    daemonsets = k8s.list_snapshot_daemonsets(
        config.namespace, config.release, AGENT_COMPONENT
    )
    assert len(daemonsets) == 1, [daemonset.metadata.name for daemonset in daemonsets]
    name = daemonsets[0].metadata.name

    def select(value: str | None) -> None:
        client.AppsV1Api().patch_namespaced_daemon_set(
            name,
            config.namespace,
            {
                "spec": {
                    "template": {"spec": {"nodeSelector": {PAUSE_AGENT_KEY: value}}}
                }
            },
        )

    select("true")
    try:
        snap.wait_for(
            "the agent Pods to stop",
            lambda: True if not agent_pods(config) else None,
            timeout=180,
            poll_interval=2,
        )
        yield
    finally:
        select(None)

        def back() -> bool | None:
            current = k8s.list_snapshot_daemonsets(
                config.namespace, config.release, AGENT_COMPONENT
            )[0]
            return (
                True
                if k8s.daemonset_observed(current) and k8s.daemonset_ready(current)
                else None
            )

        snap.wait_for(
            "the agent DaemonSet to be ready again", back, timeout=300, poll_interval=3
        )


def require_pause_agent() -> None:
    if os.environ.get("CS_PAUSE_AGENT") != "true":
        pytest.skip("pauses the agent DaemonSet; set CS_PAUSE_AGENT=true to run it")


def write_restored_condition(config: k8s.E2EConfig, pod: str, message: str) -> None:
    """Write the condition by hand, as an agent did before it stopped."""
    now = datetime.datetime.now(datetime.UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    client.CoreV1Api().patch_namespaced_pod_status(
        pod,
        config.namespace,
        {
            "status": {
                "conditions": [
                    {
                        "type": snap.RESTORED_CONDITION,
                        "status": "False",
                        "reason": "RestoreFailed",
                        "message": message,
                        "lastTransitionTime": now,
                    }
                ]
            }
        },
    )


def plant_cold_start_record(
    config: k8s.E2EConfig, pod: str, destinations: list[str], *, refused: bool = False
) -> None:
    """Write the record of a cold start that is held and has no trigger yet."""
    uid = k8s.read_pod(config.namespace, pod).metadata.uid
    record = {
        destination: {
            "state": "held",
            "containerID": container_id_in(config, pod, destination),
            "podUID": uid,
            **({"refused": True} if refused else {}),
        }
        for destination in destinations
    }
    annotate_pod(config, pod, {COLD_START_STATUS_ANNOTATION: json.dumps(record)})


# The agent writes this when a restore ends, in the same update as the
# condition: destination=container ID, comma separated. A terminal Pod without
# it looks like one that an older agent restored, and the agent then rewrites
# its condition with a message about the older agent.
RESTORE_CONTAINER_IDS_ANNOTATION = "nvidia.com/restore-container-ids"


def plant_restore_container_ids(
    config: k8s.E2EConfig, pod: str, destinations: list[str]
) -> None:
    """Write the container IDs of a restore that ended, as the old agent did."""
    ids = ",".join(
        f"{destination}={container_id_in(config, pod, destination)}"
        for destination in sorted(destinations)
    )
    annotate_pod(config, pod, {RESTORE_CONTAINER_IDS_ANNOTATION: ids})


def wait_for_containers_running(
    config: k8s.E2EConfig, pod: str, names: list[str]
) -> None:
    def running() -> bool | None:
        statuses = {
            status.name: status
            for status in k8s.read_pod(config.namespace, pod).status.container_statuses
            or []
        }
        return (
            True
            if all(n in statuses and statuses[n].state.running for n in names)
            else None
        )

    snap.wait_for(f"{names} to run in {pod}", running, timeout=180, poll_interval=2)


def wait_for_cold_start_states(
    config: k8s.E2EConfig, pod: str, destinations: list[str], state: str
) -> None:
    snap.wait_for(
        f"the cold start record of {pod} to say {state} for {destinations}",
        lambda: (
            True
            if all(
                cold_start_status(config, pod).get(d, {}).get("state") == state
                for d in destinations
            )
            else None
        ),
        timeout=180,
        poll_interval=3,
    )


def event_messages(config: k8s.E2EConfig, pod: str, reason: str) -> list[str]:
    return [
        event.message
        for event in k8s.list_events(config.namespace)
        if event.involved_object
        and event.involved_object.name == pod
        and event.reason == reason
    ]


def waiting_restore_pod(
    config: k8s.E2EConfig, run: snap.TestRun
) -> tuple[str, list[str]]:
    """A restore Pod that waits for a snapshot that does not exist yet.

    The agent keeps it pending and restores nothing, so the restore proxy is
    PID 1 of both containers. It returns the node and the container names.
    """
    agents = agent_pods(config)
    assert len(agents) == 1, "this test needs one agent, on the only workload node"
    node = agents[0].spec.node_name
    destinations = ["engine-0", "engine-1"]
    restore_pod, _ = snap.multi_restore_pod(config=config, run=run, source_node=node)
    k8s.create_pod(asking_for_cold_start(restore_pod))
    wait_for_containers_running(config, run.restore_pod, destinations)
    for destination in destinations:
        assert proxy_is_pid_1(config, run.restore_pod, destination)
    return node, destinations


@pytest.mark.cpu
@pytest.mark.snapshot_failure
@pytest.mark.serial  # restarts the agent of the node, which other restores use
def test_agent_restart_leaves_a_cold_start_that_already_started(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    """A new agent finds the command running and changes nothing.

    The trigger was taken, or PID 1 is the command, so the agent never kills it.
    It marks the record entry started, and it does not write the condition again.
    """
    if not snap.restore_proxy():
        pytest.skip("a cold start needs the restore proxy")
    try:
        source_node = damaged_checkpoint(config, run)
        k8s.create_pod(
            asking_for_cold_start(
                snap.restore_pod(
                    config=config, run=run, gpu=False, source_node=source_node
                )
            )
        )
        pod = snap.wait_for_restored_condition(
            config.namespace, run.restore_pod, "False", "RestoreFailed"
        )
        message = restored_message(pod)
        assert message.endswith(f"{FALLBACK_SENTENCE}."), message
        wait_for_cold_start(config, run.restore_pod)
        before = k8s.read_pod(
            config.namespace, run.restore_pod
        ).status.container_statuses[0]

        restart_agent(config, source_node)
        # The new agent finds the terminal Pod at start-up and checks the record.
        wait_for_cold_start_states(config, run.restore_pod, [snap.CONTAINER], "started")
        # A resync is the longest it can take to look at the Pod again.
        time.sleep(RESTORE_RESYNC_SECONDS)

        after_pod = k8s.read_pod(config.namespace, run.restore_pod)
        after = after_pod.status.container_statuses[0]
        assert restored_message(after_pod) == message, (
            "the restarted agent rewrote the message"
        )
        assert_cold_start_recorded(
            config,
            run.restore_pod,
            [snap.CONTAINER],
            refused=False,
            states=("started",),
        )
        assert cold_started_pid_1(pid_1_command(config, run.restore_pod))
        assert after.restart_count == 0, "the restarted agent restarted the container"
        assert after.container_id == before.container_id
        assert not snap.file_present(
            config.namespace, run.restore_pod, RESTORE_FAILED_FILE
        )
        assert "ColdStartNotPossible" not in restore_event_reasons(
            config.namespace, run.restore_pod
        )
    except Exception:
        snap.debug_dump(config, run)
        raise


@pytest.mark.cpu
@pytest.mark.snapshot_failure
@pytest.mark.serial  # stops the agent, which other restores use
def test_agent_restart_before_the_trigger_ends_the_cold_start_as_before(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    """The agent stopped after it recorded the cold start, before it wrote a trigger.

    The test builds that state. The restore Pod waits, and the proxy is PID 1 of
    both containers. With the agent stopped, the test writes the record (held)
    and the condition, as the old agent did. The new agent reads the record. It
    finds no trigger and the proxy as PID 1, so it ends both containers as it
    does for a restore that did not ask, and says why. It does not write the
    condition again.
    """
    if not snap.restore_proxy():
        pytest.skip("a cold start needs the restore proxy")
    require_pause_agent()
    try:
        node, destinations = waiting_restore_pod(config, run)
        chosen = (
            "Restore failed for all 2 destination container(s) from PodSnapshot "
            f"{run.snapshot_name}: engine-0: planted; engine-1: planted. "
            f"{FALLBACK_SENTENCE} for engine-0, engine-1."
        )
        with agent_paused(config):
            plant_cold_start_record(config, run.restore_pod, destinations)
            plant_restore_container_ids(config, run.restore_pod, destinations)
            write_restored_condition(config, run.restore_pod, chosen)
        wait_for_agent_ready(config, node)

        wait_for_cold_start_states(config, run.restore_pod, destinations, "ended")
        assert (
            restored_message(k8s.read_pod(config.namespace, run.restore_pod)) == chosen
        ), "the restarted agent rewrote the message"
        assert_restore_events(
            config.namespace, run.restore_pod, {"ColdStartNotPossible"}
        )
        messages = event_messages(config, run.restore_pod, "ColdStartNotPossible")
        for destination in destinations:
            assert any(
                f"container {destination} " in message and AGENT_RESTARTED in message
                for message in messages
            ), messages
        # The same ending as a restore that did not ask: the containers stop.
        wait_for_pod_phase(config, run.restore_pod, "Failed")
        assert "ColdStartRequested" not in restore_event_reasons(
            config.namespace, run.restore_pod
        )
    except Exception:
        snap.debug_dump(config, run)
        raise


@pytest.mark.cpu
@pytest.mark.snapshot_failure
@pytest.mark.serial  # stops the agent, which other restores use
@pytest.mark.parametrize(
    ("refused", "reason"),
    [(False, "RestoreFailed"), (True, "RestoreIncompatible")],
    ids=["failed", "refused"],
)
def test_agent_restart_between_the_record_and_the_condition_finishes_the_pod_from_the_record(
    config: k8s.E2EConfig,
    run: snap.TestRun,
    refused: bool,
    reason: str,
) -> None:
    """The agent stopped after it recorded the cold start, before it wrote the condition.

    The test plants the record (held) and no condition. The new agent must not
    restore the Pod again, because a container may run its own command. It checks
    each destination, and it writes the condition from the record. A failed
    destination with no trigger ends the old way. A refused destination keeps its
    proxy, as a refusal does without a cold start.
    """
    if not snap.restore_proxy():
        pytest.skip("a cold start needs the restore proxy")
    require_pause_agent()
    try:
        node, destinations = waiting_restore_pod(config, run)
        with agent_paused(config):
            plant_cold_start_record(
                config, run.restore_pod, destinations, refused=refused
            )
        wait_for_agent_ready(config, node)

        pod = snap.wait_for_restored_condition(
            config.namespace, run.restore_pod, "False", reason
        )
        assert restored_message(pod) == RESULT_LOST, restored_message(pod)
        wait_for_cold_start_states(config, run.restore_pod, destinations, "ended")
        assert "ColdStartRequested" not in restore_event_reasons(
            config.namespace, run.restore_pod
        )

        if refused:
            # A refused destination is not killed. Its proxy keeps running, and
            # no restore went into it.
            time.sleep(RESTORE_RESYNC_SECONDS)
            for destination in destinations:
                assert proxy_is_pid_1(config, run.restore_pod, destination)
                assert not snap.file_present(
                    config.namespace,
                    run.restore_pod,
                    RESTORE_COMPLETE_FILE,
                    container=destination,
                )
                assert not snap.file_present(
                    config.namespace,
                    run.restore_pod,
                    RESTORE_FAILED_FILE,
                    container=destination,
                )
            assert (
                k8s.read_pod(config.namespace, run.restore_pod).status.phase
                == "Running"
            )
        else:
            # No trigger exists, so the destinations end as they do for a restore
            # that did not ask.
            wait_for_pod_phase(config, run.restore_pod, "Failed")
    except Exception:
        snap.debug_dump(config, run)
        raise
