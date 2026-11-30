# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Checkpoint retry: what an operator sees when a checkpoint is retried.

SNEP-394 asks that each attempt and the final outcome be attributable through
the Kubernetes API. A checkpoint whose dump runs the node's staging volume out
of room part-written is the case retry exists for: once when the room comes
back and the retry wins, once when it does not and the retries run out. Plus a
clean checkpoint, which must spend none of the retries it was given, and what
the agent reports about the CRIU it runs, since a dump failure is attributed to
a build by it.

The two recovery paths a failed dump can take are not separated here; see the
pull request for why, and for where they are covered instead.
"""

from __future__ import annotations

import re

import pytest

from snapshot_e2e import k8s
from snapshot_e2e import lifecycle as snap

from test_snapshot_lifecycle import create_ready_source

ATTEMPT_FAILED = "CheckpointAttemptFailed"

# What becomes of the workload a failed checkpoint had suspended.
SOURCE_OUTCOMES = ("SourcePodResumed", "SourcePodTerminated", "SourcePodTerminationFailed")

# Large enough that the dump cannot fit the margin left in staging, small
# enough to hold on a CI node alongside everything else.
EXTRA_MEMORY_MB = 192

# Room for CRIU's metadata, so the dump starts and then runs out rather than
# failing before it begins. A failure before the dump is a different reason.
STAGING_MARGIN_BYTES = 32 * 1024 * 1024

# Enough attempts that freeing the volume does not have to beat the first
# retry. Repeats back off 2s, then 4s, then 8s, so a later attempt still finds
# the room even if the drain lands after one or two of them.
RECOVERY_RETRY_LIMIT = 5


def attempt_failed_events(namespace: str, pod: str) -> list[str]:
    """Messages of every per-attempt failure reported against one source pod."""
    return [
        event.message
        for event in k8s.list_events(
            namespace,
            field_selector={"involvedObject.name": pod, "reason": ATTEMPT_FAILED},
        )
    ]


def source_outcome_events(namespace: str, pod: str) -> list[tuple[str, str]]:
    """Reason and message of every source-outcome event for one source pod."""
    return [
        (event.reason, event.message)
        for event in k8s.list_events(namespace, field_selector={"involvedObject.name": pod})
        if event.reason in SOURCE_OUTCOMES
    ]


@pytest.mark.snapshot_success
@pytest.mark.cpu
def test_a_checkpoint_that_succeeds_carries_its_limit_and_spends_none(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    # One clean checkpoint answers both halves of the quiet path. The request's
    # limit has to reach PodSnapshotContent, because the agent reads the
    # content and never the request, so a value that stopped at the request
    # would go unused. And with retries available, none may be spent: a
    # checkpoint that worked first time must not read as though it was retried.
    asked = 3
    try:
        source, _ = create_ready_source(config, run, gpu=False)
        snap.create_podsnapshot(
            config.namespace,
            run.snapshot_name,
            run.source_pod,
            source.metadata.uid,
            retry_limit=asked,
        )
        _, content = snap.wait_for_snapshot_ready(config.namespace, run.snapshot_name)

        assert content["spec"].get("checkpointRetryLimit") == asked, (
            f"the content carries the request's limit, unchanged: {content['spec']}"
        )
        assert attempt_failed_events(config.namespace, run.source_pod) == [], (
            "a checkpoint that succeeded first time must report no failed attempt"
        )
        ready = snap.condition(content, "Ready")
        assert ready and "retries" not in ready.get("message", ""), ready
    except Exception:
        snap.debug_dump(config, run)
        raise


@pytest.mark.snapshot_success
@pytest.mark.cpu
@pytest.mark.serial
def test_a_checkpoint_succeeds_on_a_retry_once_staging_frees(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    # The outcome retry exists for. Every other failure here proves it gives up
    # correctly, which is worth nothing on its own: this is the case that says
    # spending the attempts ever pays, and the only one where the checkpoint
    # the user asked for is the thing they get.
    #
    # Serial for the same reason as the test below: staging is memory-backed
    # and shared by every checkpoint on the node, so filling it cannot overlap.
    node = None
    try:
        source, node = create_ready_source(
            config, run, gpu=False, extra_memory_mb=EXTRA_MEMORY_MB
        )
        snap.fill_staging(config, node, leave_bytes=STAGING_MARGIN_BYTES)

        snap.create_podsnapshot(
            config.namespace,
            run.snapshot_name,
            run.source_pod,
            source.metadata.uid,
            retry_limit=RECOVERY_RETRY_LIMIT,
        )

        # Freed once an attempt has actually failed on it, rather than on a
        # timer: what is under test is a retry finding room the attempt before
        # it did not, so the shortage has to have bitten first.
        snap.wait_for(
            "an attempt to fail on the full staging volume",
            lambda: attempt_failed_events(config.namespace, run.source_pod) or None,
            timeout=300,
            poll_interval=0.5,
        )
        snap.drain_staging(config, node)

        _, content = snap.wait_for_snapshot_ready(
            config.namespace, run.snapshot_name, timeout=600
        )

        attempts = attempt_failed_events(config.namespace, run.source_pod)
        assert any("StagingUnavailable" in message for message in attempts), (
            f"the checkpoint has to have failed on staging before it won: {attempts}"
        )
        assert snap.condition(content, "Failed") is None, (
            f"a checkpoint that recovered carries no failure: {content.get('status')}"
        )
        ready = snap.condition(content, "Ready")
        assert ready and ready.get("status") == "True", content
    except Exception:
        snap.debug_dump(config, run)
        raise
    finally:
        if node:
            snap.drain_staging(config, node)


@pytest.mark.snapshot_failure
@pytest.mark.cpu
@pytest.mark.serial
def test_a_dump_that_runs_out_of_staging_spends_its_retries(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    # The case retry exists for: a dump that fails on a shortage that could
    # clear. Staging is memory-backed and shared by every capture on the node,
    # so this test runs alone — hence the serial marker.
    #
    # The source holds anonymous memory so its image cannot fit the margin
    # left free, and the margin leaves room for CRIU's metadata so the dump
    # starts before it runs out. Filling staging entirely would fail earlier,
    # under a different reason.
    node = None
    try:
        source, node = create_ready_source(
            config, run, gpu=False, extra_memory_mb=EXTRA_MEMORY_MB
        )
        snap.fill_staging(config, node, leave_bytes=STAGING_MARGIN_BYTES)

        snap.create_podsnapshot(
            config.namespace,
            run.snapshot_name,
            run.source_pod,
            source.metadata.uid,
            retry_limit=1,
        )
        _, content = snap.wait_for_snapshot_failed(
            config.namespace, run.snapshot_name, timeout=300
        )
        assert content is not None

        failed = snap.condition(content, "Failed")
        assert failed, content
        assert failed.get("reason") == "RetriesExhausted", (
            f"a shortage that could clear is retried until the budget is gone: {failed}"
        )
        assert "retries" in failed.get("message", ""), (
            f"the message names what was spent reaching it: {failed.get('message')!r}"
        )

        attempts = attempt_failed_events(config.namespace, run.source_pod)
        assert attempts, "every attempt a retry follows is reported on the source pod"
        assert any("StagingUnavailable" in message for message in attempts), (
            f"staging running out is reported as its own shortage: {attempts}"
        )

        # The dump suspends the workload before it runs out, so the owner is
        # owed an answer about it. Which outcome depends on whether the agent
        # repeated the dump or took a fresh attempt, so only the ending is
        # asserted: nothing may be left suspended once the checkpoint is over.
        outcomes = source_outcome_events(config.namespace, run.source_pod)
        assert outcomes, "a checkpoint that suspended the workload reports what became of it"
        assert any(reason == "SourcePodTerminated" for reason, _ in outcomes), (
            f"the workload is ended once no further attempt will run: {outcomes}"
        )
    except Exception:
        snap.debug_dump(config, run)
        raise
    finally:
        if node:
            snap.drain_staging(config, node)


@pytest.mark.cpu
def test_the_agent_reports_the_criu_build_it_runs(
    config: k8s.E2EConfig,
    run: snap.TestRun,
) -> None:
    # CRIU is pinned by the agent image rather than by this repository, and the
    # default reference is a development branch where every commit reports the
    # same version. A bug report quoting the version alone cannot say which
    # build produced a dump, so the agent names the commit beside it.
    #
    # Read off whichever agent is running: they all run the same image and log
    # the same line, so a workload would cost a checkpoint's setup to learn
    # nothing more.
    try:
        agents = k8s.list_snapshot_pods(config.namespace, config.release, "snapshot-agent")
        assert agents, "the install has no node agent to ask"
        startup = [
            line
            for line in snap.agent_startup_log(config, agents[0].spec.node_name).splitlines()
            if "Starting snapshot agent" in line
        ]
        assert startup, (
            "the agent logs what it starts with; read instead: "
            f"{snap.agent_startup_log(config, agents[0].spec.node_name)[-2000:]!r}"
        )

        reported = re.search(r'"criu_version":\s*"([^"]+)"', startup[-1])
        assert reported, f"the startup line names the CRIU it runs: {startup[-1]}"

        # What `criu --version` states: a version, and for a build from git the
        # GitID beside it. The agent builds from criu-dev by default, so the
        # GitID is what tells two builds reporting the same version apart.
        version = reported.group(1)
        assert re.fullmatch(r"\d+(\.\d+)+ \(\S+\)", version), (
            "a development build is named by the commit it was built at, not by "
            f"its version alone: {version!r}"
        )
    except Exception:
        snap.debug_dump(config, run)
        raise
