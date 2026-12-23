# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Cluster-free checks for which suite namespaces the slot wait may delete."""

from datetime import datetime, timedelta, timezone
from email.message import Message
from urllib.error import HTTPError

import pytest
from kubernetes import client

from snapshot_e2e.infra import suite_slot
from snapshot_e2e.infra.github_jobs import job_is_over
from snapshot_e2e.infra.setup import RUN_ATTEMPT_LABEL, RUN_ID_LABEL, RUNNER_NAME_ANNOTATION


CREATED = datetime(2026, 12, 21, 12, 10, tzinfo=timezone.utc)


def stamp(moment: datetime) -> str:
    return moment.strftime("%Y-%m-%dT%H:%M:%SZ")


def job(runner="runner-a", status="completed", started=-5, completed=30):
    """A GitHub job that started and ended this many minutes around CREATED."""
    return {
        "runner_name": runner,
        "status": status,
        "started_at": stamp(CREATED + timedelta(minutes=started)),
        "completed_at": None if completed is None else stamp(CREATED + timedelta(minutes=completed)),
    }


def namespace(name, run_id="100", attempt="1", runner="runner-a", checked=None, minute=0):
    annotations = {}
    if runner:
        annotations[RUNNER_NAME_ANNOTATION] = runner
    if checked:
        annotations[suite_slot.LIVENESS_CHECKED_ANNOTATION] = stamp(checked)
    return client.V1Namespace(
        metadata=client.V1ObjectMeta(
            name=name,
            labels={RUN_ID_LABEL: run_id, RUN_ATTEMPT_LABEL: attempt},
            annotations=annotations,
            creation_timestamp=CREATED + timedelta(minutes=minute),
        )
    )


class FakeGitHub:
    usable = True

    def __init__(self, jobs=(), completed=False, error=None):
        self.jobs = list(jobs)
        self.completed = completed
        self.error = error
        self.asked = []

    def attempt_jobs(self, run_id, attempt):
        self.asked.append((run_id, attempt))
        if self.error:
            raise self.error
        return self.jobs

    def attempt_completed(self, run_id, attempt):
        self.asked.append((run_id, attempt))
        if self.error:
            raise self.error
        return self.completed


@pytest.fixture(autouse=True)
def no_stamp(monkeypatch):
    stamped = []
    monkeypatch.setattr(suite_slot, "stamp_checked", stamped.append)
    return stamped


def test_a_completed_job_that_ran_when_the_namespace_was_made_is_over():
    assert job_is_over([job()], "runner-a", CREATED)


@pytest.mark.parametrize(
    "jobs",
    [
        [job(status="in_progress", completed=None)],
        [job(status="queued", completed=None)],
        [job(), job(status="in_progress", started=40, completed=None)],
        [job(completed=None)],
        [job(runner="runner-b")],
        [job(started=-60, completed=-30)],
        [job(started=30, completed=60)],
        [],
    ],
    ids=[
        "in progress",
        "queued",
        "same runner still runs another job",
        "no completion time",
        "another runner",
        "ended before the namespace",
        "started after the namespace",
        "no jobs",
    ],
)
def test_a_job_that_may_still_run_is_not_over(jobs):
    assert not job_is_over(jobs, "runner-a", CREATED)


def test_only_a_namespace_ahead_with_a_completed_job_is_dead():
    line = [
        namespace("dead", run_id="100", runner="runner-a"),
        namespace("alive", run_id="100", runner="runner-b", minute=1),
        namespace("me", run_id="200", runner="runner-c", minute=2),
        namespace("behind", run_id="100", runner="runner-a", minute=3),
    ]
    github = FakeGitHub([job("runner-a"), job("runner-b", status="in_progress", completed=None)])

    assert list(suite_slot.find_dead(line, "me", github)) == ["dead"]
    assert github.asked == [(100, 1)]


def test_an_earlier_attempt_of_this_run_is_dead_without_asking_github():
    line = [
        namespace("old", run_id="200", attempt="1"),
        namespace("me", run_id="200", attempt="2", minute=1),
    ]
    github = FakeGitHub()

    assert list(suite_slot.find_dead(line, "me", github)) == ["old"]
    assert list(suite_slot.find_dead(line, "me", None)) == ["old"]
    assert github.asked == []


def test_a_recently_checked_run_is_not_asked_about_again(no_stamp):
    now = datetime.now(timezone.utc)
    line = [
        namespace("checked", run_id="100", checked=now - timedelta(seconds=30)),
        namespace("stale", run_id="300", checked=now - timedelta(seconds=600), minute=1),
        namespace("me", run_id="200", minute=2),
    ]
    github = FakeGitHub([job()])

    assert list(suite_slot.find_dead(line, "me", github)) == ["stale"]
    assert github.asked == [(300, 1)]
    assert no_stamp == ["stale"]


def test_a_namespace_without_a_runner_name_waits_for_its_whole_run():
    line = [namespace("unnamed", runner=None), namespace("me", run_id="200", minute=1)]

    assert suite_slot.find_dead(line, "me", FakeGitHub([job()], completed=False)) == {}
    assert list(suite_slot.find_dead(line, "me", FakeGitHub(completed=True))) == ["unnamed"]


def test_a_namespace_from_a_manual_run_is_left_alone():
    line = [namespace("manual", run_id="manual"), namespace("me", run_id="200", minute=1)]
    github = FakeGitHub([job()], completed=True)

    assert suite_slot.find_dead(line, "me", github) == {}
    assert github.asked == []


@pytest.mark.parametrize(("code", "usable"), [(403, False), (429, False), (500, True)])
def test_a_github_error_deletes_nothing(code, usable):
    line = [namespace("ahead"), namespace("me", run_id="200", minute=1)]
    github = FakeGitHub(error=HTTPError("https://api.github.com", code, "refused", Message(), None))

    assert suite_slot.find_dead(line, "me", github) == {}
    assert github.usable is usable
