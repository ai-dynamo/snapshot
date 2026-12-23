# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Ask GitHub whether the job that owns a GPU E2E suite namespace is completed.

suite_slot uses this to free the slot of a job that lost its runner. It reads
job states through the GitHub REST API with the job token.
"""

from __future__ import annotations

import http.client
import json
import os
import urllib.request
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta

from snapshot_e2e.infra.setup import log


GITHUB_TIMEOUT_SECONDS = 20
GITHUB_MAX_PAGES = 10
# The token is missing a permission, or the rate limit is used up. Asking again
# during this wait would not help.
GITHUB_GIVE_UP = (401, 403, 429)
GITHUB_ERRORS = (OSError, ValueError, http.client.HTTPException)
# GitHub's clock and the cluster's clock can differ.
OWNER_SLACK = timedelta(minutes=2)


@dataclass
class GitHub:
    api: str
    repository: str
    token: str
    usable: bool = True

    @classmethod
    def from_env(cls) -> GitHub | None:
        token = os.environ.get("GH_TOKEN") or os.environ.get("GITHUB_TOKEN")
        repository = os.environ.get("GITHUB_REPOSITORY")
        if not token or not repository:
            log(
                "No GitHub token or repository: only the namespaces of this run's "
                "earlier attempts are checked for a finished job"
            )
            return None
        api = os.environ.get("GITHUB_API_URL", "https://api.github.com").rstrip("/")
        return cls(api, repository, token)

    def get(self, path: str) -> dict:
        request = urllib.request.Request(
            f"{self.api}/repos/{self.repository}/actions/{path}",
            headers={
                "Accept": "application/vnd.github+json",
                "Authorization": f"Bearer {self.token}",
                "User-Agent": "snapshot-e2e-suite-slot",
                "X-GitHub-Api-Version": "2022-11-28",
            },
        )
        with urllib.request.urlopen(request, timeout=GITHUB_TIMEOUT_SECONDS) as response:
            return json.load(response)

    def attempt_completed(self, run_id: int, attempt: int) -> bool:
        return self.get(f"runs/{run_id}/attempts/{attempt}").get("status") == "completed"

    def attempt_jobs(self, run_id: int, attempt: int) -> list[dict]:
        jobs: list[dict] = []
        for page in range(1, GITHUB_MAX_PAGES + 1):
            body = self.get(f"runs/{run_id}/attempts/{attempt}/jobs?per_page=100&page={page}")
            jobs.extend(body.get("jobs") or [])
            if not body.get("jobs") or len(jobs) >= body.get("total_count", 0):
                return jobs
        # A job that still runs could be on a page that was not read.
        raise ValueError(f"run {run_id} attempt {attempt} has more than {len(jobs)} jobs")


def parse_time(value: str | None) -> datetime | None:
    try:
        parsed = datetime.fromisoformat(value)
    except (TypeError, ValueError):
        return None
    return parsed if parsed.tzinfo else None


def job_is_over(jobs: Sequence[dict], runner: str, created: datetime) -> bool:
    """Report whether the job that ran on `runner` and created the namespace is completed."""
    mine = [job for job in jobs if job.get("runner_name") == runner]
    if any(job.get("status") != "completed" for job in mine):
        return False
    # A runner name can serve more than one job of a run. The owner is the job
    # that ran when the namespace was created.
    for job in mine:
        started = parse_time(job.get("started_at"))
        completed = parse_time(job.get("completed_at"))
        if started and completed and started - OWNER_SLACK <= created <= completed + OWNER_SLACK:
            return True
    return False
