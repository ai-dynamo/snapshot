# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Wait for one of a limited number of GPU E2E suite slots on the host cluster.

Every GPU, framework and upgrade suite creates its own vCluster on the same GPU
nodes and installs Snapshot in it, which places an agent Pod on every GPU node.
Once a node has no room for another agent, the next suite's agents stay Pending
and its setup times out. So a suite first waits for a slot.

A suite's host namespace is its place in line. This creates it, labelled
snapshot-e2e=true like every suite's host namespace, and the suite starts once
its namespace is among the oldest of those namespaces, up to the limit. The
suite's vCluster cleanup deletes the namespace, which frees the slot, so there
is nothing to release. A namespace that is being deleted holds no slot.

A suite that loses its runner never runs its cleanup, so its namespace would
keep its place in line. While a suite waits, it asks GitHub about the jobs that
own the namespaces ahead of it, and deletes a namespace whose job is completed.
A namespace carries its run, its attempt and its runner name, which together
name one job. A namespace without a runner name is deleted once its whole run
attempt is completed. Before a suite asks about a run attempt, it stamps the
oldest namespace of that attempt, and the other suites do not ask again for
LIVENESS_SECONDS, so the number of requests does not grow with the line. If
GitHub cannot be asked, the namespace stays until the stale cleanup deletes it.

The limit is recomputed while a suite waits: how many suite budgets fit into
what the tightest GPU node has left after every Pod outside the slot-holding
namespaces, capped by the free GPUs on the nodes the suite's workloads can use,
keeping one suite of headroom. If the limit cannot be computed, the last limit
stays, or FALLBACK_LIMIT if there is none.

Namespaces created in the same second are ordered by name, so the first check
waits SETTLE_SECONDS for every namespace that could sort ahead to exist.
"""

from __future__ import annotations

import argparse
import http.client
import json
import os
import random
import shutil
import subprocess
import time
import urllib.error
import urllib.request
from collections import Counter, defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from kubernetes import client
from kubernetes.client import ApiException
from kubernetes.utils import parse_quantity
from urllib3.exceptions import HTTPError

from snapshot_e2e.infra import preflight
from snapshot_e2e.infra.setup import (
    RUN_ATTEMPT_LABEL,
    RUN_ID_LABEL,
    RUNNER_NAME_ANNOTATION,
    create_host_namespace,
    log,
    node_sync_selector,
)
from snapshot_e2e.workloads import workload_scheduling


E2E_NAMESPACE_SELECTOR = "snapshot-e2e=true"
GPU_NODE_LABEL = "nvidia.com/gpu.present"
GPU_RESOURCE = "nvidia.com/gpu"
AGENT_ARCHITECTURES = ("amd64", "arm64")
FALLBACK_LIMIT = 6
SETTLE_SECONDS = 5
POLL_SECONDS = 20
LIMIT_REFRESH_SECONDS = 60
REPORT_SECONDS = 60
REQUEST_TIMEOUT_SECONDS = 60
DEFAULT_TIMEOUT_MINUTES = 175
# The chart's default agent and PageBroker requests (10 CPUs, 33 GiB) plus the
# hostpath mapper and vCluster's own Pods.
SUITE_CPU = Decimal("10.5")
SUITE_MEMORY = Decimal(34 * 2**30)
SUITE_GPUS = Decimal(2)
API_ERRORS = (ApiException, HTTPError)
LIVENESS_CHECKED_ANNOTATION = "snapshot.github/liveness-checked-at"
LIVENESS_SECONDS = 180
# Suites that start together would otherwise all ask GitHub in the same second,
# before any of them has stamped a namespace.
LIVENESS_JITTER_SECONDS = 30
GITHUB_TIMEOUT_SECONDS = 20
GITHUB_MAX_PAGES = 10
# The token is missing a permission, or the rate limit is used up. Asking again
# during this wait would not help.
GITHUB_GIVE_UP = (401, 403, 429)
GITHUB_ERRORS = (OSError, ValueError, http.client.HTTPException)
# GitHub's clock and the cluster's clock can differ.
OWNER_SLACK = timedelta(minutes=2)
DELETE_TIMEOUT_SECONDS = 180


class CapacityError(RuntimeError):
    pass


@dataclass(frozen=True)
class Limit:
    value: int
    detail: str
    computed: bool = True


def describe(exc: Exception) -> str:
    if isinstance(exc, ApiException):
        return f"{exc.status} {exc.reason}"
    return str(exc)


def annotate(level: str, title: str, message: str) -> None:
    escaped = message.replace("%", "%25").replace("\r", "%0D").replace("\n", "%0A")
    print(f"::{level} title={title}::{escaped}", flush=True)


def run_without_slot(exc: Exception) -> int:
    annotate(
        "warning",
        "Running without a suite slot",
        f"the suite slots could not be checked: {describe(exc)}",
    )
    return 0


def quantities(values: dict[str, str] | None) -> Counter[str]:
    return Counter({name: parse_quantity(value) for name, value in (values or {}).items()})


def container_requests(container: client.V1Container) -> Counter[str]:
    return quantities(container.resources.requests if container.resources else None)


def pod_requests(pod: client.V1Pod) -> Counter[str]:
    requests: Counter[str] = Counter()
    for container in pod.spec.containers or []:
        requests.update(container_requests(container))
    sidecars: Counter[str] = Counter()
    init_peak: Counter[str] = Counter()
    for container in pod.spec.init_containers or []:
        if container.restart_policy == "Always":
            sidecars.update(container_requests(container))
        else:
            init_peak |= container_requests(container) + sidecars
    requests.update(sidecars)
    requests |= init_peak
    requests.update(quantities(pod.spec.overhead))
    return requests


def agent_nodes(nodes: Sequence[client.V1Node]) -> list[client.V1Node]:
    synced = node_sync_selector(nodes)
    eligible = []
    for node in nodes:
        labels = node.metadata.labels or {}
        if (
            all(labels.get(key) == value for key, value in synced.items())
            and labels.get(GPU_NODE_LABEL) == "true"
            and labels.get("kubernetes.io/arch") in AGENT_ARCHITECTURES
        ):
            eligible.append(node)
    return eligible


def compute_limit(
    nodes: Sequence[client.V1Node], pods: Sequence[client.V1Pod], holders: set[str]
) -> Limit:
    eligible = agent_nodes(nodes)
    if not eligible:
        raise CapacityError(f"no node the vCluster syncs is labelled {GPU_NODE_LABEL}=true")
    selector = workload_scheduling(cpu_only=False)["nodeSelector"]
    gpu_nodes = {
        node.metadata.name
        for node in eligible
        if all((node.metadata.labels or {}).get(key) == value for key, value in selector.items())
    }
    if not gpu_nodes:
        raise CapacityError(f"no synced GPU node matches the workload node selector {selector}")

    used: defaultdict[str, Counter[str]] = defaultdict(Counter)
    for pod in pods:
        if pod.spec.node_name and pod.metadata.namespace not in holders:
            used[pod.spec.node_name].update(pod_requests(pod))

    room = []
    free_gpus = Decimal(0)
    for node in eligible:
        allocatable = quantities(node.status.allocatable if node.status else None)
        taken = used[node.metadata.name]
        cpu = allocatable["cpu"] - taken["cpu"]
        memory = allocatable["memory"] - taken["memory"]
        fit = max(int(min(cpu / SUITE_CPU, memory / SUITE_MEMORY)), 0)
        room.append((fit, node.metadata.name, cpu, memory))
        if node.metadata.name in gpu_nodes:
            free_gpus += max(allocatable[GPU_RESOURCE] - taken[GPU_RESOURCE], Decimal(0))

    node_fit, name, cpu, memory = min(room)
    gpu_fit = int(free_gpus / SUITE_GPUS)
    fit = min(node_fit, gpu_fit)
    limit = max(fit - 1, min(fit, 1))
    return Limit(
        limit,
        f"suite limit {limit}: the tightest of {len(eligible)} GPU nodes, {name}, has "
        f"{cpu:.1f} CPUs and {memory / 2**30:.0f} GiB free outside the slot holders, room for "
        f"{node_fit} suites of {SUITE_CPU} CPUs and {SUITE_MEMORY / 2**30:.0f} GiB; "
        f"{free_gpus:.0f} free GPUs on the {len(gpu_nodes)} nodes the workloads can use fit "
        f"{gpu_fit} suites of {SUITE_GPUS}",
    )


def refresh_limit(previous: Limit | None, holders: set[str]) -> Limit:
    core = client.CoreV1Api()
    try:
        nodes = core.list_node(_request_timeout=REQUEST_TIMEOUT_SECONDS).items
        pods = [
            pod
            for node in agent_nodes(nodes)
            for pod in core.list_pod_for_all_namespaces(
                field_selector=f"spec.nodeName={node.metadata.name},"
                "status.phase!=Succeeded,status.phase!=Failed",
                _request_timeout=REQUEST_TIMEOUT_SECONDS,
            ).items
        ]
        fresh = compute_limit(nodes, pods, holders)
    except (*API_ERRORS, CapacityError, ValueError, ArithmeticError) as exc:
        value = previous.value if previous else FALLBACK_LIMIT
        source = "kept from the last check" if previous else "the fallback"
        fresh = Limit(
            value,
            f"suite limit {value}, {source}: the GPU nodes could not be read: {describe(exc)}",
            computed=False,
        )
    if previous is None or not (previous.computed and fresh.computed) or fresh.value != previous.value:
        log(fresh.detail)
    return fresh


def reload_config() -> None:
    # The runner renews the kubeconfig's short-lived client certificate on disk, not in this process.
    try:
        preflight.load_config(None, None)
    except RuntimeError as exc:
        log(f"Could not reload the host kubeconfig: {exc}")


def queue() -> list[client.V1Namespace]:
    items = client.CoreV1Api().list_namespace(
        label_selector=E2E_NAMESPACE_SELECTOR, _request_timeout=REQUEST_TIMEOUT_SECONDS
    ).items
    live = [item for item in items if item.metadata.deletion_timestamp is None]
    live.sort(key=lambda item: (item.metadata.creation_timestamp, item.metadata.name))
    return live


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


def run_attempt(item: client.V1Namespace) -> tuple[int, int] | None:
    labels = item.metadata.labels or {}
    try:
        return int(labels[RUN_ID_LABEL]), int(labels[RUN_ATTEMPT_LABEL])
    except (KeyError, ValueError):
        return None


def runner_name(item: client.V1Namespace) -> str | None:
    return (item.metadata.annotations or {}).get(RUNNER_NAME_ANNOTATION)


def recently_checked(item: client.V1Namespace, now: datetime) -> bool:
    stamp = parse_time((item.metadata.annotations or {}).get(LIVENESS_CHECKED_ANNOTATION))
    return stamp is not None and abs((now - stamp).total_seconds()) < LIVENESS_SECONDS


def stamp_checked(name: str) -> None:
    stamp = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    body = {"metadata": {"annotations": {LIVENESS_CHECKED_ANNOTATION: stamp}}}
    try:
        client.CoreV1Api().patch_namespace(name, body, _request_timeout=REQUEST_TIMEOUT_SECONDS)
    except API_ERRORS:
        # Without the stamp the other suites ask GitHub too. Nothing else changes.
        pass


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


def ask_github(
    github: GitHub, run_id: int, attempt: int, items: Sequence[client.V1Namespace]
) -> dict[str, str]:
    """Return the namespaces of one run attempt whose job is over, each with the reason."""
    # Namespaces from a branch without the runner name cannot be matched to a job.
    if not all(runner_name(item) for item in items) and github.attempt_completed(run_id, attempt):
        return {
            item.metadata.name: f"run {run_id} attempt {attempt} is completed" for item in items
        }
    named = [item for item in items if runner_name(item)]
    if not named:
        return {}
    jobs = github.attempt_jobs(run_id, attempt)
    return {
        item.metadata.name: f"its job on runner {runner_name(item)} in run {run_id} "
        f"attempt {attempt} is completed"
        for item in named
        if job_is_over(jobs, runner_name(item), item.metadata.creation_timestamp)
    }


def find_dead(
    line: Sequence[client.V1Namespace], identity: str, github: GitHub | None
) -> dict[str, str]:
    """Return the namespaces ahead of `identity` whose job is over, each with the reason."""
    names = [item.metadata.name for item in line]
    if identity not in names:
        return {}
    position = names.index(identity)
    own = run_attempt(line[position])
    dead: dict[str, str] = {}
    attempts: defaultdict[tuple[int, int], list[client.V1Namespace]] = defaultdict(list)
    for item in line[:position]:
        key = run_attempt(item)
        if key is None:
            continue
        if own and key[0] == own[0] and key[1] < own[1]:
            # GitHub starts an attempt only after the earlier one has ended.
            dead[item.metadata.name] = f"attempt {key[1]} of this run ended before this attempt"
        else:
            attempts[key].append(item)
    if github is None or not github.usable:
        return dead

    now = datetime.now(timezone.utc)
    checked = {run_attempt(item) for item in line if recently_checked(item, now)}
    pending = [key for key in attempts if key not in checked]
    # Suites that check at the same time then start with different run attempts.
    random.shuffle(pending)
    for run_id, attempt in pending:
        # Stamp first, so a suite that checks a moment later does not ask again.
        stamp_checked(attempts[run_id, attempt][0].metadata.name)
        try:
            dead.update(ask_github(github, run_id, attempt, attempts[run_id, attempt]))
        except urllib.error.HTTPError as exc:
            if exc.code in GITHUB_GIVE_UP:
                github.usable = False
                log(
                    f"GitHub answered {exc.code} {exc.reason} for run {run_id}: "
                    "this suite stops asking GitHub about the namespaces ahead of it"
                )
            elif exc.code == 404:
                # The run was deleted. The other runs can still be asked about.
                log(f"GitHub does not know run {run_id} attempt {attempt}")
                continue
            else:
                log(f"Could not ask GitHub about run {run_id}: {exc.code} {exc.reason}")
            break
        except GITHUB_ERRORS as exc:
            log(f"Could not ask GitHub about run {run_id}: {exc}")
            break
    return dead


def delete_suite(name: str) -> bool:
    """Delete a suite's vCluster and host namespace, as the stale namespace cleanup does."""
    for command in (
        ["helm", "uninstall", "vcluster-hpm", "-n", name],
        ["vcluster", "delete", name, "--namespace", name],
    ):
        if shutil.which(command[0]) is None:
            continue
        try:
            subprocess.run(
                command,
                check=False,
                timeout=DELETE_TIMEOUT_SECONDS,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
        except (OSError, subprocess.TimeoutExpired) as exc:
            log(f"{' '.join(command)} did not finish: {exc}")
    try:
        client.CoreV1Api().delete_namespace(name, _request_timeout=REQUEST_TIMEOUT_SECONDS)
    except API_ERRORS as exc:
        if isinstance(exc, ApiException) and exc.status == 404:
            return True
        log(f"Could not delete namespace {name}: {describe(exc)}")
        return False
    return True


def reap(line: Sequence[client.V1Namespace], identity: str, github: GitHub | None) -> bool:
    """Delete the namespaces ahead of `identity` whose job is over; report if any was deleted."""
    deleted = False
    try:
        for name, reason in find_dead(line, identity, github).items():
            log(f"Deleting suite namespace {name}: {reason}")
            deleted = delete_suite(name) or deleted
    except Exception as exc:  # noqa: BLE001 - this check only shortens the wait, it must not end it
        log(f"Could not check the namespaces ahead of {identity}: {exc}")
    return deleted


def wait(identity: str, timeout_minutes: int) -> int:
    try:
        preflight.load_config(None, None)
        create_host_namespace(identity)
    except (RuntimeError, *API_ERRORS) as exc:
        return run_without_slot(exc)
    time.sleep(SETTLE_SECONDS)

    deadline = time.monotonic() + timeout_minutes * 60
    limit: Limit | None = None
    refreshed_at = reported_at = float("-inf")
    held_by: list[str] = []
    github = GitHub.from_env()
    reap_at = time.monotonic() + random.uniform(0, LIVENESS_JITTER_SECONDS)
    while True:
        try:
            line = queue()
        except API_ERRORS as exc:
            if isinstance(exc, ApiException) and exc.status == 403:
                return run_without_slot(exc)
            # An outage reaches every waiting suite, so giving up here starts them all at once.
            log(f"Could not list the suite slots, retrying: {describe(exc)}")
            reload_config()
        else:
            names = [item.metadata.name for item in line]
            if limit is None or time.monotonic() - refreshed_at >= LIMIT_REFRESH_SECONDS:
                limit, refreshed_at = refresh_limit(limit, set(names)), time.monotonic()
            held_by = names[: limit.value]
            if identity in held_by:
                log(f"Took suite slot {held_by.index(identity) + 1} of {limit.value} as {identity}")
                return 0
            if time.monotonic() >= reap_at:
                reap_at = time.monotonic() + LIVENESS_SECONDS
                if reap(line, identity, github):
                    # The line is shorter now. Look at it again before the next sleep.
                    continue
            if time.monotonic() - reported_at >= REPORT_SECONDS:
                log(f"Waiting for one of {limit.value} suite slots, held by: {', '.join(held_by)}")
                reported_at = time.monotonic()

        remaining = deadline - time.monotonic()
        if remaining <= 0:
            allowed = limit.value if limit else FALLBACK_LIMIT
            annotate(
                "error",
                "No suite slot",
                f"waited {timeout_minutes} minutes for one of {allowed} suite slots; "
                f"held by: {', '.join(held_by) or 'unknown'}",
            )
            return 1
        time.sleep(min(POLL_SECONDS, remaining))


def parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Wait for a GPU E2E suite slot on the host cluster.")
    parser.add_argument(
        "--identity",
        default=os.environ.get("HOST_NAMESPACE"),
        help="the suite's host namespace; defaults to HOST_NAMESPACE",
    )
    parser.add_argument(
        "--timeout-minutes",
        type=int,
        default=DEFAULT_TIMEOUT_MINUTES,
        help="fail when no slot frees up within this many minutes",
    )
    args = parser.parse_args(argv)
    if not args.identity:
        parser.error("--identity or HOST_NAMESPACE is required")
    return args


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    return wait(args.identity, args.timeout_minutes)


if __name__ == "__main__":
    raise SystemExit(main())
