# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Managed cache policies on explicitly disposable PVC and S3 installations."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import replace
import os
import shlex
import sys
import uuid

import pytest
from kubernetes import client
from kubernetes.utils.quantity import parse_quantity

from snapshot_e2e import group_tcp, k8s, lifecycle as snap, node_cache as cache, stores
from snapshot_e2e.workloads import TestRun as Run
from test_snapshot_stores import checkpoint, restore


def _install(request, config, run, record_property, backend, minimum_nodes=1):
    if os.environ.get("SNAPSHOT_E2E_STORAGE", "pvc") != backend:
        pytest.skip(f"requires the {backend} test installation")
    if not k8s.bool_env("SNAPSHOT_E2E_DISPOSABLE_RELEASE"):
        pytest.skip("requires SNAPSHOT_E2E_DISPOSABLE_RELEASE=true")
    nodes = []
    for name in stores.workload_nodes(config):
        node = client.CoreV1Api().read_node(name, _request_timeout=cache.REQUEST_TIMEOUT)
        if not node.spec.unschedulable and any(c.type == "Ready" and c.status == "True" for c in (node.status.conditions or [])):
            nodes.append(name)
    if len(nodes) < minimum_nodes:
        pytest.skip(f"requires {minimum_nodes} ready agent nodes")
    value = cache.ManagedCache(config, run, nodes[:2], backend)
    request.addfinalizer(value.close)
    value.open()
    record_property("backend", value.original_values["storage"]["type"])
    return value


@pytest.fixture
def pvc_cache(request, config, run, record_property):
    return _install(request, config, run, record_property, "pvc")


@pytest.fixture
def two_node_cache(request, config, run, record_property):
    return _install(request, config, run, record_property, "pvc", minimum_nodes=2)


@pytest.fixture
def s3_cache(request, config, run, record_property):
    return _install(request, config, run, record_property, "s3")


def _save(value, *, extra=False):
    run = value.run
    if extra:
        run = Run.new("cache-capacity")
        value.extra_runs.append(run)
    return checkpoint(value.config, run)


def _select(value, saved, *, nodes=None):
    value.choose_nodes(nodes or [value.nodes[0]])
    return value.policy([(value.config.namespace, saved.run.snapshot_name)])


def _ready(value, saved, node=None):
    node = node or value.nodes[0]
    obj, row = value.wait_row(node, saved.uid, "Ready")
    assert cache.selected(obj, saved.uid)
    physical = row.get("artifactUID")
    assert physical, "Ready must identify its physical publication"
    value.publication(node, physical, present=True)
    return obj, row


def _restore(value, saved, *, node=None, label="restore"):
    run = replace(saved.run, restore_pod=f"cache-{label}-{uuid.uuid4().hex[:10]}")
    value.restores.append((run.restore_pod, run.labels))
    saved = replace(saved, run=run)
    restore(value.config, saved, node=node or value.nodes[0])
    return cache.restore_source(value.config, run.restore_pod)


def _lifecycle(value):
    saved = _save(value)
    node = value.nodes[0]
    policy = _select(value, saved)
    _, row = _ready(value, saved)
    assert _restore(value, saved) == "Restoring from the node cache"
    value.withdraw(policy)
    value.wait_untracked(node, saved.uid)
    value.publication(node, row["artifactUID"], present=False)

    _select(value, saved)
    _, row = _ready(value, saved)
    value.configure(size=None)
    value.publication(node, row["artifactUID"], present=True)
    # Management must recover on the same root before the fixture withdraws policy.
    value.configure(size="1Gi")
    _ready(value, saved)
    assert _restore(value, saved, label="recovered") == "Restoring from the node cache"


def _capacity(value):
    first, second = _save(value), _save(value, extra=True)
    node = value.nodes[0]
    first_policy = _select(value, first)
    _, first_row = _ready(value, first)
    second_policy = _select(value, second)
    _, second_row = _ready(value, second)
    a, b = int(parse_quantity(first_row["size"])), int(parse_quantity(second_row["size"]))
    assert min(a, b) > 0
    value.withdraw(second_policy)
    value.wait_untracked(node, second.uid)
    value.publication(node, second_row["artifactUID"], present=False)
    limit = a + b - 1
    assert max(a, b) <= limit < a + b
    value.configure(size=str(limit))
    _select(value, second)
    _, refused = value.wait_row(node, second.uid, "Failed", reason="SizeLimit")
    assert refused.get("attempts", 0) == 0
    assert _restore(value, first) == "Restoring from the node cache"
    value.withdraw(first_policy)
    value.wait_untracked(node, first.uid)
    value.publication(node, first_row["artifactUID"], present=False)
    _ready(value, second)
    assert _restore(value, second) == "Restoring from the node cache"


def _missing(value):
    saved = _save(value)
    node = value.nodes[0]
    _select(value, saved)
    obj, row = _ready(value, saved)
    physical = row["artifactUID"]
    value.script(node, f"rm -rf -- {shlex.quote('/local/artifacts/' + physical)}")
    assert "snapshot store" in _restore(value, saved)
    failed_obj, missing = value.wait_row(node, saved.uid, "Failed", reason="Missing")
    assert missing["artifactUID"] == physical
    assert not missing.get("size") and parse_quantity(failed_obj["status"]["used"]) == 0
    snap.wait_for("one CopyMissing event", lambda: True if cache.event_count(node, obj["metadata"]["uid"], saved.uid, "CopyMissing") == 1 else None, 90)
    # A second actual restore must still use the store, rather than automatically refill.
    assert "snapshot store" in _restore(value, saved, label="missing-again")
    current = cache.cache_object(node)
    assert cache.row_for(current, saved.uid)["reason"] == "Missing"
    assert (current.get("spec", {}).get("source") or {}).get("contentUID") != saved.uid
    assert cache.event_count(node, obj["metadata"]["uid"], saved.uid, "CopyMissing") == 1


def _withdrawal(value, record_property):
    saved = _save(value)
    node = value.nodes[0]
    with cache.GrantWatch(saved.uid, value.max_fills) as observed:
        policy = _select(value, saved)
        snap.wait_for("durable Filling and its Store grant", lambda: True if node in observed.evidence()[0] and node in observed.evidence()[3] else None, 360)
        agent = snap.checkpoint_agent_pod(value.config, node)
        snap.wait_for("agent started the admitted attempt", lambda: True if any(
            "Node cache fill started" in line and saved.uid in line
            for line in k8s.pod_logs(value.config.namespace, agent, container="agent", tail_lines=None).splitlines()
        ) else None, 90)
        current = cache.row_for(cache.cache_object(node), saved.uid)
        classification = "post-publication" if current and current.get("state") == "Ready" else "Filling observed; publication can race withdrawal"
        record_property("withdrawal_coverage", classification)
        value.withdraw(policy)
    snap.restart_agent(value.config, node)
    value.wait_untracked(node, saved.uid)
    value.publication(node, value.copies[saved.uid], present=False)


@pytest.mark.cpu
@pytest.mark.serial
def test_node_cache_policy_pvc_lifecycle(pvc_cache):
    _lifecycle(pvc_cache)


@pytest.mark.cpu
@pytest.mark.serial
def test_node_cache_policy_pvc_capacity(pvc_cache):
    _capacity(pvc_cache)


@pytest.mark.cpu
@pytest.mark.serial
def test_node_cache_policy_pvc_missing(pvc_cache):
    _missing(pvc_cache)


@pytest.mark.cpu
@pytest.mark.serial
def test_node_cache_policy_pvc_withdrawal_restart(pvc_cache, record_property):
    _withdrawal(pvc_cache, record_property)


@pytest.mark.cpu
@pytest.mark.serial
def test_node_cache_policy_pvc_manual_data(pvc_cache):
    _manual(pvc_cache)


def _manual(value):
    saved = _save(value)
    node, physical = value.nodes[0], saved.uid
    value.artifacts.add(physical)
    value.copies[saved.uid] = physical
    value.manual.add(physical)
    if value.backend == "pvc":
        helper = Run.new("cache-manual")
        value.helpers.append((f"{helper.suffix}-copy", helper.labels))
        value.temporary_paths.add(f"/local/.incoming-{physical}-{snap.CONTAINER}")
        snap.place_node_cache_copy(value.config, helper, node, physical)
    else:
        # Obtain valid S3 snapshot bytes through an ordinary managed fill, then
        # place an unmarked copy only after that selection and removal finish.
        seed_policy = _select(value, saved)
        seeded, row = _ready(value, saved)
        snap.wait_for("seed publication event", lambda: True if cache.event_count(node, seeded["metadata"]["uid"], saved.uid, "CopyReady") >= 1 else None, 90)
        physical = row["artifactUID"]
        backup = f"/local/manual-seed-{physical}"
        value.temporary_paths.add(backup)
        value.script(node, f"test ! -e {shlex.quote(backup)}; cp -a {shlex.quote('/local/artifacts/' + physical)} {shlex.quote(backup)}; rm -- {shlex.quote(backup + '/.snapshot-managed')}")
        value.withdraw(seed_policy)
        value.wait_untracked(node, saved.uid)
        value.publication(node, physical, present=False)
        value.script(node, f"mkdir -p /local/artifacts; mv -T {shlex.quote(backup)} {shlex.quote('/local/artifacts/' + physical)}")
    root = shlex.quote(f"/local/artifacts/{physical}")
    checksums = shlex.quote(f"/local/manual-{physical}.sha256")
    value.script(node, f"find {root} -type f -exec sha256sum {{}} + > {checksums}; test -s {checksums}")
    previous = cache.cache_object(node)
    previous_uid = (previous or {}).get("metadata", {}).get("uid", "")
    previous_ready = cache.event_count(node, previous_uid, saved.uid, "CopyReady") if previous_uid else 0
    policy = _select(value, saved)
    def refused():
        obj = cache.cache_object(node)
        row = cache.row_for(obj, saved.uid)
        if row and row.get("attempts", 0) > 0:
            assert row["state"] != "Ready"
            return obj
        return None
    obj = snap.wait_for("manual copy refused", refused, 360, detail=lambda: str(cache.cache_object(node)))
    baseline = previous_ready if obj["metadata"]["uid"] == previous_uid else 0
    assert cache.event_count(node, obj["metadata"]["uid"], saved.uid, "CopyReady") == baseline
    value.script(node, f"sha256sum --status -c {checksums}; test ! -e {root}/.snapshot-managed")
    value.withdraw(policy)
    value.wait_untracked(node, saved.uid)
    value.script(node, f"sha256sum --status -c {checksums}; test -d {root}")


@pytest.mark.pod_group
@pytest.mark.serial
def test_node_cache_policy_two_nodes_selection(two_node_cache):
    value = two_node_cache
    saved = _save(value)
    # Establish that both nodes actually processed the policy first. Then an
    # observed withdrawal proves exclusion converged, beyond initial absence.
    _select(value, saved, nodes=value.nodes)
    _ready(value, saved)
    other = value.nodes[1]
    _, other_row = _ready(value, saved, other)
    value.choose_nodes([value.nodes[0]])
    snap.wait_for("only the chosen node remains selected", lambda: True if (
        cache.selected(cache.cache_object(value.nodes[0]), saved.uid)
        and not cache.selected(cache.cache_object(other), saved.uid)
    ) else None, 180)
    value.wait_untracked(other, saved.uid)
    value.publication(other, other_row["artifactUID"], present=False)
    _ready(value, saved)
    assert _restore(value, saved) == "Restoring from the node cache"


@pytest.mark.pod_group
@pytest.mark.serial
def test_node_cache_policy_global_limit(two_node_cache):
    value = two_node_cache
    saved = _save(value)
    assert value.max_fills == 1
    with cache.GrantWatch(saved.uid, 1) as observed:
        _select(value, saved, nodes=value.nodes)
        for node in value.nodes:
            _ready(value, saved, node)
        def evidence():
            granted, completed, waiters, _ = observed.evidence()
            return True if set(value.nodes) <= granted & completed and waiters else None
        snap.wait_for("a waiter, both grants, and both completions without overlapping grants", evidence, 90)



@contextmanager
def _restore_workers(count):
    # Release the caller's pause context before draining every submitted restore,
    # including when an observation fails. Keep worker errors with that failure.
    futures = []
    with ThreadPoolExecutor(max_workers=count) as pool:
        def submit(*args, **kwargs):
            future = pool.submit(*args, **kwargs)
            futures.append(future)
            return future
        try:
            yield submit
        finally:
            primary = sys.exception()
            errors = []
            for future in futures:
                try:
                    future.result(timeout=360)
                except Exception as exc:
                    errors.append(exc)
            if errors:
                if primary is None:
                    raise errors[0]
                for error in errors:
                    primary.add_note(f"restore worker also failed: {error}")


def _reader(value, *, reselect):
    if not (value.config.cpu_only and value.config.pod_groups and k8s.bool_env("SNAPSHOT_E2E_PAUSE_CRIU")):
        pytest.skip("requires the disposable two-node k3d pause opt-in")
    agents = group_tcp.agents_for_test(value.config, tuple(value.nodes))
    saved = _save(value)
    node = value.nodes[0]
    policy = _select(value, saved)
    obj, initial = _ready(value, saved)
    ready_count = snap.wait_for("initial CopyReady event", lambda: cache.event_count(node, obj["metadata"]["uid"], saved.uid, "CopyReady") or None, 90)
    first_run = replace(saved.run, restore_pod=f"cache-reader-{uuid.uuid4().hex[:10]}")
    value.restores.append((first_run.restore_pod, first_run.labels))
    with _restore_workers(2) as submit:
        with agents[0].pause_criu(restore=True) as waiting:
            submit(restore, value.config, replace(saved, run=first_run), node=node)
            waiting()
            assert cache.restore_source(value.config, first_run.restore_pod) == "Restoring from the node cache"
            value.withdraw(policy)
            _, removing = value.wait_row(node, saved.uid, "Removing")
            assert parse_quantity(removing["size"]) == parse_quantity(initial["size"])
            assert parse_quantity(cache.cache_object(node)["status"]["used"]) >= parse_quantity(initial["size"])
            value.publication(node, initial["artifactUID"], present=True)
            if reselect:
                _select(value, saved)
                snap.wait_for("reselection while Removing", lambda: True if cache.selected(cache.cache_object(node), saved.uid) and cache.row_for(cache.cache_object(node), saved.uid).get("state") == "Removing" else None, 90)
                next_run = replace(saved.run, restore_pod=f"cache-store-{uuid.uuid4().hex[:10]}")
                value.restores.append((next_run.restore_pod, next_run.labels))
                submit(restore, value.config, replace(saved, run=next_run), node=node)
                assert "snapshot store" in cache.restore_source(value.config, next_run.restore_pod)
                # Release this gate before waiting for another paused worker.
    if reselect:
        _ready(value, saved)
        snap.wait_for("removal followed by a fresh fill", lambda: True if cache.event_count(node, obj["metadata"]["uid"], saved.uid, "CopyRemoved") >= 1 and cache.event_count(node, obj["metadata"]["uid"], saved.uid, "CopyReady") > ready_count else None, 90)
        value.script(node, f"test ! -e {shlex.quote('/local/.delete/' + initial['artifactUID'])}")
    else:
        value.wait_untracked(node, saved.uid)
        value.publication(node, initial["artifactUID"], present=False)


@pytest.mark.pod_group
@pytest.mark.serial
def test_node_cache_policy_active_reader(two_node_cache):
    _reader(two_node_cache, reselect=False)


@pytest.mark.pod_group
@pytest.mark.serial
def test_node_cache_policy_reselection(two_node_cache):
    _reader(two_node_cache, reselect=True)


@pytest.mark.serial
def test_node_cache_policy_s3_lifecycle(s3_cache):
    _lifecycle(s3_cache)


@pytest.mark.serial
def test_node_cache_policy_s3_capacity(s3_cache):
    _capacity(s3_cache)


@pytest.mark.serial
def test_node_cache_policy_s3_missing(s3_cache):
    _missing(s3_cache)


@pytest.mark.serial
def test_node_cache_policy_s3_withdrawal_restart(s3_cache, record_property):
    _withdrawal(s3_cache, record_property)


@pytest.mark.serial
def test_node_cache_policy_s3_fill_and_store_restore(s3_cache, record_property):
    value = s3_cache
    saved = _save(value)
    # The restore has no managed Ready row when it chooses its source.
    run = replace(saved.run, restore_pod=f"cache-s3-store-{uuid.uuid4().hex[:10]}")
    value.restores.append((run.restore_pod, run.labels))
    with _restore_workers(1) as submit:
        submit(restore, value.config, replace(saved, run=run), node=value.nodes[0])
        assert "snapshot store" in cache.restore_source(value.config, run.restore_pod)
        _select(value, saved)
        _ready(value, saved)
    # Successful operations alone do not establish S3 slot contention.
    record_property("s3_contention_coverage", "fill and store restore complete; timing and constrained-capacity overlap require component coverage")


@pytest.mark.serial
def test_node_cache_policy_s3_manual_data(s3_cache):
    _manual(s3_cache)
