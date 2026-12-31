# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Managed cache policies on explicitly disposable PVC and S3 installations."""

from dataclasses import replace
import os
import shlex
import time
import uuid

import pytest
from kubernetes import client
from kubernetes.utils.quantity import parse_quantity

from snapshot_e2e import group_tcp, k8s, lifecycle as snap, node_cache as cache, sharing, stores
from snapshot_e2e.workloads import TestRun as Run
from test_shared_snapshot_import import import_snapshot, imports, restore_in_namespace, stored_files  # noqa: F401
from test_snapshot_stores import checkpoint, finish_restore, multi_store, prepare_restore, restore, scope, start_restore  # noqa: F401


@pytest.fixture
def bounded_pod_requests() -> bool:
    return True


@pytest.fixture(scope="module")
def cache_release():
    holder = {"release": None, "error": None}
    try:
        yield holder
    finally:
        if holder["release"] is not None:
            holder["release"].close()


def _install(request, config, run, record_property, backend, minimum_nodes=1):
    if os.environ.get("SNAPSHOT_E2E_STORAGE", "pvc") != backend:
        pytest.skip(f"requires the {backend} test installation")
    if not k8s.bool_env("SNAPSHOT_E2E_DISPOSABLE_RELEASE"):
        pytest.skip("requires SNAPSHOT_E2E_DISPOSABLE_RELEASE=true")
    nodes = []
    for name in stores.workload_nodes(config, request_timeout=cache.REQUEST_TIMEOUT):
        node = client.CoreV1Api().read_node(name, _request_timeout=cache.REQUEST_TIMEOUT)
        if not node.spec.unschedulable and any(c.type == "Ready" and c.status == "True" for c in (node.status.conditions or [])):
            nodes.append(name)
    if len(nodes) < minimum_nodes:
        pytest.skip(f"requires {minimum_nodes} ready agent nodes")
    holder = request.getfixturevalue("cache_release")
    if holder["error"] is not None:
        raise AssertionError("cache release setup failed earlier") from holder["error"]
    if holder["release"] is None:
        release_config = k8s.E2EConfig.from_env()
        k8s.configure(release_config)
        holder["release"] = cache.CacheRelease(release_config, backend, nodes[:2])
        try:
            holder["release"].open()
        except Exception as exc:
            holder["error"] = exc
            raise
    value = cache.ManagedCache(holder["release"], run)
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
    return checkpoint(value.config, run, bounded=True)


def _select(value, saved, *, nodes=None, deadline=None):
    options = {"deadline": deadline} if deadline is not None else {}
    value.choose_nodes(nodes or [value.nodes[0]], **options)
    return value.policy([(value.config.namespace, saved.run.snapshot_name)], **options)


def _ready(value, saved, node=None):
    node = node or value.nodes[0]
    obj, row = value.wait_row(node, saved.uid, "Ready")
    assert cache.selected(obj, saved.uid)
    cache.check_accounting(obj, value.max_size)
    assert row["contentUID"] == saved.uid
    value.publication(node, saved.uid, present=True)
    return obj, row


def _restore(value, saved, *, node=None, label="restore", expected=cache.CACHE_SOURCE):
    run = replace(saved.run, restore_pod=f"cache-{label}-{uuid.uuid4().hex[:10]}")
    owner = value.track_restore(run)
    node = node or value.nodes[0]
    restore(value.config, replace(saved, run=run), node=node, owner=owner)
    cache.assert_restore_source(owner, node, expected)


def _last_policy(value):
    saved = _save(value)
    node = value.nodes[0]
    first = _select(value, saved)
    initial, row = _ready(value, saved)
    _restore(value, saved)
    with cache.GrantWatch(saved.uid, value.max_fills, keep_ready=initial) as observed:
        second = _select(value, saved)
        names = tuple(sorted([first, second]))
        observed.wait(node, "both policies", lambda item: item.policies == names)
        value.withdraw(first)
        observed.wait(node, "only the second policy", lambda item: item.policies == (second,))
        retained, _ = _ready(value, saved)
        cache.check_retained(initial, retained, saved.uid)
        assert retained["status"]["used"] == initial["status"]["used"]
    value.withdraw(second)
    value.wait_untracked(node, saved.uid)
    value.publication(node, row["contentUID"], present=False)
    snap.wait_for("empty cache deleted", lambda: True if cache.cache_object(node) is None else None, 180)


def _disable_and_reset(value):
    saved = _save(value)
    node = value.nodes[0]
    policy = _select(value, saved)
    initial, row = _ready(value, saved)
    marker = shlex.quote(f"/local/artifacts/{row['contentUID']}/.snapshot-managed")
    identity = f"/local/marker-{saved.uid}"
    value.temporary_paths.add(identity)
    stat = f"stat -c '%d:%i:%z' {marker}"

    # Simulate interrupted private work alongside the published copy.
    interrupted = f"interrupted-{uuid.uuid4().hex}"
    value.artifacts.add(interrupted)
    staged = f"/local/.fill/{interrupted}.partial"
    detached = f"/local/.delete/{interrupted}"
    value.script(node, f"""
        {stat} > {shlex.quote(identity)}
        test ! -L /local/.fill
        test ! -L /local/.delete
        mkdir -p {staged} {detached}
        touch {staged}/payload {detached}/payload
    """)
    value.configure(size=None)
    value.publication(node, row["contentUID"], present=True)
    value.script(node, f"test -f {staged}/payload; test -f {detached}/payload")
    value.configure(size="1Gi")
    value.script(node, f"test ! -e {staged}; test ! -e {detached}")
    obj, ready = _ready(value, saved)
    assert parse_quantity(ready["size"]) == parse_quantity(row["size"])
    assert obj["metadata"]["uid"] == initial["metadata"]["uid"]
    assert obj["status"]["initialized"]
    assert obj["status"]["lastGrantUID"] == initial["status"]["lastGrantUID"]
    value.script(node, f'test "$({stat})" = "$(cat {shlex.quote(identity)})"')
    _restore(value, saved, label="preserved")

    previous = obj["metadata"]["uid"]
    sentinel = shlex.quote(f"/local/artifacts/{row['contentUID']}/old-{interrupted}")
    other = f"/local/artifacts/{interrupted}"
    value.script(node, f"mkdir -- {other}; touch {sentinel} {other}/payload")
    with cache.GrantWatch(saved.uid, value.max_fills) as observed:
        value.reset_ready_copy(node, saved.uid, policy, previous)
        refilled = observed.wait(node, "replacement cache filled and grant released",
                                 lambda item: item.uid != previous and item.released, timeout=360)
        current, recovered = _ready(value, saved)
        assert refilled.uid == current["metadata"]["uid"]
        assert current["status"]["initialized"]
        assert refilled.attempts == (current["status"]["lastGrantUID"],)
        assert refilled.attempts[0] != obj["status"]["lastGrantUID"]
        assert not refilled.failed
    assert parse_quantity(recovered["size"]) == parse_quantity(row["size"])
    value.script(node, f"test ! -e {sentinel}; test ! -e {other}; test -s {shlex.quote(identity)}")
    _restore(value, saved, label="refilled")
    value.withdraw(policy)
    value.wait_untracked(node, saved.uid)
    value.publication(node, row["contentUID"], present=False)
    _restore(value, saved, label="store", expected=cache.ABSENT_SOURCE)


def _capacity(value):
    first, second = _save(value), _save(value, extra=True)
    node = value.nodes[0]
    first_policy = _select(value, first)
    original, first_row = _ready(value, first)
    second_policy = _select(value, second)
    combined, second_row = _ready(value, second)
    cache.check_retained(original, combined, first.uid)
    a, b = int(parse_quantity(first_row["size"])), int(parse_quantity(second_row["size"]))
    assert min(a, b) > 0
    value.withdraw(second_policy)
    value.wait_untracked(node, second.uid)
    value.publication(node, second_row["contentUID"], present=False)
    retained, _ = _ready(value, first)
    cache.check_retained(original, retained, first.uid)
    limit = a + b - 1
    assert max(a, b) <= limit < a + b
    value.configure(size=str(limit))

    def limit_applied():
        obj = cache.cache_object(node)
        if obj and parse_quantity(obj.get("status", {}).get("maxSize", "0")) == limit:
            return obj
        return None

    snap.wait_for("agent reports the smaller limit", limit_applied, 180)
    _select(value, second)
    current, refused = value.wait_row(node, second.uid, "Failed", reason="SizeLimit")
    assert refused.get("attempts", 0) == 0
    cache.check_accounting(current, value.max_size)
    cache.check_retained(original, current, first.uid)
    snap.wait_for("size refusal event", lambda: cache.event_count(
        node, current["metadata"]["uid"], second.uid, "CopyFailed") or None, 90)
    value.publication(node, second_row["contentUID"], present=False)
    _restore(value, first)
    value.withdraw(first_policy)
    value.wait_untracked(node, first.uid)
    value.publication(node, first_row["contentUID"], present=False)
    _ready(value, second)
    _restore(value, second)


def _missing(value):
    saved = _save(value)
    node = value.nodes[0]
    _select(value, saved)
    obj, row = _ready(value, saved)
    physical = row["contentUID"]
    assert physical == saved.uid
    value.script(node, f"test ! -L /local/artifacts; rm -rf -- {shlex.quote('/local/artifacts/' + physical)}")
    _restore(value, saved, expected=cache.ABSENT_SOURCE)
    failed_obj, missing = value.wait_row(node, saved.uid, "Failed", reason="Missing")
    assert missing["artifactUID"] == physical
    assert not missing.get("size") and parse_quantity(failed_obj["status"]["used"]) == 0
    snap.wait_for("one CopyMissing event", lambda: True if cache.event_count(node, obj["metadata"]["uid"], saved.uid, "CopyMissing") == 1 else None, 90)
    # A second actual restore must still use the store, rather than automatically refill.
    _restore(value, saved, label="missing-again", expected=cache.ABSENT_SOURCE)
    current = cache.cache_object(node)
    assert cache.row_for(current, saved.uid) == missing
    assert not cache.granted(current, saved.uid)
    cache.check_accounting(current, value.max_size)
    value.publication(node, physical, present=False)
    assert cache.event_count(node, obj["metadata"]["uid"], saved.uid, "CopyMissing") == 1


def _withdrawal(value, record_property):
    saved = _save(value)
    node = value.nodes[0]
    with cache.GrantWatch(saved.uid, value.max_fills) as observed:
        policy = _select(value, saved)
        admitted = observed.wait(node, "Filling with Store grant", lambda item: item.admitted, timeout=360)
        agent = snap.checkpoint_agent_pod(value.config, node, request_timeout=cache.REQUEST_TIMEOUT)
        old_uid = k8s.read_pod(value.config.namespace, agent, request_timeout=cache.REQUEST_TIMEOUT).metadata.uid
        current = cache.cache_object(node)
        assert current["metadata"]["uid"] == admitted.uid
        state = cache.row_for(current, saved.uid)["state"]
        value.withdraw(policy)
        assert k8s.read_pod(value.config.namespace, agent, request_timeout=cache.REQUEST_TIMEOUT).metadata.uid == old_uid
        snap.restart_agent(value.config, node, request_timeout=cache.REQUEST_TIMEOUT)
        replacement = snap.checkpoint_agent_pod(value.config, node, request_timeout=cache.REQUEST_TIMEOUT)
        assert k8s.read_pod(value.config.namespace, replacement, request_timeout=cache.REQUEST_TIMEOUT).metadata.uid != old_uid
        value.wait_untracked(node, saved.uid)
        final = observed.wait(node, "withdrawn cache deleted", lambda item: item.gone, timeout=180)
        assert final.uid == admitted.uid
        record_property("withdrawal_coverage", f"before={state}, Ready observed={final.ready}, "
                        "transfer overlap unconfirmed")
    value.publication(node, saved.uid, present=False)


def _manual(value):
    saved = _save(value)
    node, physical = value.nodes[0], saved.uid
    value.artifacts.add(physical)
    value.copies[saved.uid] = physical
    value.manual.add(physical)
    if value.backend == "pvc":
        helper = Run.new("cache-manual")
        value.temporary_paths.add(f"/local/.incoming-{physical}-{snap.CONTAINER}")
        snap.place_node_cache_copy(value.config, helper, node, physical,
                                   owner=value.track_helper(helper), expected_root=value.root)
    else:
        # Obtain valid S3 snapshot bytes through an ordinary managed fill, then
        # place an unmarked copy only after that selection and removal finish.
        seed_policy = _select(value, saved)
        seeded, row = _ready(value, saved)
        snap.wait_for("seed publication event", lambda: True if cache.event_count(node, seeded["metadata"]["uid"], saved.uid, "CopyReady") >= 1 else None, 90)
        physical = row["contentUID"]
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

    snap.wait_for("no seed cache", lambda: True if cache.cache_object(node) is None else None, 180)
    sentinel = f"{root}/manual-{uuid.uuid4().hex}"
    value.script(node, f"touch {sentinel}")
    value.configure(size=None)
    value.script(node, f"test -f {sentinel}; sha256sum --status -c {checksums}; test ! -e {root}/.snapshot-managed")
    value.configure(size="1Gi")
    with cache.GrantWatch(saved.uid, value.max_fills) as observed:
        _select(value, saved)
        result = observed.wait(node, "first managed fill completed", lambda item: item.released, timeout=360)
        obj, _ = _ready(value, saved)
        assert result.uid == obj["metadata"]["uid"]
        assert not result.failed and len(result.attempts) == 1
    value.manual.discard(physical)
    value.script(node, f"test ! -e {sentinel}; test -f {root}/.snapshot-managed")
    _restore(value, saved)


@pytest.mark.cpu
@pytest.mark.serial
def test_the_last_policy_removes_a_pvc_node_cache_copy(pvc_cache):
    _last_policy(pvc_cache)


@pytest.mark.cpu
@pytest.mark.serial
def test_a_pvc_node_cache_copy_survives_disable_and_refills_after_object_reset(pvc_cache):
    _disable_and_reset(pvc_cache)


@pytest.mark.cpu
@pytest.mark.serial
def test_a_pvc_copy_over_the_size_limit_fails_and_the_other_copy_stays(pvc_cache):
    _capacity(pvc_cache)


@pytest.mark.cpu
@pytest.mark.serial
def test_a_deleted_pvc_copy_is_missing_and_restores_read_the_store(pvc_cache):
    _missing(pvc_cache)


@pytest.mark.cpu
@pytest.mark.serial
def test_a_pvc_copy_withdrawn_during_its_fill_is_gone_after_an_agent_restart(pvc_cache, record_property):
    _withdrawal(pvc_cache, record_property)


@pytest.mark.cpu
@pytest.mark.serial
def test_a_manual_pvc_copy_is_cleared_before_the_first_fill(pvc_cache):
    _manual(pvc_cache)


@pytest.mark.pod_group
@pytest.mark.serial
def test_only_selected_nodes_hold_a_node_cache_copy(two_node_cache):
    value = two_node_cache
    saved = _save(value)
    # Establish that both nodes actually processed the policy first. Then an
    # observed withdrawal proves exclusion converged, beyond initial absence.
    _select(value, saved, nodes=value.nodes)
    original, _ = _ready(value, saved)
    other = value.nodes[1]
    _, other_row = _ready(value, saved, other)
    value.choose_nodes([value.nodes[0]])
    snap.wait_for("only the chosen node remains selected", lambda: True if (
        cache.selected(cache.cache_object(value.nodes[0]), saved.uid)
        and not cache.selected(cache.cache_object(other), saved.uid)
    ) else None, 180)
    value.wait_untracked(other, saved.uid)
    value.publication(other, other_row["contentUID"], present=False)
    retained, _ = _ready(value, saved)
    cache.check_retained(original, retained, saved.uid)
    _restore(value, saved)
    _restore(value, saved, node=other, expected=cache.ABSENT_SOURCE)
    value.choose_nodes(value.nodes)
    _ready(value, saved, other)
    _restore(value, saved, node=other)


@pytest.mark.pod_group
@pytest.mark.serial
def test_fills_on_two_nodes_stay_within_the_store_limit(two_node_cache):
    value = two_node_cache
    saved = _save(value)
    assert value.max_fills == 1
    with cache.GrantWatch(saved.uid, 1) as observed:
        _select(value, saved, nodes=value.nodes)
        for node in value.nodes:
            _ready(value, saved, node)
        results = [observed.wait(node, "Filling, Ready and grant release", lambda item: item.released)
                   for node in value.nodes]
        assert any(item.waited for item in results), results
        assert all(len(item.attempts) == 1 and not item.failed for item in results), results


@pytest.mark.pod_group
@pytest.mark.serial
def test_a_failed_fill_releases_the_slot_before_retry(two_node_cache):
    value = two_node_cache
    saved = _save(value)
    first, second = value.nodes
    assert value.max_fills == 1
    # Keep the first cache initialized so reset cannot remove the conflict.
    seed = _save(value, extra=True)
    _select(value, seed, nodes=[first])
    initialized, _ = _ready(value, seed, first)
    assert initialized["status"]["initialized"]
    # An unmarked directory blocks publication only on the first node.
    root = shlex.quote(f"/local/artifacts/{saved.uid}")
    value.script(first, f"test ! -L /local/artifacts; mkdir -p /local/artifacts; mkdir -- {root}")
    value.artifacts.add(saved.uid)
    value.manual.add(saved.uid)
    with cache.GrantWatch(saved.uid, 1) as observed:
        _select(value, saved, nodes=[first])
        failure = observed.wait(first, "failed grant released", lambda item: item.released_failure, timeout=360)
        assert failure.attempts == (failure.released_failure,)
        value.choose_nodes(value.nodes)
        observed.wait(second, "other node granted during retry delay", lambda item: item.admitted)
        assert observed.evidence()[first].attempts == failure.attempts
        value.script(first, f"rmdir -- {root}")
        value.manual.remove(saved.uid)
        _ready(value, saved, second)
        other = observed.wait(second, "other node released the grant", lambda item: item.released)
        assert not other.failed and len(other.attempts) == 1
        _ready(value, saved, first)
        retry = observed.wait(first, "fresh grant completed", lambda item: item.released)
        assert retry.uid == failure.uid and len(retry.attempts) == 2
        assert retry.attempts[0] != retry.attempts[1]
    _restore(value, saved, node=first)


def _check_removing(value, saved, initial, reselect, deadline):
    node = value.nodes[0]
    current, removing = value.wait_row(
        node, saved.uid, "Removing", timeout=snap.time_left(deadline, 180, "Removing"), deadline=deadline
    )
    assert not cache.selected(current, saved.uid) and not cache.granted(current, saved.uid)
    cache.check_accounting(current, value.max_size)
    assert removing["artifactUID"] == initial["artifactUID"]
    assert parse_quantity(removing["size"]) == parse_quantity(initial["size"])
    assert parse_quantity(current["status"]["used"]) == parse_quantity(initial["size"])
    value.publication(node, initial["contentUID"], present=True, deadline=deadline)
    if reselect:
        _select(value, saved, deadline=deadline)

        def selected_again():
            current = cache.cache_object(node, deadline=deadline)
            row = cache.row_for(current, saved.uid)
            if cache.selected(current, saved.uid) and row and row["state"] == "Removing":
                return current
            return None

        snap.wait_for("reselection while Removing", selected_again,
                      snap.time_left(deadline, 90, "reselection"), poll_interval=1)


def _reader(value, *, reselect):
    if not (value.config.cpu_only and value.config.pod_groups and k8s.bool_env("SNAPSHOT_E2E_PAUSE_CRIU")):
        pytest.skip("requires the disposable two-node k3d pause opt-in")
    agents = group_tcp.agents_for_test(value.config, tuple(value.nodes), request_timeout=cache.REQUEST_TIMEOUT)
    saved = _save(value)
    node = value.nodes[0]
    policy = _select(value, saved)
    obj, initial = _ready(value, saved)
    ready_count = snap.wait_for("initial CopyReady event", lambda: cache.event_count(node, obj["metadata"]["uid"], saved.uid, "CopyReady") or None, 90)
    first_run = replace(saved.run, restore_pod=f"cache-reader-{uuid.uuid4().hex[:10]}")
    first = value.track_restore(first_run)
    next_run = replace(saved.run, restore_pod=f"cache-store-{uuid.uuid4().hex[:10]}")
    second = value.track_restore(next_run)
    first_saved, second_saved = replace(saved, run=first_run), replace(saved, run=next_run)
    prepare_restore(value.config, saved, bounded=True)
    with cache.GrantWatch(saved.uid, value.max_fills) as observed:
        # Leave a minute for cleanup if an observation exhausts the shared budget.
        with agents[0].pause_criu(restore=True, lifetime_seconds=300) as waiting:
            deadline = time.monotonic() + 240
            start_restore(value.config, first_saved, node=node, owner=first, deadline=deadline)
            waiting(deadline=deadline)
            cache.assert_restore_source(first, node, cache.CACHE_SOURCE, deadline=deadline)
            value.withdraw(policy, deadline=deadline)
            _check_removing(value, saved, initial, reselect, deadline)
            start_restore(value.config, second_saved, node=node, owner=second, deadline=deadline)
            cache.assert_restore_source(second, node, cache.REMOVING_SOURCE, deadline=deadline)
            cache.assert_restore_pending(first, deadline=deadline)
            held = cache.cache_object(node, deadline=deadline)
            assert cache.row_for(held, saved.uid)["state"] == "Removing" and not cache.granted(held, saved.uid)
            snap.time_left(deadline, 1, "release of CRIU gate")
        finish_restore(value.config, first_saved, uid=first.uid, bounded=True)
        finish_restore(value.config, second_saved, uid=second.uid, bounded=True)
        cache.assert_restore_source(first, node, cache.CACHE_SOURCE)
        cache.assert_restore_source(second, node, cache.REMOVING_SOURCE)
        if reselect:
            _ready(value, saved)
            observed.wait(node, "new fill after removal", lambda item: item.released)
            _restore(value, saved, label="reselected")

            def removal_and_refill():
                uid = obj["metadata"]["uid"]
                if (cache.event_count(node, uid, saved.uid, "CopyRemoved") >= 1
                        and cache.event_count(node, uid, saved.uid, "CopyReady") > ready_count):
                    return True
                return None

            snap.wait_for("removal followed by a fresh fill", removal_and_refill, 90)
            value.script(node, f"test ! -e {shlex.quote('/local/.delete/' + initial['contentUID'])}")
        else:
            value.wait_untracked(node, saved.uid)
            observed.wait(node, "reader released and cache deleted", lambda item: item.gone, timeout=180)
            value.publication(node, initial["contentUID"], present=False)


@pytest.mark.pod_group
@pytest.mark.serial
def test_a_copy_in_use_is_removed_only_after_its_restore_ends(two_node_cache):
    _reader(two_node_cache, reselect=False)


@pytest.mark.pod_group
@pytest.mark.serial
def test_a_copy_reselected_while_removing_is_removed_and_filled_again(two_node_cache):
    _reader(two_node_cache, reselect=True)


@pytest.mark.serial
def test_the_last_policy_removes_an_s3_node_cache_copy(s3_cache):
    _last_policy(s3_cache)


@pytest.mark.serial
def test_an_s3_node_cache_copy_survives_disable_and_refills_after_object_reset(s3_cache):
    _disable_and_reset(s3_cache)


@pytest.mark.serial
def test_an_s3_copy_over_the_size_limit_fails_and_the_other_copy_stays(s3_cache):
    _capacity(s3_cache)


@pytest.mark.serial
def test_a_deleted_s3_copy_is_missing_and_restores_read_the_store(s3_cache):
    _missing(s3_cache)


@pytest.mark.serial
def test_an_s3_copy_withdrawn_during_its_fill_is_gone_after_an_agent_restart(s3_cache, record_property):
    _withdrawal(s3_cache, record_property)


@pytest.mark.serial
def test_an_s3_fill_and_a_store_restore_on_one_node_both_succeed(s3_cache, record_property):
    value = s3_cache
    saved = _save(value)
    # The restore has no managed Ready row when it chooses its source.
    run = replace(saved.run, restore_pod=f"cache-s3-store-{uuid.uuid4().hex[:10]}")
    owner = value.track_restore(run)
    node = value.nodes[0]
    first_saved = replace(saved, run=run)
    prepare_restore(value.config, saved, bounded=True)
    with cache.GrantWatch(saved.uid, value.max_fills) as observed:
        start_restore(value.config, first_saved, node=node, owner=owner)
        cache.assert_restore_source(owner, node, cache.ABSENT_SOURCE)
        _select(value, saved)
        current, _ = _ready(value, saved)
        result = observed.wait(node, "S3 fill completed and released", lambda item: item.released)
        assert result.uid == current["metadata"]["uid"] and not result.failed, result
    finish_restore(value.config, first_saved, uid=owner.uid, bounded=True)
    cache.assert_restore_source(owner, node, cache.ABSENT_SOURCE)
    assert cache.event_count(node, result.uid, saved.uid, "CopyFailed") == 0
    _restore(value, saved)
    # Successful operations alone do not establish S3 slot contention.
    record_property("s3_contention_coverage", "fill and store restore complete; timing and constrained-capacity overlap require component coverage")


@pytest.mark.serial
def test_a_manual_s3_copy_is_cleared_before_the_first_fill(s3_cache):
    _manual(s3_cache)


@pytest.fixture
def imported_cache(request, config, run, record_property, imports):
    # Register cache cleanup after imports and scope so it runs before both.
    return _install(request, config, run, record_property, "s3")


@pytest.mark.serial
def test_imported_s3_snapshots_use_the_local_content_directory(imported_cache, scope, imports):
    value = imported_cache
    node = value.nodes[0]
    store = scope.s3("imp", reclaim_policy="Retain")
    saved, namespace, bound, _, before = import_snapshot(value.config, value.run, imports, store, bounded=True)
    imported = replace(saved, content=bound)
    artifact = saved.content["status"]["storage"]["artifacts"][0]
    source_uid = artifact["artifactHandle"].split("/")[1]
    assert source_uid == saved.uid != imported.uid
    other = imports.namespace("other")
    shared = imports.shared_snapshot("other", store=store, artifacts=[artifact], allowed_namespaces=[other])
    sharing.wait_for_shared_snapshot_ready(shared)
    sharing.create_podsnapshot_from(other, saved.run.snapshot_name, shared)
    _, second = snap.wait_for_snapshot_ready(other, saved.run.snapshot_name)
    assert second["metadata"]["uid"] == imported.uid

    value.choose_nodes([node])
    first_policy = value.policy([(namespace, saved.run.snapshot_name)])
    second_policy = value.policy([(other, saved.run.snapshot_name)])

    def selected_by(*policies):
        entry = cache.selection(cache.cache_object(node), imported.uid)
        return entry if entry and set(entry["policies"]) == set(policies) else None

    snap.wait_for("both policies select one copy", lambda: selected_by(first_policy, second_policy), 90)
    _, row = _ready(value, imported)
    assert row["artifactUID"] == source_uid
    original = shlex.quote(f"/local/artifacts/{source_uid}")
    value.script(node, f"test ! -e {original}; test ! -L {original}")

    value.withdraw(first_policy)
    snap.wait_for("one policy still selects the copy", lambda: selected_by(second_policy), 90)
    snap.restart_agent(value.config, node, request_timeout=cache.REQUEST_TIMEOUT)
    _, current = _ready(value, imported)
    assert current["size"] == row["size"]
    owner = value.track_restore(saved.run, other)
    restore_in_namespace(value.config, saved, other, node=node, owner=owner)
    cache.assert_restore_source(owner, node, cache.CACHE_SOURCE)
    owner.delete()
    value.withdraw(second_policy)
    value.wait_untracked(node, imported.uid)
    value.publication(node, imported.uid, present=False)
    assert before <= stored_files(value.config, store, saved.node, bounded=True)
