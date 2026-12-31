# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Cluster-free checks of watch evidence and cleanup after API failures."""

import os
from pathlib import Path
import subprocess
import sys
import textwrap
from types import SimpleNamespace

import pytest

from snapshot_e2e import node_cache as cache


def _object(name, uid, *, grant=False, state="Pending", grant_uid="first"):
    spec = {"snapshots": [{"contentUID": "content", "artifactUID": "content", "policies": ["policy"]}]}
    if grant:
        spec["source"] = {"contentUID": "content", "from": "Store", "grantUID": grant_uid, "grantedAt": "2026-12-01T00:00:00Z"}
    row = {"contentUID": "content", "state": state, "lastTransitionTime": "2026-12-01T00:00:01Z"}
    if state in {"Filling", "Ready", "Removing"}:
        row["artifactUID"] = "content"
    return {"metadata": {"name": name, "uid": uid}, "spec": spec, "status": {"initialized": True, "snapshots": [row], "lastGrantUID": grant_uid}}


def _watch(monkeypatch):
    monkeypatch.setattr(cache.client, "CustomObjectsApi", lambda: SimpleNamespace(
        list_cluster_custom_object=lambda *a, **k: {"metadata": {"resourceVersion": "100"}, "items": []}))
    value = cache.GrantWatch("content", 1)
    assert value.rv == "100"
    return value


def test_grant_watch_keeps_a_replacement_after_an_old_delete(monkeypatch):
    value = _watch(monkeypatch)
    value.accept("ADDED", _object("node-a", "old", grant=True))
    value.accept("ADDED", _object("node-a", "new", grant=True))
    value.accept("DELETED", _object("node-a", "old", grant=True))
    with pytest.raises(AssertionError, match="2 simultaneous Store grants"):
        value.accept("ADDED", _object("node-b", "other", grant=True))


def test_grant_watch_requires_waiter_grants_and_completions(monkeypatch):
    value = _watch(monkeypatch)
    value.accept("ADDED", _object("node-a", "a"))
    value.accept("ADDED", _object("node-b", "b", grant=True))
    assert value.evidence()["node-a"].waited
    for name, uid in (("node-b", "b"), ("node-a", "a")):
        value.accept("MODIFIED", _object(name, uid, grant=True, state="Filling"))
        value.accept("MODIFIED", _object(name, uid, grant=True, state="Ready"))
        assert not value.evidence()[name].released
        value.accept("MODIFIED", _object(name, uid, state="Ready"))
        assert value.evidence()[name].released


def test_grant_watch_distinguishes_retries_from_heartbeats(monkeypatch):
    value = _watch(monkeypatch)
    first = _object("node", "a", grant=True, state="Filling")
    value.accept("ADDED", first)
    value.accept("MODIFIED", first)
    failed = _object("node", "a")
    failed["status"]["snapshots"][0]["attempts"] = 1
    value.accept("MODIFIED", failed)
    assert value.evidence()["node"].released_failure == "first"
    with pytest.raises(AssertionError, match="reused failed grant"):
        value.accept("MODIFIED", first)
    value.accept("MODIFIED", _object("node", "a", grant=True, state="Filling", grant_uid="second"))
    value.accept("MODIFIED", _object("node", "a", state="Ready", grant_uid="second"))
    result = value.evidence()["node"]
    assert result.attempts == ("first", "second")
    assert result.failed and result.released


def test_grant_watch_never_combines_replaced_objects(monkeypatch):
    value = _watch(monkeypatch)
    value.accept("ADDED", _object("node", "old", grant=True, state="Filling"))
    value.accept("ADDED", _object("node", "new", state="Filling"))
    value.accept("MODIFIED", _object("node", "new", state="Ready"))
    assert not value.evidence()["node"].admitted
    assert not value.evidence()["node"].released


def test_grant_watch_requires_initialization_and_a_new_fill_after_reset(monkeypatch):
    early = _object("node", "new", grant=True)
    early["status"] = {}
    with pytest.raises(AssertionError, match="grant before initialization"):
        _watch(monkeypatch).accept("ADDED", early)

    value = _watch(monkeypatch)
    value.accept("ADDED", _object("node", "old", grant=True, state="Filling"))
    value.accept("ADDED", _object("node", "new", state="Ready"))
    assert not value.evidence()["node"].released
    value.accept("MODIFIED", _object("node", "new", grant=True, state="Filling", grant_uid="fresh"))
    value.accept("MODIFIED", _object("node", "new", state="Ready", grant_uid="fresh"))
    item = value.evidence()["node"]
    assert item.released and item.attempts == ("fresh",)


def test_grant_watch_counts_other_content(monkeypatch):
    value = _watch(monkeypatch)
    obj = _object("node", "a", grant=True)
    obj["spec"]["snapshots"][0]["contentUID"] = obj["spec"]["source"]["contentUID"] = "other"
    value.accept("ADDED", obj)
    with pytest.raises(AssertionError, match="2 simultaneous Store grants"):
        value.accept("ADDED", _object("other", "b", grant=True))


def test_grant_watch_rejects_unselected_or_undated_source(monkeypatch):
    value = _watch(monkeypatch)
    obj = _object("node", "a", grant=True)
    obj["spec"]["snapshots"].clear()
    with pytest.raises(AssertionError):
        value.accept("ADDED", obj)
    obj = _object("node", "a", grant=True)
    obj["spec"]["source"]["grantedAt"] = "invalid"
    with pytest.raises(ValueError):
        value.accept("ADDED", obj)


def test_watch_remembers_transient_failure(monkeypatch):
    value = _watch(monkeypatch)
    value.accept("ADDED", _object("node", "a", state="Failed"))
    value.accept("MODIFIED", _object("node", "a"))
    assert value.evidence()["node"].failed


def test_untracked_requires_no_selection_row_or_source():
    obj = _object("node", "cache", grant=True)
    assert cache.untracked(None, "content")
    for key in ("snapshots", "source"):
        assert not cache.untracked({"spec": {key: obj["spec"][key]}}, "content")
    assert not cache.untracked({"status": obj["status"]}, "content")
    assert cache.untracked(obj, "other")


def test_ready_copy_must_retain_transition_time_and_directory():
    old = _object("node", "a", state="Ready")
    old["status"]["snapshots"][0]["size"] = "1Mi"
    for key in ("lastTransitionTime", "artifactUID", "size"):
        current = _object("node", "a", state="Ready")
        current["status"]["snapshots"][0]["size"] = "1Mi"
        cache.check_retained(old, current, "content")
        current["status"]["snapshots"][0][key] = "changed"
        with pytest.raises(AssertionError):
            cache.check_retained(old, current, "content")


@pytest.mark.parametrize("state,grant", [("Ready", True), ("Filling", True), ("Removing", False)])
def test_overlapping_policies_cannot_regrant_or_replace_a_ready_copy(monkeypatch, state, grant):
    value = _watch(monkeypatch)
    obj = _object("node", "a", state="Ready")
    obj["status"]["snapshots"][0]["size"] = "1Gi"
    value.keep_ready = obj
    value.accept("ADDED", obj)
    with pytest.raises(AssertionError):
        value.accept("MODIFIED", _object("node", "a", state=state, grant=grant))


def test_checked_pending_copy_may_only_keep_its_own_directory_before_a_failure():
    row = {"state": "Pending", "artifactUID": "physical"}
    cache.check_identity(row, "physical")
    with pytest.raises(AssertionError):
        cache.check_identity(row, "logical")
    with pytest.raises(AssertionError):
        cache.check_identity(dict(row, attempts=1), "physical")


def test_usage_includes_removing_and_excludes_pending():
    obj = {"status": {"maxSize": "1Gi", "used": "3072Ki", "snapshots": [
        {"state": "Ready", "size": "1Mi"}, {"state": "Removing", "size": "2Mi"}, {"state": "Pending"}]}}
    cache.check_accounting(obj, "1Gi")
    obj["status"]["used"] = "1Mi"
    with pytest.raises(AssertionError):
        cache.check_accounting(obj, "1Gi")


def _managed():
    release = cache.CacheRelease(
        SimpleNamespace(namespace="test", release="snapshot", kubeconfig=None), "pvc", []
    )
    return cache.ManagedCache(release, SimpleNamespace(suffix="test"))


@pytest.mark.parametrize("case", ["owned", "existing", "replaced", "foreign", "extra", "granted"])
def test_cache_reset_requires_exclusive_ownership(monkeypatch, case):
    value = _managed()
    value.release.nodes = ["node"]
    value.run.labels = {"owner": "test"}
    value.policies.add("policy")
    value.copies["content"] = "content"
    obj = _object("node", "a", state="Ready", grant=case == "granted")
    obj["metadata"]["resourceVersion"] = "43"
    if case == "existing":
        value.original_caches.add("a")
    if case == "extra":
        obj["status"]["snapshots"].append({"contentUID": "foreign"})
    policy = {"metadata": {"labels": {"owner": "other" if case == "foreign" else "test"}}}
    deleted = []
    api = SimpleNamespace(
        get_cluster_custom_object=lambda *a, **kw: policy,
        delete_cluster_custom_object=lambda *a, **kw: deleted.append(kw["body"].preconditions),
    )
    monkeypatch.setattr(cache.client, "CustomObjectsApi", lambda: api)
    monkeypatch.setattr(cache, "cache_object", lambda node: _object(node, "new") if deleted else obj)
    if case != "owned":
        with pytest.raises(AssertionError):
            value.reset_ready_copy("node", "content", "policy", "old" if case == "replaced" else "a")
        assert not deleted
        return
    value.reset_ready_copy("node", "content", "policy", "a")
    assert [(pre.uid, pre.resource_version) for pre in deleted] == [("a", "43")]


@pytest.mark.parametrize("physical", ["content", "imported-directory"])
def test_source_matches_content_even_when_spec_and_status_agree(monkeypatch, physical):
    value = _managed()
    value.copies["content"] = physical
    obj = _object("node", "cache", state="Ready")
    entry = obj["spec"]["snapshots"][0]
    row = obj["status"]["snapshots"][0]
    entry["artifactUID"] = row["artifactUID"] = physical
    monkeypatch.setattr(cache, "cache_object", lambda node, **kw: obj)
    monkeypatch.setattr(cache.snap, "wait_for", lambda description, check, *args, **kw: check())
    assert value.wait_row("node", "content", "Ready") == (obj, row)
    del entry["artifactUID"]
    with pytest.raises(AssertionError):
        value.wait_row("node", "content", "Ready")
    entry["artifactUID"] = row["artifactUID"] = "unrelated"
    with pytest.raises(AssertionError):
        value.wait_row("node", "content", "Ready")
    assert value.copies["content"] == physical


def test_release_cleanup_rolls_back_even_when_rollout_checks_fail(monkeypatch):
    value = _managed().release
    value.changed, value.revision = True, 7
    calls = []
    monkeypatch.setattr(value, "helm", lambda *args: calls.append(args) or "{}")
    def rollout(old):
        calls.append(("rollouts",))
        raise RuntimeError("API unavailable")
    monkeypatch.setattr(value, "wait_rollouts", rollout)
    monkeypatch.setattr(value, "verify_settings", lambda **settings: calls.append(("settings",)))
    with pytest.raises(AssertionError, match="API unavailable"):
        value.close()
    assert calls == [
        ("rollback", "snapshot", "7", "--wait", "--timeout", "6m"),
        ("rollouts",), ("get", "values", "snapshot", "--all", "--output", "json"),
        ("settings",),
    ]


def test_cleanup_uses_the_local_content_directory(monkeypatch):
    value = _managed()
    value.release.changed, value.release.nodes = True, ["node-a"]
    value.copies, value.artifacts = {"local-content": "source-uid"}, {"local-content"}
    rows, paths = [], []
    monkeypatch.setattr(value, "wait_untracked", lambda node, uid: rows.append((node, uid)))
    monkeypatch.setattr(value, "publication", lambda node, uid, **k: paths.append((node, uid)))
    monkeypatch.setattr(value, "script", lambda *a, **k: None)
    value.close()
    assert rows == [("node-a", "local-content")]
    assert paths == [("node-a", "local-content")]


def test_inspection_refuses_the_preexisting_cache_root(monkeypatch):
    monkeypatch.setenv("SNAPSHOT_E2E_WORKLOAD_IMAGE", "example.invalid/helper")
    value = _managed()
    value.release.root = "/var/lib/test-owned-root"
    monkeypatch.setattr(cache.snap, "node_cache_host_path", lambda config, **kw: "/var/lib/existing-cache")
    monkeypatch.setattr(cache.k8s, "create_pod", lambda body: pytest.fail("inspection must not create a Pod"))
    with pytest.raises(AssertionError, match="different cache root"):
        value.script("node-a", "exit 0")


def test_restore_event_uses_actual_pod_uid(monkeypatch):
    owner = cache.snap.OwnedPod("allowed", "restore", {"run": "x"}, "actual-uid")
    pod = SimpleNamespace(metadata=SimpleNamespace(uid=owner.uid), spec=SimpleNamespace(node_name="node"))
    messages = ["Restoring from the node cache"] * 2

    def events(namespace, **kwargs):
        assert namespace == "allowed"
        assert kwargs["field_selector"] == "involvedObject.uid=actual-uid,reason=RestoreSourceSelected"
        return SimpleNamespace(items=[SimpleNamespace(message=m) for m in messages])

    core = SimpleNamespace(read_namespaced_pod=lambda *a, **k: pod, list_namespaced_event=events)
    monkeypatch.setattr(cache.client, "CoreV1Api", lambda: core)
    cache.assert_restore_source(owner, "node", cache.CACHE_SOURCE)
    messages.append("Restoring from the snapshot store: this node holds no copy")
    for expected in (cache.CACHE_SOURCE, cache.ABSENT_SOURCE):
        with pytest.raises(AssertionError, match="actual-uid"):
            cache.assert_restore_source(owner, "node", expected)
        messages.reverse()
    for invalid in ("", "unknown source"):
        messages[:] = [invalid]
        with pytest.raises(AssertionError, match="actual-uid"):
            cache.assert_restore_source(owner, "node", cache.CACHE_SOURCE)
    messages.clear()
    monkeypatch.setattr(cache.snap, "wait_for", lambda step, fn, *a, **kw: fn())
    with pytest.raises(AssertionError, match="actual-uid"):
        cache.assert_restore_source(owner, "node", cache.CACHE_SOURCE)
    pod.metadata.uid = "replacement"
    with pytest.raises(AssertionError, match="replaced"):
        cache.assert_restore_source(owner, "node", cache.CACHE_SOURCE)


def test_disable_failure_keeps_recovery_pending_until_enable_is_verified(monkeypatch):
    value = _managed()
    value.release.revision, value.policies = 7, {"ours"}
    calls = []
    operator = SimpleNamespace(metadata=SimpleNamespace(deletion_timestamp=None),
                               spec=SimpleNamespace(containers=[SimpleNamespace(args=["--node-cache-max-store-fills=1"])]))
    monkeypatch.setattr(cache.k8s, "list_snapshot_pods", lambda ns, rel, kind, **kw: [operator] if kind == "operator" else [])

    def upgrade(config, assignments, **kw):
        if "storage.nodeCache.maxSize=null" in assignments:
            raise cache.SetupError("disable reply lost")
        assert kw["string_assignments"] == ["storage.nodeCache.maxSize=1Gi"]
        calls.append("enable")

    def rollout(old):
        if calls == ["enable"]:
            raise AssertionError("rollout failed")

    monkeypatch.setattr(cache.stores, "helm_set_values", upgrade)
    monkeypatch.setattr(value.release, "wait_rollouts", rollout)
    monkeypatch.setattr(value.release, "verify_settings", lambda **kw: calls.append("verify"))
    monkeypatch.setattr(value, "withdraw", lambda name: calls.append("withdraw"))
    monkeypatch.setattr(value.release, "helm", lambda cmd, *args: calls.append(cmd) or "{}")
    with pytest.raises(AssertionError, match="disable reply lost"):
        value.configure(size=None)
    assert value.max_size is None
    with pytest.raises(AssertionError, match="rollout failed"):
        value.configure(size="1Gi")
    value.close()
    assert calls == ["enable", "enable", "verify", "withdraw"]
    value.release.close()
    assert calls == ["enable", "enable", "verify", "withdraw", "rollback", "get", "verify"]


@pytest.mark.parametrize("case", ["success", "foreign", "replacement", "gone", "partial", "both_failed"])
def test_pvc_helper_deletes_only_its_own_pod(monkeypatch, case):
    config = SimpleNamespace(namespace="ns", pvc_name="claim")
    run = SimpleNamespace(labels={"run": "owned"}, suffix="test", image="helper")
    pod = SimpleNamespace(metadata=SimpleNamespace(uid="first", labels=run.labels),
                          status=SimpleNamespace(phase="Failed" if case == "both_failed" else "Succeeded"))
    deleted = []

    def create(body, **kwargs):
        assert kwargs["request_timeout"] == (5, 20)
        assert body["spec"]["containers"][0]["volumeMounts"][1]["readOnly"]
        if case == "partial":
            raise RuntimeError("lost reply")
        return pod

    def read(*a, **kw):
        if case == "gone":
            raise cache.ApiException(status=404)
        if case == "replacement":
            pod.metadata.uid = "different"
        if case == "foreign":
            pod.metadata.labels = {"run": "other"}
        return pod

    def delete(name, namespace, body, **kw):
        deleted.append((name, namespace, body.preconditions.uid))
        if case == "both_failed":
            raise RuntimeError("delete failed")

    core = SimpleNamespace(read_namespaced_pod=read, delete_namespaced_pod=delete)
    monkeypatch.setattr(cache.client, "CoreV1Api", lambda: core)
    monkeypatch.setattr(cache.snap, "node_cache_host_path", lambda config, **kw: "/local")
    monkeypatch.setattr(cache.k8s, "create_pod", create)
    monkeypatch.setattr(cache.k8s, "read_pod", lambda *args, **kw: pod)
    monkeypatch.setattr(cache.k8s, "pod_logs", lambda *args, **kw: "inspection failed")
    monkeypatch.setattr(cache.snap, "wait_for_pod_deleted", lambda *a, **kw: None)

    def inspect():
        cache.snap.run_node_cache_pod(config, run, "node", "true")

    if case in {"replacement", "foreign"}:
        with pytest.raises(AssertionError, match="refusing"):
            inspect()
    elif case == "both_failed":
        with pytest.raises(AssertionError, match="inspection failed") as err:
            inspect()
        assert "delete failed" in err.value.__notes__[0]
    elif case == "partial":
        with pytest.raises(RuntimeError, match="lost reply"):
            inspect()
    else:
        inspect()
    expected = [] if case in {"replacement", "foreign", "gone"} else [("test-copy", "ns", "first")]
    assert deleted == expected


def test_paused_observations_share_a_deadline(monkeypatch):
    monkeypatch.setattr(cache.snap.time, "monotonic", lambda: 220)
    assert cache.snap.time_left(240, 120, "source") == 20
    with pytest.raises(cache.snap.LifecycleTimeoutError, match="reselection"):
        cache.snap.time_left(220, 90, "reselection")


def test_policy_cleanup_refuses_a_different_owner(monkeypatch):
    value = _managed()
    value.run = SimpleNamespace(labels={"run": "ours"})
    api = SimpleNamespace(
        get_cluster_custom_object=lambda *a, **k: {"metadata": {"uid": "uid", "labels": {"run": "other"}}},
        delete_cluster_custom_object=lambda *a, **k: pytest.fail("must not delete another run's policy"),
    )
    monkeypatch.setattr(cache.client, "CustomObjectsApi", lambda: api)
    with pytest.raises(AssertionError, match="another run"):
        value.withdraw("policy")


def test_policy_cleanup_preconditions_the_observed_uid(monkeypatch):
    value = _managed()
    value.run = SimpleNamespace(labels={"run": "ours"})
    deleted = []
    api = SimpleNamespace(
        get_cluster_custom_object=lambda *a, **k: {"metadata": {"uid": "observed", "labels": {"run": "ours"}}},
        delete_cluster_custom_object=lambda *a, **k: deleted.append(k["body"].preconditions.uid),
    )
    monkeypatch.setattr(cache.client, "CustomObjectsApi", lambda: api)
    value.withdraw("policy")
    assert deleted == ["observed"]



@pytest.mark.parametrize("stopping", [False, True])
def test_watch_transport_failure_is_ignored_only_after_requested_stop(monkeypatch, stopping):
    value = _watch(monkeypatch)
    def stream(*args, **kwargs):
        if stopping:
            value.stopped.set()
        raise cache.ProtocolError("HTTP chunk ended")
        yield
    monkeypatch.setattr(value.watch, "stream", stream)
    value.run()
    if stopping:
        assert not value.errors
    else:
        with pytest.raises(cache.ProtocolError, match="HTTP chunk ended"):
            value.evidence()


def test_a_watch_gap_is_fatal_even_during_shutdown(monkeypatch):
    value = _watch(monkeypatch)
    def stream(*args, **kwargs):
        value.stopped.set()
        raise AssertionError("watch gap 410")
        yield
    monkeypatch.setattr(value.watch, "stream", stream)
    value.run()
    with pytest.raises(AssertionError, match="watch gap 410"):
        value.evidence()



def test_failed_manual_placement_cleans_its_owned_incoming_tree(monkeypatch):
    import test_node_cache_policy as policy
    value = _managed()
    value.release.nodes, value.release.changed = ["node-a"], True
    monkeypatch.setattr(policy, "_save", lambda value: SimpleNamespace(uid="known-uid"))
    monkeypatch.setattr(policy, "Run", SimpleNamespace(new=lambda name: SimpleNamespace(suffix="owned", labels={"run": "ours"})))
    incoming = f"/local/.incoming-known-uid-{cache.snap.CONTAINER}"
    def partial(*args, **kwargs):
        assert incoming in value.temporary_paths, "register cleanup before copying"
        raise OSError("partial copy failed")
    monkeypatch.setattr(cache.snap, "place_node_cache_copy", partial)
    with pytest.raises(OSError, match="partial copy failed"):
        policy._manual(value)
    commands = []
    monkeypatch.setattr(value, "wait_untracked", lambda *args: None)
    monkeypatch.setattr(value, "script", lambda node, command: commands.append(command))
    monkeypatch.setattr(cache.snap.OwnedPod, "delete", lambda *args: None)
    value.close()
    assert f"rm -rf -- {incoming}" in commands


@pytest.fixture
def cache_installation(monkeypatch):
    import test_node_cache_policy as policy

    calls, finalizers = [], []
    config = cache.k8s.E2EConfig("test", "snapshot", "pvc", None)
    release_config = cache.k8s.E2EConfig("test", "snapshot", "pvc", None)
    generator = policy.cache_release.__wrapped__()
    holder = next(generator)
    monkeypatch.setenv("SNAPSHOT_E2E_DISPOSABLE_RELEASE", "true")
    monkeypatch.setenv("SNAPSHOT_E2E_STORAGE", "pvc")
    monkeypatch.setattr(cache.k8s.E2EConfig, "from_env", classmethod(lambda cls: release_config))
    monkeypatch.setattr(cache.k8s, "configure", lambda config: calls.append(("config", config)))
    monkeypatch.setattr(cache.stores, "workload_nodes", lambda config, **kw: ["node"])
    node = SimpleNamespace(spec=SimpleNamespace(unschedulable=False),
                           metadata=SimpleNamespace(labels={}),
                           status=SimpleNamespace(conditions=[SimpleNamespace(type="Ready", status="True")]))
    core = SimpleNamespace(read_node=lambda *a, **k: node, patch_node=lambda *a, **k: None)
    monkeypatch.setattr(cache.client, "CoreV1Api", lambda: core)
    monkeypatch.setattr(cache.client, "CustomObjectsApi", lambda: SimpleNamespace(
        list_cluster_custom_object=lambda *a, **k: {"items": []}))
    operator = SimpleNamespace(metadata=SimpleNamespace(deletion_timestamp=None),
                               spec=SimpleNamespace(containers=[SimpleNamespace(args=["--node-cache-max-store-fills=1"])]))
    monkeypatch.setattr(cache.k8s, "list_snapshot_pods", lambda ns, rel, kind, **kw: [operator] if kind == "operator" else [])

    def helm(self, command, *args):
        calls.append((command,))
        if command == "get":
            return '{"storage":{"type":"pvc","nodeCache":{"enabled":false}}}'
        if command == "history":
            return '[{"status":"deployed","revision":7}]'
        return ""

    monkeypatch.setattr(cache.CacheRelease, "helm", helm)
    monkeypatch.setattr(cache.stores, "helm_set_values", lambda *a, **k: calls.append(("upgrade",)))
    monkeypatch.setattr(cache.CacheRelease, "wait_rollouts", lambda *a: calls.append(("rollouts",)))
    monkeypatch.setattr(cache.CacheRelease, "verify_settings", lambda *a, **k: calls.append(("settings",)))
    request = SimpleNamespace(getfixturevalue=lambda name: holder, addfinalizer=finalizers.append)

    def install():
        run = SimpleNamespace(suffix=f"run-{len(calls)}", labels={"run": "ours"})
        return policy._install(request, config, run, lambda *args: None, "pvc")

    def finish_test():
        while finalizers:
            finalizers.pop()()

    try:
        yield SimpleNamespace(install=install, finish_test=finish_test, close=generator.close,
                              calls=calls, holder=holder, release_config=release_config)
    finally:
        try:
            finish_test()
        finally:
            generator.close()


def test_two_tests_share_one_release_setup_and_one_rollback(tmp_path):
    # Use pytest's real fixture lifetime: two function-scoped requests must
    # share setup and defer release cleanup until both tests have finished.
    module = tmp_path / "test_shared_release.py"
    module.write_text(textwrap.dedent("""\
        from types import SimpleNamespace
        import pytest
        from snapshot_e2e import node_cache as cache
        from test_node_cache_policy import cache_release, pvc_cache

        calls = []
        releases = []
        CONFIG = cache.k8s.E2EConfig("test", "snapshot", "pvc", None)

        @pytest.fixture(scope="module", autouse=True)
        def cluster():
            with pytest.MonkeyPatch.context() as patch:
                patch.setenv("SNAPSHOT_E2E_DISPOSABLE_RELEASE", "true")
                patch.setenv("SNAPSHOT_E2E_STORAGE", "pvc")
                patch.setattr(cache.k8s.E2EConfig, "from_env", classmethod(lambda cls: CONFIG))
                patch.setattr(cache.k8s, "configure", lambda config: None)
                patch.setattr(cache.stores, "workload_nodes", lambda config, **kw: ["node"])
                node = SimpleNamespace(spec=SimpleNamespace(unschedulable=False),
                                       status=SimpleNamespace(conditions=[SimpleNamespace(type="Ready", status="True")]))
                patch.setattr(cache.client, "CoreV1Api", lambda: SimpleNamespace(read_node=lambda *a, **k: node))
                def open_release(self):
                    self.original_values = {"storage": {"type": "pvc"}}
                    calls.append("open")
                patch.setattr(cache.CacheRelease, "open", open_release)
                patch.setattr(cache.CacheRelease, "close", lambda self: calls.append("rollback"))
                patch.setattr(cache.ManagedCache, "open", lambda self: calls.append("test open"))
                patch.setattr(cache.ManagedCache, "close", lambda self: calls.append("test close"))
                yield
                assert calls == ["open", "test open", "test close", "test open", "test close", "rollback"]

        @pytest.fixture
        def config():
            return CONFIG

        @pytest.fixture
        def run(request):
            return SimpleNamespace(suffix=request.node.name, labels={"run": request.node.name})

        def test_first(pvc_cache):
            releases.append(pvc_cache.release)

        def test_second(pvc_cache):
            assert releases == [pvc_cache.release]
            assert calls.count("open") == 1
            assert "rollback" not in calls
    """))
    result = subprocess.run(
        [sys.executable, "-m", "pytest", str(module), "-q"],
        cwd=tmp_path, env={**os.environ, "PYTHONPATH": str(Path(__file__).parent)},
        capture_output=True, text=True, timeout=60,
    )
    assert result.returncode == 0, result.stdout + result.stderr


def test_next_test_restores_the_default_size_before_it_starts(cache_installation):
    session = cache_installation
    first = session.install()
    first.configure(size="1024")
    session.finish_test()
    assert first.max_size == "1024"
    upgrades = session.calls.count(("upgrade",))
    second = session.install()
    assert second.max_size == "1Gi"
    assert session.calls.count(("upgrade",)) == upgrades + 1


def test_failed_release_setup_is_not_retried_and_rolls_back_once(cache_installation, monkeypatch):
    session = cache_installation
    def fail(*args, **kwargs):
        session.calls.append(("failed upgrade",))
        raise cache.SetupError("upgrade reply lost")
    monkeypatch.setattr(cache.stores, "helm_set_values", fail)
    with pytest.raises(AssertionError, match="upgrade reply lost"):
        session.install()
    with pytest.raises(AssertionError, match="setup failed earlier") as error:
        session.install()
    assert str(error.value.__cause__) == "upgrade reply lost"
    session.close()
    assert session.calls.count(("failed upgrade",)) == 1
    assert session.calls.count(("rollback",)) == 1


@pytest.mark.parametrize("existing", ["policy", "selected", "status", "source"])
@pytest.mark.parametrize("owner", ["test", "release"])
def test_test_setup_refuses_existing_policies_or_copies_before_changes(monkeypatch, existing, owner):
    value = _managed()
    value.release.max_size = "1024"
    monkeypatch.setenv("SNAPSHOT_E2E_DISPOSABLE_RELEASE", "true")
    monkeypatch.setattr(value.release, "helm", lambda *a: pytest.fail("must refuse before Helm"))
    cache_object = {"metadata": {"uid": "existing"}}
    if existing == "selected":
        cache_object["spec"] = {"snapshots": [{"contentUID": "other"}]}
    elif existing == "status":
        cache_object["status"] = {"snapshots": [{"contentUID": "other"}]}
    elif existing == "source":
        cache_object["spec"] = {"source": {"contentUID": "other"}}
    def listed(group, version, plural, **kwargs):
        return {"items": ([{}] if existing == "policy" else [])
                if plural == cache.POLICIES else [cache_object]}
    monkeypatch.setattr(cache.client, "CustomObjectsApi", lambda: SimpleNamespace(list_cluster_custom_object=listed))
    monkeypatch.setattr(value.release, "configure", lambda **kw: pytest.fail("must refuse before configuring"))
    monkeypatch.setattr(cache.client, "CoreV1Api", lambda: pytest.fail("must refuse before reading node labels"))
    with pytest.raises(AssertionError, match="existing cache policies|existing managed copies"):
        (value if owner == "test" else value.release).open()
    assert not value.policies and not value.helpers


def test_release_cleanup_accepts_ready_agents_with_unchanged_pod_uids(monkeypatch):
    value = _managed().release
    value.changed, value.revision, value.nodes = True, 7, ["node"]
    value.original_values = {"storage": {"nodeCache": {"enabled": False}}}
    calls = []
    pod = SimpleNamespace(metadata=SimpleNamespace(uid="unchanged", deletion_timestamp=None,
                                                 annotations={"checksum/config": "same"}),
                          spec=SimpleNamespace(node_name="node"),
                          status=SimpleNamespace(phase="Running", container_statuses=[SimpleNamespace(ready=True)]))
    daemonset = SimpleNamespace(metadata=SimpleNamespace(generation=3),
                               status=SimpleNamespace(observed_generation=3, desired_number_scheduled=1,
                                                      updated_number_scheduled=1, number_ready=1),
                               spec=SimpleNamespace(template=SimpleNamespace(
                                   metadata=SimpleNamespace(annotations={"checksum/config": "same"}))))
    monkeypatch.setattr(cache.k8s, "list_snapshot_pods", lambda *a, **kw: [pod])
    monkeypatch.setattr(cache.k8s, "list_snapshot_daemonsets", lambda *a, **kw: [daemonset])
    monkeypatch.setattr(cache.stores, "wait_for_operator_rollout", lambda *a, **kw: None)
    def ready(description, check, *args, **kwargs):
        assert check() is True, "rollback must accept the existing ready Pod"
        calls.append("ready")
    monkeypatch.setattr(cache.snap, "wait_for", ready)
    monkeypatch.setattr(value, "verify_settings", lambda **kw: calls.append("settings"))
    def helm(command, *args):
        import json
        calls.append(command)
        return json.dumps(value.original_values)
    monkeypatch.setattr(value, "helm", helm)
    value.close()
    assert calls == ["rollback", "ready", "get", "settings"]


@pytest.mark.parametrize("outcome", ["pending", "replaced", "Succeeded", "Failed", "RestoreFailed",
                                     "RestoreSucceeded", "RestorePartiallySucceeded", "RestoreIncompatible"])
def test_paused_reader_must_still_be_the_original_nonterminal_pod(monkeypatch, outcome):
    owner = cache.snap.OwnedPod("ns", "reader", {"run": "ours"}, "first")
    condition = SimpleNamespace(type=cache.snap.RESTORED_CONDITION, status="False", reason=outcome)
    pod = SimpleNamespace(metadata=SimpleNamespace(uid="other" if outcome == "replaced" else "first"),
                          status=SimpleNamespace(phase=outcome if outcome in {"Succeeded", "Failed"} else "Running",
                                                 conditions=[condition]))
    def read(name, namespace, **kwargs):
        assert name == "reader" and namespace == "ns"
        assert 0 < sum(kwargs["_request_timeout"]) <= 10
        return pod
    monkeypatch.setattr(cache.client, "CoreV1Api", lambda: SimpleNamespace(read_namespaced_pod=read))
    monkeypatch.setattr(cache.k8s.time, "monotonic", lambda: 100)
    if outcome == "pending":
        cache.assert_restore_pending(owner, deadline=110)
    else:
        with pytest.raises(AssertionError, match="replaced|terminal|ended"):
            cache.assert_restore_pending(owner, deadline=110)


@pytest.fixture
def restore_scenario(monkeypatch):
    from contextlib import nullcontext
    import test_node_cache_policy as policy
    from test_snapshot_stores import Checkpoint

    monkeypatch.setenv("SNAPSHOT_E2E_WORKLOAD_IMAGE", "example.invalid/workload")
    monkeypatch.setenv("SNAPSHOT_E2E_PAUSE_CRIU", "true")
    run = cache.snap.TestRun.new("cache-order")
    release = cache.CacheRelease(cache.k8s.E2EConfig("ns", "snapshot", "pvc", None,
                                                   cpu_only=True, pod_groups=True), "pvc", ["node-a", "node-b"])
    release.changed = True
    value = cache.ManagedCache(release, run)
    saved = Checkpoint(run, {"metadata": {"uid": "content"}}, "node-a", 7)
    obj = _object("node-a", "cache", state="Ready")
    row = obj["status"]["snapshots"][0]
    row["size"] = "10"
    obj["status"].update(used="10", maxSize="1Gi")
    calls, pods = [], {}
    failure = {"where": None}
    def shell(self, script, *args, **kwargs):
        if script.startswith('printf "%s"'):
            assert "3000" in args[1]
            calls.append(("gate installed",))
        elif script.startswith('rm -f "$1.wrapper"'):
            calls.append(("gate released",))
        return "worker"
    monkeypatch.setattr(policy.group_tcp.Agent, "shell", shell)
    monkeypatch.setattr(policy.group_tcp, "agents_for_test", lambda *a, **kw: (
        policy.group_tcp.Agent("ns", "agent-a"), policy.group_tcp.Agent("ns", "agent-b")))
    def create(namespace, body, **kwargs):
        assert len(value.restores) == (1 if "s3-store" in body["metadata"]["name"] else 2)
        assert kwargs["_request_timeout"] and body["spec"]["affinity"]["nodeAffinity"]["requiredDuringSchedulingIgnoredDuringExecution"]["nodeSelectorTerms"][0]["matchFields"][0]["values"] == ["node-a"]
        name = body["metadata"]["name"]
        pod = SimpleNamespace(metadata=SimpleNamespace(uid=f"uid-{len(pods)}", labels=body["metadata"]["labels"]),
                              spec=SimpleNamespace(node_name="node-a"),
                              status=SimpleNamespace(phase="Running", conditions=[SimpleNamespace(
                                  type=cache.snap.RESTORED_CONDITION, reason="RestoreInProgress", status="False")]))
        pods[name] = pod
        calls.append(("create", name))
        if len(pods) == 2 and failure["where"] == "second create":
            raise cache.ReadTimeoutError(None, "api", "second create reply lost")
        return pod
    def read(name, namespace, **kwargs):
        assert kwargs["_request_timeout"]
        if name not in pods:
            raise cache.ApiException(status=404)
        return pods[name]
    def delete(name, namespace, **kwargs):
        assert kwargs["_request_timeout"]
        if name == run.source_pod:
            calls.append(("prepare source",))
            return
        if ("gate installed",) in calls:
            assert ("gate released",) in calls
        calls.append(("cleanup", name))
        assert kwargs["body"].preconditions.uid == pods[name].metadata.uid
        del pods[name]
    def events(namespace, *, field_selector, **kwargs):
        assert kwargs["_request_timeout"]
        owner = next(owner for owner in value.restores if f"uid={owner.uid}," in field_selector)
        if failure["where"] == "source read":
            failure["where"] = None
            raise cache.ReadTimeoutError(None, "api", "event read timed out")
        message = (cache.ABSENT_SOURCE if "s3-store" in owner.name else
                   cache.CACHE_SOURCE if "cache-reader" in owner.name else cache.REMOVING_SOURCE)
        calls.append(("source", owner.name))
        return SimpleNamespace(items=[SimpleNamespace(message=message)])
    core = SimpleNamespace(create_namespaced_pod=create, read_namespaced_pod=read,
                           delete_namespaced_pod=delete, list_namespaced_event=events)
    monkeypatch.setattr(cache.client, "CoreV1Api", lambda: core)
    monkeypatch.setattr(policy, "_save", lambda *a, **kw: saved)
    def select(value, saved, **kwargs):
        calls.append(("select", row["state"]))
        obj["spec"]["snapshots"] = [{"contentUID": "content", "artifactUID": "content"}]
        value.copies["content"] = "content"
        return "policy"
    monkeypatch.setattr(policy, "_select", select)
    def ready(*args, **kwargs):
        calls.append(("ready",))
        return obj, dict(row)
    monkeypatch.setattr(policy, "_ready", ready)
    def withdraw(*args, **kwargs):
        calls.append(("withdraw",))
        obj["spec"]["snapshots"] = []
        row["state"] = "Removing"
    monkeypatch.setattr(value, "withdraw", withdraw)
    monkeypatch.setattr(value, "publication", lambda *a, **kw: calls.append(("publication", kw["present"])))
    monkeypatch.setattr(value, "wait_untracked", lambda *a: None)
    monkeypatch.setattr(value, "script", lambda *a: None)
    monkeypatch.setattr(cache, "cache_object", lambda *a, **kw: obj)
    monkeypatch.setattr(cache, "event_count", lambda *a: 0 if a[-1] == "CopyFailed" else 2 if ("gate released",) in calls else 1)
    evidence = SimpleNamespace(uid="cache", released=True, gone=True, failed=False)
    monkeypatch.setattr(cache, "GrantWatch", lambda *a, **kw: nullcontext(
        SimpleNamespace(wait=lambda *a, **kw: evidence)))
    def finish(config, checkpoint, *, uid, bounded):
        if ("gate installed",) in calls:
            assert ("gate released",) in calls
        assert bounded and checkpoint.observations == 7
        assert pods[checkpoint.run.restore_pod].metadata.uid == uid
        calls.append(("finish", checkpoint.run.restore_pod))
    monkeypatch.setattr(policy, "finish_restore", finish)
    monkeypatch.setattr(policy, "_restore", lambda *a, **kw: calls.append(("separate cache restore",)))
    try:
        yield SimpleNamespace(value=value, policy=policy, calls=calls, pods=pods, failure=failure)
    finally:
        value.close()


@pytest.mark.parametrize("reselect", [False, True])
def test_both_reader_pods_start_before_gate_release_and_both_complete_afterward(restore_scenario, reselect):
    case = restore_scenario
    test = (case.policy.test_a_copy_reselected_while_removing_is_removed_and_filled_again if reselect else
            case.policy.test_a_copy_in_use_is_removed_only_after_its_restore_ends)
    test(case.value)
    first, second = case.value.restores
    calls = case.calls
    assert calls.count(("prepare source",)) == 1
    assert calls.index(("create", first.name)) < calls.index(("create", second.name))
    assert calls.index(("create", second.name)) < calls.index(("gate released",))
    assert calls.index(("gate released",)) < calls.index(("finish", first.name)) < calls.index(("finish", second.name))
    assert calls.count(("source", first.name)) == calls.count(("source", second.name)) == 2
    if reselect:
        assert ("select", "Removing") in calls
        assert ("separate cache restore",) in calls
    case.value.close()
    assert not case.pods


@pytest.mark.parametrize("failure", ["second create", "source read"])
def test_partial_restore_pair_releases_gate_before_owned_pod_cleanup(restore_scenario, failure):
    case = restore_scenario
    case.failure["where"] = failure
    with pytest.raises(cache.ReadTimeoutError):
        case.policy.test_a_copy_in_use_is_removed_only_after_its_restore_ends(case.value)
    case.value.close()
    assert not case.pods
    assert not any(call[0] == "finish" for call in case.calls)
    cleanups = [index for index, call in enumerate(case.calls) if call[0] == "cleanup"]
    assert cleanups and case.calls.index(("gate released",)) < min(cleanups)
    assert len(cleanups) == (2 if failure == "second create" else 1)


def test_s3_store_restore_starts_before_selection_and_completes_before_cache_restore(restore_scenario):
    case = restore_scenario
    case.policy.test_an_s3_fill_and_a_store_restore_on_one_node_both_succeed(case.value, lambda *args: None)
    owner, = case.value.restores
    calls = case.calls
    assert calls.index(("create", owner.name)) < calls.index(("source", owner.name))
    assert calls.index(("source", owner.name)) < calls.index(("select", "Ready"))
    assert calls.index(("ready",)) < calls.index(("finish", owner.name)) < calls.index(("separate cache restore",))
    assert calls.count(("prepare source",)) == 1


@pytest.mark.parametrize("stage", ["helm", "rollout", "settings"])
def test_failed_nonnull_size_change_forces_verified_default_recovery(cache_installation, monkeypatch, stage):
    session = cache_installation
    value = session.install()
    def failed(*a, **kw):
        raise AssertionError("size change unverified")
    with monkeypatch.context() as patch:
        if stage == "helm":
            patch.setattr(cache.stores, "helm_set_values", failed)
        else:
            patch.setattr(value.release, "wait_rollouts" if stage == "rollout" else "verify_settings", failed)
        with pytest.raises(AssertionError, match="size change unverified"):
            value.configure(size="1024")
    assert value.max_size is None
    value.close()
    assert value.max_size == "1Gi"
    assert session.install().max_size == "1Gi"


@pytest.mark.parametrize("bounded", [False, True])
def test_cache_run_fixture_bounds_its_shared_cleanup(monkeypatch, bounded):
    import conftest as fixtures
    monkeypatch.setenv("SNAPSHOT_E2E_WORKLOAD_IMAGE", "example.invalid/workload")
    calls = []
    monkeypatch.setattr(cache.snap, "cleanup", lambda *a, **kw: calls.append(kw))
    request = SimpleNamespace(node=SimpleNamespace(name="test_cache_cleanup"))
    generator = fixtures.run.__wrapped__(request, SimpleNamespace(), bounded)
    next(generator)
    with pytest.raises(StopIteration):
        next(generator)
    assert calls == ([{"bounded": True}] if bounded else [{}])
