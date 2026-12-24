# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Cluster-free checks of watch evidence and cleanup after API failures."""

from types import SimpleNamespace

import pytest

from snapshot_e2e import node_cache as cache


def _object(name, uid, *, grant=False, state="Pending"):
    spec = {"snapshots": [{"contentUID": "content", "artifactUID": "content"}]}
    if grant:
        spec["source"] = {"contentUID": "content", "from": "Store"}
    row = {"contentUID": "content", "state": state}
    if state in {"Filling", "Ready", "Removing"}:
        row["artifactUID"] = "content"
    return {"metadata": {"name": name, "uid": uid}, "spec": spec, "status": {"snapshots": [row]}}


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
    value.accept("MODIFIED", _object("node-b", "b", state="Ready"))
    value.accept("MODIFIED", _object("node-a", "a", grant=True))
    value.accept("MODIFIED", _object("node-a", "a", state="Ready"))
    granted, completed, waiters, _ = value.evidence()
    assert granted == completed == {"node-a", "node-b"}
    assert waiters == {"node-a"}


def _managed():
    return cache.ManagedCache(SimpleNamespace(namespace="test", release="snapshot", kubeconfig=None),
                              SimpleNamespace(suffix="test"), [], "pvc")


@pytest.mark.parametrize("physical", ["content", "imported-directory"])
def test_directory_matches_content_even_when_spec_and_status_agree(monkeypatch, physical):
    value = _managed()
    value.copies["content"] = physical
    obj = _object("node", "cache", state="Ready")
    entry = obj["spec"]["snapshots"][0]
    row = obj["status"]["snapshots"][0]
    entry["artifactUID"] = row["artifactUID"] = physical
    monkeypatch.setattr(cache, "cache_object", lambda node: obj)
    monkeypatch.setattr(cache.snap, "wait_for", lambda description, check, *args, **kw: check())
    assert value.wait_row("node", "content", "Ready") == (obj, row)
    del entry["artifactUID"]
    with pytest.raises(AssertionError):
        value.wait_row("node", "content", "Ready")
    entry["artifactUID"] = row["artifactUID"] = "unrelated"
    with pytest.raises(AssertionError):
        value.wait_row("node", "content", "Ready")
    assert value.copies["content"] == physical


def test_cleanup_rolls_back_even_when_listing_agents_fails(monkeypatch):
    value = _managed()
    value.changed, value.revision = True, 7
    calls = []
    monkeypatch.setattr(cache.k8s, "list_snapshot_pods", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("API unavailable")))
    monkeypatch.setattr(value, "helm", lambda *args: calls.append(args) or "{}")
    monkeypatch.setattr(value, "wait_rollouts", lambda old: calls.append(("rollouts",)))
    monkeypatch.setattr(value, "verify_settings", lambda **settings: calls.append(("settings",)))
    with pytest.raises(AssertionError, match="API unavailable"):
        value.close()
    assert ("rollback", "snapshot", "7", "--wait", "--timeout", "6m") in calls
    assert ("rollouts",) in calls and ("settings",) in calls


def test_cleanup_matches_logical_rows_and_physical_directories(monkeypatch):
    value = _managed()
    value.changed, value.nodes = True, ["node-a"]
    value.copies, value.artifacts = {"local-content": "import-directory"}, {"import-directory"}
    rows, paths = [], []
    monkeypatch.setattr(value, "wait_untracked", lambda node, uid: rows.append((node, uid)))
    monkeypatch.setattr(value, "publication", lambda node, uid, **k: paths.append((node, uid)))
    monkeypatch.setattr(value, "script", lambda *a, **k: None)
    value.close()
    assert rows == [("node-a", "local-content")]
    assert paths == [("node-a", "import-directory")]


def test_inspection_refuses_the_preexisting_cache_root(monkeypatch):
    value = _managed()
    value.root = "/var/lib/test-owned-root"
    monkeypatch.setattr(cache.snap, "node_cache_host_path", lambda config: "/var/lib/existing-cache")
    monkeypatch.setattr(cache.k8s, "create_pod", lambda body: pytest.fail("inspection must not create a Pod"))
    with pytest.raises(AssertionError, match="different cache root"):
        value.script("node-a", "exit 0")


def test_restore_event_uses_actual_pod_uid(monkeypatch):
    config = SimpleNamespace(namespace="test")
    monkeypatch.setattr(cache.k8s, "read_pod", lambda *a: SimpleNamespace(metadata=SimpleNamespace(uid="actual-uid")))
    def events(namespace, **kwargs):
        assert namespace == "test"
        assert kwargs["field_selector"] == "involvedObject.uid=actual-uid,reason=RestoreSourceSelected"
        return SimpleNamespace(items=[SimpleNamespace(message="Restoring from the node cache")])
    monkeypatch.setattr(cache.client, "CoreV1Api", lambda: SimpleNamespace(list_namespaced_event=events))
    assert cache.restore_source(config, "reused-pod-name") == "Restoring from the node cache"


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
    value.nodes, value.changed = ["node-a"], True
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
    monkeypatch.setattr(value, "delete_owned_pod", lambda *args: None)
    value.close()
    assert f"rm -rf -- {incoming}" in commands
