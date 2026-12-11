# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Controller lifecycle orchestration, without a cluster."""

import copy
from types import SimpleNamespace as NS

import pytest
from kubernetes import client

from snapshot_e2e import deployments as deploy


def pod(uid, *, deleting=False):
    return client.V1Pod(
        metadata=client.V1ObjectMeta(
            name=f"pod-{uid}",
            uid=uid,
            deletion_timestamp="2026-12-07T12:00:00Z" if deleting else None,
        )
    )


def test_template_keeps_restore_contract_without_mutating_pod():
    body = dict(
        metadata=dict(
            name="pod",
            namespace="ns",
            labels={"run": "test"},
            annotations={"nvidia.com/restore-from": "saved"},
        ),
        spec=dict(restartPolicy="Never", containers=[dict(name="main")]),
    )
    original = copy.deepcopy(body)
    result = deploy.restore_deployment(body, "deployment")
    template = result["spec"]["template"]
    assert body == original
    assert result["metadata"]["namespace"] == "ns"
    assert template["spec"]["restartPolicy"] == "Always"
    assert template["metadata"]["annotations"] == body["metadata"]["annotations"]
    assert (
        result["spec"]["selector"]["matchLabels"].items()
        <= template["metadata"]["labels"].items()
    )
    assert "name" not in template["metadata"]


@pytest.mark.parametrize(
    "concurrent,expected", [(False, ["1", "2", "3"]), (True, ["1", "2", "3", "4"])]
)
def test_every_controller_generation_is_verified(monkeypatch, concurrent, expected):
    state = {"pods": [pod("1")], "next": 2}
    scales, verified, stages = [], [], []

    def new():
        value = pod(str(state["next"]))
        state["next"] += 1
        return value

    def scale(name, namespace, body):
        assert (name, namespace) == ("deployment", "ns")
        count = body["spec"]["replicas"]
        scales.append(count)
        state["pods"] = state["pods"][:count]
        while len(state["pods"]) < count:
            state["pods"].append(new())

    def delete(namespace, name):
        state["pods"] = [p for p in state["pods"] if p.metadata.name != name] + [new()]

    monkeypatch.setattr(
        deploy.client, "AppsV1Api", lambda: NS(patch_namespaced_deployment_scale=scale)
    )
    monkeypatch.setattr(deploy, "deployment_pods", lambda *args: state["pods"])
    monkeypatch.setattr(deploy.k8s, "delete_pod", delete)
    deploy.exercise_reuse(
        "ns",
        "deployment",
        lambda p: verified.append(p.metadata.uid),
        lambda: stages.append(len(state["pods"])),
        concurrent_replicas=concurrent,
        timeout=1,
    )
    assert scales == ([0, 1, 2] if concurrent else [0, 1])
    assert verified == expected
    assert stages == ([1, 0, 1, 2, 2] if concurrent else [1, 0, 1, 1])


@pytest.mark.parametrize("stale", [pod("old"), pod("new", deleting=True)])
def test_replacement_wait_rejects_old_and_terminating_pods(monkeypatch, stale):
    answers = iter([[stale], [pod("new")]])
    monkeypatch.setattr(deploy, "deployment_pods", lambda *args: next(answers))
    monkeypatch.setattr(deploy.snap.time, "sleep", lambda _: None)
    monkeypatch.setattr(deploy.k8s, "pod_readiness_detail", lambda _: "pending")
    # Suppress detail's extra list call so only checks consume the sequence.
    original_wait = deploy.snap.wait_for
    monkeypatch.setattr(
        deploy.snap,
        "wait_for",
        lambda label, check, timeout, **kwargs: original_wait(label, check, timeout),
    )
    assert (
        deploy.wait_for_replicas(
            "ns", "deployment", 1, excluded_uids={"old"}, timeout=1
        )[0].metadata.uid
        == "new"
    )


def test_state_verification_failure_stops_lifecycle(monkeypatch):
    monkeypatch.setattr(deploy, "wait_for_replicas", lambda *args, **kwargs: [pod("1")])
    monkeypatch.setattr(deploy.client, "AppsV1Api", lambda: NS())

    def verify(_):
        raise AssertionError("cold start or state loss")

    with pytest.raises(AssertionError, match="state loss"):
        deploy.exercise_reuse(
            "ns",
            "deployment",
            verify,
            lambda: None,
            concurrent_replicas=True,
            timeout=1,
        )


@pytest.mark.parametrize("changed", ["job", "snapshot", "content"])
def test_reuse_rejects_recreated_resources(monkeypatch, changed):
    job = dict(
        metadata=dict(name="job", uid="job"),
        spec={},
        status=dict(
            podSnapshotName="snapshot",
            conditions=[dict(type="Completed", status="True")],
        ),
    )
    snapshot = dict(
        metadata=dict(name="snapshot", uid="snapshot"),
        spec={},
        status=dict(
            boundSnapshotContentName="content",
            conditions=[dict(type="Ready", status="True")],
        ),
    )
    content = dict(
        metadata=dict(name="content", uid="content"),
        spec=dict(
            source=dict(nodeName="node", podRef=dict(name="source")),
        ),
        status=dict(conditions=[dict(type="Ready", status="True")]),
    )
    objects = {
        obj["metadata"]["name"]: copy.deepcopy(obj) for obj in (job, snapshot, content)
    }
    monkeypatch.setattr(deploy.snap, "create_snapshotjob", lambda *args, **kwargs: job)

    def completed(*args, **kwargs):
        assert kwargs["condition_type"] == "Completed"
        return job

    monkeypatch.setattr(deploy.snap, "wait_for_condition", completed)
    monkeypatch.setattr(
        deploy.snap,
        "wait_for_snapshot_ready",
        lambda *args, **kwargs: (snapshot, content),
    )
    monkeypatch.setattr(deploy.snap, "wait_for_pod_deleted", lambda *args: None)
    monkeypatch.setattr(
        deploy.snap,
        "checkpoint_artifact_listing",
        lambda *args: "./inventory.img\n./manifest.yaml",
    )
    monkeypatch.setattr(
        deploy.snap,
        "get_custom_object",
        lambda api, namespace, name, plural: objects[name],
    )
    monkeypatch.setattr(deploy.client, "CustomObjectsApi", lambda: None)
    monkeypatch.setenv("SNAPSHOT_E2E_STORAGE", "pvc")
    owned = {}
    name, node, verify = deploy.completed_snapshot(
        NS(namespace="ns"), NS(snapshotjob_name="job"), {}, owned
    )
    assert (name, node, owned["snapshotjob"]) == ("snapshot", "node", True)
    objects[changed]["metadata"]["uid"] = "replacement"
    with pytest.raises(AssertionError):
        verify()


@pytest.mark.parametrize("failed", ["deployment", "snapshotjob", "configmap", "pvc", "pv"])
def test_cleanup_attempts_every_owned_resource_and_retries_only_failures(monkeypatch, failed):
    order = ["deployment", "snapshotjob", "configmap", "pvc", "pv"]
    owned = dict.fromkeys(order, True)
    calls = []
    fail = True
    error = RuntimeError("cleanup unavailable")

    def action(resource):
        def clean(*args):
            calls.append(resource)
            if fail and resource == failed:
                raise error
        return clean

    monkeypatch.setattr(deploy, "delete_deployment", action("deployment"))
    monkeypatch.setattr(deploy.snap, "cleanup_snapshotjob", action("snapshotjob"))
    monkeypatch.setattr(
        deploy.client, "CoreV1Api", lambda: NS(
            delete_namespaced_config_map=action("configmap"),
            delete_namespaced_persistent_volume_claim=action("pvc"),
            delete_persistent_volume=action("pv"),
        ),
    )
    config, run = NS(namespace="ns"), NS(restore_pod="restore", suffix="unique")
    with pytest.raises(ExceptionGroup) as caught:
        deploy.cleanup_reuse(config, run, owned)
    assert caught.value.exceptions == (error,)
    assert calls == order
    assert {key for key, value in owned.items() if value} == {failed}
    fail = False
    deploy.cleanup_reuse(config, run, owned)
    assert calls == order + [failed]
    assert not any(owned.values())


def test_cleanup_ignores_absent_resources_and_leaves_unowned_resources_alone(monkeypatch):
    calls = []

    def absent(*args):
        calls.append(args)
        raise deploy.ApiException(status=404)

    monkeypatch.setattr(
        deploy.client, "CoreV1Api", lambda: NS(delete_namespaced_config_map=absent),
    )
    monkeypatch.setattr(deploy, "delete_deployment", lambda *args: pytest.fail("unowned"))
    owned = dict(configmap=True)
    deploy.cleanup_reuse(NS(namespace="ns"), NS(suffix="unique"), owned)
    assert calls == [("unique-app", "ns")]
    assert owned == dict(configmap=False)


def test_cleanup_reports_all_failures(monkeypatch):
    def failed(*args):
        raise deploy.ApiException(status=403)

    monkeypatch.setattr(deploy, "delete_deployment", failed)
    monkeypatch.setattr(deploy.snap, "cleanup_snapshotjob", failed)
    owned = dict(deployment=True, snapshotjob=True)
    with pytest.raises(ExceptionGroup) as caught:
        deploy.cleanup_reuse(NS(namespace="ns"), NS(restore_pod="restore"), owned)
    assert len(caught.value.exceptions) == 2
    assert all(error.status == 403 for error in caught.value.exceptions)
    assert all(owned.values())
