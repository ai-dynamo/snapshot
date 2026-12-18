# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Cluster-free checks for Kubernetes E2E helpers."""

from types import SimpleNamespace

import pytest

from snapshot_e2e import k8s
from snapshot_e2e import lifecycle


def test_restart_operator_waits_for_terminating_previous_pod(monkeypatch) -> None:
    deployment = SimpleNamespace(
        metadata=SimpleNamespace(name="snapshot-operator", generation=2),
        spec=SimpleNamespace(replicas=1),
        status=SimpleNamespace(
            observed_generation=2,
            updated_replicas=1,
            available_replicas=1,
            replicas=1,
        ),
    )
    previous = SimpleNamespace(metadata=SimpleNamespace(deletion_timestamp="terminating"))
    replacement = SimpleNamespace(metadata=SimpleNamespace(deletion_timestamp=None))
    pod_lists = [[previous, replacement], [replacement]]
    pod_list_calls = []

    apps = SimpleNamespace(
        list_namespaced_deployment=lambda *_, **__: SimpleNamespace(items=[deployment]),
        patch_namespaced_deployment=lambda *_, **__: None,
        read_namespaced_deployment=lambda *_, **__: deployment,
    )

    def list_operator_pods(*args, **kwargs):
        pod_list_calls.append((args, kwargs))
        return SimpleNamespace(items=pod_lists.pop(0))

    core = SimpleNamespace(list_namespaced_pod=list_operator_pods)
    monkeypatch.setattr(k8s.client, "AppsV1Api", lambda: apps)
    monkeypatch.setattr(k8s.client, "CoreV1Api", lambda: core)
    monkeypatch.setattr(k8s.time, "monotonic", lambda: 0)
    monkeypatch.setattr(k8s.time, "sleep", lambda _: None)

    callbacks = []
    k8s.restart_snapshot_operator(
        "snapshot-system",
        "snapshot",
        after_rollout=lambda: callbacks.append(len(pod_list_calls)),
    )

    assert len(pod_list_calls) == 2
    assert callbacks == [2]


def test_scale_operator_waits_for_terminating_previous_pod(monkeypatch) -> None:
    deployment = SimpleNamespace(
        metadata=SimpleNamespace(name="snapshot-operator", generation=2),
        spec=SimpleNamespace(replicas=0),
        status=SimpleNamespace(
            observed_generation=2,
            updated_replicas=0,
            available_replicas=0,
            replicas=0,
        ),
    )
    terminating = SimpleNamespace(metadata=SimpleNamespace(deletion_timestamp="terminating"))
    pod_lists = [[terminating], []]
    patches = []
    apps = SimpleNamespace(
        list_namespaced_deployment=lambda *_, **__: SimpleNamespace(items=[deployment]),
        patch_namespaced_deployment=lambda *args, **kwargs: patches.append((args, kwargs)),
        read_namespaced_deployment=lambda *_, **__: deployment,
    )
    core = SimpleNamespace(
        list_namespaced_pod=lambda *_, **__: SimpleNamespace(items=pod_lists.pop(0))
    )
    monkeypatch.setattr(k8s.client, "AppsV1Api", lambda: apps)
    monkeypatch.setattr(k8s.client, "CoreV1Api", lambda: core)
    monkeypatch.setattr(k8s.time, "monotonic", lambda: 0)
    monkeypatch.setattr(k8s.time, "sleep", lambda _: None)

    k8s.scale_snapshot_operator("snapshot-system", "snapshot", 0)

    assert len(patches) == 1
    assert patches[0][0][2] == {"spec": {"replicas": 0}}
    assert 0 < patches[0][1]["_request_timeout"] <= 10
    assert not pod_lists


def test_snapshot_operator_replicas_preserves_explicit_zero(monkeypatch) -> None:
    deployment = SimpleNamespace(spec=SimpleNamespace(replicas=0))
    apps = SimpleNamespace(
        list_namespaced_deployment=lambda *_, **__: SimpleNamespace(items=[deployment])
    )
    monkeypatch.setattr(k8s.client, "AppsV1Api", lambda: apps)

    assert k8s.snapshot_operator_replicas("snapshot-system", "snapshot") == 0


def test_set_pod_finalizer_preserves_other_finalizers(monkeypatch) -> None:
    pod = SimpleNamespace(
        metadata=SimpleNamespace(
            finalizers=["example.com/other"], resource_version="17"
        )
    )
    patches = []
    core = SimpleNamespace(
        read_namespaced_pod=lambda *_, **__: pod,
        patch_namespaced_pod=lambda *args, **kwargs: patches.append((args, kwargs)),
    )
    monkeypatch.setattr(k8s.client, "CoreV1Api", lambda: core)
    monkeypatch.setattr(k8s.time, "monotonic", lambda: 0)

    k8s.set_pod_finalizer(
        "snapshot-e2e", "source", "snapshot-e2e.nvidia.com/hold", True
    )

    assert patches[0][0][2] == {
        "metadata": {
            "resourceVersion": "17",
            "finalizers": ["example.com/other", "snapshot-e2e.nvidia.com/hold"],
        }
    }
    assert 0 < patches[0][1]["_request_timeout"] <= 10


def test_set_pod_finalizer_accepts_missing_pod_when_removing(monkeypatch) -> None:
    def missing(*_args, **_kwargs):
        raise k8s.ApiException(status=404)

    core = SimpleNamespace(read_namespaced_pod=missing)
    monkeypatch.setattr(k8s.client, "CoreV1Api", lambda: core)
    monkeypatch.setattr(k8s.time, "monotonic", lambda: 0)

    k8s.set_pod_finalizer(
        "snapshot-e2e", "source", "snapshot-e2e.nvidia.com/hold", False
    )


def test_wait_for_snapshotjob_reconcile_ack_matches_event_token(monkeypatch) -> None:
    events = [
        SimpleNamespace(message="reconcile acknowledgment old-token"),
        SimpleNamespace(message="reconcile acknowledgment expected-token"),
    ]
    monkeypatch.setattr(k8s, "list_events", lambda *_args, **_kwargs: events)
    monkeypatch.setattr(lifecycle, "time", SimpleNamespace(monotonic=lambda: 0, sleep=lambda _: None))

    lifecycle.wait_for_snapshotjob_reconcile_ack(
        "snapshot-e2e",
        "job",
        token="expected-token",
        timeout=1,
    )


def test_acknowledge_snapshotjob_reconcile_patches_and_waits(monkeypatch) -> None:
    patches = []
    waited = []

    class CustomObjects:
        def patch_namespaced_custom_object(self, *args):
            patches.append(args)

    monkeypatch.setattr(lifecycle.client, "CustomObjectsApi", lambda: CustomObjects())
    monkeypatch.setattr(lifecycle.uuid, "uuid4", lambda: SimpleNamespace(hex="test-token"))
    monkeypatch.setattr(
        lifecycle,
        "wait_for_snapshotjob_reconcile_ack",
        lambda namespace, name, *, token, timeout: waited.append(
            (namespace, name, token, timeout)
        ),
    )

    token = lifecycle.acknowledge_snapshotjob_reconcile(
        "snapshot-e2e", "job", timeout=7
    )

    assert token == "test-token"
    assert patches == [
        (
            lifecycle.GROUP,
            lifecycle.VERSION,
            "snapshot-e2e",
            lifecycle.SNAPSHOTJOBS,
            "job",
            {
                "metadata": {
                    "annotations": {
                        "snapshot-e2e.nvidia.com/reconcile-ack": "test-token"
                    }
                }
            },
        )
    ]
    assert waited == [("snapshot-e2e", "job", "test-token", 7)]


def test_snapshot_operator_hook_uses_configured_input(monkeypatch) -> None:
    deployment = SimpleNamespace(
        spec=SimpleNamespace(
            template=SimpleNamespace(
                spec=SimpleNamespace(
                    containers=[
                        SimpleNamespace(
                            env=[
                                SimpleNamespace(
                                    name="SNAPSHOT_E2E_TEST_FAIL_CAPTURE_SOURCE_ANNOTATION",
                                    value="snapshot-e2e.nvidia.com/fail-capture",
                                )
                            ]
                        )
                    ]
                )
            )
        )
    )
    apps = SimpleNamespace(
        list_namespaced_deployment=lambda *_, **__: SimpleNamespace(items=[deployment])
    )
    monkeypatch.setattr(k8s.client, "AppsV1Api", lambda: apps)
    assert k8s.snapshot_operator_test_hook_enabled("snapshot-e2e", "snapshot")


def test_exec_command_runs_the_requested_shell(monkeypatch) -> None:
    commands = []

    def stream(_, pod, namespace, *, command, **__):
        commands.append(command)
        return ""

    monkeypatch.setattr(k8s, "stream", stream)
    monkeypatch.setattr(
        k8s.client, "CoreV1Api", lambda: SimpleNamespace(connect_get_namespaced_pod_exec=None)
    )

    k8s.exec_command("snapshot-e2e", "pod", "true")
    k8s.exec_command("snapshot-e2e", "pod", "true", shell=("sh", "-c"))
    with pytest.raises(AssertionError):
        k8s.exec_payload("snapshot-e2e", "pod", "true", shell=("sh", "-c"))

    assert commands == [
        ["/bin/bash", "-lc", "true"],
        ["sh", "-c", "true"],
        ["sh", "-c", f"echo {k8s.PAYLOAD_MARKER}; true"],
    ]


def test_file_present_executes_in_requested_container(monkeypatch) -> None:
    calls = []

    def exec_command(namespace, pod, command, *, container=None):
        calls.append((namespace, pod, command, container))
        return "__snapshot_e2e_file_present__"

    monkeypatch.setattr(k8s, "exec_command", exec_command)

    assert lifecycle.file_present(
        "snapshot-e2e",
        "pod",
        "/e2e-helper-sync/helper-finished",
        container="main",
    )
    assert calls == [
        (
            "snapshot-e2e",
            "pod",
            "[[ -f /e2e-helper-sync/helper-finished ]] && printf '%s' "
            "__snapshot_e2e_file_present__",
            "main",
        )
    ]


def test_wait_for_container_running_accepts_running_without_ready(monkeypatch) -> None:
    pod = SimpleNamespace(
        status=SimpleNamespace(
            phase="Running",
            container_statuses=[
                SimpleNamespace(
                    name="helper",
                    ready=False,
                    state=SimpleNamespace(running=SimpleNamespace(), terminated=None),
                )
            ],
        )
    )
    monkeypatch.setattr(k8s, "read_pod", lambda *_args, **_kwargs: pod)
    monkeypatch.setattr(
        lifecycle,
        "wait_for",
        lambda _description, check, _timeout, **_kwargs: check(),
    )

    assert lifecycle.wait_for_container_running(
        "namespace", "pod", container="helper", timeout=1
    ) is pod


@pytest.mark.parametrize(
    ("phase", "state"),
    [
        ("Failed", SimpleNamespace(running=None, terminated=None)),
        ("Running", SimpleNamespace(running=None, terminated=SimpleNamespace(exit_code=1))),
    ],
)
def test_wait_for_container_running_rejects_terminal_or_terminated(
    monkeypatch, phase, state
) -> None:
    pod = SimpleNamespace(
        status=SimpleNamespace(
            phase=phase,
            container_statuses=[
                SimpleNamespace(name="main", ready=False, state=state),
            ],
        )
    )
    monkeypatch.setattr(k8s, "read_pod", lambda *_args, **_kwargs: pod)
    monkeypatch.setattr(
        lifecycle,
        "wait_for",
        lambda _description, check, _timeout, **_kwargs: check(),
    )

    with pytest.raises(AssertionError):
        lifecycle.wait_for_container_running("namespace", "pod", timeout=1)


class FakeChannel:
    def __init__(self, returncode: int, out: str = "", err: str = "") -> None:
        self.returncode = returncode
        self.out = out
        self.err = err
        self.open = True
        self.closed = False

    def is_open(self) -> bool:
        return self.open

    def update(self, timeout: int = 0) -> None:
        self.open = False

    def peek_stdout(self) -> str:
        return self.out

    def read_stdout(self) -> str:
        return self.out

    def peek_stderr(self) -> str:
        return self.err

    def read_stderr(self) -> str:
        return self.err

    def close(self) -> None:
        self.closed = True


def exec_with(monkeypatch, channel: FakeChannel) -> list:
    calls = []

    def fake_stream(function, pod, namespace, **kwargs):
        calls.append((pod, namespace, kwargs))
        return channel

    monkeypatch.setattr(k8s, "stream", fake_stream)
    monkeypatch.setattr(k8s.client, "CoreV1Api", lambda: SimpleNamespace(connect_get_namespaced_pod_exec=None))
    return calls


def test_exec_argv_returns_the_output_of_a_successful_command(monkeypatch) -> None:
    channel = FakeChannel(0, out="done")
    calls = exec_with(monkeypatch, channel)

    assert k8s.exec_argv("ns", "pod", ["true"], container="c") == "done"
    assert calls[0][2]["command"] == ["true"]
    assert calls[0][2]["container"] == "c"
    assert channel.closed


def test_exec_argv_raises_on_a_non_zero_exit_status(monkeypatch) -> None:
    channel = FakeChannel(1, err="read-only file system")
    exec_with(monkeypatch, channel)

    with pytest.raises(k8s.ExecFailed, match="exited with 1: read-only file system"):
        k8s.exec_argv("ns", "pod", ["false"])
    assert channel.closed
