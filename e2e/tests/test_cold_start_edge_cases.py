# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""What the restore proxy's cold start does with the container's command.

Each case is a restore Pod whose restore never starts, so its proxy waits. The
test writes the cold-start file, as the agent does, and looks at what the
container's command did once the proxy had replaced itself with it. These are
the cluster checks for the edge cases of the proxy's exec of the command.
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass, field

import pytest

from snapshot_e2e import k8s
from snapshot_e2e import lifecycle as snap

# The proxy reads the cold-start file in the status directory of its own
# container (podcontract.StatusDirPath), not in the control volume.
COLD_START_REQUEST = f"{snap.SENTINEL_DIR}/cold-start"

# An image with an ENTRYPOINT, a shell and touch, and no command in the Pod.
ENTRYPOINT_IMAGE = os.environ.get("COLD_START_ENTRYPOINT_IMAGE", "nginx:stable")


@dataclass(frozen=True)
class Case:
    # command is the container's command; None leaves it to the image.
    command: list[str] | None
    env: dict[str, str] = field(default_factory=dict)
    working_dir: str | None = None
    image: str | None = None
    # For a command that keeps running: text its output must contain.
    log: str | None = None
    # For a command that keeps running: text PID 1's command line must contain.
    pid_1: str | None = None
    # For a command that ends: its exit code.
    exit_code: int | None = None


RUNNING = {
    "pod_env": Case(
        ["/bin/sh", "-c", "echo env-$FOO; sleep infinity"],
        env={"FOO": "bar"},
        log="env-bar",
    ),
    # Kubelet, not the proxy, expands $(FOO) in a command and its arguments.
    "kubelet_expands_variable_syntax": Case(
        ["/bin/sh", "-c", "echo got-$(FOO); sleep infinity"],
        env={"FOO": "bar"},
        log="got-bar",
    ),
    "dashes_and_an_empty_argument": Case(
        ["/bin/sh", "-c", 'echo "n=$# 1=$1 2=$2"; sleep infinity', "x", "--", ""],
        log="n=2 1=-- 2=",
    ),
    "relative_command_in_the_working_directory": Case(
        ["./sh", "-c", "echo rel-ok; sleep infinity"],
        working_dir="/bin",
        log="rel-ok",
    ),
    # The command is the image's ENTRYPOINT and CMD, not the Pod's.
    "command_from_the_image": Case(None, image=ENTRYPOINT_IMAGE, pid_1="nginx"),
    # PID 1's open files are 0, 1 and 2 only: nothing of the proxy's leaks in.
    # `ls` lists them from outside, so it does not count its own.
    "no_inherited_file_descriptors": Case(
        ["/bin/sh", "-c", "echo fds=`ls /proc/1/fd | tr '\\n' ' '`; sleep infinity"],
        log="fds=0 1 2 ",
    ),
}

ENDING = {
    "arguments_and_exit_code": Case(
        ["/bin/sh", "-c", "echo ran $0 $1; exit 7", "a", "b"], exit_code=7, log="ran a b"
    ),
    "not_on_path": Case(["no-such-command-for-snapshot"], exit_code=127),
    "path_that_does_not_exist": Case(["/no/such/command"], exit_code=127),
    # A directory takes the same path in the proxy (fs.ErrPermission from the
    # path lookup), so it needs no case of its own.
    "file_that_is_not_executable": Case(["/etc/passwd"], exit_code=126),
}


def waiting_restore_pod(config: k8s.E2EConfig, run: snap.TestRun, case: Case) -> dict:
    """A restore Pod whose restore never starts: the PodSnapshot it names does
    not exist, so the proxy waits for an agent that never finishes."""
    pod = snap.restore_pod(config=config, run=run, gpu=False)
    container = pod["spec"]["containers"][0]
    if case.command is None:
        container.pop("command", None)
    else:
        container["command"] = case.command
    container.pop("args", None)
    # Without a restore, restore-complete is never written.
    container.pop("startupProbe", None)
    if case.image:
        container["image"] = case.image
    if case.working_dir:
        container["workingDir"] = case.working_dir
    container["env"] = container.get("env", []) + [
        {"name": name, "value": value} for name, value in case.env.items()
    ]
    pod["metadata"]["annotations"]["nvidia.com/restore-container-map"] = "main=main"
    return pod


def wait_for_container_running(config: k8s.E2EConfig, pod: str) -> None:
    def running() -> bool | None:
        for status in k8s.read_pod(config.namespace, pod).status.container_statuses or []:
            if status.name == snap.CONTAINER and status.state and status.state.running:
                return True
        return None

    snap.wait_for(f"container of {pod} to run", running, timeout=180, poll_interval=2)


def pid_1_command(config: k8s.E2EConfig, pod: str) -> str:
    output = k8s.exec_command(
        config.namespace,
        pod,
        "printf 'pid1=[%s]\\n' \"$(tr '\\0' ' ' < /proc/1/cmdline)\"",
    )
    match = re.search(r"pid1=\[(.*)\]", output, re.DOTALL)
    assert match, f"no PID 1 command line in the exec output: {output!r}"
    return match.group(1).strip()


def request_cold_start(config: k8s.E2EConfig, pod: str) -> None:
    waiting = pid_1_command(config, pod)
    assert waiting.startswith(f"{snap.RESTORE_PROXY} --"), waiting
    k8s.exec_command(config.namespace, pod, f"touch {COLD_START_REQUEST}")


def wait_for_log(config: k8s.E2EConfig, pod: str, text: str) -> None:
    snap.wait_for(
        f"{text!r} in the logs of {pod}",
        lambda: True if text in k8s.pod_logs(config.namespace, pod) else None,
        timeout=60,
        poll_interval=2,
    )


@pytest.mark.cpu
@pytest.mark.snapshot_success
@pytest.mark.parametrize("case", list(RUNNING.values()), ids=list(RUNNING))
def test_cold_start_runs_the_command_as_the_runtime_would(
    config: k8s.E2EConfig, run: snap.TestRun, case: Case
) -> None:
    if not snap.restore_proxy():
        pytest.skip("a cold start needs the restore proxy")
    try:
        k8s.create_pod(waiting_restore_pod(config, run, case))
        wait_for_container_running(config, run.restore_pod)
        request_cold_start(config, run.restore_pod)

        if case.log:
            wait_for_log(config, run.restore_pod, case.log)
        if case.pid_1:
            snap.wait_for(
                f"{case.pid_1!r} in PID 1's command line",
                lambda: True if case.pid_1 in pid_1_command(config, run.restore_pod) else None,
                timeout=60,
                poll_interval=2,
            )
        assert not snap.file_present(config.namespace, run.restore_pod, COLD_START_REQUEST)
        status = k8s.read_pod(config.namespace, run.restore_pod).status.container_statuses[0]
        assert status.restart_count == 0
        assert status.state.running is not None
    except Exception:
        snap.debug_dump(config, run)
        raise


@pytest.mark.cpu
@pytest.mark.snapshot_failure
@pytest.mark.parametrize("case", list(ENDING.values()), ids=list(ENDING))
def test_cold_start_of_a_command_that_ends_exits_with_its_code(
    config: k8s.E2EConfig, run: snap.TestRun, case: Case
) -> None:
    if not snap.restore_proxy():
        pytest.skip("a cold start needs the restore proxy")
    try:
        k8s.create_pod(waiting_restore_pod(config, run, case))
        wait_for_container_running(config, run.restore_pod)
        request_cold_start(config, run.restore_pod)

        assert snap.wait_for_container_exit(config.namespace, run.restore_pod) == case.exit_code
        if case.log:
            assert case.log in k8s.pod_logs(config.namespace, run.restore_pod)
    except Exception:
        snap.debug_dump(config, run)
        raise


@pytest.mark.cpu
@pytest.mark.snapshot_success
def test_cold_started_command_receives_sigterm_as_pid_1(
    config: k8s.E2EConfig, run: snap.TestRun
) -> None:
    """After the exec the command is PID 1 with its own signal handling: a
    handler it installs runs, as it would if the runtime had started it."""
    if not snap.restore_proxy():
        pytest.skip("a cold start needs the restore proxy")
    script = "trap 'echo got-term; exit 0' TERM; echo ready; while :; do sleep 1; done"
    try:
        k8s.create_pod(waiting_restore_pod(config, run, Case(["/bin/sh", "-c", script])))
        wait_for_container_running(config, run.restore_pod)
        request_cold_start(config, run.restore_pod)
        wait_for_log(config, run.restore_pod, "ready")

        k8s.exec_command(config.namespace, run.restore_pod, "kill -TERM 1")

        assert snap.wait_for_container_exit(config.namespace, run.restore_pod) == 0
        assert "got-term" in k8s.pod_logs(config.namespace, run.restore_pod)
    except Exception:
        snap.debug_dump(config, run)
        raise
