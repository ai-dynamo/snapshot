# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Stage real CRIU calls in the disposable two-node CPU job."""

from __future__ import annotations

import os
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

from snapshot_e2e import k8s, lifecycle


def command(role: str, *args: str) -> list[str]:
    return ["perl", "-e", Path(__file__).with_suffix(".pl").read_text(), role, *args]


# The agent's CRIU, and the copy that nsrestore runs from the restore bundle.
CHECKPOINT_CRIU = "/usr/local/sbin/criu"
RESTORE_CRIU = "/snapshot-binaries/criu"

# Both the agent and nsrestore invoke CRIU as a service worker. Delay this
# exec only. The restore bundle is a read-only bind mount of the agent's
# directory, so restoring the original there releases either kind of worker.
# Bound the wait even if the test runner disappears.
_GATE = """#!/bin/sh
if [ "$1" != swrk ]; then exec "$0.original" "$@"; fi
n=0
while [ -e "$0.original" ]; do
    n=$((n+1))
    [ "$n" -le 900 ] || exit 124
    /bin/sleep 0.1
done
"""


@dataclass(frozen=True)
class Agent:
    namespace: str
    name: str

    def shell(self, script: str, *args: str) -> str:
        return k8s.exec_argv(
            self.namespace, self.name, ["sh", "-ec", script, "sh", *args], container="agent"
        )

    @contextmanager
    def pause_criu(self, *, restore: bool = False, fail: bool = False):
        path = RESTORE_CRIU if restore else CHECKPOINT_CRIU
        wrapper = _GATE + ('exit 1\n' if fail else 'exec "$0" "$@"\n')
        # Another pause owns an existing backup. Leave it alone.
        self.shell('test ! -e "$1.original"', path)

        def wait_for_worker() -> None:
            # The agent shares the node's PID namespace, so this also sees
            # the worker started from the bundle inside a restore Pod.
            worker = "/tmp" + path if restore else path
            lifecycle.wait_for(
                f"CRIU worker waiting on {self.name}",
                lambda: self.shell('pgrep -f "^[^ ]+ $1 swrk " || true', worker).strip() or None,
                60, poll_interval=0.25,
            )

        try:
            self.shell(
                'printf "%s" "$2" > "$1.wrapper"\n'
                'chmod 755 "$1.wrapper"\n'
                'ln "$1" "$1.original"\n'
                'mv "$1.wrapper" "$1"',
                path, wrapper,
            )
            yield wait_for_worker
        finally:
            # Undo as much of the install as ran. If it stopped after the
            # backup link, both names are still the original binary.
            self.shell(
                'rm -f "$1.wrapper"\n'
                'if [ ! -e "$1.original" ]; then exit 0; fi\n'
                'if [ "$1" -ef "$1.original" ]; then rm "$1.original"\n'
                'else mv "$1.original" "$1"; fi',
                path,
            )

    def links(self) -> set[str]:
        # A source hold owns exactly two unpinned cgroup BPF links. CRIU
        # does not inherit them. Check the agent's actual FDs after cleanup.
        return set(self.shell(
            'pid=$(pgrep -x snapshot-agent)\n'
            'grep -hs "^link_id:" /proc/"$pid"/fdinfo/* || true'
        ).splitlines())

    @contextmanager
    def expect_log(self, message: str):
        def count() -> int:
            return k8s.pod_logs(
                self.namespace, self.name, container="agent", tail_lines=None,
            ).count(message)

        before = count()
        yield
        lifecycle.wait_for(
            f"{self.name} to report {message}",
            lambda: True if count() > before else None,
            60, poll_interval=0.5,
        )


def agents_for_test(config: k8s.E2EConfig, nodes: tuple[str, str]) -> tuple[Agent, Agent]:
    cluster = os.environ.get("SNAPSHOT_E2E_K3D_CLUSTER")
    if not (
        config.cpu_only and config.pod_groups and cluster
        and k8s.bool_env("SNAPSHOT_E2E_PAUSE_CRIU")
        and set(nodes) == {f"k3d-{cluster}-server-0", f"k3d-{cluster}-agent-0"}
    ):
        raise ValueError("Only the disposable two-node k3d CPU job may pause CRIU")
    return (
        Agent(config.namespace, lifecycle.checkpoint_agent_pod(config, nodes[0])),
        Agent(config.namespace, lifecycle.checkpoint_agent_pod(config, nodes[1])),
    )
