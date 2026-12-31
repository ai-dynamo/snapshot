# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Cluster-free checks that pausing CRIU always puts the real binary back.

Each case runs the helper's shell scripts locally against a fake CRIU binary.
"""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

import pytest

from snapshot_e2e import group_tcp, k8s

ORIGINAL = "#!/bin/sh\necho real criu\n"


@pytest.fixture
def criu(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Installs a fake CRIU and runs the agent's shell scripts locally.

    Touch ``fail-install`` next to it to make the install's ``mv`` fail
    after the backup link exists.
    """
    binary = tmp_path / "criu"
    binary.write_text(ORIGINAL)
    binary.chmod(0o755)
    failing = tmp_path / "failing-bin"
    failing.mkdir()
    (failing / "mv").write_text("#!/bin/sh\nexit 1\n")
    (failing / "mv").chmod(0o755)
    monkeypatch.setattr(group_tcp, "CHECKPOINT_CRIU", str(binary))

    def exec_argv(namespace: str, pod: str, argv: list[str], *, container: str | None = None) -> str:
        env = dict(os.environ)
        if (tmp_path / "fail-install").exists() and 'mv "$1.wrapper" "$1"' in argv[2]:
            env["PATH"] = f"{failing}:{env['PATH']}"
        result = subprocess.run(argv, env=env, capture_output=True, text=True, check=False)
        if result.returncode != 0:
            raise k8s.ExecFailed(f"{argv!r} exited with {result.returncode}: {result.stderr.strip()}")
        return result.stdout

    monkeypatch.setattr(k8s, "exec_argv", exec_argv)
    return binary


def leftovers(binary: Path) -> list[str]:
    return sorted(p.name for p in binary.parent.glob(f"{binary.name}.*"))


def test_pause_installs_the_gate_and_restores_the_binary(criu: Path) -> None:
    agent = group_tcp.Agent("ns", "agent")
    with agent.pause_criu():
        assert "-le 900 " in criu.read_text()
        assert (criu.parent / "criu.original").read_text() == ORIGINAL
    assert criu.read_text() == ORIGINAL
    assert leftovers(criu) == []


def test_pause_cleans_up_an_install_that_stopped_after_the_backup_link(criu: Path) -> None:
    agent = group_tcp.Agent("ns", "agent")
    (criu.parent / "fail-install").touch()
    with pytest.raises(k8s.ExecFailed):
        with agent.pause_criu():
            pytest.fail("the pause started without its gate")
    assert criu.read_text() == ORIGINAL
    assert leftovers(criu) == []

    # The next pause is not blocked by a stale backup.
    (criu.parent / "fail-install").unlink()
    with agent.pause_criu():
        assert "-le 900 " in criu.read_text()
    assert criu.read_text() == ORIGINAL
    assert leftovers(criu) == []


def test_pause_leaves_another_pauses_backup_alone(criu: Path) -> None:
    backup = criu.parent / "criu.original"
    backup.write_text("another pause's backup\n")
    with pytest.raises(k8s.ExecFailed):
        with group_tcp.Agent("ns", "agent").pause_criu():
            pytest.fail("the pause started over another pause's backup")
    assert backup.read_text() == "another pause's backup\n"
    assert criu.read_text() == ORIGINAL

@pytest.mark.parametrize("seconds", [0, -1, 1.5, True])
def test_pause_requires_a_positive_integer_lifetime(criu, seconds):
    with pytest.raises(ValueError):
        with group_tcp.Agent("ns", "agent").pause_criu(lifetime_seconds=seconds):
            pytest.fail("installed an invalid gate")
    assert criu.read_text() == ORIGINAL


def test_pause_uses_requested_lifetime_and_cleans_up_after_a_failed_observation(criu):
    with pytest.raises(RuntimeError, match="observation failed"):
        with group_tcp.Agent("ns", "agent").pause_criu(lifetime_seconds=300):
            assert "-le 3000 " in criu.read_text()
            raise RuntimeError("observation failed")
    assert criu.read_text() == ORIGINAL
    assert leftovers(criu) == []


def test_gate_cleanup_failure_preserves_the_observation_error(monkeypatch):
    def shell(self, script, *args, **kwargs):
        if script.startswith('rm -f "$1.wrapper"'):
            raise RuntimeError("cleanup unavailable")
        return ""
    monkeypatch.setattr(group_tcp.Agent, "shell", shell)
    with pytest.raises(ValueError, match="observation failed") as error:
        with group_tcp.Agent("ns", "agent").pause_criu():
            raise ValueError("observation failed")
    assert "cleanup unavailable" in error.value.__notes__[0]
