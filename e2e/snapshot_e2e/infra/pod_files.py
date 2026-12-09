# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Copy files from the web into a running Pod, and read them back.

The Pod's image needs only sh, cat, test, sha256sum, mkdir and mv, as busybox
has. The e2e's own Pod file helpers run bash, which such an image lacks.
"""

from __future__ import annotations

import posixpath
import shlex
import subprocess
import urllib.request

from snapshot_e2e import k8s

SHELL = ("sh", "-c")
DOWNLOAD_TIMEOUT_SECONDS = 300


def read(namespace: str, pod: str, path: str) -> str:
    """The file's text without leading newlines, or empty if it does not exist."""
    # The Python client returns exec output that parses as JSON as a Python repr; a payload marker prevents that.
    return k8s.exec_payload(namespace, pod, f"cat {shlex.quote(path)} 2>/dev/null || true", shell=SHELL)


def present(namespace: str, pod: str, path: str) -> bool:
    """Whether the file exists and is not empty."""
    # lifecycle.file_present also accepts an empty file.
    output = k8s.exec_command(namespace, pod, f"test -s {shlex.quote(path)} && echo yes || echo no", shell=SHELL)
    return output.strip() == "yes"


def sha256(namespace: str, pod: str, path: str) -> str:
    return k8s.exec_command(namespace, pod, f"sha256sum {shlex.quote(path)}", shell=SHELL).split()[0]


def write(namespace: str, pod: str, path: str, data: bytes, suffix: str) -> None:
    """Writes data to path through a part file named with suffix and a rename,
    so a reader sees the old file or the new one, never half of one."""
    part = shlex.quote(f"{path}.part-{suffix}")
    directory = shlex.quote(posixpath.dirname(path))
    script = f"mkdir -p {directory} && cat > {part} && mv {part} {shlex.quote(path)}"
    # cat stops only when stdin ends; the Python client can end it only over the v5 exec protocol.
    completed = subprocess.run(
        ["kubectl", "exec", "-i", "-n", namespace, pod, "--", *SHELL, script],
        input=data,
        capture_output=True,
        check=False,
    )
    if completed.returncode != 0:
        stderr = completed.stderr.decode(errors="replace").strip()
        raise RuntimeError(f"writing {path} in {namespace}/{pod} failed: {stderr}")


def download(url: str) -> bytes:
    """The file at url, read on the machine running this module."""
    with urllib.request.urlopen(url, timeout=DOWNLOAD_TIMEOUT_SECONDS) as response:
        data = response.read()
        expected = response.headers.get("Content-Length")
    if expected is not None and len(data) != int(expected):
        raise RuntimeError(f"{url}: got {len(data)} of {expected} bytes")
    return data
