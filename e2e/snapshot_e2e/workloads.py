# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Pod specs used by Snapshot functional e2e tests."""

from __future__ import annotations

import os
import uuid
from dataclasses import dataclass
from typing import Any

from snapshot_e2e import k8s


CONTAINER = "main"
CONTROL_DIR = "/snapshot-control"
CHECKPOINT_DIR = "/checkpoints"
# Sentinels live in the container's own filesystem.
SENTINEL_DIR = "/tmp/snapshot-status"
SOURCE_READY = f"{SENTINEL_DIR}/ready-for-snapshot"
# Where workloads for releases before 0.4 write ready-for-snapshot. The upgrade
# tests create a SnapshotJob with such an operator before the upgrade.
# TODO: Temporary until no upgrade test starts from a release before v0.4.0.
LEGACY_SOURCE_READY = f"{CONTROL_DIR}/ready-for-snapshot"
# Legacy release sentinel: the agent no longer writes it (a capture always
# terminates the source). Kept only so tests can assert workloads do NOT
# depend on it.
SNAPSHOT_COMPLETE = f"{CONTROL_DIR}/snapshot-complete"
RESTORE_DONE = f"{SENTINEL_DIR}/restore-complete"
# Where agents before 0.4 write restore-complete. The upgrade tests restore
# with such an agent before the upgrade.
# TODO: Temporary until no upgrade test starts from a release before v0.4.0.
LEGACY_RESTORE_DONE = f"{CONTROL_DIR}/restore-complete"
# The agent's NRI plugin makes the restore proxy PID 1 in restore containers,
# in place of the container's command.
RESTORE_PROXY = f"{CONTROL_DIR}/snapshot-restore-proxy"
# The command restore containers need on nodes without the restore proxy.
INERT_COMMAND = ["sleep", "infinity"]
# The process the CUDA workload runs as, from CUDA_SOURCE.
CUDA_HOLD = "/tmp/cuda_hold"
RESTORE_INITIAL_TOKEN = f"{CONTROL_DIR}/initial-restore-token"
HELPER_SYNC_DIR = "/e2e-helper-sync"
STATE_DIR = "/tmp/e2e-state"
FILE_TOKEN = f"{STATE_DIR}/file-token"
OBSERVATIONS = f"{STATE_DIR}/observations.log"
# The CPU loop exits with the code written here, so a test can end it.
EXIT_REQUEST = f"{STATE_DIR}/exit-request"
# The CPU loop exits with this code on SIGTERM, when a test asks for it.
SIGTERM_EXIT = 42
# Lifecycle hook tests: the source never writes CHECKPOINT_READY itself, so a
# checkpoint readiness probe on it holds the checkpoint until the test does.
CHECKPOINT_READY = f"{STATE_DIR}/checkpoint-ready"
HOOKS_PORT = 8000
# The source names HOOKS_PORT, so a test can address it by name.
HOOKS_PORT_NAME = "hooks"
HOOKS_STATUS_PATH = "/checkpoint/status"
HOOKS_RESUME_PATH = "/checkpoint/resume"
# Post-restore tests: an emptyDir per container, so the marker is never
# carried over from the source and fan-out copies don't share one.
RELEASE_DIR = "/app-release"
RELEASE_MARKER = f"{RELEASE_DIR}/released"
SOURCE_TOKEN_ENV = "SNAPSHOT_E2E_SOURCE_TOKEN"
RESTORE_TOKEN_ENV = "SNAPSHOT_E2E_RESTORE_TOKEN"


@dataclass(frozen=True)
class TestRun:
    suffix: str
    # The SnapshotJob's name; the operator reuses it for the source Job and
    # the produced PodSnapshot (buildSourceJob / buildPodSnapshot).
    snapshotjob_name: str
    snapshot_name: str
    source_pod: str
    restore_pod: str
    image: str
    source_token: str
    restore_token: str

    @classmethod
    def new(cls, prefix: str) -> "TestRun":
        suffix = f"{prefix}-{uuid.uuid4().hex[:6]}"
        return cls(
            suffix=suffix,
            snapshotjob_name=suffix,
            snapshot_name=f"{suffix}-snapshot",
            source_pod=f"{suffix}-source",
            restore_pod=f"{suffix}-restore",
            image=workload_image(),
            source_token=f"{suffix}-source-state",
            restore_token=f"{suffix}-restore-state",
        )

    @property
    def labels(self) -> dict[str, str]:
        return {"snapshot-e2e-test": self.suffix}


def source_pod(
    *,
    config: k8s.E2EConfig,
    run: TestRun,
    gpu: bool,
    annotations: dict[str, str] | None = None,
    memory_limit: str | None = None,
    handle_sigterm: bool = False,
    hooks_server: bool = False,
    extra_memory_mb: int | None = None,
) -> dict[str, Any]:
    metadata = {
        "name": run.source_pod,
        "namespace": config.namespace,
        "labels": run.labels,
        "annotations": annotations or {},
    }
    spec = base_pod_spec(
        config,
        run,
        source_command(
            run.image,
            gpu,
            handle_sigterm=handle_sigterm,
            hooks_server=hooks_server,
            extra_memory_mb=extra_memory_mb,
        ),
        gpu,
        memory_limit,
    )
    spec["containers"][0]["env"] = [
        {"name": SOURCE_TOKEN_ENV, "value": run.source_token},
    ]
    if hooks_server:
        spec["containers"][0]["ports"] = [{"name": HOOKS_PORT_NAME, "containerPort": HOOKS_PORT}]
    return {
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": metadata,
        "spec": spec,
    }


def snapshotjob_pod_template(
    *,
    config: k8s.E2EConfig,
    run: TestRun,
    gpu: bool,
) -> dict[str, Any]:
    # No snapshot-* labels/annotations here: unlike source_pod (the plain
    # PodSnapshot flow, which the test must annotate itself), a SnapshotJob's
    # controller derives everything — the checkpoint ID, the target container,
    # storage — from spec.podTemplate and spec.podSnapshotTemplate. That is the
    # feature's whole point, so this template is what a real caller would write.
    spec = base_pod_spec(
        config,
        run,
        snapshotjob_source_command(run.image, gpu),
        gpu,
        control_volume=False,
        checkpoint_pvc=False,
    )
    spec["containers"][0]["env"] = [
        {"name": SOURCE_TOKEN_ENV, "value": run.source_token},
    ]
    return {"metadata": {"labels": {**run.labels}}, "spec": spec}


def snapshotjob_hang_pod_template(
    *,
    config: k8s.E2EConfig,
    run: TestRun,
) -> dict[str, Any]:
    # Never writes ready-for-snapshot, so the SnapshotJob's Running condition
    # never flips True and the source Job runs to its activeDeadlineSeconds —
    # the negative DeadlineExceeded path.
    command = 'set -euo pipefail\necho "[snapshotjob-hang] never signaling ready"\nsleep infinity\n'
    spec = base_pod_spec(config, run, command, gpu=False, control_volume=False, checkpoint_pvc=False)
    return {"metadata": {"labels": {**run.labels}}, "spec": spec}


def restore_pod(
    *,
    config: k8s.E2EConfig,
    run: TestRun,
    gpu: bool,
    source_node: str | None = None,
    snapshot_name: str | None = None,
    memory_limit: str | None = None,
    # TODO: Temporary until no upgrade test starts from a release before v0.4.0.
    restore_done: str = RESTORE_DONE,
) -> dict[str, Any]:
    # snapshot_name defaults to the lifecycle flow's test-created PodSnapshot
    # (run.snapshot_name); a SnapshotJob-produced PodSnapshot is named after
    # the SnapshotJob instead, so those tests pass it explicitly.
    spec = base_pod_spec(config, run, RESTORE_COMMAND, gpu, memory_limit)
    spec["securityContext"] = {
        "seccompProfile": {
            "type": "Localhost",
            "localhostProfile": "profiles/block-iouring.json",
        }
    }
    spec["containers"][0]["env"] = [
        {"name": "SNAPSHOT_CONTROL_DIR", "value": CONTROL_DIR},
        {"name": RESTORE_TOKEN_ENV, "value": run.restore_token},
    ]
    spec["containers"][0]["startupProbe"] = {
        "exec": {"command": ["cat", restore_done]},
        "periodSeconds": 1,
        "failureThreshold": 1800,
    }
    if source_node:
        spec["affinity"] = same_node_affinity(source_node)
    return {
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {
            "name": run.restore_pod,
            "namespace": config.namespace,
            "labels": {
                **run.labels,
            },
            "annotations": {
                "nvidia.com/restore-from": snapshot_name or run.snapshot_name,
            },
        },
        "spec": spec,
    }


def add_release_dir(pod: dict[str, Any]) -> dict[str, Any]:
    """Mount an emptyDir at RELEASE_DIR in every container, one subPath each."""
    spec = pod["spec"]
    spec["volumes"].append({"name": "app-release", "emptyDir": {}})
    for container in spec["containers"]:
        container.setdefault("volumeMounts", []).append(
            {"name": "app-release", "mountPath": RELEASE_DIR, "subPath": container["name"]}
        )
    return pod


def multi_restore_pod(
    *,
    config: k8s.E2EConfig,
    run: TestRun,
    source_node: str,
) -> tuple[dict[str, Any], dict[str, str]]:
    destinations = ("engine-0", "engine-1")
    restore_tokens = {
        destination: f"{run.restore_token}-{destination}"
        for destination in destinations
    }
    spec = base_pod_spec(config, run, RESTORE_COMMAND, False)
    # In memory, as podcontract.Build creates the control volume.
    for volume in spec["volumes"]:
        if volume["name"] == "snapshot-control":
            volume["emptyDir"] = {"medium": "Memory"}
    spec["securityContext"] = {
        "seccompProfile": {
            "type": "Localhost",
            "localhostProfile": "profiles/block-iouring.json",
        }
    }
    template = spec["containers"][0]
    containers = []
    for destination in destinations:
        container = {
            **template,
            "name": destination,
            "volumeMounts": [
                {
                    "name": "snapshot-control",
                    "mountPath": CONTROL_DIR,
                    "subPath": destination,
                }
            ],
            "env": [
                {"name": "SNAPSHOT_CONTROL_DIR", "value": CONTROL_DIR},
                {"name": RESTORE_TOKEN_ENV, "value": restore_tokens[destination]},
            ],
            "startupProbe": {
                "exec": {"command": ["cat", RESTORE_DONE]},
                "periodSeconds": 1,
                "failureThreshold": 1800,
            },
        }
        containers.append(container)
    spec["containers"] = containers
    spec["affinity"] = same_node_affinity(source_node)
    return {
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {
            "name": run.restore_pod,
            "namespace": config.namespace,
            "labels": {**run.labels},
            "annotations": {
                "nvidia.com/restore-from": run.snapshot_name,
                "nvidia.com/restore-container-map": "main=engine-0,main=engine-1",
            },
        },
        "spec": spec,
    }, restore_tokens


def base_pod_spec(
    config: k8s.E2EConfig,
    run: TestRun,
    command: str,
    gpu: bool,
    memory_limit: str | None = None,
    *,
    control_volume: bool = True,
    checkpoint_pvc: bool = True,
) -> dict[str, Any]:
    # control_volume=False for a SnapshotJob's spec.podTemplate: the operator
    # injects the snapshot-control emptyDir, mount, and env var itself
    # (EnsureControlVolume) — a caller-provided one would be redundant with
    # what the feature actually promises callers they do not have to set up.
    #
    # checkpoint_pvc=False likewise for a SnapshotJob's spec.podTemplate: since
    # the agent owns the checkpoint-storage mount itself (mounted on the
    # agent's own pod, not the workload pod — see checkpoint_agent_pod() /
    # checkpoint_artifact_path() in lifecycle.py), a real caller's pod no
    # longer needs to carry this volume at all.
    if gpu and config.cpu_only:
        raise ValueError("GPU workloads cannot run in CPU-only E2E mode")
    container: dict[str, Any] = {
        "name": CONTAINER,
        "image": run.image,
        "imagePullPolicy": "IfNotPresent",
        "command": ["/bin/bash", "-lc", command],
        "volumeMounts": [],
    }
    volumes: list[dict[str, Any]] = []
    if checkpoint_pvc:
        container["volumeMounts"].append({"name": "checkpoint-storage", "mountPath": CHECKPOINT_DIR})
        volumes.append(
            {
                "name": "checkpoint-storage",
                "persistentVolumeClaim": {"claimName": config.pvc_name},
            }
        )
    if control_volume:
        container["volumeMounts"].insert(
            0,
            {"name": "snapshot-control", "mountPath": CONTROL_DIR, "subPath": CONTAINER},
        )
        volumes.insert(0, {"name": "snapshot-control", "emptyDir": {}})
    spec: dict[str, Any] = {
        "restartPolicy": "Never",
        # These are throwaway test pods; keep cleanup from waiting on the
        # Kubernetes default 30s graceful termination window between tests.
        "terminationGracePeriodSeconds": 1,
        "containers": [container],
        **workload_scheduling(cpu_only=config.cpu_only),
        "volumes": volumes,
    }
    if gpu:
        spec["runtimeClassName"] = "nvidia"
        container["resources"] = {"limits": {"nvidia.com/gpu": "1"}}
    if memory_limit:
        limits = container.setdefault("resources", {}).setdefault("limits", {})
        limits["memory"] = memory_limit
    return spec


def restore_proxy() -> bool:
    """Whether the agents restore through the restore proxy.

    SNAPSHOT_E2E_RESTORE_PROXY=false is for nodes without NRI v0.10 or newer,
    where the agent restores without it. For auto, see
    lifecycle.restore_proxy_on.
    """
    return os.environ.get("SNAPSHOT_E2E_RESTORE_PROXY", "true") != "false"


def workload_scheduling(*, cpu_only: bool | None = None) -> dict[str, Any]:
    if cpu_only is None:
        cpu_only = k8s.cpu_only_mode()
    if cpu_only:
        return {}
    # Keep all workload pods on GPU nodes so the shared RWO checkpoint PVC binds in
    # a zone where both source and restore pods can schedule.
    node_selector = {
        "nvidia.com/gpu.present": "true",
    }
    if os.environ.get("SNAPSHOT_E2E_AVOID_MIG") == "true":
        # Opt-in for clusters that serve both MIG-capable and non-MIG GPU pools,
        # where preflight also pins the non-MIG pool. Clusters that do not expose
        # the label leave this unset, so the selector stays satisfiable.
        node_selector["nvidia.com/mig.config"] = "all-disabled"

    return {
        "nodeSelector": node_selector,
        "tolerations": [
            {"key": "nvidia.com/gpu", "operator": "Exists", "effect": "NoSchedule"},
            {"key": "dedicated", "operator": "Exists", "effect": "NoSchedule"},
            {
                "key": "CriticalAddonsOnly",
                "operator": "Exists",
                "effect": "NoSchedule",
            },
        ],
    }


# A workload image whose glibc (2.35) is older than the agent's, so restore
# must run criu, and the tar and ip it starts, under the agent bundle's own
# loader (#1046). The same digest as hack/verify-bundle-glibc.sh's placeholder.
OLD_GLIBC_IMAGE = (
    "ubuntu:22.04@sha256:5ec03bb3441e8b0bf3b4f9cd4629a1ae763010dc3035bb8da3ae6cf026486401"
)


def workload_image() -> str:
    image = os.environ.get("SNAPSHOT_E2E_WORKLOAD_IMAGE")
    if image:
        return image

    tag = os.environ.get("SNAPSHOT_E2E_SNAPSHOT_TAG")
    if not tag:
        raise RuntimeError(
            "SNAPSHOT_E2E_SNAPSHOT_TAG or SNAPSHOT_E2E_WORKLOAD_IMAGE is required"
        )
    return f"ghcr.io/ai-dynamo/snapshot/agent:{tag}"


def same_node_affinity(node: str) -> dict[str, Any]:
    return {
        "nodeAffinity": {
            "requiredDuringSchedulingIgnoredDuringExecution": {
                "nodeSelectorTerms": [
                    {
                        "matchFields": [
                            {
                                "key": "metadata.name",
                                "operator": "In",
                                "values": [node],
                            }
                        ]
                    }
                ]
            }
        }
    }


# Written once the extra memory is touched. The source waits for it before it
# reports ready, so a dump cannot start against a tree that is still growing.
MEMORY_HELD = f"{STATE_DIR}/memory-held"

# EXTRA_MEMORY makes the source hold the given number of megabytes, so a test
# knows roughly how large the CRIU image will be. Perl because the workload
# image has it and has no Python. The memory is written to, not only asked for:
# CRIU does not dump pages the process never touched. Substituted rather than
# formatted, because the snippet is full of Perl braces. It runs in the
# background and is never reaped, so it is part of the tree the dump walks.
EXTRA_MEMORY = """perl -e '
  my $mb = $ARGV[0];
  my @held = map { "x" x (1024 * 1024) } 1 .. $mb;
  print "[source] holding ${mb}MiB\\n";
  open(my $marker, ">", $ARGV[1]) or die "$!";
  print $marker "held\\n";
  close $marker;
  sleep while 1;
' __MEMORY_MB__ __MEMORY_HELD__ &
memory_pid=$!
memory_deadline=$(( $(date +%s) + 120 ))
until [ -f __MEMORY_HELD__ ]; do
  # A background job that dies takes set -e with it nowhere, so the wait has to
  # notice on its own: without this the container hangs and the test that was
  # waiting on it times out saying nothing about why.
  if ! kill -0 "$memory_pid" 2>/dev/null; then
    echo "[source] extra memory exited before it was held" >&2
    exit 1
  fi
  if [ "$(date +%s)" -ge "$memory_deadline" ]; then
    echo "[source] extra memory was not held in time" >&2
    exit 1
  fi
  sleep 0.2
done
echo "[source] extra memory held"
"""


def source_command(
    image: str,
    gpu: bool,
    *,
    handle_sigterm: bool = False,
    hooks_server: bool = False,
    extra_memory_mb: int | None = None,
) -> str:
    # handle_sigterm makes the CPU loop exit with SIGTERM_EXIT on SIGTERM. Off
    # by default, so every other test keeps a workload that only SIGKILL ends.
    if handle_sigterm and gpu:
        raise ValueError("only the CPU loop handles SIGTERM")
    state_loop = CUDA_SOURCE if gpu else CPU_SOURCE
    on_sigterm = f"trap 'exit {SIGTERM_EXIT}' TERM\n" if handle_sigterm else ""
    server = ""
    if hooks_server:
        if gpu:
            raise ValueError("the lifecycle hooks server runs only in the CPU source")
        server = HOOKS_SERVER
    extra_memory = ""
    if extra_memory_mb:
        if gpu:
            raise ValueError("only the CPU source carries extra memory")
        extra_memory = EXTRA_MEMORY.replace("__MEMORY_MB__", str(extra_memory_mb)).replace(
            "__MEMORY_HELD__", MEMORY_HELD
        )
    return f"""set -euo pipefail
echo "[source] image={image}"
mkdir -p {STATE_DIR}
{on_sigterm}{extra_memory}{server}{state_loop}
"""


# HOOKS_SERVER answers the HTTP lifecycle hooks from inside the checkpointed
# process tree, so a test also shows that its listening socket survives
# restore at a new Pod IP. It is Perl because the workload image has Perl but
# no Python, nc or socat; a missing perl fails the test instead of skipping it.
# The source waits for the server to listen, so a server that can't bind its
# port fails the source at once instead of the probe timing out.
# SNAPSHOT_E2E_HOOKS_PORT lets the cluster-free test pick a free port.
HOOKS_SERVER = f"""command -v perl >/dev/null || {{ echo "[source] perl is missing; the lifecycle hooks server needs it" >&2; exit 1; }}
cat > /tmp/hooks-server.pl <<'PERL_EOF'
use strict;
use warnings;
use IO::Socket::INET;
my $port = $ENV{{SNAPSHOT_E2E_HOOKS_PORT}} || {HOOKS_PORT};
my $server = IO::Socket::INET->new(LocalAddr => "0.0.0.0", LocalPort => $port, Listen => 16, ReuseAddr => 1)
  or die "[hooks] listen on $port: $!\\n";
$SIG{{PIPE}} = "IGNORE";
$| = 1;
print "[hooks] listening on $port\\n";
open(my $ready, ">", "/tmp/hooks-server.ready") or die "[hooks] ready file: $!\\n";
close $ready;
while (my $conn = $server->accept) {{
  my $request = <$conn> // "";
  while (my $header = <$conn>) {{ last if $header =~ /^\\r?\\n$/; }}
  my ($method, $path) = split / /, $request;
  my $code = 404;
  if (($method // "") eq "GET" && ($path // "") eq "{HOOKS_STATUS_PATH}") {{
    $code = -e "{CHECKPOINT_READY}" ? 200 : 503;
  }} elsif (($method // "") eq "POST" && ($path // "") eq "{HOOKS_RESUME_PATH}") {{
    # The application's notification: leave the same marker a file action would.
    if (open(my $marker, ">", "{RELEASE_MARKER}")) {{ close $marker; $code = 204; }} else {{ $code = 500; }}
  }}
  print $conn "HTTP/1.1 $code Hook\\r\\nContent-Length: 0\\r\\nConnection: close\\r\\n\\r\\n";
  close $conn;
}}
PERL_EOF
rm -f /tmp/hooks-server.ready
perl /tmp/hooks-server.pl &
hooks_pid=$!
for _ in $(seq 50); do
  [ -e /tmp/hooks-server.ready ] && break
  kill -0 "$hooks_pid" 2>/dev/null || {{ echo "[source] the lifecycle hooks server failed to start" >&2; exit 1; }}
  sleep 0.1
done
[ -e /tmp/hooks-server.ready ] || {{ echo "[source] the lifecycle hooks server did not listen within 5 s" >&2; exit 1; }}
"""


def snapshotjob_source_command(image: str, gpu: bool) -> str:
    # No supervisor, no snapshot-complete wait: the capture terminates the
    # source process (leaveRunning is removed), so there is no post-capture
    # phase to orchestrate. The workload establishes state and loops until the
    # dump kills it; the pod then fails, and the SnapshotJob completes from
    # the capture result alone.
    state_loop = CUDA_SOURCE if gpu else CPU_SOURCE
    return f"""set -euo pipefail
echo "[snapshotjob-source] image={image}"
mkdir -p {STATE_DIR}
{state_loop}
"""


def snapshotjob_helper_pod_template(
    *,
    config: k8s.E2EConfig,
    run: TestRun,
    helper_command: str,
    wait_for_helper_before_capture: bool = False,
    wait_for_capture_release: bool = False,
) -> dict[str, Any]:
    # Two containers: the CRIU target plus a helper doing independent work
    # (the design's GMS-saver pattern). The dump kills only the target; the
    # SnapshotJob must wait for the helper before completing, and a helper
    # failure must fail the run even though the capture succeeded.
    template = snapshotjob_pod_template(config=config, run=run, gpu=False)
    if wait_for_helper_before_capture or wait_for_capture_release:
        waits = []
        if wait_for_helper_before_capture:
            waits.append(f"while [ ! -f {HELPER_SYNC_DIR}/helper-finished ]; do sleep 0.1; done")
            # The fail-capture hook is triggered by container readiness, so
            # retain this gate until the helper has completed.
            template["spec"]["containers"][0]["readinessProbe"] = {
                "exec": {"command": ["cat", f"{HELPER_SYNC_DIR}/helper-finished"]},
                "periodSeconds": 1,
            }
        if wait_for_capture_release:
            waits.append(f"while [ ! -f {HELPER_SYNC_DIR}/capture-release ]; do sleep 0.1; done")
        template["spec"]["containers"][0]["command"] = [
            "/bin/bash",
            "-lc",
            f"""set -euo pipefail
mkdir -p {STATE_DIR}
{chr(10).join(waits)}
{CPU_SOURCE}
""",
        ]
    template["spec"]["volumes"].append({"name": "e2e-helper-sync", "emptyDir": {}})
    for container in template["spec"]["containers"]:
        container.setdefault("volumeMounts", []).append(
            {"name": "e2e-helper-sync", "mountPath": HELPER_SYNC_DIR}
        )
    template["spec"]["containers"].append(
        {
            "name": "helper",
            "image": run.image,
            "imagePullPolicy": "IfNotPresent",
            "command": ["/bin/bash", "-lc", helper_command],
            "volumeMounts": [{"name": "e2e-helper-sync", "mountPath": HELPER_SYNC_DIR}],
        }
    )
    return template


def snapshotjob_unschedulable_pod_template(
    *,
    config: k8s.E2EConfig,
    run: TestRun,
) -> dict[str, Any]:
    # A nodeSelector no node satisfies: the pod stays Pending forever, so the
    # PodSnapshot reconciler never creates a work order (unscheduled-pod
    # backoff) and no agent is ever involved — the deadline is the only thing
    # that can resolve the run.
    spec = base_pod_spec(config, run, "sleep infinity", gpu=False, control_volume=False)
    spec["nodeSelector"] = {"snapshot-e2e/unschedulable": "true"}
    return {"metadata": {"labels": {**run.labels}}, "spec": spec}


def snapshotjob_exit_pod_template(
    *,
    config: k8s.E2EConfig,
    run: TestRun,
    exit_code: int,
) -> dict[str, Any]:
    # Exits immediately without ever signalling ready-for-snapshot: the
    # workload-died-before-capture paths. exit_code=0 drives the
    # SourceCompletedWithoutCapture class, non-zero the JobFailed class.
    command = (
        "set -euo pipefail\n"
        f'echo "[snapshotjob-exit] exiting with {exit_code} before capture"\n'
        f"exit {exit_code}\n"
    )
    spec = base_pod_spec(config, run, command, gpu=False, control_volume=False)
    return {"metadata": {"labels": {**run.labels}}, "spec": spec}


# The agent's NRI plugin replaces the restore container's command with the
# restore proxy. Agents from before the proxy, in upgrade tests, and nodes
# without it restore into the running container instead, so the command idles.
RESTORE_COMMAND = "exec sleep infinity\n"


# CPU_SOURCE stores one token in two places: a shell variable, which is process
# memory, and {FILE_TOKEN}, which is filesystem state. The loop only provides
# post-restore liveness: every observation must keep reporting the source token.
#
# ready-for-snapshot is written only after observation seq=0: the dump can
# start within a second of readiness and terminates the process, so "at least
# one pre-capture observation exists" must be a workload ordering guarantee —
# a test cannot poll for it against a pod that dies with the dump.
CPU_SOURCE = f"""
cpu_token="${{{SOURCE_TOKEN_ENV}}}"
unset {SOURCE_TOKEN_ENV}
printf '%s\\n' "$cpu_token" > {FILE_TOKEN}
seq=0
while true; do
  if [ -f {EXIT_REQUEST} ]; then
    exit "$(cat {EXIT_REQUEST})"
  fi
  file_token="$(cat {FILE_TOKEN} 2>/dev/null || true)"
  printf 'observation seq=%s cpu=%s file=%s gpu=disabled\\n' "$seq" "$cpu_token" "$file_token" >> {OBSERVATIONS}
  echo "[source] observation seq=$seq"
  if [ "$seq" -eq 0 ]; then
    mkdir -p {SENTINEL_DIR}
    echo ready > {SOURCE_READY}
  fi
  seq=$((seq + 1))
  sleep 5
done
"""


# CUDA_SOURCE stores the source token in CPU memory, {FILE_TOKEN}, and a CUDA
# device allocation. On each loop it reads GPU memory back, compares it with CPU
# memory, then logs all three values. After restore, seeing the source token here
# proves the target pod's different restore token was replaced by snapshot state.
CUDA_SOURCE = f"""
cat >/tmp/cuda_hold.c <<'C_EOF'
#include <dlfcn.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>
#define TOKEN_SIZE 256
typedef int CUdevice;
typedef void *CUcontext;
typedef void *CUdeviceptr;
typedef int CUresult;

static void read_file_token(char *buffer, size_t size) {{
  FILE *file = fopen("{FILE_TOKEN}", "r");
  if (!file) {{ buffer[0] = '\\0'; return; }}
  if (!fgets(buffer, size, file)) {{ buffer[0] = '\\0'; }}
  buffer[strcspn(buffer, "\\n")] = '\\0';
  fclose(file);
}}

int main(void) {{
  /* Copy the source token out of the environment into ordinary process memory,
     then remove the env var so observations depend on restored memory state. */
  const char *initial_token = getenv("{SOURCE_TOKEN_ENV}");
  if (!initial_token || initial_token[0] == '\\0') {{
    fprintf(stderr, "{SOURCE_TOKEN_ENV} is required\\n");
    return 1;
  }}
  char cpu_token[TOKEN_SIZE];
  memset(cpu_token, 0, sizeof(cpu_token));
  strncpy(cpu_token, initial_token, sizeof(cpu_token) - 1);
  unsetenv("{SOURCE_TOKEN_ENV}");

  /* Store the same token in the container filesystem; rootfs diff restore
     should bring this file into the restore pod. */
  FILE *file = fopen("{FILE_TOKEN}", "w");
  if (!file) {{ perror("open file token"); return 1; }}
  fprintf(file, "%s\\n", cpu_token);
  fclose(file);

  /* Resolve CUDA driver symbols dynamically so the workload does not need to
     link against CUDA at build time. */
  void *cuda = dlopen("libcuda.so.1", RTLD_NOW);
  if (!cuda) {{ fprintf(stderr, "dlopen libcuda.so.1 failed: %s\\n", dlerror()); return 1; }}
  CUresult (*cuInit)(unsigned int) = dlsym(cuda, "cuInit");
  CUresult (*cuDeviceGet)(CUdevice *, int) = dlsym(cuda, "cuDeviceGet");
  CUresult (*cuCtxCreate)(CUcontext *, unsigned int, CUdevice) = dlsym(cuda, "cuCtxCreate_v2");
  CUresult (*cuMemAlloc)(CUdeviceptr *, size_t) = dlsym(cuda, "cuMemAlloc_v2");
  CUresult (*cuMemcpyHtoD)(CUdeviceptr, const void *, size_t) = dlsym(cuda, "cuMemcpyHtoD_v2");
  CUresult (*cuMemcpyDtoH)(void *, CUdeviceptr, size_t) = dlsym(cuda, "cuMemcpyDtoH_v2");
  if (!cuInit || !cuDeviceGet || !cuCtxCreate || !cuMemAlloc || !cuMemcpyHtoD || !cuMemcpyDtoH) {{
    fprintf(stderr, "missing CUDA driver symbol\\n");
    return 1;
  }}
  CUdevice device = 0;
  CUcontext context = NULL;
  CUdeviceptr ptr = NULL;
  /* Allocate a tiny GPU buffer and copy the source token into device memory.
     The loop below reads it back after restore to prove GPU memory survived. */
  if (cuInit(0) != 0 || cuDeviceGet(&device, 0) != 0 ||
      cuCtxCreate(&context, 0, device) != 0 ||
      cuMemAlloc(&ptr, sizeof(cpu_token)) != 0) {{
    fprintf(stderr, "CUDA setup failed\\n");
    return 1;
  }}
  if (cuMemcpyHtoD(ptr, cpu_token, sizeof(cpu_token)) != 0) {{
    fprintf(stderr, "initial CUDA token copy failed\\n");
    return 1;
  }}
  /* ready-for-snapshot is written inside the loop after observation seq=0:
     the dump starts on readiness and kills this process, so the first
     observation must be ordered before the signal that admits the dump. */
  int seq = 0;
  while (1) {{
    char gpu_token[TOKEN_SIZE];
    char file_token[TOKEN_SIZE];
    memset(gpu_token, 0, sizeof(gpu_token));
    memset(file_token, 0, sizeof(file_token));
    if (cuMemcpyDtoH(gpu_token, ptr, sizeof(gpu_token)) != 0) {{
      fprintf(stderr, "CUDA token read failed\\n");
      return 2;
    }}
    gpu_token[TOKEN_SIZE - 1] = '\\0';
    read_file_token(file_token, sizeof(file_token));
    if (strcmp(gpu_token, cpu_token) != 0) {{
      fprintf(stderr, "CUDA token mismatch: cpu=%s gpu=%s\\n", cpu_token, gpu_token);
      return 2;
    }}
    FILE *log = fopen("{OBSERVATIONS}", "a");
    if (log) {{
      fprintf(log, "observation seq=%d cpu=%s file=%s gpu=%s\\n", seq, cpu_token, file_token, gpu_token);
      fclose(log);
    }}
    if (seq == 0) {{
      mkdir("{SENTINEL_DIR}", 0755);
      FILE *ready = fopen("{SOURCE_READY}", "w");
      if (ready) {{ fprintf(ready, "ready\\n"); fclose(ready); }}
    }}
    seq++;
    sleep(5);
  }}
}}
C_EOF
cc /tmp/cuda_hold.c -ldl -o {CUDA_HOLD}
exec {CUDA_HOLD}
"""
