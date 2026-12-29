# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Restore one S3 publication under a smaller staging limit in an isolated installation."""

from __future__ import annotations

import json
import os
import re
import subprocess
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass

from kubernetes import client
from kubernetes.utils import parse_quantity

from snapshot_e2e import k8s, lifecycle, s3, stores
from snapshot_e2e.infra import setup

MIB = 1 << 20
# Leave room for tmpfs page rounding, directories and control files.
HEADROOM = 1024 * MIB
DEVICE_PATH = re.compile(r"gpu/([1-9][0-9]{0,9})/device-([0-9]{4})\.bin")
STAGING_BYTES = re.compile(r"S3 staging_bytes=([0-9]+)")
# PageBroker emits this line after a successful GPU transfer in gpu/engine.cpp.
GPU_STREAMED_BYTES = re.compile(r"GPU restore streamed ([1-9][0-9]*) bytes for captured PID [0-9]+")


@dataclass(frozen=True)
class Capacity:
    full: int
    local: int
    limit: int


def capacity(files: list[dict]) -> Capacity:
    """Measure the published index independently of the broker's admission result."""
    full = local = 0
    for item in files:
        size = item["size"]
        assert type(size) is int and size >= 0
        full += size
        match = DEVICE_PATH.fullmatch(item["path"])
        if not match or int(match[1]) >= 2**31 or int(match[2]) >= 1024:
            local += size
    limit = ((local + HEADROOM) // MIB + 1) * MIB
    assert 0 < local < limit < full, (
        f"need a larger GPU payload for the staging trial (local={local}, limit={limit}, full={full})"
    )
    return Capacity(full, local, limit)


def publication_capacity(config: k8s.E2EConfig, handle: str) -> Capacity:
    key = f"e2e/{s3.BUCKET}/{s3.PREFIX}/{handle}/index.json"
    index = json.loads(stores.s3_store_exec(config, f'{stores.MINIO_CLIENT} cat "$1"', key))
    assert index["format"] == "snapshot.s3-checkpoint/v1"
    sizes = capacity(index["files"])
    print(f"GPU staging trial artifact={handle} full={sizes.full} local={sizes.local} limit={sizes.limit}")
    return sizes


@dataclass(frozen=True)
class Broker:
    pod: client.V1Pod
    baseline: str

    def streamed_bytes(self, config: k8s.E2EConfig) -> int:
        name = self.pod.metadata.name
        logs = k8s.pod_logs(config.namespace, name, container="pagebroker", tail_lines=None)
        current = k8s.read_pod(config.namespace, name)
        assert current.metadata.uid == self.pod.metadata.uid and _restarts(current) == _restarts(self.pod), (
            "broker restarted"
        )
        assert logs.startswith(self.baseline), "broker log evidence was lost"
        fresh = logs[len(self.baseline):]
        measured = sum(map(int, GPU_STREAMED_BYTES.findall(fresh)))
        assert measured > 0, "restore produced no successful streamed GPU byte evidence"
        return measured


def _restarts(pod: client.V1Pod) -> int:
    return next(s.restart_count for s in pod.status.container_statuses if s.name == "pagebroker")


def observe(config: k8s.E2EConfig, node: str) -> Broker:
    name = lifecycle.checkpoint_agent_pod(config, node)
    pod = k8s.read_pod(config.namespace, name)
    logs = k8s.pod_logs(config.namespace, name, container="pagebroker", tail_lines=None)
    return Broker(pod, logs)


def _staging_budget(config: k8s.E2EConfig, pod: client.V1Pod, limit: int | None) -> int:
    volumes = {v.name: v for v in pod.spec.volumes}
    ref = volumes["pagebroker-s3-config"].config_map.name
    data = client.CoreV1Api().read_namespaced_config_map(ref, config.namespace).data
    budget = json.loads(data["pagebroker-s3-config.json"])["limits"]["stagingBytes"]
    if limit is not None:
        volume = int(parse_quantity(volumes["pagebroker"].empty_dir.size_limit))
        assert volume == budget == limit, (volume, budget, limit)
        # The agent and PageBroker mount the same memory-backed emptyDir.
        stats = k8s.exec_argv(
            config.namespace, pod.metadata.name, ["stat", "-f", "-c", "%S %b", "/pagebroker"],
            container=lifecycle.AGENT_CONTAINER,
        )
        block_size, blocks = map(int, stats.split())
        assert block_size * blocks == limit, (block_size, blocks, limit)
        print(f"broker={pod.metadata.uid} volume={volume} stagingBytes={budget}")
    return budget


def _rollout(config: k8s.E2EConfig, node: str, limit: int | None = None) -> Broker:
    stores.wait_for_operator_rollout(config)
    setup.wait_for_snapshot_readiness(namespace=config.namespace, release=config.release, timeout_seconds=300)
    # The operator may publish the ConfigMap after the broker starts.
    # Restart once if the broker loaded the previous budget.
    for attempt in range(2):
        broker = observe(config, node)
        budget = _staging_budget(config, broker.pod, limit)
        loaded = STAGING_BYTES.search(broker.baseline)
        assert loaded, "missing PageBroker startup budget"
        if int(loaded[1]) == budget:
            return broker
        if attempt == 0:
            lifecycle.restart_agent(config, node)
    raise AssertionError(f"broker loaded stagingBytes={loaded[1]}, expected {budget}")


@contextmanager
def reduced_staging(config: k8s.E2EConfig, node: str, limit: int) -> Iterator[Broker]:
    """Restore the original release even if the upgrade or the restore fails."""
    env = os.environ.copy()
    if config.kubeconfig:
        env["KUBECONFIG"] = config.kubeconfig
    args = ["--namespace", config.namespace]
    status = setup.run(
        ["helm", "status", config.release, *args, "-o", "json"], env=env, stdout=subprocess.PIPE
    )
    revision = int(json.loads(status.stdout)["version"])
    try:
        stores.helm_set_values(config, [
            f"pageBroker.staging.sizeLimit={limit // MIB}Mi",
            f"pageBroker.s3.limits.stagingBytes={limit}",
        ])
        yield _rollout(config, node, limit)
    finally:
        setup.run(["helm", "rollback", config.release, str(revision), *args], env=env)
        _rollout(config, node)
