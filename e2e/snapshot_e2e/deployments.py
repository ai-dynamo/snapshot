# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Exercise controller-created restore Pods without replacing their snapshot."""

from __future__ import annotations

import copy
import json
import os
from typing import Callable

from kubernetes import client
from kubernetes.client import ApiException

from snapshot_e2e import k8s, lifecycle as snap


def restore_deployment(pod: dict, name: str) -> dict:
    template = copy.deepcopy(pod)
    metadata = template["metadata"]
    metadata.pop("name", None)
    namespace = metadata.pop("namespace")
    # The unique controller label excludes the source Job's Pods.
    labels = {"snapshot-e2e-deployment": name}
    metadata.setdefault("labels", {}).update(labels)
    template["spec"]["restartPolicy"] = "Always"
    return {
        "apiVersion": "apps/v1",
        "kind": "Deployment",
        "metadata": {"name": name, "namespace": namespace},
        "spec": {
            "replicas": 1,
            "selector": {"matchLabels": labels},
            "template": {"metadata": metadata, "spec": template["spec"]},
        },
    }


def deployment_pods(namespace: str, name: str) -> list[client.V1Pod]:
    return (
        client.CoreV1Api()
        .list_namespaced_pod(
            namespace, label_selector=f"snapshot-e2e-deployment={name}"
        )
        .items
    )


def wait_for_replicas(
    namespace: str, name: str, count: int, *, excluded_uids: set[str], timeout: int
) -> list[client.V1Pod]:
    def check() -> list[client.V1Pod] | None:
        pods = deployment_pods(namespace, name)
        if len(pods) != count or any(
            p.metadata.deletion_timestamp or p.metadata.uid in excluded_uids
            for p in pods
        ):
            return None
        return pods

    return snap.wait_for(
        f"Deployment {namespace}/{name} has {count} new Pods",
        check,
        timeout,
        detail=lambda: str(
            [
                (p.metadata.name, p.metadata.uid, k8s.pod_readiness_detail(p))
                for p in deployment_pods(namespace, name)
            ]
        ),
        poll_interval=1,
    )


def exercise_reuse(
    namespace: str,
    name: str,
    verify: Callable[[client.V1Pod], None],
    verify_snapshot: Callable[[], None],
    *,
    concurrent_replicas: bool,
    timeout: int,
) -> None:
    """Verify every Pod across zero, restart, optional scale-out and replacement.

    Callers create the Deployment and retain responsibility for diagnostics and
    cleanup. Each count wait includes terminating Pods so the sequential GPU
    path frees capacity before starting another restored process.
    """
    apps = client.AppsV1Api()
    seen: set[str] = set()

    def check(count: int, excluded: set[str] | None = None) -> list[client.V1Pod]:
        pods = wait_for_replicas(
            namespace, name, count, excluded_uids=excluded or set(), timeout=timeout
        )
        for pod in pods:
            if pod.metadata.uid not in seen:
                verify(pod)
                seen.add(pod.metadata.uid)
        verify_snapshot()
        print(
            f"Deployment {namespace}/{name}: verified {count} Pods; "
            f"UIDs={sorted(p.metadata.uid for p in pods)}",
            flush=True,
        )
        return pods

    def scale(count: int) -> list[client.V1Pod]:
        apps.patch_namespaced_deployment_scale(
            name, namespace, {"spec": {"replicas": count}}
        )
        return check(count)

    check(1)
    scale(0)
    pods = scale(1)
    if concurrent_replicas:
        pods = scale(2)
    victim = pods[0]
    k8s.delete_pod(namespace, victim.metadata.name)
    check(len(pods), {victim.metadata.uid})


def delete_deployment(namespace: str, name: str, *, timeout: int = 180) -> None:
    try:
        client.AppsV1Api().delete_namespaced_deployment(
            name, namespace, propagation_policy="Foreground"
        )
    except ApiException as exc:
        if exc.status != 404:
            raise
    wait_for_replicas(namespace, name, 0, excluded_uids=set(), timeout=timeout)


def debug_dump(namespace: str, name: str) -> None:
    for pod in deployment_pods(namespace, name):
        snap._dump_section(
            f"Deployment Pod {pod.metadata.name}",
            lambda pod=pod: print(snap.pod_runtime_state(namespace, pod.metadata.name)),
        )
        snap._dump_section(
            f"Deployment Pod logs {pod.metadata.name}",
            lambda pod=pod: print(
                k8s.pod_logs(namespace, pod.metadata.name, tail_lines=2000)
            ),
        )
    snap._dump_section("Deployment events", lambda: print(k8s.list_events(namespace)))


def completed_snapshot(config, run, template, owned, *, timeout=600, containers=None):
    """Create a completed job and return its snapshot, node and reuse verifier."""
    snap.create_snapshotjob(
        config.namespace,
        run.snapshotjob_name,
        template,
        target_containers=containers,
        active_deadline_seconds=timeout,
    )
    owned["snapshotjob"] = True
    job = snap.wait_for_condition(
        config.namespace,
        run.snapshotjob_name,
        plural=snap.SNAPSHOTJOBS,
        condition_type="Completed",
        timeout=timeout,
    )
    snapshot, content = snap.wait_for_snapshot_ready(
        config.namespace,
        job["status"]["podSnapshotName"],
        timeout=60,
    )
    source = content["spec"]["source"]
    snap.wait_for_pod_deleted(config.namespace, source["podRef"]["name"])
    print(
        "Snapshot reuse identities: "
        + json.dumps(
            {
                kind: {key: obj["metadata"][key] for key in ("name", "uid")}
                for kind, obj in (
                    ("SnapshotJob", job),
                    ("PodSnapshot", snapshot),
                    ("PodSnapshotContent", content),
                )
            },
            sort_keys=True,
        ),
        flush=True,
    )

    def verify():
        api = client.CustomObjectsApi()
        for original, namespace, plural in (
            (job, config.namespace, snap.SNAPSHOTJOBS),
            (snapshot, config.namespace, snap.PODSNAPSHOTS),
            (content, None, snap.PODSNAPSHOTCONTENTS),
        ):
            current = snap.get_custom_object(
                api, namespace, original["metadata"]["name"], plural
            )
            assert current["metadata"]["uid"] == original["metadata"]["uid"]
            assert not current["metadata"].get("deletionTimestamp")
            assert current["spec"] == original["spec"]
            for field in (
                "podSnapshotName",
                "boundSnapshotContentName",
                "completedAt",
                "storage",
            ):
                assert current.get("status", {}).get(field) == original.get(
                    "status", {}
                ).get(field)
            condition = "Completed" if plural == snap.SNAPSHOTJOBS else "Ready"
            assert snap.condition(current, condition)["status"] == "True"
        # Each restore proves artifact usability; also check its retained inventory.
        if os.environ.get("SNAPSHOT_E2E_STORAGE") != "s3":
            listing = snap.checkpoint_artifact_listing(
                config,
                source["nodeName"],
                content["metadata"]["uid"],
            )
            assert "./inventory.img" in listing
            assert "./manifest.yaml" in listing

    verify()
    return snapshot["metadata"]["name"], source["nodeName"], verify


def cleanup_reuse(config, run, owned):
    """Try each owned resource, retaining failed actions for a teardown retry."""
    actions = {
        "deployment": lambda: delete_deployment(config.namespace, run.restore_pod),
        "snapshotjob": lambda: snap.cleanup_snapshotjob(config, run),
        "configmap": lambda: client.CoreV1Api().delete_namespaced_config_map(
            run.suffix + "-app", config.namespace
        ),
        "pvc": lambda: client.CoreV1Api().delete_namespaced_persistent_volume_claim(
            run.suffix + "-cache", config.namespace
        ),
        "pv": lambda: client.CoreV1Api().delete_persistent_volume(run.suffix + "-cache"),
    }
    errors = []
    # Stop the controller first. PVC protection can defer a cache deletion
    # while Pods are still terminating; the NFS PV's reclaim policy is Retain.
    for resource, action in actions.items():
        if not owned.get(resource):
            continue
        try:
            action()
        except ApiException as error:
            if error.status == 404:
                owned[resource] = False
            else:
                error.add_note(f"Cleanup resource: {resource}")
                errors.append(error)
        except Exception as error:
            error.add_note(f"Cleanup resource: {resource}")
            errors.append(error)
        else:
            owned[resource] = False
    if errors:
        raise ExceptionGroup("Deployment reuse cleanup failed", errors)
