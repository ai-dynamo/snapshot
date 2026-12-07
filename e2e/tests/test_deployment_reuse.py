# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""A completed SnapshotJob supplies all generations of a Deployment."""

from __future__ import annotations

from dataclasses import replace
import json
import os

import pytest
from kubernetes import client

from snapshot_e2e import deployments, framework_workloads as fw, frameworks
from snapshot_e2e import inference, k8s, lifecycle as snap, workloads


@pytest.fixture
def owned():
    return {"deployment": False, "snapshotjob": False}


@pytest.fixture
def run(request: pytest.FixtureRequest, config: k8s.E2EConfig, owned):
    value = snap.TestRun.new("deployment-reuse")
    yield value
    # Stop the controller before deleting the snapshot it consumes.
    try:
        if owned["deployment"]:
            deployments.delete_deployment(config.namespace, value.restore_pod)
    finally:
        if owned["snapshotjob"]:
            snap.cleanup_snapshotjob(config, value)


def completed_snapshot(config, run, template, owned, *, timeout=600, containers=None):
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


@pytest.mark.cpu
@pytest.mark.snapshot_success
def test_completed_snapshot_reused_by_deployment(config, run, owned):
    try:
        name, node, verify_snapshot = completed_snapshot(
            config,
            run,
            workloads.snapshotjob_pod_template(config=config, run=run, gpu=False),
            owned,
        )
        pod = workloads.restore_pod(
            config=config,
            run=run,
            gpu=False,
            source_node=node,
            snapshot_name=name,
        )
        client.AppsV1Api().create_namespaced_deployment(
            config.namespace,
            deployments.restore_deployment(pod, run.restore_pod),
        )
        owned["deployment"] = True

        def verify(pod):
            snap.wait_for_restored_condition(
                config.namespace, pod.metadata.name, "True", "RestoreSucceeded"
            )
            snap.wait_for_pod_ready(config.namespace, pod.metadata.name, timeout=300)
            snap.assert_restored_state(
                config.namespace,
                pod.metadata.name,
                source_token=run.source_token,
                restore_token=run.restore_token,
                checkpoint_observations=1,
                gpu=False,
            )

        deployments.exercise_reuse(
            config.namespace,
            run.restore_pod,
            verify,
            verify_snapshot,
            concurrent_replicas=True,
            timeout=300,
        )
    except Exception:
        snap._dump_section(
            "Deployment diagnostics",
            lambda: deployments.debug_dump(config.namespace, run.restore_pod),
        )
        snap._dump_section(
            "SnapshotJob diagnostics", lambda: snap.debug_dump_snapshotjob(config, run)
        )
        raise


@pytest.fixture(params=sorted(frameworks.FRAMEWORKS))
def framework(request):
    if os.environ.get("SNAPSHOT_E2E_DEPLOYMENT_REUSE") != "true":
        pytest.skip(
            "set SNAPSHOT_E2E_DEPLOYMENT_REUSE=true for the extended GPU lifecycle"
        )
    if request.param not in frameworks.selected_frameworks():
        pytest.skip("framework not selected by SNAPSHOT_E2E_FRAMEWORK")
    return frameworks.framework_spec(request.param)


@pytest.mark.framework
@pytest.mark.gpu
@pytest.mark.serial
def test_framework_snapshot_reused_by_deployment(config, run, framework, owned):
    core = client.CoreV1Api()
    created_cm = created_pvc = created_pv = False
    cache_name = run.suffix + "-cache"
    app_name = run.suffix + "-app"
    cache = frameworks.SharedModelCache.from_env()
    if cache is not None:
        cache = replace(cache, pvc_name=cache_name)
    try:
        if cache:
            pv, pvc = fw.shared_model_cache_volume(config=config, cache=cache)
            core.create_persistent_volume(pv)
            created_pv = True
        else:
            pvc = fw.model_cache_pvc(config=config, spec=framework)
            assert pvc is not None
            pvc["metadata"]["name"] = cache_name
        core.create_namespaced_persistent_volume_claim(config.namespace, pvc)
        created_pvc = True
        app = fw.app_configmap(config=config, spec=framework)
        app["metadata"]["name"] = app_name
        core.create_namespaced_config_map(config.namespace, app)
        created_cm = True

        def isolate(pod):
            for volume in pod["spec"]["volumes"]:
                if (
                    "configMap" in volume
                    and volume["configMap"]["name"] == framework.app_configmap_name
                ):
                    volume["configMap"]["name"] = app_name
                if (
                    "persistentVolumeClaim" in volume
                    and volume["name"] == "model-cache"
                ):
                    volume["persistentVolumeClaim"]["claimName"] = cache_name
            return pod

        source = isolate(
            fw.source_pod(config=config, run=run, spec=framework, model_cache=cache)
        )
        source["spec"]["restartPolicy"] = "Never"
        # The SnapshotJob adds checkpoint activation and the control volume.
        template = {
            "metadata": {
                "labels": run.labels,
                "annotations": source["metadata"]["annotations"],
            },
            "spec": source["spec"],
        }
        name, node, verify_snapshot = completed_snapshot(
            config,
            run,
            template,
            owned,
            containers=[frameworks.CONTAINER],
            timeout=framework.source_ready_timeout_seconds
            + framework.checkpoint_timeout_seconds,
        )
        restore_run = replace(run, snapshot_name=name)
        pod = isolate(
            fw.restore_pod(
                config=config,
                run=restore_run,
                spec=framework,
                source_node=node,
                model_cache=cache,
            )
        )
        # The resumed engine keeps the source environment. Fresh exec clients
        # use the destination spec and need its model-cache location as well.
        hf_home = fw.env_value(fw.main_container(source), "HF_HOME")
        if hf_home is not None:
            fw.set_env(fw.main_container(pod), "HF_HOME", hf_home)
        client.AppsV1Api().create_namespaced_deployment(
            config.namespace,
            deployments.restore_deployment(pod, run.restore_pod),
        )
        owned["deployment"] = True
        model, revision, _ = frameworks.guide_model(
            fw.main_container(source).get("args")
        )

        def verify(pod):
            _, text = snap.wait_for_restore_traffic_ready(
                config.namespace,
                pod.metadata.name,
                ready_file=framework.restore_ready_file,
                error_file=framework.restore_error_file,
                timeout=framework.restore_timeout_seconds,
            )
            assert text.strip()
            prompts = inference.chat_prompts(
                config.namespace, pod.metadata.name, model, revision
            )
            inference.verify_chat_answers(config.namespace, pod.metadata.name, prompts)
            assert "pre-checkpoint output=" not in k8s.pod_logs(
                config.namespace, pod.metadata.name, tail_lines=2000
            )

        deployments.exercise_reuse(
            config.namespace,
            run.restore_pod,
            verify,
            verify_snapshot,
            concurrent_replicas=os.environ.get("SNAPSHOT_E2E_CONCURRENT_RESTORES")
            == "true",
            timeout=framework.restore_timeout_seconds,
        )
    except Exception:
        snap._dump_section(
            "Deployment diagnostics",
            lambda: deployments.debug_dump(config.namespace, run.restore_pod),
        )
        snap._dump_section(
            "SnapshotJob diagnostics", lambda: snap.debug_dump_snapshotjob(config, run)
        )
        raise
    finally:
        # These resources use create-only unique names. Shared model files are
        # never deleted; the optional NFS PV has a Retain reclaim policy.
        if owned["deployment"]:
            deployments.delete_deployment(config.namespace, run.restore_pod)
            owned["deployment"] = False
        if owned["snapshotjob"]:
            snap.cleanup_snapshotjob(config, run)
            owned["snapshotjob"] = False
        if created_cm:
            core.delete_namespaced_config_map(app_name, config.namespace)
        if created_pvc:
            core.delete_namespaced_persistent_volume_claim(cache_name, config.namespace)
        if created_pv:
            core.delete_persistent_volume(cache_name)
