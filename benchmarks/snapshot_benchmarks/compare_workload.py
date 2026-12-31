# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Build the pods that `compare` creates: cold start, source, restore, and
the prepare pod that readies the measured node before each timed start."""

from __future__ import annotations

import json

import yaml

from snapshot_benchmarks.engines.common import ROOT, add_multi_gpu_launcher, set_env
from snapshot_benchmarks.workload import CACHE_HELPER_IMAGE

PAGE_CACHE_MARKER = "BENCHMARK_PAGE_CACHE "
# The guide whose multi-GPU launcher delivery the source pod reuses.
GUIDE_DIR = ROOT / "docs/using-snapshot/vllm"
# The guide whose app.py takes a snapshot without the weights.
NO_WEIGHTS_GUIDE_DIR = ROOT / "docs/using-snapshot/vllm-modelexpress"
SOURCE_READY_FILE = "/tmp/snapshot-status/ready-for-snapshot"
RESTORE_READY_FILE = "/tmp/vllm-restore-ready"
# The same step that workload.instrument_pod runs before a measured cold start.
DROP_PAGE_CACHE_SCRIPT = (
    "import json; from pathlib import Path; from page_cache import prepare; "
    "prepare(json.loads(Path('/startup-spans/cache-control.json').read_text())"
    "['model_directory'])"
)


def _template(server, filename):
    path = ROOT / "benchmarks/workloads" / server.name / "stock" / filename
    return yaml.safe_load(path.read_text())


def _build(
    server,
    model,
    filename,
    command,
    *,
    name,
    namespace,
    node,
    image,
    model_pvc,
    run_id,
    image_pull_policy=None,
    tolerations=None,
    runtime_class_name="nvidia",
):
    pod = _template(server, filename)
    metadata = pod["metadata"]
    metadata.update(name=name, namespace=namespace)
    metadata.setdefault("labels", {})["snapshot-benchmark"] = run_id
    # The cold start has nothing of Snapshot in it.
    if model.tp > 1 and filename != "cold-start.yaml":
        metadata.setdefault("annotations", {})[
            "nvidia.com/snapshot-multi-gpu"
        ] = "enabled"
    spec = pod["spec"]
    # Some clusters have no RuntimeClass and give the driver to every GPU pod.
    if runtime_class_name:
        spec["runtimeClassName"] = runtime_class_name
    else:
        spec.pop("runtimeClassName", None)
    spec["nodeSelector"]["kubernetes.io/hostname"] = node
    spec.setdefault("tolerations", []).extend(tolerations or [])
    main = next(c for c in spec["containers"] if c["name"] == server.container_name)
    main["image"] = image
    if image_pull_policy:
        main["imagePullPolicy"] = image_pull_policy
    main["command"] = command
    for key, value in (model.env or {}).items():
        set_env(main, key, value)
    main["resources"]["limits"]["nvidia.com/gpu"] = str(model.tp)
    for volume in spec["volumes"]:
        if volume["name"] == "model-cache":
            volume["persistentVolumeClaim"]["claimName"] = model_pvc
        if volume["name"] == "shm":
            volume["emptyDir"]["sizeLimit"] = "16Gi" if model.tp > 1 else "1Gi"
    return pod


def build_cold_start_pod(
    server,
    model,
    *,
    name,
    namespace,
    node,
    image,
    model_pvc,
    run_id,
    image_pull_policy=None,
    tolerations=None,
    runtime_class_name="nvidia",
    command=None,
):
    return _build(
        server,
        model,
        "cold-start.yaml",
        command or server.cold_start_command(model),
        name=name,
        namespace=namespace,
        node=node,
        image=image,
        model_pvc=model_pvc,
        run_id=run_id,
        image_pull_policy=image_pull_policy,
        tolerations=tolerations,
        runtime_class_name=runtime_class_name,
    )


def build_source_pod(
    server,
    model,
    *,
    name,
    namespace,
    node,
    image,
    model_pvc,
    run_id,
    image_pull_policy=None,
    tolerations=None,
    runtime_class_name="nvidia",
    agent_image=None,
):
    pod = _build(
        server,
        model,
        "source.yaml",
        server.source_command(model),
        name=name,
        namespace=namespace,
        node=node,
        image=image,
        model_pvc=model_pvc,
        run_id=run_id,
        image_pull_policy=image_pull_policy,
        tolerations=tolerations,
        runtime_class_name=runtime_class_name,
    )
    if model.tp > 1:
        add_multi_gpu_launcher(pod, GUIDE_DIR, server.container_name, agent_image)
    return pod


def build_restore_pod(
    server,
    model,
    *,
    name,
    namespace,
    node,
    image,
    model_pvc,
    run_id,
    snapshot_name,
    image_pull_policy=None,
    tolerations=None,
    runtime_class_name="nvidia",
):
    # The restore pod has no launcher, so it keeps the server command without
    # the launcher prefix. It runs only if the agent asks for a cold start,
    # which compare never allows.
    pod = _build(
        server,
        model,
        "restore.yaml",
        server.source_command(model),
        name=name,
        namespace=namespace,
        node=node,
        image=image,
        model_pvc=model_pvc,
        run_id=run_id,
        image_pull_policy=image_pull_policy,
        tolerations=tolerations,
        runtime_class_name=runtime_class_name,
    )
    pod["metadata"]["annotations"]["nvidia.com/restore-from"] = snapshot_name
    return pod


def add_modelexpress(pod, server, model, *, environment, rdma_resource=None):
    """Lets the Pod exchange weights with other replicas. `rdma_resource` is
    the cluster's resource name for RDMA devices."""
    main = next(
        c for c in pod["spec"]["containers"] if c["name"] == server.container_name
    )
    for key, value in environment.items():
        # The model's own settings win, for a cluster that needs others. The
        # revision is never one of them: it keeps this run away from replicas
        # that it did not start.
        if key == "MX_MODEL_REVISION" or key not in (model.env or {}):
            set_env(main, key, value)
    if rdma_resource:
        main["resources"]["limits"][rdma_resource] = "1"
    return pod


def use_guide_app(pod, server, configmap_name, ready_file):
    """Runs the guide's app.py in place of the stock server. app.py reports its
    state in files, so the readiness probe reads one."""
    main = next(
        c for c in pod["spec"]["containers"] if c["name"] == server.container_name
    )
    main["readinessProbe"] = dict(exec=dict(command=["cat", ready_file]), periodSeconds=1)
    main["volumeMounts"].append(
        dict(name="app", mountPath="/snapshot-app", readOnly=True)
    )
    pod["spec"]["volumes"].append(
        dict(name="app", configMap=dict(name=configmap_name))
    )
    return pod


def app_configmap(namespace, name):
    return dict(
        apiVersion="v1",
        kind="ConfigMap",
        metadata=dict(name=name, namespace=namespace),
        data={"app.py": (NO_WEIGHTS_GUIDE_DIR / "app.py").read_text()},
    )


def build_prepare_pod(
    model,
    *,
    name,
    namespace,
    node,
    image,
    model_pvc,
    run_id,
    configmap_name,
    drop_page_cache=True,
    image_pull_policy=None,
    tolerations=None,
):
    """A short pod on the measured node. Its init container pulls the engine
    image and measures the weights; its main container clears the page cache.
    It is a pod of its own so that this work is outside the measured clock."""
    pull_policy = image_pull_policy or "IfNotPresent"
    mounts = [
        dict(name="model-cache", mountPath="/hf-cache", readOnly=True),
        dict(name="app", mountPath="/snapshot-app", readOnly=True),
        dict(name="startup-spans", mountPath="/startup-spans"),
    ]
    revision = str(model.engine_args.get("revision") or "main")
    weights = dict(
        name="model-weights",
        image=image,
        imagePullPolicy=pull_policy,
        command=["python3", "/snapshot-app/page_cache.py"],
        args=[model.hf_id_or_path, revision, "--no-drop-page-cache"],
        env=[
            dict(name="HF_HOME", value="/hf-cache"),
            dict(name="HF_HUB_OFFLINE", value="1"),
            dict(name="HF_HUB_DISABLE_XET", value="1"),
        ],
        securityContext=dict(privileged=False, allowPrivilegeEscalation=False),
        volumeMounts=mounts,
    )
    for key, value in (model.env or {}).items():
        set_env(weights, key, value)
    if drop_page_cache:
        main = dict(
            name="drop-page-cache",
            image=CACHE_HELPER_IMAGE,
            imagePullPolicy="IfNotPresent",
            command=["python3", "-c", DROP_PAGE_CACHE_SCRIPT],
            env=[dict(name="PYTHONPATH", value="/snapshot-app")],
            securityContext=dict(privileged=True, runAsUser=0),
            volumeMounts=[dict(m) for m in mounts],
        )
    else:
        main = dict(
            name="no-op",
            image=image,
            imagePullPolicy=pull_policy,
            command=["true"],
        )
    return dict(
        apiVersion="v1",
        kind="Pod",
        metadata=dict(
            name=name,
            namespace=namespace,
            labels={"snapshot-benchmark": run_id},
        ),
        spec=dict(
            restartPolicy="Never",
            terminationGracePeriodSeconds=1,
            nodeSelector={"kubernetes.io/hostname": node},
            tolerations=list(tolerations or []),
            initContainers=[weights],
            containers=[main],
            volumes=[
                dict(
                    name="model-cache",
                    persistentVolumeClaim=dict(claimName=model_pvc, readOnly=True),
                ),
                dict(name="app", configMap=dict(name=configmap_name)),
                dict(name="startup-spans", emptyDir={}),
            ],
        ),
    )


def prepare_configmap(namespace, name):
    path = ROOT / "benchmarks/instrumentation/page_cache.py"
    return dict(
        apiVersion="v1",
        kind="ConfigMap",
        metadata=dict(name=name, namespace=namespace),
        data={"page_cache.py": path.read_text()},
    )


def prepare_report_container(drop_page_cache: bool) -> str:
    return "drop-page-cache" if drop_page_cache else "model-weights"


def parse_prepare_report(log_text: str) -> dict:
    reports = [
        line.strip()[len(PAGE_CACHE_MARKER) :]
        for line in log_text.splitlines()
        if line.strip().startswith(PAGE_CACHE_MARKER)
    ]
    if not reports:
        raise ValueError("The prepare pod log has no BENCHMARK_PAGE_CACHE line")
    return json.loads(reports[-1])
