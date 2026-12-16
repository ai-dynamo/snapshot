# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Add benchmark instrumentation and isolated caches to a guide pod."""

import json

from snapshot_benchmarks.engines.common import ROOT, set_env

DEFAULT_TIMEOUT = 1800  # Models up to 145 GB can take a while to load.

# Official multi-platform Python image; the privileged helper needs only stdlib.
CACHE_HELPER_IMAGE = "docker.io/library/python:3.12-slim@sha256:cb33f7f771ecec2ef1225cf39b159591a040391bd73e4c01f00fdfc4c47611d2"

# These runtime settings are safe to copy into comparison controls. Reject
# other model overrides in first-response mode rather than silently pooling
# different runtimes or recording credentials in the comparison evidence.
FIRST_RESPONSE_ENV_KEYS = frozenset({
    "VLLM_MAX_MODEL_LEN", "VLLM_GPU_MEMORY_UTILIZATION",
    "SGLANG_CONTEXT_LENGTH", "SGLANG_PAGE_SIZE",
    "TRTLLM_MAX_NUM_TOKENS", "TRTLLM_MAX_BATCH_SIZE",
    "TRTLLM_FREE_GPU_MEMORY_FRACTION", "BENCHMARK_DETAILED_TIMING",
    "OMP_NUM_THREADS", "MKL_NUM_THREADS", "OPENBLAS_NUM_THREADS",
    "NUMEXPR_NUM_THREADS", "FLASHINFER_NO_DOWNLOAD", "FLASHINFER_CUBIN_DIR",
})


def app_configmap(engine, namespace, name):
    data = {"app.py": (engine.guide_dir / "app.py").read_text()}
    data.update(
        {
            p.name: p.read_text()
            for p in (ROOT / "benchmarks/instrumentation").glob("*.py")
        }
    )
    return dict(
        apiVersion="v1",
        kind="ConfigMap",
        metadata=dict(name=name, namespace=namespace),
        data=data,
    )


def instrument_pod(
    pod, cfg, engine, model, run_id, *, restore=False, timeout=DEFAULT_TIMEOUT
):
    if cfg.first_response:
        unsupported = set(model.env or {}) - FIRST_RESPONSE_ENV_KEYS
        if unsupported:
            raise ValueError(
                "Unsupported model environment overrides in first-response mode: "
                + ", ".join(sorted(unsupported))
            )
    extra = engine.constructor_args(model)
    spec = pod["spec"]
    spec["restartPolicy"] = "Never"
    spec["nodeSelector"]["kubernetes.io/hostname"] = cfg.node
    pod["metadata"].setdefault("labels", {})["snapshot-benchmark"] = run_id
    if model.tp > 1:
        pod["metadata"].setdefault("annotations", {})[
            "nvidia.com/snapshot-multi-gpu"
        ] = "enabled"
    main = next(c for c in spec["containers"] if c["name"] == engine.container_name)
    main["resources"]["limits"]["nvidia.com/gpu"] = str(model.tp)
    if "nvidia.com/gpu" in main["resources"].get("requests", {}):
        main["resources"]["requests"]["nvidia.com/gpu"] = str(model.tp)
    prefix = []
    if not restore and model.tp > 1:
        command = main["command"]
        prefix = command[: command.index("--") + 1]
    # Older operators do not replace the entrypoint with a restore proxy.
    # Keep the destination idle while the agent restores the saved process.
    main["command"] = (
        ["sleep", "infinity"]
        if restore
        else prefix + [
            "python3",
            "/snapshot-app/launch.py" if cfg.detailed_timing else "/snapshot-app/bench.py",
        ]
    )
    values = dict(
        HF_HOME="/hf-cache",
        HF_HUB_OFFLINE="1",
        HF_HUB_DISABLE_XET="1",
        HF_MODULES_CACHE="/compile-cache/hf-modules",
        PYTHONPATH="/snapshot-app",
        PYTHONUNBUFFERED="1",
        XDG_CACHE_HOME="/compile-cache/xdg",
        TORCHINDUCTOR_CACHE_DIR="/compile-cache/torchinductor",
        CUDA_CACHE_PATH="/compile-cache/cuda",
        DG_JIT_CACHE_DIR="/compile-cache/deepgemm",
        FLASHINFER_WORKSPACE_BASE="/compile-cache/flashinfer",
        TRITON_CACHE_DIR="/compile-cache/triton",
        TORCH_EXTENSIONS_DIR="/compile-cache/torch-extensions",
        STARTUP_SPAN_DIRECTORY="/startup-spans",
        BENCHMARK_DETAILED_TIMING="1" if cfg.detailed_timing else "0",
        SNAPSHOT_BENCHMARK_FIRST_RESPONSE="true" if cfg.first_response else "false",
        SNAPSHOT_TENSOR_PARALLEL_SIZE=str(model.tp),
    )
    if cfg.first_response and not restore:
        values["SNAPSHOT_BENCHMARK_FIRST_RESPONSE_TIMEOUT"] = str(timeout)
    values.update(engine.benchmark_env())
    main["args"] = [] if restore else [json.dumps(extra)]
    for key, value in values.items():
        set_env(main, key, value)
    mounts = main["volumeMounts"]
    mounts[:] = [
        m
        for m in mounts
        if m["name"] not in ("model-cache", "bench-cache", "shm", "startup-spans")
    ]
    mounts.extend(
        [
            dict(name="model-cache", mountPath="/hf-cache", readOnly=True),
            dict(
                name="bench-cache",
                mountPath="/compile-cache",
                subPath=run_id + "/compile-cache",
            ),
            dict(
                name="bench-cache",
                mountPath="/root/.cache/flashinfer",
                subPath=run_id + "/flashinfer",
            ),
            dict(name="shm", mountPath="/dev/shm"),
            dict(name="startup-spans", mountPath="/startup-spans"),
        ]
    )
    cache_dirs = ["compile-cache", "flashinfer"]
    if engine.name == "trtllm":
        mounts.append(
            dict(
                name="bench-cache",
                mountPath="/tmp/torchinductor_root",
                subPath=run_id + "/torchinductor-root",
            )
        )
        cache_dirs.append("torchinductor-root")
    volumes = spec["volumes"]
    volumes[:] = [
        v
        for v in volumes
        if v["name"] not in ("model-cache", "bench-cache", "shm", "startup-spans")
    ]
    volumes.extend(
        [
            dict(
                name="model-cache",
                persistentVolumeClaim=dict(claimName=cfg.model_pvc, readOnly=True),
            ),
            dict(
                name="bench-cache", persistentVolumeClaim=dict(claimName=cfg.work_pvc)
            ),
            dict(
                name="shm",
                emptyDir=dict(
                    medium="Memory", sizeLimit="16Gi" if model.tp > 1 else "1Gi"
                ),
            ),
            # Frequent timing events must not measure network-storage writes.
            dict(
                name="startup-spans",
                emptyDir=dict(medium="Memory", sizeLimit="2Gi"),
            ),
        ]
    )
    next(v for v in volumes if v["name"] == "app")["configMap"]["name"] = (
        "bench-app-" + run_id
    )
    # The guide's model-download init container would invalidate an offline measurement.
    spec["initContainers"] = [
        c for c in spec.get("initContainers", []) if c["name"] != "model-cache"
    ]
    if not restore:
        script = (
            "from pathlib import Path; "
            f"root=Path('/work')/{run_id!r}; "
            f"[(root/p).mkdir(parents=True, exist_ok=False) for p in {cache_dirs!r}]"
        )
        spec["initContainers"].append(
            dict(
                name="fresh-cache",
                image=main["image"],
                imagePullPolicy=main["imagePullPolicy"],
                command=["python3", "-c", script],
                volumeMounts=[dict(name="bench-cache", mountPath="/work")],
            )
        )
        spec["initContainers"].append(
            dict(
                name="model-weights",
                image=main["image"],
                imagePullPolicy=main["imagePullPolicy"],
                command=["python3", "/snapshot-app/page_cache.py"],
                args=[model.hf_id_or_path, str(extra.get("revision") or "main"), "--no-drop-page-cache"],
                env=[
                    dict(name="HF_HOME", value="/hf-cache"),
                    dict(name="HF_HUB_OFFLINE", value="1"),
                ],
                securityContext=dict(privileged=False, allowPrivilegeEscalation=False),
                volumeMounts=[
                    m for m in main["volumeMounts"]
                    if m["name"] in ("model-cache", "app", "startup-spans")
                ],
            )
        )
        if cfg.drop_page_cache:
            spec["initContainers"].append(
                dict(
                    name="drop-page-cache",
                    image=CACHE_HELPER_IMAGE,
                    imagePullPolicy="IfNotPresent",
                    command=[
                        "python3",
                        "-c",
                        "import json; from pathlib import Path; from page_cache import prepare; "
                        "inventory = json.loads(Path('/startup-spans/cache-control.json').read_text()); "
                        "prepare(inventory['model_directory'], revision=inventory['requested_revision'])",
                    ],
                    env=[dict(name="PYTHONPATH", value="/snapshot-app")],
                    securityContext=dict(privileged=True, runAsUser=0),
                    volumeMounts=[
                        m
                        for m in main["volumeMounts"]
                        if m["name"] in ("model-cache", "app", "startup-spans")
                    ],
                )
            )
    elif cfg.first_response and cfg.drop_page_cache:
        # Use the same node page-cache policy before each restore as before
        # the source. Otherwise later restore repetitions inherit hot files
        # from earlier attempts while the cold sample starts after eviction.
        spec["initContainers"].append(
            dict(
                name="drop-page-cache",
                image=CACHE_HELPER_IMAGE,
                imagePullPolicy="IfNotPresent",
                command=[
                    "python3", "-c",
                    "import json,os; from pathlib import Path; "
                    "os.sync(); Path('/proc/sys/vm/drop_caches').write_text('1\\n'); "
                    "Path('/startup-spans/restore-cache-control.json').write_text("
                    "json.dumps(dict(success=True,node_page_cache_dropped=True)))",
                ],
                securityContext=dict(privileged=True, runAsUser=0),
                volumeMounts=[dict(name="startup-spans", mountPath="/startup-spans")],
            )
        )
    return pod
