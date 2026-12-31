# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Build benchmark pods from the corresponding manual guide."""

from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[3]


def set_env(container, name, value):
    for entry in container.setdefault("env", []):
        if entry["name"] == name:
            entry["value"] = value
            return
    container["env"].append(dict(name=name, value=value))


def add_multi_gpu_launcher(pod, guide_dir, container_name, agent_image=None):
    """Add the guide's launcher delivery, without its large-model sizing.

    Without `agent_image`, the guide's `${SNAPSHOT_AGENT_IMAGE}` placeholder
    stays for the caller to replace."""
    path = guide_dir / "capture/glm-5.3.yaml"
    multi = yaml.safe_load(path.read_text())["spec"]["template"]["spec"]
    spec = pod["spec"]
    installers = [
        c for c in multi["initContainers"] if c["name"] == "snapshot-cuda-install"
    ]
    if agent_image:
        for installer in installers:
            installer["image"] = agent_image
    spec.setdefault("initContainers", []).extend(installers)
    spec["volumes"].extend(v for v in multi["volumes"] if v["name"] == "snapshot-cuda")
    main = next(c for c in spec["containers"] if c["name"] == container_name)
    reference = next(c for c in multi["containers"] if c["name"] == container_name)
    main["volumeMounts"].extend(
        m for m in reference["volumeMounts"] if m["name"] == "snapshot-cuda"
    )
    command = reference["command"]
    main["command"] = command[: command.index("--") + 1] + main["command"]


class GuideEngine:
    container_name = "main"

    @property
    def guide_dir(self):
        return ROOT / "docs/using-snapshot" / self.guide

    def _build(
        self,
        filename,
        *,
        name,
        namespace,
        image,
        model,
        image_pull_policy=None,
        tolerations=None,
    ):
        path = self.guide_dir / filename
        template = yaml.safe_load(path.read_text())["spec"]["template"]
        spec = template["spec"]
        container = next(
            c for c in spec["containers"] if c["name"] == self.container_name
        )
        container["image"] = image
        if image_pull_policy:
            container["imagePullPolicy"] = image_pull_policy
        for key, value in (model.env or {}).items():
            set_env(container, key, value)
        set_env(container, "SNAPSHOT_MODEL", model.hf_id_or_path)
        spec.setdefault("tolerations", []).extend(tolerations or [])
        return dict(
            apiVersion="v1",
            kind="Pod",
            spec=spec,
            metadata=dict(
                annotations=dict(template.get("metadata", {}).get("annotations", {})),
                name=name,
                namespace=namespace,
            ),
        )

    def build_source_pod(self, **kwargs):
        pod = self._build("capture/qwen3-0.6b.yaml", **kwargs)
        if kwargs["model"].tp > 1:
            add_multi_gpu_launcher(pod, self.guide_dir, self.container_name)
        return pod

    def build_restore_pod(self, *, snapshot_name, **kwargs):
        pod = self._build("restore/1-gpu.yaml", **kwargs)
        pod["metadata"].setdefault("annotations", {})["nvidia.com/restore-from"] = (
            snapshot_name
        )
        return pod
