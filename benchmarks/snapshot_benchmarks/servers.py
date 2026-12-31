# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Stock inference servers that `compare` starts, without the guide's app.py.

The checkpoint flags and routes below come from the stock vLLM e2e pull
request (#1560) and need vLLM 0.35.0 or later. Keep them here only, so a
change on the vLLM side is a change in one place.
"""

from __future__ import annotations

import json
from dataclasses import dataclass

from snapshot_benchmarks.engines import ModelSpec
from snapshot_benchmarks.engines.vllm import VLLMEngine
from snapshot_benchmarks.modelexpress import LOAD_FORMAT

CHECK_PROMPT = "The capital city of France is"
CHECK_EXPECTED = "paris"


@dataclass(frozen=True)
class StockServer:
    name: str
    container_name: str
    port: int
    port_name: str
    health_path: str
    checkpoint_status_path: str
    post_restore_path: str
    version_probe_command: str

    def cold_start_command(self, model: ModelSpec) -> list[str]:
        if model.ep not in (1, model.tp):
            raise ValueError("vLLM expert parallelism must be 1 or TP")
        command = [
            "vllm",
            "serve",
            model.hf_id_or_path,
            "--port",
            str(self.port),
            "--tensor-parallel-size",
            str(model.tp),
        ]
        if model.ep > 1:
            command.append("--enable-expert-parallel")
        for key, value in model.engine_args.items():
            flag = "--" + key.replace("_", "-")
            if value is True:
                command.append(flag)
            elif value is False or value is None:
                continue
            elif isinstance(value, (list, dict)):
                command += [flag, json.dumps(value)]
            else:
                command += [flag, str(value)]
        return command

    def source_command(self, model: ModelSpec) -> list[str]:
        return self.cold_start_command(model) + [
            "--enable-sleep-mode",
            "--checkpoint-prepare-on-startup",
        ]

    def replica_load_command(self, model: ModelSpec) -> list[str]:
        """A cold start that copies the weights from a running replica, or
        reads the model files when there is none."""
        if "load_format" in model.engine_args:
            raise ValueError("engine-args must not set load_format for this option")
        return self.cold_start_command(model) + ["--load-format", LOAD_FORMAT]

    def completion_request(self, model: ModelSpec) -> tuple[str, dict]:
        return "/v1/completions", {
            "model": model.hf_id_or_path,
            "prompt": CHECK_PROMPT,
            "max_tokens": 16,
            "temperature": 0,
        }

    def answer_text(self, response: dict) -> str:
        return response["choices"][0]["text"]

    def snapshot_containers(self) -> list[dict] | None:
        """The `PodSnapshot` `spec.containers` value for this server."""
        return [
            {
                "name": self.container_name,
                "checkpointReadinessProbe": {
                    "httpGet": {
                        "path": self.checkpoint_status_path,
                        "port": self.port_name,
                    }
                },
                "lifecycle": {
                    "postRestore": {
                        "httpPost": {
                            "path": self.post_restore_path,
                            "port": self.port_name,
                        },
                        "timeoutSeconds": 60,
                    }
                },
            }
        ]


@dataclass(frozen=True)
class NoWeightsServer(StockServer):
    """The app.py of the vLLM ModelExpress guide. It releases the weights before
    the checkpoint and reloads them after the restore. The stock server has no
    option for that yet (vllm-project/vllm#72699). When it has one, use it here
    and delete this class."""

    app_path: str = "/snapshot-app/app.py"

    def source_command(self, model: ModelSpec) -> list[str]:
        if model.ep not in (1, model.tp):
            raise ValueError("vLLM expert parallelism must be 1 or TP")
        if "load_format" in model.engine_args:
            raise ValueError("engine-args must not set load_format for this option")
        arguments = {
            "model": model.hf_id_or_path,
            # app.py has small defaults of its own. None selects the vLLM
            # defaults. vLLM can still choose another batch size here than for
            # `vllm serve`, because app.py does not start the vLLM API server.
            "max_model_len": None,
            "gpu_memory_utilization": None,
            **model.engine_args,
            "tensor_parallel_size": model.tp,
            "load_format": LOAD_FORMAT,
        }
        if model.ep > 1:
            arguments["enable_expert_parallel"] = True
        return ["python3", self.app_path, json.dumps(arguments)]

    def completion_request(self, model: ModelSpec) -> tuple[str, dict]:
        return "/generate", {"prompt": CHECK_PROMPT}

    def answer_text(self, response: dict) -> str:
        return response["text"]

    def snapshot_containers(self) -> None:
        """app.py uses the sentinel files, not HTTP hooks."""
        return None


SERVERS: dict[str, StockServer] = {
    "vllm": StockServer(
        name="vllm",
        container_name="main",
        port=8000,
        port_name="api",
        health_path="/health",
        checkpoint_status_path="/checkpoint/status",
        post_restore_path="/checkpoint/restore",
        version_probe_command=VLLMEngine.version_probe_command,
    ),
}

# The same engines, checkpointed without their weights.
NO_WEIGHTS_SERVERS: dict[str, NoWeightsServer] = {
    name: NoWeightsServer(**vars(server)) for name, server in SERVERS.items()
}
