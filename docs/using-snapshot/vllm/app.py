# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

from contextlib import nullcontext

# The benchmark wrapper supplies these hooks. Normal guide runs need no helper files.
phase = globals().get("benchmark_phase", lambda _: nullcontext())
mark = globals().get("benchmark_mark", lambda _: None)
benchmark_token = globals().get("benchmark_token")

import asyncio
import os
import sys
import json
import traceback
from pathlib import Path
from uuid import uuid4

# This script calls AsyncLLM directly rather than vLLM's CLI wrapper, which
# sets this automatically when unset. Without it, worker startup defaults to
# fork (or switches to spawn only if vLLM detects CUDA already initialized),
# which is unreliable across checkpoint/restore.
os.environ.setdefault("VLLM_WORKER_MULTIPROC_METHOD", "spawn")

import uvicorn
from fastapi import BackgroundTasks, FastAPI
from pydantic import BaseModel, Field
from vllm import SamplingParams
from vllm.engine.arg_utils import AsyncEngineArgs
from vllm.usage.usage_lib import UsageContext
from vllm.v1.engine.async_llm import AsyncLLM

CONTROL_DIR = Path(os.environ.get("SNAPSHOT_CONTROL_DIR", "/snapshot-control"))
READY_FOR_SNAPSHOT = Path("/tmp/snapshot-status/ready-for-snapshot")
RESTORE_COMPLETE = Path("/tmp/snapshot-status/restore-complete")
RESTORE_READY = Path("/tmp/vllm-restore-ready")
# Small single-GPU sizing so the example fits alongside other GPU tenants and
# keeps the checkpoint artifact small. Override through the Pod template.
MAX_MODEL_LEN = int(os.environ.get("VLLM_MAX_MODEL_LEN", "2048"))
GPU_MEMORY_UTILIZATION = float(os.environ.get("VLLM_GPU_MEMORY_UTILIZATION", "0.30"))
TRUST_REMOTE_CODE = False


class GenerateRequest(BaseModel):
    prompt: str = Field(min_length=1)


async def generate_text(
    engine: AsyncLLM,
    prompt: str,
    request_id: str,
) -> str:
    with phase("generation"):
        result = None
        async for output in engine.generate(
            prompt,
            SamplingParams(temperature=0.0, max_tokens=8),
            request_id,
        ):
            result = output
        if result is None or not result.outputs:
            raise RuntimeError("vLLM produced no output")
        text = result.outputs[0].text.strip()
        if not text:
            raise RuntimeError("vLLM produced empty output")
        return text


async def serve_api(
    engine: AsyncLLM, restored_text: str, *, cold_timeout: float | None = None
) -> None:
    app = FastAPI()
    response_sent = (
        asyncio.get_running_loop().create_future() if cold_timeout is not None else None
    )
    api_ready = False

    def record_ready() -> None:
        nonlocal api_ready
        if not api_ready:
            mark("application_ready")
            api_ready = True

    async def finish_cold_response() -> None:
        if response_sent is not None and not response_sent.done():
            response_sent.set_result(None)
            server.should_exit = True

    @app.post("/generate")
    async def generate(
        request: GenerateRequest, background_tasks: BackgroundTasks
    ) -> dict[str, str]:
        # A request can arrive before the startup polling loop observes the
        # listener. Record readiness before this first response in either case.
        record_ready()
        text = await generate_text(
            engine,
            request.prompt,
            f"request-{uuid4().hex}",
        )
        if response_sent is not None:
            background_tasks.add_task(finish_cold_response)
        return {
            "text": text,
            **({"checkpoint_token": benchmark_token} if benchmark_token else {}),
        }

    server = uvicorn.Server(
        uvicorn.Config(
            app,
            host="0.0.0.0",
            port=8000,
        )
    )
    server_task = asyncio.create_task(server.serve())
    while not server.started:
        if server_task.done():
            await server_task
            raise RuntimeError("API stopped before startup")
        await asyncio.sleep(0.1)

    record_ready()
    if response_sent is not None:
        try:
            done, _ = await asyncio.wait(
                (response_sent, server_task),
                timeout=cold_timeout,
                return_when=asyncio.FIRST_COMPLETED,
            )
            if response_sent not in done:
                if server_task in done:
                    await server_task
                    raise RuntimeError(
                        "The cold listener stopped before sending a response"
                    )
                raise TimeoutError("The cold listener did not send a successful response")

            # Let the server close its sockets before checkpointing.
            try:
                await asyncio.wait_for(server_task, timeout=10)
            except TimeoutError as error:
                raise RuntimeError(
                    "The cold listener did not shut down after responding"
                ) from error
        finally:
            response_sent.cancel()
            if not server_task.done():
                server_task.cancel()
                await asyncio.gather(server_task, return_exceptions=True)
        return

    RESTORE_READY.write_text(
        restored_text + "\n",
        encoding="utf-8",
    )
    print("vLLM API listening on port 8000", flush=True)
    await server_task


async def main() -> None:
    READY_FOR_SNAPSHOT.unlink(missing_ok=True)

    engine_args = {
        "max_model_len": MAX_MODEL_LEN,
        "gpu_memory_utilization": GPU_MEMORY_UTILIZATION,
        "trust_remote_code": TRUST_REMOTE_CODE,
        # JSON keys are AsyncEngineArgs API keyword arguments, not CLI flags.
        **json.loads(sys.argv[1]),
        # Capture releases KV through sleep mode.
        "enable_sleep_mode": True,
    }
    mark("engine_init_begin")
    engine = AsyncLLM.from_engine_args(
        AsyncEngineArgs(**engine_args),
        usage_context=UsageContext.LLM_CLASS,
    )
    mark("engine_init_end")

    text = await generate_text(
        engine,
        "The capital city of Germany is" if globals().get("benchmark_first_response", False) else "Reply with one word: ready",
        "snapshot-preflight",
    )
    print(f"vLLM pre-checkpoint output={text!r}", flush=True)
    mark("first_inference_complete")
    # Close the cold listener before the semantic checks and checkpoint.
    if globals().get("benchmark_first_response", False):
        await serve_api(
            engine, "", cold_timeout=globals()["benchmark_first_response_timeout"]
        )

    if benchmark_token:
        for prompt, expected in [
            ("The capital city of France is", "paris"),
            ("The capital city of Germany is", "berlin"),
            ("The capital city of Japan is", "tokyo"),
        ]:
            answer = await generate_text(engine, prompt, "precheck-" + expected)
            print(
                "CR_SEMANTIC_PRECHECK "
                + json.dumps(dict(expected=expected, answer=answer)),
                flush=True,
            )
            if expected not in answer.lower():
                raise RuntimeError("Source inference check failed: " + repr(answer))

    with phase("pause_generation"):
        await engine.pause_generation()
    with phase("release_kv_cache"):
        await engine.release_kv_cache_memory()
    READY_FOR_SNAPSHOT.parent.mkdir(parents=True, exist_ok=True)
    READY_FOR_SNAPSHOT.write_text(
        "ready\n",
        encoding="utf-8",
    )

    while True:
        if RESTORE_COMPLETE.exists():
            # The restore connects this process's output to the restore
            # container's log. Also record a failure in the control directory,
            # where tools can read it.
            try:
                progress = CONTROL_DIR.joinpath("vllm-restore-progress")
                with phase("wake"):
                    await engine.wake_up()
                progress.write_text("woken\n", encoding="utf-8")
                with phase("resume_generation"):
                    await engine.resume_generation()
                await engine.check_health()
                progress.write_text("generation-resumed\n", encoding="utf-8")
                text = await generate_text(
                    engine,
                    "The capital city of Germany is",
                    "snapshot-restore-check",
                )
                progress.write_text("generated\n", encoding="utf-8")
                print(f"vLLM restored output={text!r}", flush=True)
                await serve_api(engine, text)
            except Exception:
                CONTROL_DIR.joinpath("vllm-restore-error").write_text(
                    traceback.format_exc(),
                    encoding="utf-8",
                )
                raise
        await asyncio.sleep(1)


if __name__ == "__main__":
    asyncio.run(main())
    os._exit(0)
