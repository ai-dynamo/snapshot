# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Guide request handlers serve cold benchmarks and close before checkpointing."""

import ast
import asyncio
import io
import json
from http.server import BaseHTTPRequestHandler
from pathlib import Path
from types import SimpleNamespace as NS

import pytest

ROOT = Path(__file__).resolve().parents[2]


def serve_function(framework, namespace):
    path = ROOT / "docs/using-snapshot" / framework / "app.py"
    tree = ast.parse(path.read_text())
    function = next(
        node
        for node in tree.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        and node.name == "serve_api"
    )
    module = ast.Module(
        body=[
            ast.ImportFrom(
                module="__future__", names=[ast.alias(name="annotations")], level=0
            ),
            function,
        ],
        type_ignores=[],
    )
    exec(compile(ast.fix_missing_locations(module), str(path), "exec"), namespace)
    return namespace["serve_api"]


@pytest.mark.parametrize("framework", ["sglang", "tensorrt-llm"])
@pytest.mark.parametrize("scenario", ["restore", "disconnect", "error", "timeout"])
def test_sync_server_closes_cold_listener_before_return(tmp_path, framework, scenario):
    events, servers = [], []
    clock = NS(now=0.0)
    cold = scenario != "restore"

    class Server:
        def __init__(self, address, handler):
            self.handler = handler
            self.closed = False
            self.connections = 0
            servers.append(self)

        def handle_request(self):
            self.connections += 1
            assert self.connections <= (2 if cold else 1)
            if scenario == "timeout":
                clock.now += self.timeout
                return
            if scenario == "disconnect" and self.connections == 1:
                return
            request = self.handler.__new__(self.handler)
            request.path = "/generate"
            body = json.dumps(dict(prompt="capital?")).encode()
            request.headers = {"Content-Length": str(len(body))}
            request.rfile, request.wfile = io.BytesIO(body), io.BytesIO()
            request.send_response = lambda code: events.append(code)
            request.send_error = lambda code, *_: events.append(code)
            request.send_header = lambda *args: None
            request.end_headers = lambda: None
            request.do_POST()
            if events[-1] == 200:
                assert json.loads(request.wfile.getvalue())["text"] == "Paris"

        def serve_forever(self):
            self.handle_request()

        def server_close(self):
            self.closed = True

    def generate(engine, prompt):
        if scenario == "error" and servers[0].connections == 1:
            raise RuntimeError("Generation failed")
        return ["Paris"] if framework == "tensorrt-llm" else "Paris"

    serve = serve_function(
        framework,
        dict(
            HTTPServer=Server,
            BaseHTTPRequestHandler=BaseHTTPRequestHandler,
            CONTROL_DIR=tmp_path,
            json=json,
            generate_text=generate,
            benchmark_token="fake-state-token",
            mark=events.append,
            time=NS(monotonic=lambda: clock.now),
        ),
    )
    if scenario == "timeout":
        with pytest.raises(TimeoutError, match="cold listener"):
            serve(object(), "warmup", cold_timeout=2)
        assert events == ["application_ready"]
        assert clock.now == 2
    else:
        serve(object(), "warmup", cold_timeout=2 if cold else None)
        assert events == (
            ["application_ready", 500, 200] if scenario == "error"
            else ["application_ready", 200]
        )
    assert servers[0].closed == cold
    assert servers[0].connections == (2 if scenario in {"disconnect", "error"} else 1)
    assert bool(list(tmp_path.glob("*-restore-ready"))) == (not cold)


@pytest.mark.parametrize("client_delay", [0, .11, None])
def test_async_cold_server_awaits_shutdown(tmp_path, client_delay):
    events = []

    class App:
        def post(self, route):
            def install(handler):
                self.handler = handler
                return handler

            return install

    class Server:
        def __init__(self, app):
            self.app, self.started, self.should_exit = app, False, False

        async def serve(self):
            self.started = True
            if client_delay is None:
                await asyncio.Event().wait()
            # Exercise requests before and after the startup polling loop.
            await asyncio.sleep(client_delay)
            answer = await self.app.handler(NS(prompt="capital?"))
            assert answer["text"] == "Paris"
            assert self.should_exit
            events.append("shutdown")

    async def generate(*args):
        return "Paris"

    serve = serve_function(
        "vllm",
        dict(
            FastAPI=App,
            uvicorn=NS(Server=Server, Config=lambda app, **kwargs: app),
            asyncio=asyncio,
            CONTROL_DIR=tmp_path,
            generate_text=generate,
            benchmark_token="fake-state-token",
            uuid4=lambda: NS(hex="request"),
            mark=events.append,
        ),
    )
    if client_delay is None:
        with pytest.raises(TimeoutError, match="cold listener"):
            asyncio.run(serve(object(), "warmup", cold_timeout=0.01))
        assert events == ["application_ready"]
    else:
        asyncio.run(serve(object(), "warmup", cold_timeout=2))
        assert events == ["application_ready", "shutdown"]
    assert not list(tmp_path.glob("*-restore-ready"))
