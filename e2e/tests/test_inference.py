# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""A correct prefix must not hide corrupt generated output, and a restored
KServe v2 server must answer like the source did."""

import json
import subprocess
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from snapshot_e2e import inference


def test_semantic_answers_accept_valid_output(monkeypatch: pytest.MonkeyPatch) -> None:
    answers = {"capital": "Berlin.", "arithmetic": "2 + 2 = 4", "translation": "Bonjour!"}
    monkeypatch.setattr(inference, "request_generate", lambda namespace, pod, prompt: answers[prompt])
    assert inference.verify_chat_answers("ns", "pod", {key: key for key in answers}) == answers


@pytest.mark.parametrize("answer", ["Not Berlin", "Berlin own’/ 4,,Vietism T-fire/ --in"])
def test_semantic_answers_reject_incorrect_or_corrupt_output(
    monkeypatch: pytest.MonkeyPatch, answer: str,
) -> None:
    answers = {"capital": answer, "arithmetic": "4", "translation": "Bonjour"}
    monkeypatch.setattr(inference, "request_generate", lambda namespace, pod, prompt: answers[prompt])
    with pytest.raises(AssertionError, match="capital: expected"):
        inference.verify_chat_answers("ns", "pod", {key: key for key in answers})


class _KServeStub(BaseHTTPRequestHandler):
    successes = 4
    requests: list[dict] = []

    def _reply(self, body: dict) -> None:
        payload = json.dumps(body).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def do_GET(self) -> None:  # noqa: N802 - http.server's handler name
        if self.path == "/v2/models/densenet_onnx":
            self._reply({"inputs": [{"name": "data_0", "datatype": "FP32", "shape": [-1, 3, 2, 2]}]})
        elif self.path == "/v2/models/densenet_onnx/stats":
            self._reply({"model_stats": [{"inference_stats": {"success": {"count": self.successes}}}]})
        else:
            self.send_error(404)

    def do_POST(self) -> None:  # noqa: N802 - http.server's handler name
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        type(self).requests.append(body)
        type(self).successes += 1
        total = sum(body["inputs"][0]["data"])
        self._reply({"outputs": [{"name": "fc6_1", "data": [total, -total]}]})

    def log_message(self, *args: object) -> None:
        pass


def test_kserve_client_sends_the_model_input_and_reads_the_success_count(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    server = ThreadingHTTPServer(("127.0.0.1", 0), _KServeStub)
    threading.Thread(target=server.serve_forever, daemon=True).start()

    def exec_command(namespace: str, pod: str, command: str) -> str:
        assert command.startswith("timeout ")
        script = inference._KSERVE_CLIENT
        base = f"http://127.0.0.1:{server.server_address[1]}"
        return subprocess.run(
            [sys.executable, "-c", script, base, "densenet_onnx", "5"],
            capture_output=True, check=True, text=True,
        ).stdout

    monkeypatch.setattr(inference.k8s, "exec_command", exec_command)
    try:
        result = inference.kserve_infer("ns", "pod", "densenet_onnx")
    finally:
        server.shutdown()

    sent = _KServeStub.requests[-1]["inputs"][0]
    assert (sent["name"], sent["datatype"], sent["shape"]) == ("data_0", "FP32", [1, 3, 2, 2])
    assert len(sent["data"]) == 12
    assert (result.successes_before, result.successes_after) == (4, 5)
    assert result.outputs == {"fc6_1": [sum(sent["data"]), -sum(sent["data"])]}


def test_kserve_infer_rejects_a_request_the_server_did_not_count(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    body = {"before": 3, "after": 3, "outputs": {"fc6_1": [1.0]}}
    monkeypatch.setattr(
        inference.k8s,
        "exec_command",
        lambda namespace, pod, command: "profile noise\n__snapshot_e2e_kserve__" + json.dumps(body),
    )
    with pytest.raises(AssertionError, match="counted 3 successful inferences before"):
        inference.kserve_infer("ns", "pod", "densenet_onnx")


def test_same_outputs_allow_float_noise_only() -> None:
    inference.assert_same_outputs({"fc6_1": [10.0, -2.5]}, {"fc6_1": [10.0001, -2.5]})
    with pytest.raises(AssertionError, match="differs in 1 of 2 values; first at 1"):
        inference.assert_same_outputs({"fc6_1": [10.0, -2.5]}, {"fc6_1": [10.0, 2.5]})
    with pytest.raises(AssertionError, match="has 1 values, expected 2"):
        inference.assert_same_outputs({"fc6_1": [10.0, -2.5]}, {"fc6_1": [10.0]})
