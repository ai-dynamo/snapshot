# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Inference requests against a framework guide's server, from inside its pod.

The guide programs expose `POST /generate` with `{"prompt": ...}` on port 8000
and answer `{"text": ...}`. A stock server exposes the OpenAI-compatible
`POST /v1/completions` there instead; a stock Triton answers the KServe v2 API
on the same port. There is no Service in front of them, so the request is
issued from inside the pod through exec. Python's standard library is used
rather than curl because every framework runtime image ships Python and none
is guaranteed to ship curl.
"""

from __future__ import annotations

import json
import shlex
import unicodedata
from collections.abc import Callable
from pathlib import Path
from typing import Any

from snapshot_e2e import k8s
from snapshot_e2e import kserve_client
from snapshot_e2e.frameworks import API_PORT
from snapshot_e2e.frameworks import CONTAINER
from snapshot_e2e.frameworks import REQUEST_TIMEOUT_SECONDS
from snapshot_e2e.frameworks import InferenceAPI

# Short answers fit the guide APIs' existing generation limits.
_CHAT_CHECKS = {
    "capital": ("What is the capital of Germany? Reply with the city name only.", {"berlin"}),
    "arithmetic": ("What is 2 + 2? Reply with the number only.", {"4", "four", "2+2=4"}),
    "translation": ("Translate hello into French. Reply with the translation only.", {"bonjour"}),
}

_CHAT_PROMPTS = """
import json, sys
from pathlib import Path
from huggingface_hub import hf_hub_download
from transformers import AutoTokenizer, PreTrainedTokenizerFast

model = sys.argv[2]
revision = sys.argv[3] or None
path = model
if not Path(path).is_dir():
    # The lexical parent preserves the snapshot directory for cached symlinks.
    path = str(Path(hf_hub_download(
        repo_id=model, filename="config.json", revision=revision, local_files_only=True,
    )).parent)
config = json.loads((Path(path) / "config.json").read_text())
# rc24's AutoConfig rejects GLM's layer types while its fast tokenizer works.
tokenizer_type = PreTrainedTokenizerFast if config.get("model_type") == "glm_moe_dsa" else AutoTokenizer
tokenizer = tokenizer_type.from_pretrained(path, local_files_only=True, trust_remote_code=False)
prompts = {}
for name, question in json.loads(sys.argv[1]).items():
    messages = [{"role": "user", "content": question}]
    kwargs = {"add_generation_prompt": True, "enable_thinking": False}
    if config.get("model_type") == "glm_moe_dsa":
        # This pinned template ignores enable_thinking. Render an empty assistant
        # turn so the template itself closes reasoning within the short token budget.
        messages.append({"role": "assistant", "content": "", "reasoning_content": ""})
        kwargs["add_generation_prompt"] = False
    prompts[name] = tokenizer.apply_chat_template(messages, tokenize=False, **kwargs)
print("__snapshot_e2e_chat_prompts__" + json.dumps(prompts))
"""


def chat_prompts(namespace: str, pod: str, model: str, revision: str | None) -> dict[str, str]:
    """Render the source model's cached template before its rootfs is captured."""
    questions = {name: question for name, (question, _) in _CHAT_CHECKS.items()}
    command = (
        f"timeout 60s python3 -c {shlex.quote(_CHAT_PROMPTS)} "
        f"{shlex.quote(json.dumps(questions))} {shlex.quote(model)} {shlex.quote(revision or '')}"
    )
    output = k8s.exec_command(namespace, pod, command)
    marker = "__snapshot_e2e_chat_prompts__"
    if marker not in output:
        raise AssertionError(f"could not render source chat prompts: {output}")
    prompts = json.loads(output.rsplit(marker, 1)[1])
    if prompts.keys() != _CHAT_CHECKS.keys() or not all(
        isinstance(prompt, str) and prompt.strip() for prompt in prompts.values()
    ):
        raise AssertionError(f"invalid source chat prompts: {prompts!r}")
    return prompts


def verify_chat_answers(
    namespace: str,
    pod: str,
    prompts: dict[str, str],
    *,
    api: InferenceAPI = InferenceAPI.GENERATE,
    model: str | None = None,
) -> dict[str, str]:
    """Check whole answers, allowing case, whitespace and surrounding punctuation.

    `api` is the FrameworkSpec's inference_api; OPENAI needs the served model.
    """
    answers = {}
    for name, (_, expected) in _CHAT_CHECKS.items():
        if api is InferenceAPI.OPENAI:
            answer = request_completion(namespace, pod, prompts[name], model=model)
        else:
            answer = request_generate(namespace, pod, prompts[name])
        normalized = unicodedata.normalize("NFKC", answer).casefold().strip(" \t\r\n.!?\"'")
        normalized = "".join(normalized.split())
        if normalized not in expected:
            raise AssertionError(f"{name}: expected {sorted(expected)!r}, got {answer!r}")
        answers[name] = answer
    return answers


_CLIENT = """
import sys, urllib.request
request = urllib.request.Request(
    sys.argv[2],
    data=sys.argv[1].encode(),
    headers={"Content-Type": "application/json"},
    method="POST",
)
with urllib.request.urlopen(request, timeout=float(sys.argv[3])) as response:
    body = response.read().decode()
print("__snapshot_e2e_generate__" + body)
"""

_MARKER = "__snapshot_e2e_generate__"

# The largest generation limit of the guide programs' /generate.
_MAX_TOKENS = 16


def _post_json(
    namespace: str,
    pod: str,
    path: str,
    payload: dict[str, Any],
    *,
    timeout: int,
    port: int,
    container: str | None,
) -> Any:
    """POSTs the payload from inside the pod and returns the parsed JSON answer.

    Raises AssertionError if the endpoint does not answer with JSON; the raw
    exec output is included so a framework error is visible verbatim.
    """
    url = f"http://127.0.0.1:{port}{path}"
    command = (
        f"python3 -c {shlex.quote(_CLIENT)} {shlex.quote(json.dumps(payload))} "
        f"{shlex.quote(url)} {timeout}"
    )
    output = k8s.exec_command(namespace, pod, command, container=container)
    marker_at = output.rfind(_MARKER)
    if marker_at < 0:
        raise AssertionError(
            f"{path} on {namespace}/{pod} produced no response; exec output:\n{output}"
        )
    body = output[marker_at + len(_MARKER):].strip()
    try:
        return json.loads(body)
    except ValueError as exc:
        raise AssertionError(
            f"{path} on {namespace}/{pod} returned malformed body {body!r}: {exc}"
        ) from exc


def _generated_text(
    namespace: str, pod: str, path: str, answer: Any, read: Callable[[Any], Any]
) -> str:
    try:
        text = read(answer)
    except (KeyError, IndexError, TypeError) as exc:
        raise AssertionError(
            f"{path} on {namespace}/{pod} returned malformed body {answer!r}: {exc}"
        ) from exc
    if not isinstance(text, str) or not text.strip():
        raise AssertionError(f"{path} on {namespace}/{pod} returned empty text: {answer!r}")
    return text


def request_generate(
    namespace: str,
    pod: str,
    prompt: str,
    *,
    timeout: int = REQUEST_TIMEOUT_SECONDS,
    port: int = API_PORT,
    container: str | None = None,
) -> str:
    """POSTs the prompt to the program's /generate and returns the generated text."""
    answer = _post_json(
        namespace, pod, "/generate", {"prompt": prompt},
        timeout=timeout, port=port, container=container,
    )
    return _generated_text(namespace, pod, "/generate", answer, lambda body: body["text"])


def request_completion(
    namespace: str,
    pod: str,
    prompt: str,
    *,
    model: str | None,
    timeout: int = REQUEST_TIMEOUT_SECONDS,
    port: int = API_PORT,
    container: str = CONTAINER,
) -> str:
    """POSTs the prompt to a stock server's /v1/completions and returns the text."""
    payload = {"model": model, "prompt": prompt, "max_tokens": _MAX_TOKENS, "temperature": 0}
    answer = _post_json(
        namespace, pod, "/v1/completions", payload,
        timeout=timeout, port=port, container=container,
    )
    return _generated_text(
        namespace, pod, "/v1/completions", answer, lambda body: body["choices"][0]["text"]
    )


def kserve_infer(
    namespace: str,
    pod: str,
    model: str,
    *,
    timeout: int = REQUEST_TIMEOUT_SECONDS,
    port: int = API_PORT,
) -> dict[str, list[float]]:
    """Outputs of one fixed KServe v2 inference, built from the model's metadata."""
    script = Path(kserve_client.__file__).read_text()
    command = (
        f"python3 -c {shlex.quote(script)} "
        f"{shlex.quote(f'http://127.0.0.1:{port}')} {shlex.quote(model)} {timeout}"
    )
    output = k8s.exec_command(namespace, pod, command)
    marker_at = output.rfind(kserve_client.MARKER)
    if marker_at < 0:
        raise AssertionError(
            f"KServe v2 inference on {namespace}/{pod} produced no response; exec output:\n{output}"
        )
    outputs = json.loads(output[marker_at + len(kserve_client.MARKER):].strip())
    if not outputs or not all(outputs.values()):
        raise AssertionError(f"{model} on {namespace}/{pod} returned no output: {outputs!r}")
    return outputs
