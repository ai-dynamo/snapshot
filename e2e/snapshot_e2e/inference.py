# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Inference requests against a framework guide program, from inside its pod.

The guide programs expose `POST /generate` with `{"prompt": ...}` on port 8000
and answer `{"text": ...}`. A server without a guide program, such as Triton,
answers the KServe v2 HTTP API on the same port instead. There is no Service
in front of either, so the request is issued from inside the pod through exec.
Python's standard library is used rather than curl because every framework
runtime image ships Python and none is guaranteed to ship curl.
"""

from __future__ import annotations

import json
import math
import shlex
import unicodedata
from dataclasses import dataclass

from snapshot_e2e import k8s
from snapshot_e2e.frameworks import API_PORT
from snapshot_e2e.frameworks import REQUEST_TIMEOUT_SECONDS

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


def verify_chat_answers(namespace: str, pod: str, prompts: dict[str, str]) -> dict[str, str]:
    """Check whole answers, allowing case, whitespace and surrounding punctuation."""
    answers = {}
    for name, (_, expected) in _CHAT_CHECKS.items():
        answer = request_generate(namespace, pod, prompts[name])
        normalized = unicodedata.normalize("NFKC", answer).casefold().strip(" \t\r\n.!?\"'")
        normalized = "".join(normalized.split())
        if normalized not in expected:
            raise AssertionError(f"{name}: expected {sorted(expected)!r}, got {answer!r}")
        answers[name] = answer
    return answers


_CLIENT = """
import json, sys, urllib.request
payload = json.dumps({"prompt": sys.argv[1]}).encode()
request = urllib.request.Request(
    sys.argv[2],
    data=payload,
    headers={"Content-Type": "application/json"},
    method="POST",
)
with urllib.request.urlopen(request, timeout=float(sys.argv[3])) as response:
    body = response.read().decode()
print("__snapshot_e2e_generate__" + body)
"""

_MARKER = "__snapshot_e2e_generate__"


def request_generate(
    namespace: str,
    pod: str,
    prompt: str,
    *,
    timeout: int = REQUEST_TIMEOUT_SECONDS,
    port: int = API_PORT,
    container: str | None = None,
) -> str:
    """POSTs the prompt to the program's /generate and returns the generated text.

    Raises AssertionError if the endpoint does not answer with non-empty text;
    the raw exec output is included so a framework error is visible verbatim.
    """
    url = f"http://127.0.0.1:{port}/generate"
    command = (
        f"python3 -c {shlex.quote(_CLIENT)} {shlex.quote(prompt)} "
        f"{shlex.quote(url)} {timeout}"
    )
    output = k8s.exec_command(namespace, pod, command, container=container)
    marker_at = output.rfind(_MARKER)
    if marker_at < 0:
        raise AssertionError(
            f"/generate on {namespace}/{pod} produced no response; exec output:\n{output}"
        )
    body = output[marker_at + len(_MARKER):].strip()
    try:
        text = json.loads(body)["text"]
    except (ValueError, KeyError, TypeError) as exc:
        raise AssertionError(
            f"/generate on {namespace}/{pod} returned malformed body {body!r}: {exc}"
        ) from exc
    if not isinstance(text, str) or not text.strip():
        raise AssertionError(f"/generate on {namespace}/{pod} returned empty text: {body!r}")
    return text


_KSERVE_CLIENT = """
import json, sys, urllib.request
base, model, timeout = sys.argv[1], sys.argv[2], float(sys.argv[3])

def call(path, body=None):
    request = urllib.request.Request(
        base + path,
        data=None if body is None else json.dumps(body).encode(),
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return json.loads(response.read())

def successes():
    stats = call(f"/v2/models/{model}/stats")["model_stats"]
    return sum(item["inference_stats"]["success"]["count"] for item in stats)

inputs = []
for tensor in call(f"/v2/models/{model}")["inputs"]:
    shape = [1 if dim < 0 else dim for dim in tensor["shape"]]
    size = 1
    for dim in shape:
        size *= dim
    data = [(index % 251) / 251 for index in range(size)]
    inputs.append({"name": tensor["name"], "shape": shape, "datatype": tensor["datatype"], "data": data})
before = successes()
outputs = call(f"/v2/models/{model}/infer", {"inputs": inputs})["outputs"]
result = {
    "before": before,
    "after": successes(),
    "outputs": {output["name"]: output["data"] for output in outputs},
}
print("__snapshot_e2e_kserve__" + json.dumps(result))
"""

_KSERVE_MARKER = "__snapshot_e2e_kserve__"


@dataclass(frozen=True)
class KServeInference:
    # The server's successful inference count for the model around the request.
    successes_before: int
    successes_after: int
    outputs: dict[str, list[float]]


def kserve_infer(
    namespace: str,
    pod: str,
    model: str,
    *,
    timeout: int = REQUEST_TIMEOUT_SECONDS,
    port: int = API_PORT,
) -> KServeInference:
    """Sends one fixed input to a KServe v2 model and reads its success count.

    The input is built from the model's own metadata, so the same request
    before the checkpoint and after the restore must give the same output.
    """
    command = (
        f"timeout {timeout + 30}s python3 -c {shlex.quote(_KSERVE_CLIENT)} "
        f"{shlex.quote(f'http://127.0.0.1:{port}')} {shlex.quote(model)} {timeout}"
    )
    output = k8s.exec_command(namespace, pod, command)
    marker_at = output.rfind(_KSERVE_MARKER)
    if marker_at < 0:
        raise AssertionError(
            f"KServe v2 inference on {namespace}/{pod} produced no response; exec output:\n{output}"
        )
    body = json.loads(output[marker_at + len(_KSERVE_MARKER):].splitlines()[0])
    result = KServeInference(
        successes_before=body["before"],
        successes_after=body["after"],
        outputs=body["outputs"],
    )
    if result.successes_after != result.successes_before + 1:
        raise AssertionError(
            f"{model} on {namespace}/{pod} counted {result.successes_before} successful "
            f"inferences before the request and {result.successes_after} after it"
        )
    if not result.outputs or not all(result.outputs.values()):
        raise AssertionError(f"{model} on {namespace}/{pod} returned no output: {body!r}")
    return result


def assert_same_outputs(
    expected: dict[str, list[float]],
    actual: dict[str, list[float]],
    *,
    tolerance: float = 1e-3,
) -> None:
    if expected.keys() != actual.keys():
        raise AssertionError(f"outputs {sorted(actual)} differ from {sorted(expected)}")
    for name, values in expected.items():
        if len(actual[name]) != len(values):
            raise AssertionError(
                f"output {name} has {len(actual[name])} values, expected {len(values)}"
            )
        mismatches = [
            index
            for index, (want, got) in enumerate(zip(values, actual[name]))
            if not math.isclose(want, got, rel_tol=tolerance, abs_tol=tolerance)
        ]
        if mismatches:
            index = mismatches[0]
            raise AssertionError(
                f"output {name} differs in {len(mismatches)} of {len(values)} values; "
                f"first at {index}: expected {values[index]}, got {actual[name][index]}"
            )
