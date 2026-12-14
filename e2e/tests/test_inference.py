# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""A correct prefix must not hide corrupt generated output."""

import pytest

from snapshot_e2e import frameworks
from snapshot_e2e import inference


def test_semantic_answers_accept_valid_output(monkeypatch: pytest.MonkeyPatch) -> None:
    answers = {"capital": "Berlin.", "arithmetic": "2 + 2 = 4", "translation": "Bonjour!"}
    monkeypatch.setattr(inference, "request_generate", lambda namespace, pod, prompt: answers[prompt])
    assert inference.verify_chat_answers("ns", "pod", {key: key for key in answers}) == answers


def test_semantic_answers_ask_a_stock_server_for_completions(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    answers = {"capital": "Berlin", "arithmetic": "4", "translation": "Bonjour"}
    models: list[str | None] = []

    def request_completion(namespace: str, pod: str, prompt: str, *, model: str | None) -> str:
        models.append(model)
        return answers[prompt]

    monkeypatch.setattr(inference, "request_completion", request_completion)
    monkeypatch.setattr(
        inference, "request_generate", lambda *args: pytest.fail("a stock server has no /generate")
    )
    prompts = {key: key for key in answers}
    assert inference.verify_chat_answers(
        "ns", "pod", prompts, api=frameworks.InferenceAPI.OPENAI, model="m"
    ) == answers
    assert models == ["m"] * len(answers)


def test_completion_reads_the_first_choice(monkeypatch: pytest.MonkeyPatch) -> None:
    commands: list[tuple[str, str | None]] = []

    def exec_command(namespace: str, pod: str, command: str, *, container: str | None) -> str:
        commands.append((command, container))
        return '__snapshot_e2e_generate__{"choices": [{"text": " Berlin"}]}'

    monkeypatch.setattr(inference.k8s, "exec_command", exec_command)
    assert inference.request_completion("ns", "pod", "prompt", model="m") == " Berlin"
    [(command, container)] = commands
    assert "/v1/completions" in command
    assert container == "main"


@pytest.mark.parametrize("answer", ["Not Berlin", "Berlin own’/ 4,,Vietism T-fire/ --in"])
def test_semantic_answers_reject_incorrect_or_corrupt_output(
    monkeypatch: pytest.MonkeyPatch, answer: str,
) -> None:
    answers = {"capital": answer, "arithmetic": "4", "translation": "Bonjour"}
    monkeypatch.setattr(inference, "request_generate", lambda namespace, pod, prompt: answers[prompt])
    with pytest.raises(AssertionError, match="capital: expected"):
        inference.verify_chat_answers("ns", "pod", {key: key for key in answers})
