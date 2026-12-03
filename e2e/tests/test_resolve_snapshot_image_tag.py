# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import importlib.util
import io
import json
import sys
from pathlib import Path
from types import ModuleType

import pytest


SCRIPT = Path(__file__).resolve().parents[2] / "hack" / "resolve-snapshot-image-tag.py"


@pytest.fixture
def resolver(monkeypatch: pytest.MonkeyPatch) -> ModuleType:
    spec = importlib.util.spec_from_file_location("resolve_snapshot_image_tag", SCRIPT)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    for name in ("GITHUB_OUTPUT", "GITHUB_ENV", "GITHUB_STEP_SUMMARY", "SNAPSHOT_E2E_SNAPSHOT_TAG", "GH_TOKEN"):
        monkeypatch.delenv(name, raising=False)
    return module


def publish(monkeypatch: pytest.MonkeyPatch, resolver: ModuleType, published: dict[str, set[str]]) -> None:
    monkeypatch.setattr(
        resolver,
        "package_has_tag",
        lambda package, tag, headers: tag in published.get(package, set()),
    )


def published_everywhere(*tags: str) -> dict[str, set[str]]:
    images = set(tags)
    return {
        "snapshot/operator": images,
        "snapshot/agent": images,
        "snapshot/pagebroker": images,
        "snapshot/snapshot": {tag.removeprefix("v") for tag in tags},
    }


def run_main(monkeypatch: pytest.MonkeyPatch, resolver: ModuleType, *argv: str) -> int:
    monkeypatch.setattr(sys, "argv", ["resolve-snapshot-image-tag.py", *argv])
    return resolver.main()


def test_release_tags_skips_drafts_and_prereleases(resolver: ModuleType, monkeypatch: pytest.MonkeyPatch) -> None:
    releases = [
        {"tag_name": "v0.3.0", "draft": True, "prerelease": False},
        {"tag_name": "v0.2.0", "draft": False, "prerelease": True},
        {"tag_name": "v0.1.0", "draft": False, "prerelease": False},
    ]
    urls = []

    def urlopen(request, timeout):
        urls.append(request.full_url)
        return io.BytesIO(json.dumps(releases).encode())

    monkeypatch.setattr(resolver.urllib.request, "urlopen", urlopen)

    assert resolver.release_tags({}) == ["v0.1.0"]
    assert urls == ["https://api.github.com/repos/ai-dynamo/snapshot/releases?per_page=100&page=1"]


def test_latest_minor_releases_takes_newest_patch_of_each_minor(resolver: ModuleType) -> None:
    tags = ["v0.3.0", "v0.1.0", "v0.3.2", "v0.2.1", "v0.3.1", "v0.2.0", "v0.10.0"]

    assert resolver.latest_minor_releases(tags, 3) == ["v0.10.0", "v0.3.2", "v0.2.1"]


def test_latest_minor_releases_ignores_non_release_tags(resolver: ModuleType) -> None:
    tags = ["v0.2.0-rc.1", "v0.0.0-g1a2b3c4d", "operator/v0.1.0", "v0.1.0"]

    assert resolver.latest_minor_releases(tags, 3) == ["v0.1.0"]


def test_latest_minor_releases_passes_over_an_unpublished_release(
    resolver: ModuleType, capsys: pytest.CaptureFixture[str]
) -> None:
    tags = ["v0.3.0", "v0.2.1", "v0.1.1", "v0.2.0", "v0.1.0"]
    unpublished = {"v0.2.1": ["snapshot/operator", "snapshot/snapshot"]}

    assert resolver.latest_minor_releases(tags, 3, lambda tag: unpublished.get(tag, [])) == [
        "v0.3.0",
        "v0.2.0",
        "v0.1.1",
    ]
    assert (
        "::warning title=Release v0.2.1 is not published::v0.2.1 is released but not published for: "
        "snapshot/operator, snapshot/snapshot."
    ) in capsys.readouterr().err


def test_latest_minor_releases_leaves_out_a_minor_with_nothing_published(resolver: ModuleType) -> None:
    tags = ["v0.3.0", "v0.2.1", "v0.2.0", "v0.1.0"]
    unpublished = {"v0.2.1": ["snapshot/agent"], "v0.2.0": ["snapshot/agent"]}

    assert resolver.latest_minor_releases(tags, 2, lambda tag: unpublished.get(tag, [])) == ["v0.3.0"]


@pytest.mark.parametrize(
    ("ref", "expected"),
    [
        ("v0.1.0", "v0.1.0"),
        ("v0.1.0-rc2", "v0.1.0-rc2"),
        ("v0.0.0-g1a2b3c4d", "v0.0.0-g1a2b3c4d"),
        ("1a2b3c4d", "v0.0.0-g1a2b3c4d"),
        ("1A2B3C4D5E6F", "v0.0.0-g1a2b3c4d"),
    ],
)
def test_from_ref_tag_accepts_version_tags_and_commit_hashes(resolver: ModuleType, ref: str, expected: str) -> None:
    assert resolver.from_ref_tag(ref) == expected


def test_from_ref_tag_expands_seven_character_hashes(resolver: ModuleType, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(resolver, "expand_commit", lambda prefix: prefix + "d" * 33)

    assert resolver.from_ref_tag("1a2b3c4") == "v0.0.0-g1a2b3c4d"


@pytest.mark.parametrize("ref", ["main", "0.1.0", "v0.1", "not-a-hash"])
def test_from_ref_tag_rejects_other_refs(resolver: ModuleType, ref: str) -> None:
    with pytest.raises(resolver.ResolveError):
        resolver.from_ref_tag(ref)


def test_resolve_from_drops_version_under_test_and_duplicates(resolver: ModuleType, monkeypatch: pytest.MonkeyPatch) -> None:
    publish(monkeypatch, resolver, published_everywhere("v0.1.0", "v0.0.0-g1a2b3c4d"))

    resolved = resolver.resolve_from(["v0.1.0", "v0.0.0-g1a2b3c4d", "v0.1.0"], "v0.0.0-g1a2b3c4d", {})

    assert resolved == [{"tag": "v0.1.0", "chart_version": "0.1.0"}]


def test_resolve_from_fails_when_only_version_under_test_remains(resolver: ModuleType, monkeypatch: pytest.MonkeyPatch) -> None:
    publish(monkeypatch, resolver, published_everywhere("v0.0.0-g1a2b3c4d"))

    with pytest.raises(resolver.ResolveError, match="no version left"):
        resolver.resolve_from(["v0.0.0-g1a2b3c4d"], "v0.0.0-g1a2b3c4d", {})


def test_resolve_from_names_every_missing_package(resolver: ModuleType, monkeypatch: pytest.MonkeyPatch) -> None:
    published = published_everywhere("v0.0.0-g1a2b3c4d")
    published["snapshot/agent"] = set()
    published["snapshot/snapshot"] = set()
    publish(monkeypatch, resolver, published)

    with pytest.raises(resolver.ResolveError) as exc:
        resolver.resolve_from(["v0.0.0-g1a2b3c4d"], "v0.0.0-g99999999", {})

    message = str(exc.value)
    assert "snapshot/agent, snapshot/snapshot" in message
    assert "main and release-branch commits" in message


def test_empty_from_uses_latest_release(
    resolver: ModuleType,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    output = tmp_path / "github_output"
    monkeypatch.setenv("GITHUB_OUTPUT", str(output))
    monkeypatch.setattr(resolver, "release_tags", lambda headers: ["v0.1.0", "v0.2.0", "v0.2.1"])
    publish(monkeypatch, resolver, published_everywhere("v0.2.1"))

    assert run_main(monkeypatch, resolver, "--from", "", "--to", "v0.0.0-g1a2b3c4d") == 0

    expected = [{"tag": "v0.2.1", "chart_version": "0.2.1"}]
    assert json.loads(capsys.readouterr().out) == expected
    assert output.read_text(encoding="utf-8") == f"upgrade_from={json.dumps(expected, separators=(',', ':'))}\n"


def test_pagebroker_is_not_required_to_upgrade_from(resolver: ModuleType, monkeypatch: pytest.MonkeyPatch) -> None:
    published = published_everywhere("v0.1.0")
    published["snapshot/pagebroker"] = set()
    publish(monkeypatch, resolver, published)

    assert resolver.resolve_from(["v0.1.0"], "v0.0.0-g1a2b3c4d", {}) == [{"tag": "v0.1.0", "chart_version": "0.1.0"}]


def test_from_minor_versions_lists_each_minor(
    resolver: ModuleType,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setenv("SNAPSHOT_E2E_SNAPSHOT_TAG", "v0.0.0-g1a2b3c4d")
    monkeypatch.setattr(resolver, "release_tags", lambda headers: ["v0.1.0", "v0.2.0", "v0.2.1", "v0.3.0"])
    publish(monkeypatch, resolver, published_everywhere("v0.3.0", "v0.2.1"))

    assert run_main(monkeypatch, resolver, "--from-minor-versions", "2") == 0

    assert [entry["tag"] for entry in json.loads(capsys.readouterr().out)] == ["v0.3.0", "v0.2.1"]


def test_from_minor_versions_upgrades_from_the_newest_published_patch(
    resolver: ModuleType,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    summary = tmp_path / "summary"
    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(summary))
    monkeypatch.setattr(
        resolver, "release_tags", lambda headers: ["v0.3.0", "v0.2.1", "v0.1.1", "v0.2.0", "v0.1.0"]
    )
    publish(monkeypatch, resolver, published_everywhere("v0.3.0", "v0.1.1", "v0.2.0", "v0.1.0"))

    assert run_main(monkeypatch, resolver, "--from-minor-versions", "3", "--to", "v0.0.0-g1a2b3c4d") == 0

    captured = capsys.readouterr()
    assert [entry["tag"] for entry in json.loads(captured.out)] == ["v0.3.0", "v0.2.0", "v0.1.1"]
    assert "::warning title=Release v0.2.1 is not published::" in captured.err
    assert "snapshot/operator, snapshot/agent, snapshot/snapshot" in captured.err
    assert "Release `v0.2.1` is not published" in summary.read_text(encoding="utf-8")


def test_from_fails_on_a_named_release_that_is_not_published(
    resolver: ModuleType,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    publish(monkeypatch, resolver, published_everywhere("v0.2.0"))

    assert run_main(monkeypatch, resolver, "--from", "v0.2.1", "--to", "v0.0.0-g1a2b3c4d") == 1

    assert "v0.2.1 is not published for: snapshot/operator, snapshot/agent, snapshot/snapshot." in capsys.readouterr().err


def test_from_fails_without_any_release(
    resolver: ModuleType,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr(resolver, "release_tags", lambda headers: ["v0.1.0-rc.1"])

    assert run_main(monkeypatch, resolver, "--from", "", "--to", "v0.0.0-g1a2b3c4d") == 1

    assert "no published release" in capsys.readouterr().err


def test_from_minor_versions_rejects_zero(
    resolver: ModuleType,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert run_main(monkeypatch, resolver, "--from-minor-versions", "0", "--to", "v0.0.0-g1a2b3c4d") == 1

    assert "at least 1" in capsys.readouterr().err


def test_from_modes_exclude_fallback_main(resolver: ModuleType, monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(SystemExit):
        run_main(monkeypatch, resolver, "--fallback-main", "--from", "v0.1.0")


class FakeClock:
    def __init__(self) -> None:
        self.now = 0.0
        self.sleeps: list[float] = []

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


@pytest.fixture
def clock(resolver: ModuleType, monkeypatch: pytest.MonkeyPatch) -> FakeClock:
    fake = FakeClock()
    monkeypatch.setattr(resolver.time, "monotonic", fake.monotonic)
    monkeypatch.setattr(resolver.time, "sleep", fake.sleep)
    return fake


def test_wait_resolves_once_images_are_published(
    resolver: ModuleType, monkeypatch: pytest.MonkeyPatch, clock: FakeClock, capsys: pytest.CaptureFixture[str]
) -> None:
    tag = "v0.0.0-g1a2b3c4d"
    monkeypatch.setenv("GITHUB_SHA", "1a2b3c4d" + "0" * 32)
    checks = iter([False, False, True])
    monkeypatch.setattr(resolver, "published_for_all", lambda tag, headers: next(checks))

    assert run_main(monkeypatch, resolver, "--wait-seconds", "1200") == 0

    assert clock.sleeps == [resolver.POLL_INTERVAL_SECONDS] * 2
    assert f"Resolved Snapshot image tag: {tag}" in capsys.readouterr().out


def test_wait_gives_up_after_the_deadline(
    resolver: ModuleType, monkeypatch: pytest.MonkeyPatch, clock: FakeClock, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("GITHUB_SHA", "1a2b3c4d" + "0" * 32)
    publish(monkeypatch, resolver, {})

    assert run_main(monkeypatch, resolver, "--wait-seconds", "100") == 1

    assert sum(clock.sleeps) == 100
    assert "is not published for: snapshot/operator, snapshot/agent, snapshot/pagebroker" in capsys.readouterr().err


def test_wait_defaults_to_failing_immediately(
    resolver: ModuleType, monkeypatch: pytest.MonkeyPatch, clock: FakeClock
) -> None:
    monkeypatch.setenv("GITHUB_SHA", "1a2b3c4d" + "0" * 32)
    publish(monkeypatch, resolver, {})

    assert run_main(monkeypatch, resolver) == 1
    assert clock.sleeps == []


def test_wait_refetches_package_listings(resolver: ModuleType, monkeypatch: pytest.MonkeyPatch, clock: FakeClock) -> None:
    tag = "v0.0.0-g1a2b3c4d"
    listings = iter([[], [{"metadata": {"container": {"tags": [tag]}}}]])
    monkeypatch.setattr(resolver, "PACKAGES", ("snapshot/operator",))
    monkeypatch.setattr(
        resolver.urllib.request,
        "urlopen",
        lambda request, timeout: io.BytesIO(json.dumps(next(listings) if "page=1" in request.full_url else []).encode()),
    )

    assert resolver.wait_for_published(tag, {}, 60)


def test_wait_excludes_fallback_main(resolver: ModuleType, monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(SystemExit):
        run_main(monkeypatch, resolver, "--fallback-main", "--wait-seconds", "60")


def answer_after_errors(
    resolver: ModuleType, monkeypatch: pytest.MonkeyPatch, errors: int, listing: list[dict], code: int = 502
) -> list[str]:
    calls: list[str] = []

    def urlopen(request, timeout):
        calls.append(request.full_url)
        if len(calls) <= errors:
            raise resolver.urllib.error.HTTPError(request.full_url, code, "error", None, io.BytesIO())
        return io.BytesIO(json.dumps(listing if "page=1" in request.full_url else []).encode())

    monkeypatch.setattr(resolver.urllib.request, "urlopen", urlopen)
    return calls


def test_wait_survives_a_server_error_on_a_package_listing(
    resolver: ModuleType, monkeypatch: pytest.MonkeyPatch, clock: FakeClock, capsys: pytest.CaptureFixture[str]
) -> None:
    tag = "v0.0.0-g1a2b3c4d"
    monkeypatch.setenv("GITHUB_SHA", "1a2b3c4d" + "0" * 32)
    calls = answer_after_errors(resolver, monkeypatch, 1, [{"metadata": {"container": {"tags": [tag]}}}])

    assert run_main(monkeypatch, resolver, "--wait-seconds", "1200") == 0

    captured = capsys.readouterr()
    assert f"Resolved Snapshot image tag: {tag}" in captured.out
    assert f"{calls[0]} answered HTTP 502; retrying in 5s" in captured.err
    assert calls[1] == calls[0]
    assert clock.sleeps == [resolver.FETCH_RETRY_SECONDS]


def test_release_listing_retries_server_errors(
    resolver: ModuleType, monkeypatch: pytest.MonkeyPatch, clock: FakeClock
) -> None:
    calls = answer_after_errors(resolver, monkeypatch, 2, [{"tag_name": "v0.1.0"}], code=503)

    assert resolver.release_tags({}) == ["v0.1.0"]
    assert len(calls) == 3
    assert clock.sleeps == [resolver.FETCH_RETRY_SECONDS, 2 * resolver.FETCH_RETRY_SECONDS]


def test_listing_fails_when_the_server_error_persists(
    resolver: ModuleType, monkeypatch: pytest.MonkeyPatch, clock: FakeClock
) -> None:
    calls = answer_after_errors(resolver, monkeypatch, resolver.FETCH_ATTEMPTS, [])

    with pytest.raises(resolver.urllib.error.HTTPError, match="502"):
        resolver.package_versions("snapshot/operator", {})

    assert len(calls) == resolver.FETCH_ATTEMPTS
    assert len(clock.sleeps) == resolver.FETCH_ATTEMPTS - 1


@pytest.mark.parametrize("code", [401, 403, 404])
def test_listing_does_not_retry_a_client_error(
    resolver: ModuleType, monkeypatch: pytest.MonkeyPatch, clock: FakeClock, code: int
) -> None:
    calls = answer_after_errors(resolver, monkeypatch, 1, [], code=code)

    with pytest.raises(resolver.urllib.error.HTTPError, match=str(code)):
        resolver.package_versions("snapshot/operator", {})

    assert len(calls) == 1
    assert clock.sleeps == []
