#!/usr/bin/env python3
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Classify PR changed files to decide whether automatic E2E runs are needed.

Automatic E2E runs are skipped only when every changed file is prose
documentation or known non-executable repository metadata. Any code, Python
script, Kubernetes manifest, Helm chart file, shell script, build/dependency
file, workflow, E2E test/fixture, or unknown file type triggers E2E.
"""

from __future__ import annotations

from collections.abc import Iterable
import json
import os
from pathlib import Path, PurePosixPath

# Directories where every file (even markdown/text fixtures) must trigger E2E.
ALWAYS_E2E_PREFIXES = (
    "e2e/",
    "charts/",
    ".github/workflows/",
    ".github/actions/",
)

# Prose documentation extensions that do not affect E2E outside ALWAYS_E2E_PREFIXES.
PROSE_EXTENSIONS = frozenset({".md", ".mdx", ".rst"})

# Static image assets that are non-executable only when located under docs/.
DOCS_ASSET_EXTENSIONS = frozenset({".png", ".jpg", ".jpeg", ".gif", ".svg", ".webp"})

# Exact paths of known non-executable repository metadata.
NON_EXECUTABLE_METADATA_PATHS = frozenset(
    {
        "LICENSE",
        "NOTICE",
        ".gitignore",
        ".gitattributes",
        ".coderabbit.yaml",
        ".changie.yaml",
        ".github/CODEOWNERS",
        "hack/.notableofcontents",
    }
)

# Prefixes of known non-executable repository metadata directories and their
# recognized template extensions (other files under these prefixes default to E2E).
ISSUE_TEMPLATE_PREFIX = ".github/ISSUE_TEMPLATE/"
ISSUE_TEMPLATE_EXTENSIONS = frozenset({".yml", ".yaml", ".md"})
CHANGELOG_ENTRY_PREFIX = "changelog.d/unreleased/"
CHANGELOG_ENTRY_EXTENSIONS = frozenset({".yaml"})


def _normalize(path: str) -> str:
    cleaned = path
    while cleaned.startswith("./"):
        cleaned = cleaned[2:]
    return cleaned


def is_non_code_path(path: str) -> bool:
    """Return True only when ``path`` is prose docs or known non-executable metadata."""
    normalized = _normalize(path)
    if not normalized:
        return False

    if any(normalized.startswith(prefix) for prefix in ALWAYS_E2E_PREFIXES):
        return False

    if normalized in NON_EXECUTABLE_METADATA_PATHS:
        return True

    suffix = PurePosixPath(normalized).suffix.lower()
    if normalized.startswith(ISSUE_TEMPLATE_PREFIX) and suffix in ISSUE_TEMPLATE_EXTENSIONS:
        return True
    if normalized.startswith(CHANGELOG_ENTRY_PREFIX) and suffix in CHANGELOG_ENTRY_EXTENSIONS:
        return True

    if suffix in PROSE_EXTENSIONS:
        return True

    if normalized.startswith("docs/") and suffix in DOCS_ASSET_EXTENSIONS:
        return True

    return False


def should_run_e2e(paths: Iterable[str]) -> bool:
    """Return True if E2E must run for ``paths``; fail-safe to True when empty."""
    path_list = [p for p in paths if isinstance(p, str)]
    if not path_list:
        return True
    return any(not is_non_code_path(p) for p in path_list)


def _load_paths_from_env() -> list[str]:
    raw = os.environ.get("CHANGED_FILES_JSON", "").strip()
    if not raw:
        return []
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError:
        return []
    if not isinstance(parsed, list):
        return []
    return [str(item) for item in parsed]


def main() -> int:
    paths = _load_paths_from_env()
    run_e2e = should_run_e2e(paths)
    value = "true" if run_e2e else "false"

    if run_e2e:
        triggers = [p for p in paths if not is_non_code_path(p)]
        if triggers:
            print(f"E2E required ({len(triggers)} triggering file(s)): {', '.join(triggers[:10])}")
        else:
            print("E2E required (no changed file list available; defaulting to run)")
    else:
        print(f"E2E skipped (all {len(paths)} changed file(s) are prose docs or non-executable metadata)")

    github_output = os.environ.get("GITHUB_OUTPUT")
    if github_output:
        with Path(github_output).open("a", encoding="utf-8") as handle:
            handle.write(f"e2e={value}\n")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
