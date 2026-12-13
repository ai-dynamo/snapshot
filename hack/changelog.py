# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: Apache-2.0

"""Combine the changelog entry files in changelog.d/ into CHANGELOG.md.

Each pull request adds its entry as changelog.d/<section>/<issue>-<short-name>.md
instead of editing CHANGELOG.md, so two pull requests never change the same
lines. `release` moves the [Unreleased] entries and every entry file into a new
version section, then deletes the entry files. `check` runs the same combine in
memory and writes nothing, so a pull request whose entry cannot be placed fails
CI instead of the release.
"""

from __future__ import annotations

import argparse
import datetime
import re
import sys
from dataclasses import dataclass
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parent.parent
CHANGELOG = REPO_ROOT / "CHANGELOG.md"
ENTRIES_DIR = REPO_ROOT / "changelog.d"
SECTIONS = {
    "added": "Added",
    "changed": "Changed",
    "deprecated": "Deprecated",
    "removed": "Removed",
    "fixed": "Fixed",
    "security": "Security",
}
ENTRY_NAME = re.compile(r"^([1-9][0-9]*)-[a-z0-9]+(?:-[a-z0-9]+)*\.md$")
# Must accept exactly the tags the Release workflow accepts, without the v.
VERSION = re.compile(r"^[0-9]+\.[0-9]+\.[0-9]+(?:-[a-zA-Z0-9.]+)?$")
CHECK_VERSION = "0.0.0-check"
UNRELEASED = "## [Unreleased]"
UNRELEASED_LINK = re.compile(r"^\[Unreleased\]: (\S+)/compare/\S+\.\.\.HEAD$")
LINK_DEFINITION = re.compile(r"^\[[^\]]+\]: \S+$")
HEADING = re.compile(r"^#{1,6}(?:\s|$)")


class ChangelogError(Exception):
    pass


@dataclass
class Entry:
    path: Path
    section: str
    issue: int
    lines: list[str]


def trim(lines: list[str]) -> list[str]:
    start, end = 0, len(lines)
    while start < end and not lines[start].strip():
        start += 1
    while end > start and not lines[end - 1].strip():
        end -= 1
    return lines[start:end]


def entry_lines(text: str) -> list[str]:
    lines = trim([line.rstrip() for line in text.splitlines()])
    if not lines:
        raise ChangelogError("the file is empty")
    if lines[0].startswith(("- ", "* ", "+ ", " ", "\t", "<!--")):
        raise ChangelogError("start with the entry text: no list marker, indentation, or comment")
    if any(HEADING.match(line) for line in lines):
        raise ChangelogError("remove the heading: an entry is the text of one list item")
    return ["- " + lines[0]] + [f"  {line}" if line else "" for line in lines[1:]]


def read_entries(entries_dir: Path) -> tuple[list[Entry], list[str]]:
    entries: list[Entry] = []
    errors: list[str] = []
    if not entries_dir.is_dir():
        return entries, errors
    for path in sorted(p for p in entries_dir.rglob("*") if p.is_file()):
        relative = path.relative_to(entries_dir)
        if relative == Path("README.md") or any(part.startswith(".") for part in relative.parts):
            continue
        shown = path.relative_to(REPO_ROOT).as_posix()
        if len(relative.parts) != 2:
            errors.append(f"{shown}: move the file to changelog.d/<section>/<issue>-<short-name>.md")
            continue
        section, name = relative.parts
        if section not in SECTIONS:
            errors.append(f"{shown}: unknown section {section!r}, use one of: {', '.join(SECTIONS)}")
            continue
        match = ENTRY_NAME.match(name)
        if not match:
            errors.append(f"{shown}: name the file <issue>-<short-name>.md, such as 1360-changelog-entry-files.md")
            continue
        try:
            lines = entry_lines(path.read_text(encoding="utf-8"))
        except ChangelogError as exc:
            errors.append(f"{shown}: {exc}")
            continue
        entries.append(Entry(path, section, int(match.group(1)), lines))
    entries.sort(key=lambda entry: (entry.issue, entry.path.name))
    return entries, errors


def version_body(unreleased: list[str], entries: list[Entry]) -> list[str]:
    preamble: list[str] = []
    sections: dict[str, list[str]] = {}
    current = preamble
    for line in unreleased:
        if line.startswith("### "):
            current = sections.setdefault(line[4:].strip(), [])
        else:
            current.append(line)
    sections = {heading: trim(lines) for heading, lines in sections.items()}
    for entry in entries:
        lines = sections.setdefault(SECTIONS[entry.section], [])
        if lines:
            lines.append("")
        lines.extend(entry.lines)

    known = list(SECTIONS.values())
    order = [heading for heading in known if heading in sections]
    order += [heading for heading in sections if heading not in known]
    body = trim(preamble)
    for heading in order:
        if not sections[heading]:
            continue
        if body:
            body.append("")
        body += [f"### {heading}", ""] + sections[heading]
    return body


def update_links(lines: list[str], version: str) -> list[str]:
    for index, line in enumerate(lines):
        match = UNRELEASED_LINK.match(line)
        if match:
            base = match.group(1)
            links = [f"[Unreleased]: {base}/compare/v{version}...HEAD", f"[{version}]: {base}/releases/tag/v{version}"]
            return lines[:index] + links + lines[index + 1 :]
    raise ChangelogError("CHANGELOG.md has no '[Unreleased]: <repository>/compare/<tag>...HEAD' link")


def combine(text: str, entries: list[Entry], version: str, date: str) -> tuple[str, bool]:
    lines = text.splitlines()
    if any(line.startswith(f"## [{version}]") for line in lines):
        raise ChangelogError(f"CHANGELOG.md already has a [{version}] section")
    if UNRELEASED not in lines:
        raise ChangelogError(f"CHANGELOG.md has no '{UNRELEASED}' heading")
    start = lines.index(UNRELEASED)
    end = start + 1
    while end < len(lines) and not lines[end].startswith("## ") and not LINK_DEFINITION.match(lines[end]):
        end += 1
    body = version_body(lines[start + 1 : end], entries)
    combined = lines[: start + 1] + ["", f"## [{version}] - {date}", ""] + body + [""] + lines[end:]
    return "\n".join(update_links(combined, version)) + "\n", bool(body)


def fail(message: str) -> int:
    print(f"ERROR: {message}", file=sys.stderr)
    return 1


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("check", help="combine in memory and report entry files that cannot be placed")
    release = commands.add_parser("release", help="move [Unreleased] and the entry files into a version section")
    release.add_argument("--version", required=True, help="release version without the v, such as 0.4.0")
    release.add_argument("--date", help="release date as YYYY-MM-DD, today by default")
    args = parser.parse_args()

    entries, errors = read_entries(ENTRIES_DIR)
    if errors:
        for error in errors:
            print(error, file=sys.stderr)
        return fail(f"{len(errors)} changelog entry file(s) cannot be placed, see changelog.d/README.md")

    version, date = CHECK_VERSION, datetime.date.today().isoformat()
    if args.command == "release":
        version = args.version
        if not VERSION.match(version):
            return fail(f"set VERSION to the release version, such as 'make changelog VERSION=0.4.0', not {version!r}")
        if args.date:
            try:
                date = datetime.date.fromisoformat(args.date).isoformat()
            except ValueError:
                return fail(f"set DATE as YYYY-MM-DD, not {args.date!r}")

    try:
        combined, has_entries = combine(CHANGELOG.read_text(encoding="utf-8"), entries, version, date)
    except ChangelogError as exc:
        return fail(str(exc))

    if args.command == "check":
        print(f"changelog: {len(entries)} entry file(s) can be placed")
        return 0
    if not has_entries:
        return fail("nothing to release: [Unreleased] is empty and changelog.d/ has no entry files")
    CHANGELOG.write_text(combined, encoding="utf-8")
    for entry in entries:
        entry.path.unlink()
    for directory in {entry.path.parent for entry in entries}:
        if not any(directory.iterdir()):
            directory.rmdir()
    print(f"CHANGELOG.md: added [{version}] - {date} and deleted {len(entries)} entry file(s)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
