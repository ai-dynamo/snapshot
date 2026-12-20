<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# Changelog Entries

A pull request with a user-visible change adds its entry as one file in
`unreleased/`, not as an edit to the [Changelog](../CHANGELOG.md). Two pull
requests that each add a file merge in any order. A release moves the entries
into the Changelog with [changie](https://changie.dev).

## Add an Entry

Run `changie new` from the repository root. It asks for the kind and the body,
and then writes the file. You can also give both on the command line:

```sh
changie new --kind Fixed --body "On an SELinux node, a restored process can use its /dev/shm."
```

`make install-tools` installs the pinned version of changie in
`$(go env GOPATH)/bin`.

You can also write the file yourself. Name it
`unreleased/<kind>-<YYYYMMDD>-<HHMMSS>.yaml`, from the time that you write it.
This example is `unreleased/Fixed-20261214-093000.yaml`:

```yaml
kind: Fixed
body: |-
  On an SELinux node, a restored process can use its `/dev/shm` when the
  restore Pod has other SELinux categories than the source Pod.
time: 2026-12-14T09:30:00Z
```

The fields are:

- `kind`: `Added`, `Changed`, `Deprecated`, `Removed`, `Fixed`, or `Security`.
- `body`: the text of one list item, wrapped at 80 columns. Do not start it
  with a space or a list marker such as `- ` or `1.`, and do not add a heading
  or an HTML comment.
  [Writing Documentation](../docs/development/writing-docs.md) says what an
  entry contains.
- `time`: when you wrote the entry. The release puts the entries of each kind in
  this order.

`make verify-changelog` checks every entry file. `make check` and CI run it.
changie reads only the files that end in `.yaml`.

## Release the Entries

`make changelog VERSION=X.Y.Z` moves the entry files into a new `X.Y.Z` section
of `CHANGELOG.md`, under `[Unreleased]`, with the date of today, and then it
deletes the entry files. The heading of the section links to the GitHub release
of the version. It refuses to run while `CHANGELOG.md` has entries under
`[Unreleased]`: move them to entry files first. The rest of `CHANGELOG.md` is a
normal file, so fix an older section with a normal edit.
[Release Process](../RELEASE.md) says when to run it.
