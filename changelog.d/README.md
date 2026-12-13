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

A pull request with a user-visible change adds its [Changelog](../CHANGELOG.md)
entry as one file in this directory. Do not edit `CHANGELOG.md`. Two pull
requests that each add a file merge in any order.

## Add an Entry

Put the entry in this file:

```text
changelog.d/<section>/<issue>-<short-name>.md
```

The parts of the path are:

- `<section>`: `added`, `changed`, `deprecated`, `removed`, `fixed`, or
  `security`.
- `<issue>`: the number of the issue that the pull request links.
- `<short-name>`: lowercase words joined by hyphens.

Write the text of one list item, wrapped at 80 columns. Do not add the `- `
list marker, a heading, or a license header.
[Writing Documentation](../docs/development/writing-docs.md) says what an entry
contains. This example is `changelog.d/fixed/1221-selinux-dev-shm.md`:

```markdown
On an SELinux node, a restored process can use its `/dev/shm` when the
restore Pod has other SELinux categories than the source Pod.
```

`make verify-changelog` checks every entry file. `make check` and CI run it.

## Release an Entry

`make changelog VERSION=X.Y.Z` moves the `[Unreleased]` entries of
`CHANGELOG.md` and every entry file into a new `X.Y.Z` section. Then it deletes
the entry files. [Release Process](../RELEASE.md) says when to run it.
