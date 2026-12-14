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

[changie](https://changie.dev) builds the [Changelog](../CHANGELOG.md) from the
files in this directory. Do not edit `CHANGELOG.md`: `make verify-changelog`
fails when it does not match this directory.

A pull request with a user-visible change adds its entry as one file in
`unreleased/`. Two pull requests that each add a file merge in any order.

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
- `body`: the text of one list item, wrapped at 80 columns. Do not add the `- `
  list marker or a heading.
  [Writing Documentation](../docs/development/writing-docs.md) says what an
  entry contains.
- `time`: when you wrote the entry. The release puts the entries of each kind in
  this order.

`make verify-changelog` checks every entry file. `make check` and CI run it.
changie reads only the files that end in `.yaml`.

## Change a Released Entry

The header of `CHANGELOG.md` is in `header.tpl.md`. Each released version is in
`<version>.md`. The links at the bottom are at the end of `0.1.0-alpha.1.md`,
the oldest version. Edit these files, and then run this command:

```sh
changie merge --dry-run > CHANGELOG.md
```

Do not run `changie merge` without `--dry-run`. It adds the link of the newest
version again.

## Release the Entries

`make changelog VERSION=X.Y.Z` moves the entry files into a new `X.Y.Z` section
of `CHANGELOG.md`, with the date of today. It adds the link of the version at
the bottom, and then it deletes the entry files.
[Release Process](../RELEASE.md) says when to run it.
