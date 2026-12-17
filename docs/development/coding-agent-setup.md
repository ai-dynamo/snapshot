<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
-->

# Set Up a Development Environment with a Coding Agent

This page gives a prompt for an AI coding agent. The coding agent does the
steps in [Set Up a Development Environment](development-environment.md) and
reports the result.

## How to Use the Prompt

Do these steps:

1. Open a terminal in the directory where you want the Snapshot repository.
2. Start your coding agent in that directory.
3. Paste the prompt.
4. Answer the questions of the coding agent. It asks before it installs a
   tool.

## Prompt

Paste the following text into the coding agent:

```text
Set up a working development environment for the Snapshot project
(https://github.com/ai-dynamo/snapshot) on this machine, then prove it works.

1. Get the code. If I have a fork of ai-dynamo/snapshot, clone it and add
   ai-dynamo/snapshot as the "upstream" remote. If I have no fork, ask me
   whether to create one or to clone upstream directly. If the repository
   is already cloned here, reuse it.

2. Read AGENTS.md, CONTRIBUTING.md, and
   docs/development/development-environment.md in the repository, and
   follow them. The last file is the setup guide.

3. Report the host OS and CPU architecture, and the OS and architecture of
   the Docker daemon (`docker version`). They decide which steps of the
   setup guide apply.

4. Check the tools in the Prerequisites table of the setup guide. List what
   is missing or too old. Ask me before installing or upgrading anything.

5. Do the steps of the setup guide that come after the clone, in order,
   with the commands that the guide gives. Skip a step that the guide does
   not allow on this host, and say so. Do not delete the local cluster.

6. If `make check` changes files, show me the diff and stop.

7. If a step fails, read the error, and check e2e/README.md and
   docs/development/ in the repository. Fix only the environment of this
   machine, then retry. Do not change files in the repository. If the same
   step fails twice, stop and report.

Do not commit anything. Do not open issues or pull requests. End with a
short report: the host and Docker platform, the tool versions found, what
you installed, the result of each step, the steps you skipped and why, and
the exact `export KUBECONFIG=...` line I need in a new terminal.
```

## After the Coding Agent Finishes

Your environment works when the report shows that each step for your host
passed. On a host with a `linux/amd64` Docker daemon, the report also shows the
Snapshot operator and node agent Pods as `Running`.

The coding agent leaves the cluster up. To delete the cluster, run the last
command of step 4 in
[Set Up a Development Environment](development-environment.md).

## Next Steps

- [Set Up a Development Environment](development-environment.md) - The same
  setup as manual steps.
- [Contributing to Snapshot](../../CONTRIBUTING.md) - The issue, review, and
  DCO sign-off rules.
