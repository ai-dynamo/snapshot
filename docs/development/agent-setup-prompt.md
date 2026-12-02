<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
-->

# Set Up a Development Environment with a Coding Agent

This page gives a prompt for an AI coding agent. The agent does the steps in
[Set Up a Development Environment](development-environment.md) and reports the
result.

## How to Use the Prompt

Do these steps:

1. Open a terminal in the directory where you want the Snapshot repository.
2. Start your coding agent in that directory.
3. Paste the prompt.
4. Answer the questions of the agent. It asks before it installs a tool.

## Prompt

Paste the following text into the agent:

```text
Set up a working development environment for the Snapshot project
(https://github.com/ai-dynamo/snapshot) on this machine, then prove it works.

1. Report the host OS and CPU architecture, and the OS and architecture of
   the Docker daemon (`docker version`). They decide which steps apply.

2. Check the prerequisites: git, Go (the version pinned in go.work), Docker
   with Buildx (installed and running), make, curl, k3d, uv, kubectl, helm.
   List what is missing or too old. Ask me before installing or upgrading
   anything.

3. Get the code. If I have a fork of ai-dynamo/snapshot, clone it and add
   ai-dynamo/snapshot as the "upstream" remote. If I have no fork, ask me
   whether to create one or to clone upstream directly. If the repository
   is already cloned here, reuse it. Then read AGENTS.md and CONTRIBUTING.md
   in the repository and follow them.

4. Build and run the unit tests from the repository root.
   - On Linux: `make build` and `make test`.
   - On macOS: `make build`, `make -C api test`, `make -C operator test`,
     `make linux-test`. The node agent tests need the Linux container.

5. On Linux amd64 only, run `make check`. If it changes files, show me the
   diff and stop. Do not commit anything.

6. If the Docker daemon is linux/amd64, set
   SNAPSHOT_E2E_KUBECONFIG to `$HOME/.kube/snapshot-cpu-e2e` and run
   `SNAPSHOT_E2E_KEEP_CLUSTER=true make cpu-e2e`. It builds the images,
   creates a k3d cluster, installs Snapshot, and runs the CPU end-to-end
   tests. The kubeconfig must stay outside the repository, or `make check`
   fails on untracked files. Then set KUBECONFIG to the same file and
   confirm that the Snapshot operator and node agent Pods are Running. On
   any other Docker daemon, skip this step and say so.

7. If a step fails, read the error, check e2e/README.md and
   docs/development/ in the repository, fix it, and retry. Do not skip a
   failing step that applies to this host.

Do not open issues or pull requests. Leave the cluster running when you
finish. End with a short report: the host and Docker platform, the tool
versions found, what you installed, the result of each step, the steps you
skipped and why, and the exact `export KUBECONFIG=...` line I need in a new
terminal.
```

## After the Agent Finishes

Your environment works when the report shows that each step for your host
passed. On a host with a `linux/amd64` Docker daemon, the report also shows the
Snapshot operator and node agent Pods as `Running`.

The agent leaves the cluster up. To delete the cluster and its image registry,
run this command from the repository root:

```bash
bash hack/k3d-cpu-e2e.sh cluster-down
```

## Next Steps

- [Set Up a Development Environment](development-environment.md) - The same
  setup as manual steps.
- [Contributing to Snapshot](../../CONTRIBUTING.md) - The issue, review, and
  DCO sign-off rules.
