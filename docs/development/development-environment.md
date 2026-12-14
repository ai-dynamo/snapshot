<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
-->

# Set Up a Development Environment

This guide prepares a checkout of Snapshot for development. It covers the
tools, the build, the unit tests, the pre-merge checks, and a local cluster
without a GPU. To let a coding agent do the setup, see
[Set Up a Development Environment with a Coding Agent](coding-agent-setup.md).

## Prerequisites

Install the tools in the following table.

| Tool                     | Necessary for                                    |
| ------------------------ | ------------------------------------------------ |
| Git and a GitHub account | All steps                                        |
| Go                       | The build, the tests, and the checks             |
| Docker with Buildx       | The node agent tests on macOS, the local cluster |
| `make` and `curl`        | All steps                                        |
| `unzip`                  | `make check`                                     |
| `k3d`, `uv`, `kubectl`   | The local cluster                                |
| `helm`                   | The local cluster                                |

The following pages show how to install each tool:

- [Git](https://git-scm.com/downloads)
- [Go](https://go.dev/doc/install)
- [Docker](https://docs.docker.com/get-docker/)
- [k3d](https://k3d.io/)
- [uv](https://docs.astral.sh/uv/getting-started/installation/)
- [kubectl](https://kubernetes.io/docs/tasks/tools/)
- [Helm](https://helm.sh/docs/intro/install/)

The Go version is pinned in `go.work`. When your Go is older, the `go` command
downloads the pinned version. `make check` installs the linters and the code
generators into the `bin` directory of your `GOPATH`.

The host decides which steps you can run. The following table shows the
difference.

| Step                        | Linux amd64 | Linux arm64            | macOS                                 |
| --------------------------- | ----------- | ---------------------- | ------------------------------------- |
| Build                       | Native      | Native                 | Native                                |
| Unit tests                  | Native      | Native                 | The node agent tests need a container |
| `make check`                | Yes         | No. CI runs it for you | No. CI runs it for you                |
| Local cluster without a GPU | Yes         | No                     | No, on an Apple Silicon Mac           |

## 1. Fork and Clone the Repository

Fork [ai-dynamo/snapshot](https://github.com/ai-dynamo/snapshot). Then clone
your fork and add the upstream remote:

```bash
git clone https://github.com/<your-username>/snapshot.git
cd snapshot
git remote add upstream https://github.com/ai-dynamo/snapshot.git
```

Run all the commands in this guide from the repository root.

## 2. Build and Run the Unit Tests

On Linux, build the binaries, then run the unit tests of all the Go modules:

```bash
make build
make test
```

The node agent runs on Linux only, and its tests need Linux. On macOS, build
natively, and run the node agent tests in a container:

```bash
make build
make -C api test
make -C coordinator test
make -C operator test
make linux-test
```

## 3. Run the Pre-Merge Checks

On Linux amd64, commit your changes. Then run the same gate as the CI `check`
job:

```bash
make check
```

`make check` regenerates, formats, and lints the code. It fails when the
working tree has an uncommitted or untracked file at the end. On other hosts,
CI runs this gate on your pull request. See
[Contributing to Snapshot](../../CONTRIBUTING.md#preparing-a-change).

## 4. Start a Local Cluster Without a GPU

This step needs a `linux/amd64` Docker daemon. Build the images, create a k3d
cluster, install Snapshot, and run the CPU end-to-end tests with these
commands:

```bash
export SNAPSHOT_E2E_KUBECONFIG="$HOME/.kube/snapshot-cpu-e2e"
SNAPSHOT_E2E_KEEP_CLUSTER=true make cpu-e2e
```

`SNAPSHOT_E2E_KUBECONFIG` names the kubeconfig file that the command writes.
Keep this file outside the checkout. An untracked file in the checkout makes
`make check` fail. `SNAPSHOT_E2E_KEEP_CLUSTER=true` leaves the cluster up
after the tests.

To use the cluster, point `kubectl` at the kubeconfig file:

```bash
export KUBECONFIG="$HOME/.kube/snapshot-cpu-e2e"
kubectl get pods --namespace snapshot-e2e
```

Your environment works when the tests pass and the Snapshot operator and node
agent Pods are `Running`. This cluster checkpoints and restores CPU workloads
only.

To delete the cluster and its image registry, run this command:

```bash
bash hack/k3d-cpu-e2e.sh cluster-down
```

The command does not remove the `snapshot-cpu-e2e` Buildx builder, the
`snapshot-*` directories in `/tmp`, or the kubeconfig file.

## Next Steps

- [Building from Source](build-from-source.md) - Build the images and install
  the chart against them on a GPU cluster.
- [Prerequisites](../get-started/prerequisites.md) - The versions that a
  cluster needs for GPU workloads.
- [Quickstart: Checkpoint and Restore One Pod](../get-started/quickstart.md) -
  Checkpoint and restore one pod on a GPU cluster.
- [Snapshot E2E](../../e2e/README.md) - The modes and settings of the
  end-to-end suite.
- [Contributing to Snapshot](../../CONTRIBUTING.md) - The issue, review, and
  DCO sign-off rules.
- [Writing Documentation](writing-docs.md) - Where a documentation change goes
  and how to write it.
