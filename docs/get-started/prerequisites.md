<!--
SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
SPDX-License-Identifier: Apache-2.0
-->

# Prerequisites

Every Snapshot installation needs the baseline prerequisites. Some features need
more than the baseline, such as a newer driver or container runtime. They are
listed per feature. If a feature is not listed, the baseline is all it needs.

## Baseline Prerequisites

Every Snapshot installation needs these.

| Component | Requirement | Notes |
| --- | --- | --- |
| Kubernetes | 1.32 or newer | |
| Linux kernel | 5.13 or newer | |
| CPU architecture | x86_64 or arm64 | |
| cgroup | v2 on restore destination nodes | When the agent detects a v1-only destination, it rejects restore before restoring CPU or GPU state. |
| Container runtime | containerd or CRI-O | The chart defaults to containerd. For CRI-O and OpenShift, see [Installation](installation.md) |
| NVIDIA GPU Operator | 26.3 or newer | MIG disabled |
| NVIDIA kernel-mode driver | 580 or newer | A restore on a node with an older driver is refused with the `driver-minimum` check |
| Snapshot store | A `ReadWriteMany` storage class or claim, or an S3-compatible bucket | See [Configure Storage](../operate/configure-storage.md) |
| Node agent permissions | A cluster that allows a privileged DaemonSet with `hostPID`, `hostIPC`, and `hostNetwork` | See [Allow the Privileged Node Agent](installation.md#allow-the-privileged-node-agent) |
| Helm | The Helm CLI | |

## Prerequisites by Feature

Some features need more than the baseline. A feature that is not listed needs
only the baseline.

| Feature | Requirement | Details |
| --- | --- | --- |
| Argo CD guide | Argo CD 3.0 or newer | [Argo CD Guide](#argo-cd-guide) |
| GPU CustomStorage | CUDA driver API 13.4 or newer (user-mode driver `libcuda.so` 615 or newer) | [GPU CustomStorage](#gpu-customstorage) |
| Multi-GPU workloads | Same as GPU CustomStorage | [Multi-GPU Workloads](#multi-gpu-workloads) |
| Multicast placement check for grouped FABRIC restore | Node `nvidia-smi` 615 or newer | [Grouped FABRIC Restore](../overview/limitations.md#grouped-fabric-restore) |
| Grouped TCP checkpointing | Distinct IPv4 Pod addresses, cgroup v2 with the freezer and BPF cgroup links, and agent access to socket file descriptors through `pidfd_getfd` (ptrace permission) | [Troubleshoot Checkpoints](../troubleshooting/checkpoints.md#holding-the-source-containers-traffic) |
| Restore proxy | containerd 2.2 or newer, with NRI v0.10 or newer enabled | [Restore Proxy](#restore-proxy) |
| Pod groups | HTTPS ServiceAccount issuer and agent access to `coordinator.port` | [Pod Groups](#pod-groups) |

### Argo CD Guide

Use `argocd version` to check the server version. Configure resource health
before syncing the workload `Application`. Follow [Deploy Model Revisions With
Argo CD](../operate/argocd.md).

### Cleanup Markers in a Snapshot Store

The operator writes the files `.origin` and `.retained` in the directory of a
snapshot. PageBroker also writes `.origin`, before the first file of a
checkpoint. Each creates a file only when the file is absent. The store must
support this:

- **S3:** The service must support a conditional write, `If-None-Match: *` on
  `PutObject`. When the service answers `NotImplemented`, a deleted
  `PodSnapshotContent` keeps its finalizer. The content shows the Warning event
  `ArtifactCleanupBlocked`.
- **PVC:** The file system must support hard links, or the Linux call
  `renameat2` with `RENAME_NOREPLACE`. When it supports neither, the content
  shows the same event.

On an S3 service without this support, a checkpoint in which PageBroker writes
`.origin` fails.

### GPU CustomStorage

Requires CUDA driver API 13.4 or newer, which is user-mode driver (`libcuda.so`)
615 or newer, in each process listed in
[Which Library Each Process Loads](../operate/cuda-driver.md#which-library-each-process-loads).

If PageBroker is below the minimum, a checkpoint uses the driver-managed format.
See [PageBroker GPU Engine](../reference/helm-values.md#pagebroker-gpu-engine). If
PageBroker meets the minimum but the workload does not, the checkpoint stops
responding in `cuCheckpointProcessLock`. When it times out, it fails with
`CUDA_ERROR_OPERATING_SYSTEM` at the
[checkpointing GPU state](../troubleshooting/checkpoints.md#checkpointing-gpu-state)
step. It does not switch to the driver-managed format. A CustomStorage snapshot
restores only on a node where PageBroker meets the minimum. On other nodes, the
restore fails at
[validating checkpoint manifest against the restore request](../troubleshooting/restores.md#validating-checkpoint-manifest-against-the-restore-request).

### Multi-GPU Workloads

A source that lets Snapshot prepare it requires a container runtime with NRI
v0.10 or newer, enabled, on the source node: containerd 2.2 or newer. The
Snapshot agent uses NRI to start the source workload through the multi-GPU
launcher. On a node without NRI, or with an older runtime, such a source
container starts without the launcher, and the checkpoint fails at the
[inspecting cuinterpose](../troubleshooting/checkpoints.md#inspecting-cuinterpose)
step.

A source that delivers the libraries and the launcher prefix itself needs no
NRI. Without NRI, set `config.checkpoint.multiGpuPreparation: initContainer` for
`SnapshotJob` sources, and prepare a Pod you deploy yourself as shown in
[Without NRI](../reference/workload-contract.md#without-nri).

Requires [GPU CustomStorage](#gpu-customstorage), so CUDA user-mode driver
(`libcuda.so`) 615 or newer. Without CustomStorage, a multi-GPU restore takes
too long and uses too much memory to be practical. To select a newer user-mode
driver, see
[Check the CUDA User-Mode Driver](../operate/cuda-driver.md). See also
[Multi-GPU Workloads](../reference/workload-contract.md#multi-gpu-workloads).

### Restore Proxy

Requires a container runtime with NRI v0.10 or newer, enabled: containerd 2.2 or
newer.

On a node without NRI, or with an older runtime, the agent restores without the
proxy. Restore pods then need an inert command, and the container does not
follow the restored workload. See
[Nodes Without the Restore Proxy](../reference/restore-pod-contract.md#nodes-without-the-restore-proxy).

If NRI is enabled but the runtime does not answer the agent for 30 seconds, the
agent exits, and the DaemonSet restarts it.

### Pod Groups

> **Do not use pod groups yet.** They are alpha and experimental, and the work
> continues. Keep `podGroups.enabled` at `false`.

Pod groups are off by default. See
[Pod Groups](../reference/helm-values.md#pod-groups). They require:

- An API server whose `--service-account-issuer` is an `https` URL. Only then
  does the API server serve its ServiceAccount issuer discovery endpoints,
  which the coordinator reads to verify tokens. Otherwise the coordinator exits
  at startup, and its log says why.
- Every agent node reaching the coordinator Pods on TCP `coordinator.port`,
  `4224` by default. An agent connects to the coordinator Pod on its group's
  rank-0 node. If a NetworkPolicy selects coordinator Pods, allow ingress from
  the host-network agents. The health probes check local Pod readiness.
