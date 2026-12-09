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
| GPU CustomStorage | CUDA driver API 13.4 or newer (user-mode driver `libcuda.so` 615 or newer) | [GPU CustomStorage](#gpu-customstorage) |
| Multi-GPU workloads | Same as GPU CustomStorage | [Multi-GPU Workloads](#multi-gpu-workloads) |
| Multicast placement check for grouped FABRIC restore | Node `nvidia-smi` 615 or newer | [Grouped FABRIC Restore](../overview/limitations.md#grouped-fabric-restore) |
| Restore proxy | containerd 2.2 or newer, with NRI v0.10 or newer enabled | [Restore Proxy](#restore-proxy) |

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
